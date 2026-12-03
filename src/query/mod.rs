/*
 * Parseable Server (C) 2022 - 2025 Parseable, Inc.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 */

mod filter_optimizer;
mod latest_n;
mod listing_table_builder;
mod ordered_topk;
pub mod read_only;
pub mod stream_schema_provider;

use actix_web::Either;
use arrow_schema::SchemaRef;
use chrono::NaiveDateTime;
use chrono::{DateTime, Duration, Utc};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::SchemaProvider;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::error::DataFusionError;
use datafusion::execution::disk_manager::{DiskManager, DiskManagerMode};
use datafusion::execution::{
    RecordBatchStream, SendableRecordBatchStream, SessionState, SessionStateBuilder,
};
use datafusion::logical_expr::expr::Alias;
use datafusion::logical_expr::{
    Aggregate, Explain, Filter, LogicalPlan, PlanType, Projection, ScalarUDF, TableSource,
    ToStringifiedPlan,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, collect_partitioned, execute_stream_partitioned,
};
use datafusion::prelude::*;
use futures::Stream;
use futures::StreamExt;
use futures::TryStreamExt;
use itertools::Itertools;
use once_cell::sync::{Lazy, OnceCell};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::task::{Context, Poll};
use tokio::runtime::Runtime;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tracing::Instrument;

use self::error::ExecuteError;
pub use self::read_only::ReadOnlySql;
pub use self::stream_schema_provider::PartialTimeFilter;
use self::stream_schema_provider::{
    GlobalSchemaProvider, HotTierStreamKey, MANIFEST_FETCH_CONCURRENCY,
    guarded_hot_tier_table_source as default_guarded_hot_tier_table_source,
    hot_tier_stream_key as default_hot_tier_stream_key,
};
use crate::alerts::alert_structs::Conditions;
use crate::alerts::alerts_utils::get_filter_string;
use crate::catalog::Snapshot as CatalogSnapshot;
use crate::catalog::column::{Int64Type, TypedStatistics};
use crate::catalog::manifest::Manifest;
use crate::catalog::snapshot::Snapshot;
use crate::event::DEFAULT_TIMESTAMP_KEY;
use crate::handlers::http::query::QueryError;
use crate::hottier::{GLOBAL_HOTTIER, HotTierQueryGuard};
use crate::metrics::increment_bytes_scanned_in_query_by_date;
use crate::option::Mode;
use crate::parseable::{DEFAULT_TENANT, PARSEABLE};
use crate::storage::{ObjectStorage, ObjectStorageProvider, ObjectStoreFormat};
use crate::utils::time::{DATE_BIN_EPOCH_ANCHOR, TimeRange, count_api_bin_interval};

/// Boxed record-batch stream used as the streaming half of query results.
type BoxedBatchStream = SendableRecordBatchStream;

/// Result type returned by query execution: either collected batches or a streaming adapter, plus field names.
type QueryResult = Result<(Either<Vec<RecordBatch>, BoxedBatchStream>, Vec<String>), ExecuteError>;
const DEFAULT_COUNTS_TOP_K: usize = 10;
const MAX_COUNT_BINS: u64 = 10_000;
const STREAMING_BUFFER_BATCHES: usize = 32;
const STREAMING_BUFFER_BYTES: usize = 64 * 1024 * 1024;

type BufferedBatch = (Result<RecordBatch, DataFusionError>, OwnedSemaphorePermit);

pub static SCHEMA_PROVIDER: OnceCell<Box<dyn ParseableSchemaProvider>> = OnceCell::new();

/// Additional physical optimizer rules registered by enterprise/plugins.
/// Must be populated BEFORE `QUERY_SESSION_STATE` is first accessed.
pub static ADDITIONAL_PHYSICAL_OPTIMIZER_RULES: Lazy<
    RwLock<Vec<Arc<dyn datafusion::physical_optimizer::PhysicalOptimizerRule + Send + Sync>>>,
> = Lazy::new(|| RwLock::new(Vec::new()));

pub static QUERY_SESSION_STATE: Lazy<SessionState> =
    Lazy::new(|| Query::create_session_state(PARSEABLE.storage()));

fn execution_batch_size() -> usize {
    let batch_size = PARSEABLE.options.execution_batch_size;
    // The server options tests run with are `Options::default()`, whose batch
    // size is zero; DataFusion refuses that. Tests plan against the real
    // session, so give it a usable size there.
    #[cfg(test)]
    let batch_size = batch_size.max(1);
    batch_size
}

fn sql_timeout_secs() -> u64 {
    let sql_timeout = PARSEABLE.options.sql_timeout;
    // As for the batch size: the options tests run with have a zero timeout,
    // under which no query that has to wait for anything can finish.
    #[cfg(test)]
    let sql_timeout = if sql_timeout == 0 { 60 } else { sql_timeout };
    sql_timeout
}

/// Dedicated multi-threaded runtime to run all queries on
pub static QUERY_RUNTIME: Lazy<Runtime> =
    Lazy::new(|| Runtime::new().expect("Runtime should be constructible"));

/// A dropped caller must not leave query planning running on QUERY_RUNTIME.
struct AbortQueryOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortQueryOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub static QUERY_SESSION: Lazy<InMemorySessionContext> = Lazy::new(|| {
    let ctx = Query::create_session_context(PARSEABLE.storage());
    InMemorySessionContext {
        session_context: Arc::new(RwLock::new(ctx)),
    }
});

/// Trait to enable implementation of SchemaProvider
pub trait ParseableSchemaProvider: Send + Sync {
    fn new_provider(
        &self,
        storage: Option<Arc<dyn ObjectStorage>>,
        tenant_id: &Option<String>,
    ) -> Box<dyn SchemaProvider>;

    fn hot_tier_stream_key(&self, _source: &Arc<dyn TableSource>) -> Option<HotTierStreamKey> {
        None
    }

    fn guarded_hot_tier_table_source(
        &self,
        _source: &Arc<dyn TableSource>,
    ) -> Option<Arc<dyn TableSource>> {
        None
    }
}

fn hot_tier_stream_key(source: &Arc<dyn TableSource>) -> Option<HotTierStreamKey> {
    SCHEMA_PROVIDER
        .get()
        .and_then(|provider| provider.hot_tier_stream_key(source))
        .or_else(|| default_hot_tier_stream_key(source))
}

fn guarded_hot_tier_table_source(source: &Arc<dyn TableSource>) -> Option<Arc<dyn TableSource>> {
    SCHEMA_PROVIDER
        .get()
        .and_then(|provider| provider.guarded_hot_tier_table_source(source))
        .or_else(|| default_guarded_hot_tier_table_source(source))
}

fn get_schema_provider(
    tenant_id: &Option<String>,
    state: &SessionState,
) -> Box<dyn SchemaProvider> {
    if let Some(provider) = SCHEMA_PROVIDER.get() {
        provider.new_provider(Some(PARSEABLE.storage().get_object_store()), tenant_id)
    } else {
        Box::new(GlobalSchemaProvider {
            storage: PARSEABLE.storage().get_object_store(),
            tenant_id: tenant_id.to_owned(),
            schema_force_view_types: state
                .config_options()
                .execution
                .parquet
                .schema_force_view_types,
        })
    }
}

/// Per-request temporary record batches (e.g., recent ingestor batches fetched
/// by Flight `DoGet` on a query node). Attached to a request's `SessionConfig`
/// so concurrent requests stay completely isolated from global stream staging
/// and automatically clean up on drop (both on success and error).
#[derive(Debug, Default)]
pub struct RequestScopedStaging {
    batches: std::collections::HashMap<(String, Option<String>), Vec<RecordBatch>>,
}

impl RequestScopedStaging {
    pub fn with_batch(stream_name: String, tenant_id: Option<String>, batch: RecordBatch) -> Self {
        let mut staging = Self::default();
        if batch.num_rows() > 0 {
            staging
                .batches
                .entry((stream_name, tenant_id))
                .or_default()
                .push(batch);
        }
        staging
    }

    pub fn batches_for(&self, stream_name: &str, tenant_id: &Option<String>) -> &[RecordBatch] {
        self.batches
            .get(&(stream_name.to_owned(), tenant_id.clone()))
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }
}

fn request_context(
    state: SessionState,
    temporary_staging: Option<Arc<RequestScopedStaging>>,
) -> SessionContext {
    let mut state = state;
    if let Some(staging) = temporary_staging {
        state.config_mut().set_extension(staging);
    }
    request_context_with(state, PARSEABLE.options.small_file_cache_trust_immutable)
}

/// `trust_immutable` serves resident small Parquet bodies without remote
/// revalidation (see `P_SMALL_FILE_CACHE_TRUST_IMMUTABLE`).
fn request_context_with(mut state: SessionState, trust_immutable: bool) -> SessionContext {
    state
        .config_mut()
        .set_extension(Arc::new(small_file_cache::RequestView::new(
            trust_immutable,
        )));
    SessionContext::new_with_state(state)
}

pub struct InMemorySessionContext {
    session_context: Arc<RwLock<SessionContext>>,
}

impl InMemorySessionContext {
    pub fn get_ctx(&self) -> SessionContext {
        let ctx = self
            .session_context
            .read()
            .expect("SessionContext should be readable");
        ctx.clone()
    }

    pub fn register_udf(&self, udf: ScalarUDF) {
        self.session_context
            .write()
            .expect("SessionContext should be writeable")
            .register_udf(udf);
    }

    pub fn add_schema(&self, tenant_id: &str) {
        let ctx = self.get_ctx();
        let schema_provider = get_schema_provider(&Some(tenant_id.to_owned()), &ctx.state());
        ctx.catalog("datafusion")
            .expect("Default catalog should be available")
            .register_schema(tenant_id, schema_provider.into())
            .expect("Should be able to register new schema");
    }

    pub fn remove_schema(&self, tenant_id: &str) {
        if let Some(catalog) = self
            .session_context
            .write()
            .expect("SessionContext should be writeable")
            .catalog("datafusion")
        {
            let _ = catalog.deregister_schema(tenant_id, true);
        }
    }
}

async fn enough_available_memory() -> Result<(), ExecuteError> {
    let threshold_pct = PARSEABLE.options.memory_utilization_threshold as f64;
    let f = async {
        loop {
            let within_limit = match crate::handlers::http::resource_check::cached_memory_snapshot()
            {
                Some(snapshot) => snapshot.utilization_pct() < threshold_pct,
                None => tokio::task::spawn_blocking(
                    crate::handlers::http::resource_check::read_memory_snapshot,
                )
                .await
                .ok()
                .flatten()
                .is_none_or(|snapshot| snapshot.utilization_pct() < threshold_pct),
            };
            if within_limit {
                return;
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
        }
    };
    if let Err(e) = tokio::time::timeout(tokio::time::Duration::from_secs(10), f).await {
        Err(ExecuteError::ServerBusy(e))
    } else {
        Ok(())
    }
}

/// Evicts all resident small-file cache entries under memory pressure and
/// returns the number of cached bytes released.
pub fn clear_small_file_cache() -> usize {
    small_file_cache::clear_cache()
}

/// Resolves the DataFusion memory pool `(pool_size_bytes, fraction)` for a query
/// session. In combined `Mode::All` nodes, the default pool is capped at 50% of
/// the effective memory limit so ingest, staging, and Parquet conversion retain
/// deterministic headroom. Dedicated `Mode::Query` nodes default to 70% so full
/// query pools stay strictly below the 75% soft memory-pressure watermark.
pub(crate) fn resolve_query_memory_pool(
    configured_pool_size: Option<usize>,
    mode: Mode,
    effective_memory_limit_bytes: u64,
) -> (usize, f64) {
    match configured_pool_size {
        Some(size) => (size, 1.0),
        None => {
            let fraction = match mode {
                Mode::All => 0.50,
                _ => 0.70,
            };
            (effective_memory_limit_bytes as usize, fraction)
        }
    }
}

/// Environment variable setting how many bytes of decoded filter columns each
/// Parquet reader may cache.
const PARQUET_PREDICATE_CACHE_SIZE_ENV: &str = "P_PARQUET_PREDICATE_CACHE_SIZE";
/// What a Parquet reader may cache when nothing is configured and the query
/// memory pool is large enough for it.
const DEFAULT_PARQUET_PREDICATE_CACHE_SIZE: usize = 64 * 1024 * 1024;

/// Resolves how many bytes each Parquet reader may hold of the columns it
/// decoded to evaluate pushed-down filters. A reader keeps them until the
/// matching rows are output, so that it does not decode those columns twice.
///
/// DataFusion does not charge this cache to the query memory pool, and each
/// scan partition has a reader of its own, so up to `target_partitions` of them
/// hold it at once. By default a reader gets 64 MiB, or less where the readers
/// of one query could together hold more than a quarter of the pool. A reader
/// whose cache is full decodes the rest of its filter columns again when it
/// outputs them: a smaller cache costs time, never rows.
///
/// A configured size (`P_PARQUET_PREDICATE_CACHE_SIZE`, in bytes) is used as it
/// is. `0` turns the cache off; a size above the default accepts the memory
/// that takes outside the pool.
pub(crate) fn resolve_parquet_predicate_cache_size(
    configured: Option<usize>,
    query_pool_bytes: usize,
    target_partitions: usize,
) -> usize {
    if let Some(size) = configured {
        return size;
    }
    let pool_share = query_pool_bytes / target_partitions.max(1).saturating_mul(4);
    DEFAULT_PARQUET_PREDICATE_CACHE_SIZE.min(pool_share)
}

/// Reads a size in bytes as `P_PARQUET_PREDICATE_CACHE_SIZE` holds it. `None`
/// when the variable is not set or empty. A value that is not a number of
/// bytes is reported and ignored, rather than failing the first query.
fn parse_parquet_predicate_cache_size(value: Option<&str>) -> Option<usize> {
    let value = value?.trim();
    if value.is_empty() {
        return None;
    }
    match value.parse() {
        Ok(size) => Some(size),
        Err(error) => {
            tracing::warn!(
                %value,
                %error,
                "Ignoring {PARQUET_PREDICATE_CACHE_SIZE_ENV}: expected a number of bytes"
            );
            None
        }
    }
}

/// Directory, in the staging directory, that queries spill into. A stream or
/// tenant directory cannot have this name: neither may start with a dot.
const QUERY_SPILL_DIR_NAME: &str = ".query_spill";
/// Locked by the process that spills into the directory for as long as it runs.
const QUERY_SPILL_OWNER_LOCK: &str = ".owner.lock";
/// Prefix of the directory a DataFusion disk manager keeps its spill files in.
const DATAFUSION_SPILL_DIR_PREFIX: &str = "datafusion-";
/// Environment variable naming a directory to keep the query spill directory
/// in, instead of the staging directory.
const QUERY_SPILL_DIR_ENV: &str = "P_QUERY_SPILL_DIR";

/// The directory this process spills query state into, with the lock that
/// tells other processes it is in use.
#[derive(Debug)]
struct QuerySpillDir {
    path: PathBuf,
    // Unlocked by the operating system when the process ends, however it ends.
    _owner: std::fs::File,
}

/// Marker bytes written into `.owner.lock` so cleanup only removes abandoned
/// `datafusion-*` directories inside a directory this binary actually initialized.
const QUERY_SPILL_OWNER_MARKER: &[u8] = b"parseable-query-spill-v1\n";
/// Default cap on query spill space inside the staging volume (4 GiB) so a
/// runaway spill cannot exhaust disk space needed by ingestion.
const DEFAULT_QUERY_SPILL_MAX_BYTES: u64 = 4 * 1024 * 1024 * 1024;
const QUERY_SPILL_MAX_BYTES_ENV: &str = "P_QUERY_SPILL_MAX_BYTES";

fn resolve_query_spill_max_bytes() -> u64 {
    std::env::var(QUERY_SPILL_MAX_BYTES_ENV)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(DEFAULT_QUERY_SPILL_MAX_BYTES)
}

impl QuerySpillDir {
    /// Claims `<base>/.query_spill`, creating it if it does not exist, and
    /// removes the spill directories a process that did not exit cleanly left
    /// in it. Spill files mean nothing once their query is gone, and they are
    /// not small.
    ///
    /// Fails when the directory cannot be created or locked, is a symlink, or
    /// belongs to another running process. Only the owner removes anything.
    fn claim(base: &Path) -> std::io::Result<Self> {
        use std::io::{Read, Seek, Write};

        let path = base.join(QUERY_SPILL_DIR_NAME);
        match std::fs::symlink_metadata(&path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "query spill path exists and is not a real directory",
                    ));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir_all(base)?;
                match std::fs::create_dir(&path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                        let meta = std::fs::symlink_metadata(&path)?;
                        if meta.file_type().is_symlink() || !meta.is_dir() {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidInput,
                                "query spill path exists and is not a real directory",
                            ));
                        }
                    }
                    Err(e) => return Err(e),
                }
            }
            Err(err) => return Err(err),
        }
        let lock_path = path.join(QUERY_SPILL_OWNER_LOCK);
        if let Ok(meta) = std::fs::symlink_metadata(&lock_path)
            && (meta.file_type().is_symlink() || !meta.is_file())
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "query spill owner lock is not a regular file",
            ));
        }
        let mut owner = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        match owner.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "another running process spills into this directory",
                ));
            }
            Err(std::fs::TryLockError::Error(error)) => return Err(error),
        }
        let mut marker = Vec::new();
        owner.read_to_end(&mut marker)?;
        let already_owned_spill_dir = marker == QUERY_SPILL_OWNER_MARKER;
        if !already_owned_spill_dir {
            owner.set_len(0)?;
            owner.rewind()?;
            owner.write_all(QUERY_SPILL_OWNER_MARKER)?;
            owner.sync_data()?;
        } else {
            remove_abandoned_spill_dirs(&path);
        }
        Ok(Self {
            path,
            _owner: owner,
        })
    }
}

/// Removes the directories DataFusion disk managers created in `spill_dir`.
/// Called by the owner of `spill_dir` before it creates any of its own, so
/// that whatever is there was abandoned. Nothing else is touched.
fn remove_abandoned_spill_dirs(spill_dir: &Path) {
    let entries = match std::fs::read_dir(spill_dir) {
        Ok(entries) => entries,
        Err(error) => {
            tracing::warn!(path = %spill_dir.display(), %error, "Cannot list the query spill directory");
            return;
        }
    };
    for entry in entries.flatten() {
        // `file_type` does not follow links: a link to a directory is kept.
        let abandoned = entry
            .file_name()
            .to_string_lossy()
            .starts_with(DATAFUSION_SPILL_DIR_PREFIX)
            && entry.file_type().is_ok_and(|file_type| file_type.is_dir());
        if !abandoned {
            continue;
        }
        let path = entry.path();
        match std::fs::remove_dir_all(&path) {
            Ok(()) => {
                tracing::info!(path = %path.display(), "Removed abandoned query spill files")
            }
            Err(error) => {
                tracing::warn!(path = %path.display(), %error, "Cannot remove abandoned query spill files")
            }
        }
    }
}

static QUERY_SPILL_DIR: OnceCell<Option<QuerySpillDir>> = OnceCell::new();

/// Where the queries of this process spill, claimed on first use: a directory
/// of its own in the staging directory (or in `P_QUERY_SPILL_DIR`). `None`
/// when that directory cannot be used, for instance because the staging
/// directory cannot be written or another process holds it.
fn query_spill_dir() -> Option<&'static Path> {
    QUERY_SPILL_DIR
        .get_or_init(|| {
            let base = std::env::var_os(QUERY_SPILL_DIR_ENV)
                .filter(|dir| !dir.is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| PARSEABLE.options.local_staging_path.clone());
            match QuerySpillDir::claim(&base) {
                Ok(spill_dir) => Some(spill_dir),
                Err(error) => {
                    tracing::warn!(
                        path = %base.display(),
                        %error,
                        "Cannot use the query spill directory; queries spill into the temporary directory of the operating system"
                    );
                    None
                }
            }
        })
        .as_ref()
        .map(|spill_dir| spill_dir.path.as_path())
}

/// A disk manager whose spill files are created in `spill_dir`. `None` when
/// there is no such directory or it cannot be used: the caller then leaves
/// spill files to the temporary directory of the operating system.
fn query_disk_manager(spill_dir: Option<&Path>) -> Option<Arc<DiskManager>> {
    let spill_dir = spill_dir?;
    let builder = DiskManager::builder()
        .with_mode(DiskManagerMode::Directories(vec![spill_dir.to_path_buf()]))
        .with_max_temp_directory_size(resolve_query_spill_max_bytes());
    match builder.build() {
        Ok(disk_manager) => Some(Arc::new(disk_manager)),
        Err(error) => {
            tracing::warn!(
                path = %spill_dir.display(),
                %error,
                "Cannot spill queries into the query spill directory; they spill into the temporary directory of the operating system"
            );
            None
        }
    }
}

/// This function executes a query on the dedicated runtime, ensuring that the query is not isolated to a single thread/CPU
/// at a time and has access to the entire thread pool, enabling better concurrent processing, and thus quicker results.
pub async fn execute(query: Query, is_streaming: bool, tenant_id: &Option<String>) -> QueryResult {
    execute_with_temporary_staging(query, is_streaming, tenant_id, None).await
}

pub async fn execute_with_temporary_staging(
    query: Query,
    is_streaming: bool,
    tenant_id: &Option<String>,
    temporary_staging: Option<Arc<RequestScopedStaging>>,
) -> QueryResult {
    let id = tenant_id.clone();

    // before executing query, check whether enough memory is available or not
    // use resource check env var as gate
    if PARSEABLE.options.resource_check_enabled {
        enough_available_memory().await?;
    }
    let mut task = AbortQueryOnDrop(QUERY_RUNTIME.spawn(async move {
        let sql_timeout = sql_timeout_secs();
        tokio::time::timeout(
            std::time::Duration::from_secs(sql_timeout),
            query.execute_with_temporary_staging(is_streaming, &id, temporary_staging),
        )
        .await
        .map_err(|e| ExecuteError::Timeout(e, sql_timeout))?
    }));
    (&mut task.0)
        .await
        .expect("The Join should have been successful")
}

/// Stop polling DataFusion as soon as the result receiver is dropped. A
/// detached partition task must not keep scanning after its client cancels.
async fn forward_partition_batches(
    mut stream: SendableRecordBatchStream,
    tx: mpsc::Sender<BufferedBatch>,
    byte_budget: Arc<Semaphore>,
) {
    tokio::select! {
        biased;
        _ = tx.closed() => {}
        _ = async {
            while let Some(batch) = stream.next().await {
                // A batch larger than the budget takes all permits so it can
                // still make progress while buffered alone.
                let bytes = batch
                    .as_ref()
                    .map_or(1, RecordBatch::get_array_memory_size)
                    .clamp(1, STREAMING_BUFFER_BYTES);
                let permit = Arc::clone(&byte_budget)
                    .acquire_many_owned(bytes as u32)
                    .await
                    .expect("streaming byte budget is never closed");
                if tx.send((batch, permit)).await.is_err() {
                    break;
                }
            }
        } => {}
    }
}

// A query request by client
#[derive(Debug)]
pub struct Query {
    pub raw_logical_plan: LogicalPlan,
    pub time_range: TimeRange,
    pub filter_tag: Option<Vec<String>>,
}

impl Query {
    // create session context for this query
    pub fn create_session_context(storage: Arc<dyn ObjectStorageProvider>) -> SessionContext {
        let state = Self::create_session_state(storage.clone());

        let catalog = state
            .catalog_list()
            .catalog(&state.config_options().catalog.default_catalog)
            .expect("default catalog is provided by datafusion");

        // create one schema for each tenant
        if PARSEABLE.options.is_multi_tenant() {
            // register multiple schemas
            if let Some(tenants) = PARSEABLE.list_tenants() {
                for t in tenants.iter() {
                    let schema_provider = get_schema_provider(&Some(t.to_owned()), &state);
                    let _ = catalog.register_schema(t, schema_provider.into());
                }
            }
        } else {
            // register just one schema
            let schema_provider = get_schema_provider(&None, &state);
            let _ = catalog.register_schema(
                &state.config_options().catalog.default_schema,
                schema_provider.into(),
            );
        }

        SessionContext::new_with_state(state)
    }

    pub fn create_session_state(storage: Arc<dyn ObjectStorageProvider>) -> SessionState {
        let mut runtime_config = storage
            .get_datafusion_runtime()
            .with_metadata_cache_limit(PARSEABLE.options.parquet_metadata_cache_size);
        // Spill next to staging, which is on a disk. The temporary directory
        // of the operating system is often memory (a `tmpfs` in containers),
        // where spilling a query that ran out of memory frees none.
        match query_disk_manager(query_spill_dir()) {
            Some(disk_manager) => {
                runtime_config.disk_manager_builder = None;
                runtime_config.disk_manager = Some(disk_manager);
            }
            None => {
                runtime_config = runtime_config.with_disk_manager_builder(DiskManager::builder());
            }
        }

        let (pool_size, fraction) = resolve_query_memory_pool(
            PARSEABLE.options.query_memory_pool_size,
            PARSEABLE.options.mode,
            crate::handlers::http::resource_check::effective_memory_limit_bytes(),
        );
        // As `with_memory_limit` sizes the pool.
        let query_pool_bytes = (pool_size as f64 * fraction) as usize;

        let runtime_config = runtime_config.with_memory_limit(pool_size, fraction);
        let runtime = Arc::new(runtime_config.build().unwrap());

        // All the config options are explained here -
        // https://datafusion.apache.org/user-guide/configs.html
        let mut config = SessionConfig::default()
            .with_parquet_pruning(true)
            .with_prefer_existing_sort(true)
            .with_collect_statistics(true)
            //batch size has been made configurable via environment variable
            //default value is 20000
            .with_batch_size(execution_batch_size())
            .with_target_partitions(PARSEABLE.options.target_partitions as usize);

        // Pushdown filters allows DF to push the filters as far down in the plan as possible
        // and thus, reducing the number of rows decoded
        config.options_mut().execution.parquet.pushdown_filters = true;

        // Reorder filters allows DF to decide the order of filters minimizing the cost of filter evaluation
        config.options_mut().execution.parquet.reorder_filters = true;
        config.options_mut().execution.parquet.binary_as_string = true;
        // Allow unordered Parquet scans to split files into row-group morsels and let idle scan
        // partitions steal work. Ordered scans set FileScanConfig::preserve_order, which prevents
        // file reassignment while retaining their advertised output ordering.
        config
            .options_mut()
            .execution
            .enable_file_stream_work_stealing = true;
        config.options_mut().optimizer.repartition_file_scans = true;

        // Feed changing TopK / aggregate bounds into Parquet pruning. This is especially useful
        // for observability queries such as `ORDER BY p_timestamp DESC LIMIT N`.
        config
            .options_mut()
            .optimizer
            .enable_dynamic_filter_pushdown = true;
        config.options_mut().optimizer.enable_topk_aggregation = true;
        config.options_mut().optimizer.enable_topk_repartition = true;
        config.options_mut().optimizer.enable_sort_pushdown = true;
        // Bump footer-read hint from the 512 KiB default. Streams with
        // many label columns + page-indexed value columns can have
        // parquet footers in the 1-2 MiB range; sizing the hint above
        // the actual footer collapses the two-read fallback into a
        // single GET per file, saving a round trip on every file open.
        config.options_mut().execution.parquet.metadata_size_hint = Some(2 * 1024 * 1024);
        config
            .options_mut()
            .execution
            .use_row_number_estimates_to_optimize_partitioning = true;
        config.options_mut().execution.parquet.enable_page_index = true;
        config
            .options_mut()
            .execution
            .parquet
            .max_predicate_cache_size = Some(resolve_parquet_predicate_cache_size(
            parse_parquet_predicate_cache_size(
                std::env::var(PARQUET_PREDICATE_CACHE_SIZE_ENV)
                    .ok()
                    .as_deref(),
            ),
            query_pool_bytes,
            PARSEABLE.options.target_partitions as usize,
        ));

        //adding this config as it improves query performance as explained here -
        // https://github.com/apache/datafusion/pull/13101
        config
            .options_mut()
            .execution
            .parquet
            .schema_force_view_types = true;

        config.options_mut().explain.show_statistics = true;

        let mut builder = SessionStateBuilder::new()
            .with_default_features()
            .with_config(config)
            .with_runtime_env(runtime)
            .with_optimizer_rule(Arc::new(filter_optimizer::CompiledILikeRule))
            .with_physical_optimizer_rule(Arc::new(ordered_topk::ProgressiveTopKRule));

        // Append any additional physical optimizer rules (e.g., enterprise partial agg pushdown)
        if let Ok(rules) = ADDITIONAL_PHYSICAL_OPTIMIZER_RULES.read() {
            for rule in rules.iter() {
                builder = builder.with_physical_optimizer_rule(Arc::clone(rule));
            }
        }

        builder.build()
    }

    /// this function returns the result of the query
    /// if streaming is true, it returns a stream
    /// if streaming is false, it returns a vector of record batches
    #[tracing::instrument(
        name = "datafusion.execute",
        skip(self, is_streaming, tenant_id),
        fields(
            db.system.name = "datafusion",
            db.operation.name = "SELECT",
        )
    )]
    pub async fn execute(&self, is_streaming: bool, tenant_id: &Option<String>) -> QueryResult {
        self.execute_with_temporary_staging(is_streaming, tenant_id, None)
            .await
    }

    pub async fn execute_with_temporary_staging(
        &self,
        is_streaming: bool,
        tenant_id: &Option<String>,
        temporary_staging: Option<Arc<RequestScopedStaging>>,
    ) -> QueryResult {
        // Last line of defence for the read-only policy: whatever produced
        // this plan, nothing that writes or changes the session is executed.
        read_only::verify_read_only_plan(&self.raw_logical_plan)?;
        // The catalog session is process-wide. Attach a fresh validation view
        // (and any request-scoped temporary staging) only to this execution,
        // retaining it through planning and streaming.
        let ctx = request_context(QUERY_SESSION.get_ctx().state(), temporary_staging);
        let mut logical_plan = self.final_logical_plan(tenant_id);
        let (hot_tier_guards, guarded_hot_tier_streams) =
            hot_tier_query_guards(&logical_plan, &self.time_range).await?;
        if !guarded_hot_tier_streams.is_empty() {
            logical_plan = enable_hot_tier_reads(logical_plan, &guarded_hot_tier_streams)?;
        }
        if PARSEABLE.options.latest_n_prefilter && PARSEABLE.options.mode == Mode::All {
            let time = first_table_name(&logical_plan)
                .and_then(|name| PARSEABLE.get_stream(&name, tenant_id).ok())
                .and_then(|stream| stream.get_time_partition())
                .unwrap_or_else(|| DEFAULT_TIMESTAMP_KEY.to_owned());
            if latest_n::candidate(&logical_plan, &time).is_some() {
                logical_plan = stream_schema_provider::with_planning_cache(logical_plan)?;
                let candidate = latest_n::candidate(&logical_plan, &time)
                    .expect("cloning the table source preserves candidate eligibility");
                logical_plan = latest_n::prefilter_range(
                    &ctx,
                    logical_plan,
                    candidate,
                    tenant_id,
                    self.time_range.start.timestamp_millis(),
                    self.time_range.end.timestamp_millis(),
                )
                .await?;
            }
        }
        let df = ctx.execute_logical_plan(logical_plan).await?;
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let fields = df
            .schema()
            .fields()
            .iter()
            .map(|f| f.name())
            .cloned()
            .collect_vec();

        if fields.is_empty() && !is_streaming {
            return Ok((Either::Left(vec![]), fields));
        }

        let plan = ctx.state().create_physical_plan(df.logical_plan()).await?;

        let results = if !is_streaming {
            let task_ctx = ctx.task_ctx();

            let batches = collect_partitioned(plan.clone(), task_ctx.clone())
                .await?
                .into_iter()
                .flatten()
                .collect();

            let actual_io_bytes = get_total_bytes_scanned(&plan);

            // Track billing metrics for query scan
            let current_date = chrono::Utc::now().date_naive().to_string();
            increment_bytes_scanned_in_query_by_date(actual_io_bytes, &current_date, tenant);

            drop(hot_tier_guards);
            Either::Left(batches)
        } else {
            let task_ctx = ctx.task_ctx();

            let output_partitions = plan.output_partitioning().partition_count();

            let monitor_state = Arc::new(MonitorState {
                plan: plan.clone(),
                active_streams: AtomicUsize::new(output_partitions),
                _hot_tier_guards: hot_tier_guards,
            });

            let partition_streams = execute_stream_partitioned(plan.clone(), task_ctx.clone())?;

            let (tx, rx) = mpsc::channel(STREAMING_BUFFER_BATCHES);
            let byte_budget = Arc::new(Semaphore::new(STREAMING_BUFFER_BYTES));

            for s in partition_streams.into_iter() {
                let wrapped =
                    PartitionedMetricMonitor::new(s, monitor_state.clone(), tenant_id.clone());
                let tx = tx.clone();
                let span = tracing::Span::current();
                tokio::spawn(
                    forward_partition_batches(Box::pin(wrapped), tx, Arc::clone(&byte_budget))
                        .instrument(span),
                );
            }
            drop(tx);

            let merged = ReceiverStream::new(rx).map(|(batch, _permit)| batch);
            let final_stream = RecordBatchStreamAdapter::new(plan.schema(), merged);
            Either::Right(Box::pin(final_stream) as SendableRecordBatchStream)
        };

        Ok((results, fields))
    }

    pub async fn get_dataframe(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<DataFrame, ExecuteError> {
        read_only::verify_read_only_plan(&self.raw_logical_plan)?;
        let df = QUERY_SESSION
            .get_ctx()
            .execute_logical_plan(self.final_logical_plan(tenant_id))
            .await?;

        Ok(df)
    }

    /// return logical plan with all time filters applied through
    fn final_logical_plan(&self, tenant_id: &Option<String>) -> LogicalPlan {
        // see https://github.com/apache/arrow-datafusion/pull/8400
        // this can be eliminated in later version of datafusion but with slight caveat
        // transform cannot modify stringified plans by itself
        // we by knowing this plan is not in the optimization procees chose to overwrite the stringified plan

        match self.raw_logical_plan.clone() {
            LogicalPlan::Explain(plan) => {
                let transformed = transform(
                    plan.plan.as_ref().clone(),
                    self.time_range.start.naive_utc(),
                    self.time_range.end.naive_utc(),
                    tenant_id,
                );
                LogicalPlan::Explain(Explain {
                    explain_format: plan.explain_format,
                    verbose: plan.verbose,
                    show_statistics: plan.show_statistics,
                    stringified_plans: vec![
                        transformed
                            .data
                            .to_stringified(PlanType::InitialLogicalPlan),
                    ],
                    plan: Arc::new(transformed.data),
                    schema: plan.schema,
                    logical_optimization_succeeded: plan.logical_optimization_succeeded,
                })
            }
            x => {
                transform(
                    x,
                    self.time_range.start.naive_utc(),
                    self.time_range.end.naive_utc(),
                    tenant_id,
                )
                .data
            }
        }
    }

    /// The output column of an unfiltered `SELECT COUNT(*)` whose answer may be
    /// taken from manifests instead of running the query.
    ///
    /// Manifests only know published files. A range that reaches the staging
    /// window can match rows that are still in staging, which are the newest
    /// rows there are, so such a count is `None` here and runs as a normal
    /// query, which scans staging. The test is the one the table scan uses to
    /// decide whether to read staging.
    pub fn manifest_count_column(&self) -> Option<&String> {
        let upper_bound = PartialTimeFilter::High(Bound::Excluded(self.time_range.end.naive_utc()));
        if stream_schema_provider::is_within_staging_window(&[upper_bound]) {
            return None;
        }
        self.is_logical_plan_count_without_filters()
    }

    /// Evaluates to Some("count(*)") | Some("column_name") if the logical plan is a Projection: SELECT COUNT(*) | SELECT COUNT(*) as column_name
    ///
    /// Currently unreachable for a query planned from SQL. DataFusion plans
    /// `COUNT(*)` as the aggregate `count(Int64(1))` and projects it as
    /// `count(Int64(1)) AS count(*)`, so the projected column is never named
    /// `count(*)` and this returns `None` (pinned by
    /// `test_manifest_count_shortcut_matches_no_query_planned_from_sql`). Every
    /// such count is therefore executed, which is correct.
    ///
    /// Do not make it match again without also checking what it does not check
    /// today, or the manifest count will answer queries it cannot answer:
    /// - the aggregate has no `GROUP BY` (`group_expr` is empty);
    /// - it has exactly one aggregate expression, and that is a plain
    ///   `count(*)`/`count(1)`: not `COUNT(DISTINCT ...)`, no `FILTER (WHERE ...)`,
    ///   and not a count of a nullable column;
    /// - the range does not reach the staging window, which
    ///   `manifest_count_column` already checks.
    pub fn is_logical_plan_count_without_filters(&self) -> Option<&String> {
        // Check if the raw logical plan is a Projection: SELECT
        let LogicalPlan::Projection(Projection { input, expr, .. }) = &self.raw_logical_plan else {
            return None;
        };
        // Check if the input of the Projection is an Aggregate: COUNT(*)
        let LogicalPlan::Aggregate(Aggregate { input, .. }) = &**input else {
            return None;
        };

        // Ensure the input of the Aggregate is a TableScan and there is exactly one expression: SELECT COUNT(*)
        if !matches!(&**input, LogicalPlan::TableScan { .. }) || expr.len() != 1 {
            return None;
        }

        // Check if the expression is a column or an alias for COUNT(*)
        match &expr[0] {
            // Direct column check
            Expr::Column(Column { name, .. }) if name.to_lowercase() == "count(*)" => Some(name),
            // Alias for COUNT(*)
            Expr::Alias(Alias {
                expr: inner_expr,
                name: alias_name,
                ..
            }) => {
                if let Expr::Column(Column { name, .. }) = &**inner_expr
                    && name.to_lowercase() == "count(*)"
                {
                    return Some(alias_name);
                }
                None
            }
            // Unsupported expression type
            _ => None,
        }
    }
}

/// Pins the queried time range for every hot-tier stream referenced by the query, including
/// subqueries, from physical planning through execution. Eviction remains free to reclaim buckets
/// outside active query ranges, so long-running or overlapping queries cannot starve hot-tier sync.
async fn hot_tier_query_guards(
    logical_plan: &LogicalPlan,
    time_range: &TimeRange,
) -> Result<(Vec<HotTierQueryGuard>, BTreeSet<HotTierStreamKey>), DataFusionError> {
    let Some(manager) = GLOBAL_HOTTIER.get() else {
        return Ok((Vec::new(), BTreeSet::new()));
    };

    let mut streams = BTreeSet::new();
    logical_plan.apply_with_subqueries(|plan| {
        if let LogicalPlan::TableScan(table) = plan
            && let Some(key) = hot_tier_stream_key(&table.source)
        {
            streams.insert(key);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    let mut guards = Vec::new();
    let mut guarded_streams = BTreeSet::new();
    for stream in streams {
        if manager.check_stream_hot_tier_exists(&stream.stream, &stream.tenant_id) {
            match manager
                .query_guard(
                    &stream.stream,
                    &stream.tenant_id,
                    time_range.start,
                    time_range.end,
                )
                .await
            {
                Ok(guard) => {
                    guards.push(guard);
                    guarded_streams.insert(stream);
                }
                Err(error) => {
                    tracing::warn!(
                        stream = %stream.stream,
                        tenant = ?stream.tenant_id,
                        %error,
                        "hot-tier query guard unavailable; using object storage"
                    );
                }
            }
        }
    }
    Ok((guards, guarded_streams))
}

fn enable_hot_tier_reads(
    plan: LogicalPlan,
    guarded_streams: &BTreeSet<HotTierStreamKey>,
) -> Result<LogicalPlan, DataFusionError> {
    plan.transform_up_with_subqueries(|plan| match plan {
        LogicalPlan::TableScan(mut table) => {
            let Some(key) = hot_tier_stream_key(&table.source) else {
                return Ok(Transformed::no(LogicalPlan::TableScan(table)));
            };
            if !guarded_streams.contains(&key) {
                return Ok(Transformed::no(LogicalPlan::TableScan(table)));
            }
            let Some(source) = guarded_hot_tier_table_source(&table.source) else {
                return Ok(Transformed::no(LogicalPlan::TableScan(table)));
            };
            table.source = source;
            Ok(Transformed::yes(LogicalPlan::TableScan(table)))
        }
        _ => Ok(Transformed::no(plan)),
    })
    .map(|transformed| transformed.data)
}

/// Recursively sums up "bytes_scanned" from all nodes in the plan
fn get_total_bytes_scanned(plan: &Arc<dyn ExecutionPlan>) -> u64 {
    let mut total_bytes = 0;

    if let Some(metrics) = plan.metrics() {
        // "bytes_scanned" is the standard key used by ParquetExec
        if let Some(scanned) = metrics.sum_by_name("bytes_scanned") {
            total_bytes += scanned.as_usize() as u64;
        }
    }

    for child in plan.children() {
        total_bytes += get_total_bytes_scanned(child);
    }

    total_bytes
}

/// Record of counts for a given time bin.
#[derive(Debug, Serialize, Clone, Deserialize)]
pub struct CountsRecord {
    #[serde(alias = "_bin_start_time_")]
    /// Start time of the bin
    pub start_time: String,
    #[serde(alias = "_bin_end_time_")]
    /// End time of the bin
    pub end_time: String,
    /// Number of logs in the bin
    pub count: u64,
}

struct TimeBounds {
    start: DateTime<Utc>,
    end: DateTime<Utc>,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct CountConditions {
    /// Optional conditions for filters
    pub conditions: Option<Conditions>,
    /// GroupBy columns
    pub group_by: Option<Vec<String>>,
    /// Optional number of top group values to return.
    #[serde(alias = "topk", alias = "top_k")]
    pub top_k: Option<usize>,
}

/// Request for counts, received from API/SQL query.
#[derive(Debug, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct CountsRequest {
    /// Name of the stream to get counts for
    pub stream: String,
    /// Included start time for counts query
    pub start_time: String,
    /// Excluded end time for counts query
    pub end_time: String,
    /// Optional number of bins to divide the time range into (1 through 10,000).
    pub num_bins: Option<u64>,
    /// Conditions
    pub conditions: Option<CountConditions>,
}

fn quote_identifier(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

fn validate_count_bins(num_bins: u64) -> Result<(), QueryError> {
    if !(1..=MAX_COUNT_BINS).contains(&num_bins) {
        return Err(QueryError::CustomError(format!(
            "numBins must be between 1 and {MAX_COUNT_BINS} (inclusive)"
        )));
    }
    Ok(())
}

impl CountsRequest {
    /// Validate explicit bin counts before stream access or query planning.
    pub(crate) fn validate_num_bins(&self) -> Result<(), QueryError> {
        if let Some(num_bins) = self.num_bins {
            validate_count_bins(num_bins)?;
        }
        Ok(())
    }

    /// This function is supposed to read maninfest files for the given stream,
    /// get the sum of `num_rows` between the `startTime` and `endTime`,
    /// divide that by number of bins and return in a manner acceptable for the console
    pub async fn get_bin_density(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<Vec<CountsRecord>, QueryError> {
        self.validate_num_bins()?;
        let time_range = self.bin_time_range()?;
        let bounds = self.get_bounds(&time_range)?;

        let time_partition = PARSEABLE
            .get_stream(&self.stream, tenant_id)
            .map_err(|err| anyhow::Error::msg(err.to_string()))?
            .get_time_partition()
            .unwrap_or_else(|| DEFAULT_TIMESTAMP_KEY.to_owned());
        let all_manifest_files = get_manifest_list(&self.stream, &time_range, tenant_id).await?;

        Ok(manifest_bin_density(
            bounds,
            &all_manifest_files,
            &time_partition,
        ))
    }

    /// The range the bins are laid out over: both bounds truncated to the minute.
    ///
    /// This is deliberately not the range of a row query
    /// (`TimeRange::parse_query_time`), which extends a live end to the next
    /// minute. Bin counts and bin intervals are chosen from the length of this
    /// range, and `("5h", "now")` has to stay 300 minutes, not 301, to keep its
    /// one-minute bins.
    fn bin_time_range(&self) -> Result<TimeRange, QueryError> {
        Ok(TimeRange::parse_human_time(
            &self.start_time,
            &self.end_time,
        )?)
    }

    /// Calculate the end time for each bin based on the number of bins
    fn get_bounds(&self, time_range: &TimeRange) -> Result<Vec<TimeBounds>, QueryError> {
        let total_minutes = time_range
            .end
            .signed_duration_since(time_range.start)
            .num_minutes() as u64;

        let num_bins = if let Some(num_bins) = self.num_bins {
            num_bins
        } else {
            // create number of bins based on total minutes
            if total_minutes <= 60 * 5 {
                // till 5 hours, 1 bin = 1 min
                total_minutes
            } else if total_minutes <= 60 * 24 {
                // till 1 day, 1 bin = 5 min
                total_minutes.div_ceil(5)
            } else if total_minutes <= 60 * 24 * 10 {
                // till 10 days, 1 bin = 1 hour
                total_minutes.div_ceil(60)
            } else {
                // > 10 days, 1 bin = 1 day
                total_minutes.div_ceil(1440)
            }
        };

        validate_count_bins(num_bins)?;

        // divide minutes by num bins to get minutes per bin
        let quotient = total_minutes / num_bins;

        // now create multiple bounds [startTime, endTime)
        let mut bounds = Vec::with_capacity(num_bins as usize);
        let mut start = time_range.start;
        for bin in 0..num_bins {
            // Keep the existing interval for preceding bins and include any
            // remainder in the final bin instead of allocating an extra bin.
            let end = if bin == num_bins - 1 {
                time_range.end
            } else {
                start + Duration::minutes(quotient as i64)
            };
            bounds.push(TimeBounds { start, end });
            start = end;
        }

        Ok(bounds)
    }

    /// This function will get executed only if self.conditions is some
    pub async fn get_df_sql(&self, time_column: String) -> Result<String, QueryError> {
        self.validate_num_bins()?;
        // unwrap because we have asserted that it is some
        let count_conditions = self.conditions.as_ref().unwrap();

        // Only the bin interval comes from this range. The rows are selected by
        // the range of the query that runs this SQL, which for a live end also
        // covers the current minute. The result can then hold one more bin than
        // the truncated range has, the one with the current minute in it; this
        // path has always returned only the bins that have rows.
        let time_range = self.bin_time_range()?;

        let table_name = &self.stream;
        let table_ref = quote_identifier(table_name);
        let time_column_ref = format!("{}.{}", table_ref, quote_identifier(&time_column));
        let start_time_col_name = "_bin_start_time_";
        let end_time_col_name = "_bin_end_time_";
        let bin_interval = count_api_bin_interval(&time_range.start, &time_range.end);
        let date_bin = format!(
            "CAST(DATE_BIN('{bin_interval}', {time_column_ref}, TIMESTAMP '{DATE_BIN_EPOCH_ANCHOR}') AS TEXT) as {start_time_col_name}, DATE_BIN('{bin_interval}', {time_column_ref}, TIMESTAMP '{DATE_BIN_EPOCH_ANCHOR}') + INTERVAL '{bin_interval}' as {end_time_col_name}"
        );

        let group_by_cols = count_conditions
            .group_by
            .as_ref()
            .map(|cols| cols.iter().map(|c| quote_identifier(c)).collect::<Vec<_>>())
            .unwrap_or_default();

        let group_clause = if group_by_cols.is_empty() {
            String::default()
        } else {
            format!(", {}", group_by_cols.join(", "))
        };

        let where_clause = if let Some(conditions) = &count_conditions.conditions {
            let f = get_filter_string(conditions).map_err(QueryError::CustomError)?;
            format!(" WHERE {f}")
        } else {
            String::default()
        };

        let query = format!(
            "SELECT {date_bin}{group_clause}, COUNT(*) as count FROM {table_ref}{where_clause} GROUP BY {end_time_col_name},{start_time_col_name}{group_clause} ORDER BY {end_time_col_name}{group_clause}",
        );

        if group_by_cols.is_empty() {
            return Ok(query);
        }

        let top_k = count_conditions.top_k.unwrap_or(DEFAULT_COUNTS_TOP_K);

        if top_k == 0 {
            return Err(QueryError::CustomError(
                "topK must be greater than 0".to_string(),
            ));
        }

        let top_group_cols = group_by_cols.join(", ");
        let top_group_join = group_by_cols
            .iter()
            .map(|col| format!("(gc.{col} = tg.{col} OR (gc.{col} IS NULL AND tg.{col} IS NULL))"))
            .join(" AND ");
        let top_group_select = group_by_cols
            .iter()
            .map(|col| format!(", gc.{col} AS {col}"))
            .join("");
        let top_group_order = group_by_cols
            .iter()
            .map(|col| format!(", gc.{col}"))
            .join("");

        let query = format!(
            "WITH grouped_counts AS (SELECT {date_bin}{group_clause}, COUNT(*) as count FROM {table_ref}{where_clause} GROUP BY {end_time_col_name},{start_time_col_name}{group_clause}), top_groups AS (SELECT {top_group_cols} FROM grouped_counts GROUP BY {top_group_cols} ORDER BY SUM(\"count\") DESC LIMIT {top_k}) SELECT gc.{start_time_col_name} AS {start_time_col_name}, gc.{end_time_col_name} AS {end_time_col_name}{top_group_select}, gc.\"count\" AS count FROM grouped_counts gc INNER JOIN top_groups tg ON {top_group_join} ORDER BY gc.{end_time_col_name}{top_group_order}",
        );

        Ok(query)
    }
}

fn manifest_bin_density(
    bounds: Vec<TimeBounds>,
    manifests: &[Manifest],
    time_partition: &str,
) -> Vec<CountsRecord> {
    let mut counts = vec![0; bounds.len()];
    let mut minima = Vec::new();
    for file in manifests.iter().flat_map(|manifest| &manifest.files) {
        minima.clear();
        minima.extend(file.columns.iter().filter_map(|column| {
            match (column.name == time_partition, &column.stats) {
                (true, Some(TypedStatistics::Int(Int64Type { min, .. }))) => {
                    Some(DateTime::from_timestamp_millis(*min).unwrap())
                }
                _ => None,
            }
        }));
        // Visit minima in order so each file contributes at most once per bin,
        // even if its manifest has multiple stats for the timestamp column.
        minima.sort_unstable();
        let mut counted_through = 0;
        for &min in &minima {
            // Both ends are inclusive here. At a shared boundary the file
            // contributes to both bins, including any zero-width bins.
            let first = bounds.partition_point(|bin| bin.end < min);
            let end = bounds.partition_point(|bin| bin.start <= min);
            for count in &mut counts[first.max(counted_through)..end] {
                *count += file.num_rows;
            }
            counted_through = end;
        }
    }

    bounds
        .into_iter()
        .zip(counts)
        .map(|(bin, count)| CountsRecord {
            start_time: bin.start.to_rfc3339(),
            end_time: bin.end.to_rfc3339(),
            count,
        })
        .collect()
}

/// Response for the counts API
#[derive(Debug, Serialize, Clone, Deserialize)]
pub struct CountsResponse {
    /// Fields in the log stream
    pub fields: Vec<String>,
    /// Records in the response
    pub records: Vec<CountsRecord>,
}

/// Bare table names read by `sql`, which must be one read-only statement.
pub fn resolve_stream_names(sql: &str) -> Result<Vec<String>, anyhow::Error> {
    Ok(ReadOnlySql::parse(sql)?.stream_names())
}

/// Catalog every stream table is registered in.
const STREAM_CATALOG: &str = "datafusion";
/// Schema of the default tenant.
const DEFAULT_TENANT_SCHEMA: &str = "public";

/// Table names referenced by `sql`, for a caller confined to one tenant. See
/// [`ReadOnlySql::stream_names_for_tenant`]; `sql` must be one read-only
/// statement.
pub fn resolve_stream_names_for_tenant(
    sql: &str,
    tenant_id: &Option<String>,
) -> Result<Vec<String>, anyhow::Error> {
    ReadOnlySql::parse(sql)?.stream_names_for_tenant(tenant_id)
}

pub async fn get_manifest_list(
    stream_name: &str,
    time_range: &TimeRange,
    tenant_id: &Option<String>,
) -> Result<Vec<Manifest>, QueryError> {
    // all the manifests will go here
    let mut merged_snapshot: Snapshot = Snapshot::default();

    // get a list of manifests
    if PARSEABLE.options.mode == Mode::Query || PARSEABLE.options.mode == Mode::Prism {
        let obs = PARSEABLE
            .metastore
            .get_all_stream_jsons(stream_name, None, tenant_id, false)
            .await;
        if let Ok(obs) = obs {
            for ob in obs {
                if let Ok(object_store_format) = serde_json::from_slice::<ObjectStoreFormat>(&ob) {
                    let snapshot = object_store_format.snapshot;
                    for manifest in snapshot.manifest_list {
                        merged_snapshot.manifest_list.push(manifest);
                    }
                }
            }
        }
    } else {
        // Only needed here: Query/Prism mode merges every ingestor's stream.json
        // above instead and never reads the base file.
        let object_store_format: ObjectStoreFormat = serde_json::from_slice(
            &PARSEABLE
                .metastore
                .get_stream_json(stream_name, false, tenant_id, false)
                .await?,
        )?;
        merged_snapshot = object_store_format.snapshot;
    }

    // Download all the manifest files
    let time_filter = [
        PartialTimeFilter::Low(Bound::Included(time_range.start.naive_utc())),
        PartialTimeFilter::High(Bound::Included(time_range.end.naive_utc())),
    ];

    // Buffer in snapshot order to preserve which error is returned when
    // more than one manifest cannot be read.
    futures::stream::iter(merged_snapshot.manifests(&time_filter))
        .map(|item| async move {
            let manifest = PARSEABLE
                .metastore
                .get_manifest(
                    stream_name,
                    item.time_lower_bound,
                    item.time_upper_bound,
                    Some(item.manifest_path.clone()),
                    tenant_id,
                )
                .await?;
            manifest.ok_or_else(|| {
                QueryError::CustomError(format!(
                    "Manifest not found for {stream_name} [{} - {}], path- {}",
                    item.time_lower_bound, item.time_upper_bound, item.manifest_path
                ))
            })
        })
        .buffered(MANIFEST_FETCH_CONCURRENCY)
        .try_collect()
        .await
}

fn first_table_name(plan: &LogicalPlan) -> Option<String> {
    match plan {
        LogicalPlan::TableScan(scan) => Some(scan.table_name.to_string()),
        _ => plan
            .inputs()
            .first()
            .and_then(|input| first_table_name(input)),
    }
}

fn transform(
    plan: LogicalPlan,
    start_time: NaiveDateTime,
    end_time: NaiveDateTime,
    tenant_id: &Option<String>,
) -> Transformed<LogicalPlan> {
    plan.transform_up_with_subqueries(&|plan| {
        match plan {
            LogicalPlan::TableScan(table) => {
                // Get the specific time partition for this stream
                let time_partition = PARSEABLE
                    .get_stream(&table.table_name.to_string(), tenant_id)
                    .ok()
                    .and_then(|stream| stream.get_time_partition());

                let mut new_filters = vec![];
                if !table_contains_any_time_filters(&table, time_partition.as_ref()) {
                    let default_timestamp = DEFAULT_TIMESTAMP_KEY.to_string();
                    let time_column = time_partition.as_ref().unwrap_or(&default_timestamp);

                    // Create time filters with table-qualified column names
                    let start_time_filter = PartialTimeFilter::Low(std::ops::Bound::Included(
                        start_time,
                    ))
                    .binary_expr(Expr::Column(Column::new(
                        Some(table.table_name.to_owned()),
                        time_column.clone(),
                    )));

                    let end_time_filter = PartialTimeFilter::High(std::ops::Bound::Excluded(
                        end_time,
                    ))
                    .binary_expr(Expr::Column(Column::new(
                        Some(table.table_name.to_owned()),
                        time_column.clone(),
                    )));

                    new_filters.push(start_time_filter);
                    new_filters.push(end_time_filter);
                }

                let new_filter = new_filters.into_iter().reduce(and);
                if let Some(new_filter) = new_filter {
                    let filter =
                        Filter::try_new(new_filter, Arc::new(LogicalPlan::TableScan(table)))
                            .unwrap();
                    Ok(Transformed::yes(LogicalPlan::Filter(filter)))
                } else {
                    Ok(Transformed::no(LogicalPlan::TableScan(table)))
                }
            }
            _ => {
                // For all other plan types, continue the transformation recursively
                // This ensures that subqueries and other nested plans are also transformed
                Ok(Transformed::no(plan))
            }
        }
    })
    .expect("transform processes all plan nodes")
}

fn table_contains_any_time_filters(
    table: &datafusion::logical_expr::TableScan,
    time_partition: Option<&String>,
) -> bool {
    let default_timestamp = DEFAULT_TIMESTAMP_KEY.to_string();
    let time_column = time_partition.unwrap_or(&default_timestamp);

    table
        .filters
        .iter()
        .filter_map(|x| {
            if let Expr::BinaryExpr(binexpr) = x {
                Some(binexpr)
            } else {
                None
            }
        })
        .any(|expr| {
            matches!(&*expr.left, Expr::Column(Column { name, .. })
            if name == &default_timestamp || name == time_column)
        })
}

/// unused for now might need it later
#[allow(unused)]
pub fn flatten_objects_for_count(objects: Vec<Value>) -> Vec<Value> {
    if objects.is_empty() {
        return objects;
    }

    // check if all the keys start with "COUNT"
    let flag = objects.iter().all(|obj| {
        obj.as_object()
            .unwrap()
            .keys()
            .all(|key| key.starts_with("COUNT"))
    }) && objects.iter().all(|obj| {
        obj.as_object()
            .unwrap()
            .keys()
            .all(|key| key == objects[0].as_object().unwrap().keys().next().unwrap())
    });

    if flag {
        let mut accum = 0u64;
        let key = objects[0]
            .as_object()
            .unwrap()
            .keys()
            .next()
            .unwrap()
            .clone();

        for obj in objects {
            let count = obj.as_object().unwrap().keys().fold(0, |acc, key| {
                let value = obj.as_object().unwrap().get(key).unwrap().as_u64().unwrap();
                acc + value
            });
            accum += count;
        }

        vec![json!({
            key: accum
        })]
    } else {
        objects
    }
}

pub mod error {
    use crate::{parseable::StreamNotFound, storage::ObjectStorageError};
    use actix_web::http::{StatusCode, header::ContentType};
    use datafusion::error::DataFusionError;
    use tokio::time::error::Elapsed;

    #[derive(Debug, thiserror::Error)]
    pub enum ExecuteError {
        #[error("Query Execution failed due to error in object storage: {0}")]
        ObjectStorage(#[from] ObjectStorageError),
        #[error("Query Execution failed due to error in datafusion: {0}")]
        Datafusion(#[from] DataFusionError),
        #[error("{0}")]
        StreamNotFound(#[from] StreamNotFound),
        #[error("{0}: {1}s")]
        Timeout(Elapsed, u64),
        #[error("{0}: Not enough memory available to serve the request")]
        ServerBusy(Elapsed),
    }

    impl actix_web::ResponseError for ExecuteError {
        fn status_code(&self) -> StatusCode {
            match self {
                ExecuteError::ObjectStorage(_) => StatusCode::INTERNAL_SERVER_ERROR,
                ExecuteError::Datafusion(_) => StatusCode::INTERNAL_SERVER_ERROR,
                ExecuteError::StreamNotFound(_) => StatusCode::NOT_FOUND,
                ExecuteError::Timeout(_, _) => StatusCode::REQUEST_TIMEOUT,
                ExecuteError::ServerBusy(_) => StatusCode::SERVICE_UNAVAILABLE,
            }
        }

        fn error_response(&self) -> actix_web::HttpResponse<actix_web::body::BoxBody> {
            actix_web::HttpResponse::build(self.status_code())
                .insert_header(ContentType::plaintext())
                .body(self.to_string())
        }
    }
}

/// Shared state across all partitions
struct MonitorState {
    plan: Arc<dyn ExecutionPlan>,
    active_streams: AtomicUsize,
    _hot_tier_guards: Vec<HotTierQueryGuard>,
}

/// A wrapper that monitors the ExecutionPlan and logs metrics when the stream finishes.
pub struct PartitionedMetricMonitor {
    // The actual stream doing the work
    inner: SendableRecordBatchStream,
    /// State of the streams
    state: Arc<MonitorState>,
    /// Ensure we only emit metrics once even if polled after completion/error
    is_finished: bool,
    /// tenant id
    tenant_id: Option<String>,
}

impl PartitionedMetricMonitor {
    fn new(
        inner: SendableRecordBatchStream,
        state: Arc<MonitorState>,
        tenant_id: Option<String>,
    ) -> Self {
        Self {
            inner,
            state,
            is_finished: false,
            tenant_id,
        }
    }
}

impl Stream for PartitionedMetricMonitor {
    type Item = datafusion::error::Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.is_finished {
            return Poll::Ready(None);
        }

        let poll = self.inner.as_mut().poll_next(cx);

        // Check if the stream just finished
        match &poll {
            Poll::Ready(None) => {
                self.is_finished = true;
                self.check_if_last_stream();
            }
            Poll::Ready(Some(Err(e))) => {
                tracing::error!("Stream Failed with error: {}", e);
                self.is_finished = true;
                self.check_if_last_stream();
            }
            _ => {}
        }

        poll
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, None)
    }
}

impl RecordBatchStream for PartitionedMetricMonitor {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}

impl PartitionedMetricMonitor {
    fn check_if_last_stream(&self) {
        let prev_count = self.state.active_streams.fetch_sub(1, Ordering::SeqCst);

        if prev_count == 1 {
            let bytes = get_total_bytes_scanned(&self.state.plan);
            let current_date = chrono::Utc::now().date_naive().to_string();
            increment_bytes_scanned_in_query_by_date(
                bytes,
                &current_date,
                self.tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        AbortQueryOnDrop, DataFusionError, DateTime, Duration, MAX_COUNT_BINS, RecordBatch,
        RecordBatchStreamAdapter, STREAMING_BUFFER_BYTES, Semaphore, TimeRange, Utc,
        forward_partition_batches, manifest_bin_density, mpsc,
    };
    use crate::query::{
        CountConditions, CountsRequest, flatten_objects_for_count, resolve_stream_names,
    };

    #[tokio::test]
    async fn test_partition_scan_stops_when_receiver_drops() {
        let schema = std::sync::Arc::new(datafusion::arrow::datatypes::Schema::empty());
        let (polled_tx, polled_rx) = tokio::sync::oneshot::channel();
        let mut polled_tx = Some(polled_tx);
        let pending = futures::stream::poll_fn(move |_| {
            if let Some(sender) = polled_tx.take() {
                let _ = sender.send(());
            }
            std::task::Poll::<Option<Result<RecordBatch, DataFusionError>>>::Pending
        });
        let stream = RecordBatchStreamAdapter::new(schema, pending);
        let (tx, rx) = mpsc::channel(1);
        let budget = std::sync::Arc::new(Semaphore::new(STREAMING_BUFFER_BYTES));
        let worker = tokio::spawn(forward_partition_batches(Box::pin(stream), tx, budget));
        tokio::time::timeout(std::time::Duration::from_secs(1), polled_rx)
            .await
            .expect("partition must be polled")
            .expect("partition poll notification must arrive");
        drop(rx);
        tokio::time::timeout(std::time::Duration::from_secs(1), worker)
            .await
            .expect("partition must stop when its receiver drops")
            .expect("partition worker panicked");
    }

    #[tokio::test]
    async fn test_partition_backpressure_and_disconnect() {
        use arrow_array::{ArrayRef, Int64Array};
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let batch = RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
        )])
        .unwrap();
        let batch_bytes = batch.get_array_memory_size();
        // Exercise blocking on the channel and blocking on the byte budget.
        for (capacity, byte_budget) in [(1, STREAMING_BUFFER_BYTES), (4, batch_bytes)] {
            let schema = batch.schema();
            let batch = batch.clone();
            let polls = Arc::new(AtomicUsize::new(0));
            let count = polls.clone();
            let batches = futures::stream::poll_fn(move |_| {
                count.fetch_add(1, Ordering::Relaxed);
                std::task::Poll::Ready(Some(Ok(batch.clone())))
            });
            let stream = RecordBatchStreamAdapter::new(schema, batches);
            let (tx, mut rx) = mpsc::channel(capacity);
            let budget = Arc::new(Semaphore::new(byte_budget));
            let mut forward = std::pin::pin!(forward_partition_batches(
                Box::pin(stream),
                tx,
                budget.clone(),
            ));

            assert!(futures::poll!(&mut forward).is_pending());
            assert_eq!(rx.len(), 1);
            assert_eq!(polls.load(Ordering::Relaxed), 2);

            drop(rx.try_recv().unwrap());
            assert!(futures::poll!(&mut forward).is_pending());
            assert_eq!(rx.len(), 1);
            assert_eq!(polls.load(Ordering::Relaxed), 3);

            drop(rx);
            assert!(futures::poll!(&mut forward).is_ready());
            assert_eq!(polls.load(Ordering::Relaxed), 3);
            assert_eq!(budget.available_permits(), byte_budget);
        }
    }

    #[tokio::test]
    async fn test_dropped_query_aborts_planning_task() {
        struct SignalOnDrop(Option<tokio::sync::oneshot::Sender<()>>);
        impl Drop for SignalOnDrop {
            fn drop(&mut self) {
                if let Some(sender) = self.0.take() {
                    let _ = sender.send(());
                }
            }
        }
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let _on_drop = SignalOnDrop(Some(dropped_tx));
            let _ = started_tx.send(());
            std::future::pending::<()>().await;
        });
        started_rx.await.expect("planning task started");
        drop(AbortQueryOnDrop(task));
        tokio::time::timeout(std::time::Duration::from_secs(1), dropped_rx)
            .await
            .expect("planning task must be aborted after its caller drops")
            .expect("planning task drop signal must arrive");
    }

    #[test]
    fn test_count_conditions_accepts_top_k() {
        let conditions: CountConditions = serde_json::from_value(json!({
            "groupBy": ["host"],
            "topK": 5
        }))
        .unwrap();
        assert_eq!(conditions.top_k, Some(5));

        let conditions: CountConditions = serde_json::from_value(json!({
            "groupBy": ["host"],
            "topk": 3
        }))
        .unwrap();
        assert_eq!(conditions.top_k, Some(3));
    }

    fn counts_request_for_minutes(num_bins: Option<u64>, minutes: i64) -> CountsRequest {
        let start = DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        CountsRequest {
            stream: "logs".to_string(),
            start_time: start.to_rfc3339(),
            end_time: (start + Duration::minutes(minutes)).to_rfc3339(),
            num_bins,
            conditions: None,
        }
    }

    #[test]
    fn test_manifest_bin_density_keeps_inclusive_boundaries_and_counts_each_file_once() {
        use crate::catalog::{
            column::{Column, Int64Type, TypedStatistics},
            manifest::{File, Manifest},
        };

        let request = counts_request_for_minutes(Some(3), 3);
        let range = TimeRange::parse_human_time(&request.start_time, &request.end_time).unwrap();
        let time_column = "event_time";
        let column = |name: &str, stats| Column {
            name: name.to_owned(),
            stats,
            null_count: None,
            uncompressed_size: 0,
            compressed_size: 0,
            stats_provenance: None,
        };
        let int_stats = |minute| {
            Some(TypedStatistics::Int(Int64Type {
                min: (range.start + Duration::minutes(minute)).timestamp_millis(),
                max: range.end.timestamp_millis(),
            }))
        };
        let file = |num_rows, minutes: &[i64]| File {
            num_rows,
            columns: minutes
                .iter()
                .map(|&minute| column(time_column, int_stats(minute)))
                .collect(),
            ..File::default()
        };
        let manifests = [Manifest {
            files: vec![
                file(1, &[0]),
                file(2, &[1]),
                file(4, &[2]),
                file(8, &[3]),
                file(16, &[2, 1, 1]),
                file(32, &[-1, 4]),
                File {
                    num_rows: 64,
                    columns: vec![
                        column(time_column, None),
                        column("another_timestamp", int_stats(1)),
                    ],
                    ..File::default()
                },
            ],
            ..Manifest::default()
        }];
        let bounds = request.get_bounds(&range).unwrap();
        let records = manifest_bin_density(bounds, &manifests, time_column);
        assert_eq!(
            records.iter().map(|bin| bin.count).collect::<Vec<_>>(),
            [19, 22, 28]
        );
        assert_eq!(records[0].start_time, range.start.to_rfc3339());
        assert_eq!(records[0].end_time, records[1].start_time);
        assert_eq!(records[2].end_time, range.end.to_rfc3339());

        let request = counts_request_for_minutes(Some(5), 1);
        let range = TimeRange::parse_human_time(&request.start_time, &request.end_time).unwrap();
        let bounds = request.get_bounds(&range).unwrap();
        let records = manifest_bin_density(bounds, &manifests, time_column);
        assert_eq!(
            records.iter().map(|bin| bin.count).collect::<Vec<_>>(),
            [1, 1, 1, 1, 19],
        );
    }

    #[test]
    fn test_counts_bounds_respect_bin_limits_and_cover_range() {
        for (num_bins, minutes) in [
            (1, 11),
            (1, 0),
            (3, 10),
            (MAX_COUNT_BINS, 10_000),
            (MAX_COUNT_BINS, 10_001),
            (MAX_COUNT_BINS, 1),
        ] {
            let request = counts_request_for_minutes(Some(num_bins), minutes);
            let range =
                TimeRange::parse_human_time(&request.start_time, &request.end_time).unwrap();
            let bounds = request.get_bounds(&range).unwrap();

            assert_eq!(bounds.len(), num_bins as usize);
            assert!(bounds.len() <= MAX_COUNT_BINS as usize);
            assert_eq!(bounds.first().unwrap().start, range.start);
            assert_eq!(bounds.last().unwrap().end, range.end);
            assert!(bounds.iter().all(|bin| bin.start <= bin.end));
            assert!(bounds.windows(2).all(|pair| pair[0].end == pair[1].start));
            // Earlier boundaries remain unchanged; the last bin absorbs the remainder.
            let quotient = minutes / num_bins as i64;
            for bin in &bounds[..bounds.len() - 1] {
                assert_eq!(bin.end - bin.start, Duration::minutes(quotient));
            }
        }
    }

    #[test]
    fn test_counts_bounds_reject_invalid_num_bins() {
        for num_bins in [0, MAX_COUNT_BINS + 1, 1_000_000_000, u64::MAX] {
            let request = counts_request_for_minutes(Some(num_bins), 60);
            let range =
                TimeRange::parse_human_time(&request.start_time, &request.end_time).unwrap();
            let error = request.get_bounds(&range).err().unwrap();
            assert_eq!(
                error.to_string(),
                "CustomError: numBins must be between 1 and 10000 (inclusive)"
            );
        }
    }

    #[test]
    fn test_counts_default_bounds_preserve_bin_counts() {
        for (minutes, expected_bins) in [
            (60, 60),
            (300, 300),
            (301, 61),
            (1440, 288),
            (1441, 25),
            (14_400, 240),
            (14_401, 11),
            (10_000 * 1440, 10_000),
        ] {
            let request = counts_request_for_minutes(None, minutes);
            let range =
                TimeRange::parse_human_time(&request.start_time, &request.end_time).unwrap();
            let bounds = request.get_bounds(&range).unwrap();
            assert_eq!(bounds.len(), expected_bins);
            assert_eq!(bounds.first().unwrap().start, range.start);
            assert_eq!(bounds.last().unwrap().end, range.end);
            assert!(bounds.windows(2).all(|pair| pair[0].end == pair[1].start));
        }
    }

    #[tokio::test]
    async fn test_counts_bins_for_a_range_ending_now_do_not_include_the_live_minute() {
        for (start, minutes, expected_bins, bin_minutes, interval) in [
            ("5h", 300, 300, 1, "1m"),
            ("24h", 1440, 288, 5, "5m"),
            ("9d", 12_960, 216, 60, "1h"),
        ] {
            let mut request = CountsRequest {
                stream: "logs".to_string(),
                start_time: start.to_string(),
                end_time: "now".to_string(),
                num_bins: None,
                conditions: None,
            };

            // The manifest path lays its bins over the truncated range.
            let range = request.bin_time_range().unwrap();
            assert_eq!(range.end - range.start, Duration::minutes(minutes));
            let bounds = request.get_bounds(&range).unwrap();
            assert_eq!(bounds.len(), expected_bins, "{start}");
            assert!(
                bounds
                    .iter()
                    .all(|bin| bin.end - bin.start == Duration::minutes(bin_minutes)),
                "{start}"
            );

            // The SQL path picks its interval from the same range.
            request.conditions = Some(CountConditions {
                conditions: None,
                group_by: None,
                top_k: None,
            });
            let sql = request.get_df_sql("p_timestamp".to_string()).await.unwrap();
            assert!(sql.contains(&format!("DATE_BIN('{interval}',")), "{start}");

            // The row query that runs that SQL is a minute longer, which would
            // move `5h` and `24h` to the next coarser bins.
            let live = TimeRange::parse_query_time(&request.start_time, &request.end_time).unwrap();
            assert_eq!(live.end - live.start, Duration::minutes(minutes + 1));
        }
    }

    /// A stream with rows in staging and nothing published, and a session that
    /// scans it through the stream table provider.
    struct StagedStream {
        ctx: datafusion::prelude::SessionContext,
        name: String,
        /// The instant the test resolves its ranges at: the wall clock, held at
        /// least 100 ms into its minute so that `client_clock` is in the same
        /// minute.
        now: DateTime<Utc>,
        /// Start of the minute `now` is in.
        minute: DateTime<Utc>,
        /// A caller's clock, 10 ms behind `now`.
        client_clock: DateTime<Utc>,
        _staging: tempfile::TempDir,
    }

    impl StagedStream {
        /// Stages three rows: two in the current minute, at its first instant
        /// and just before the client's clock, and one 90 seconds before the
        /// minute started.
        async fn new() -> Self {
            use std::{collections::HashMap, sync::Arc};

            use arrow_array::{ArrayRef, Int64Array, TimestampMillisecondArray};
            use arrow_schema::{DataType, Field, Schema, TimeUnit};
            use datafusion::catalog::SchemaProvider;

            use crate::{
                cli::Options,
                event::DEFAULT_TIMESTAMP_KEY,
                metadata::LogStreamMetadata,
                parseable::PARSEABLE,
                query::stream_schema_provider::GlobalSchemaProvider,
                storage::{ObjectStoreFormat, StreamType},
                utils::time::truncate_to_minute,
            };

            crate::parseable::install_default_test_parseable();

            let name = format!("liverange{}", ulid::Ulid::new().to_string().to_lowercase());
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, true),
                Field::new(
                    DEFAULT_TIMESTAMP_KEY,
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                    true,
                ),
            ]));
            // The scan reads the stream's snapshot. Nothing has been published.
            PARSEABLE
                .metastore
                .put_stream_json(&ObjectStoreFormat::default(), &name, &None)
                .await
                .unwrap();
            let staging = tempfile::tempdir().unwrap();
            let stream = PARSEABLE.streams.get_or_create(
                Arc::new(Options {
                    local_staging_path: staging.path().to_path_buf(),
                    ..Default::default()
                }),
                name.clone(),
                LogStreamMetadata {
                    schema: schema
                        .fields()
                        .iter()
                        .map(|field| (field.name().clone(), field.clone()))
                        .collect(),
                    ..Default::default()
                },
                None,
                &None,
            );

            let wall = Utc::now();
            let minute = truncate_to_minute(wall);
            let now = wall.max(minute + Duration::milliseconds(100));
            let client_clock = now - Duration::milliseconds(10);
            let stamps = [
                minute,
                client_clock - Duration::milliseconds(1),
                minute - Duration::seconds(90),
            ];
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
                    Arc::new(TimestampMillisecondArray::from(
                        stamps
                            .iter()
                            .map(DateTime::timestamp_millis)
                            .collect::<Vec<_>>(),
                    )),
                ],
            )
            .unwrap();
            stream
                .push(
                    "live",
                    &batch,
                    now.naive_utc(),
                    &HashMap::new(),
                    StreamType::UserDefined,
                )
                .unwrap();

            let ctx = datafusion::prelude::SessionContext::new();
            let table = GlobalSchemaProvider {
                storage: PARSEABLE.storage().get_object_store(),
                tenant_id: None,
                schema_force_view_types: ctx
                    .state()
                    .config_options()
                    .execution
                    .parquet
                    .schema_force_view_types,
            }
            .table(&name)
            .await
            .unwrap()
            .expect("the stream is registered");
            ctx.register_table(name.as_str(), table).unwrap();

            Self {
                ctx,
                name,
                now,
                minute,
                client_clock,
                _staging: staging,
            }
        }

        /// The query a row-query entry point builds for `sql` and these request
        /// bounds, resolved at `self.now`.
        async fn query(&self, sql: &str, start_time: &str, end_time: &str) -> super::Query {
            self.query_over(
                sql,
                TimeRange::parse_query_time_at(start_time, end_time, self.now).unwrap(),
            )
            .await
        }

        async fn query_over(&self, sql: &str, time_range: TimeRange) -> super::Query {
            super::Query {
                raw_logical_plan: self.ctx.state().create_logical_plan(sql).await.unwrap(),
                time_range,
                filter_tag: None,
            }
        }

        /// Runs `query` with the time filters `Query::execute` applies.
        async fn run(&self, query: &super::Query) -> Vec<RecordBatch> {
            self.ctx
                .execute_logical_plan(query.final_logical_plan(&None))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap()
        }

        fn remove(self) {
            crate::parseable::PARSEABLE
                .streams
                .delete(&self.name, &None);
        }
    }

    fn row_count(batches: &[RecordBatch]) -> usize {
        batches.iter().map(RecordBatch::num_rows).sum()
    }

    /// The value of a query that returns one `COUNT(*)`.
    fn counted(batches: &[RecordBatch]) -> i64 {
        assert_eq!(row_count(batches), 1);
        let batch = batches.iter().find(|batch| batch.num_rows() == 1).unwrap();
        batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .expect("COUNT(*) is an Int64")
            .value(0)
    }

    #[tokio::test]
    async fn test_live_query_ranges_return_rows_staged_in_the_current_minute() {
        let stream = StagedStream::new().await;
        let select = format!("SELECT * FROM {}", stream.name);
        let client_end = stream
            .client_clock
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let current_minute = stream.minute.to_rfc3339();

        for (start_time, end_time, expected) in [
            // Live ends: every staged row is returned.
            ("5m", "now", 3),
            ("5m", client_end.as_str(), 3),
            ("5m", "now+2m", 3),
            // An end that names the current minute's boundary, and ends in the
            // past: staging is still scanned, and its rows are cut at the bound.
            ("5m", current_minute.as_str(), 1),
            ("10m", "now-1m", 1),
            ("10m", "now-2m", 0),
        ] {
            let query = stream.query(&select, start_time, end_time).await;
            assert_eq!(
                row_count(&stream.run(&query).await),
                expected,
                "{start_time} to {end_time} at {}",
                stream.now
            );
        }

        stream.remove();
    }

    #[tokio::test]
    async fn test_bare_count_over_a_live_range_counts_staged_rows() {
        let stream = StagedStream::new().await;
        let client_end = stream
            .client_clock
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);

        for sql in [
            format!("SELECT COUNT(*) FROM {}", stream.name),
            format!("SELECT COUNT(*) AS n FROM {}", stream.name),
        ] {
            // The count is executed, not taken from manifests, and counts the
            // rows a `SELECT *` over the same range returns.
            for (start_time, end_time, expected) in [
                ("5m", "now", 3),
                ("5m", client_end.as_str(), 3),
                ("10m", "now-1m", 1),
            ] {
                let query = stream.query(&sql, start_time, end_time).await;
                assert_eq!(
                    query.manifest_count_column(),
                    None,
                    "{sql} from {start_time} to {end_time}"
                );
                assert_eq!(
                    counted(&stream.run(&query).await),
                    expected,
                    "{sql} from {start_time} to {end_time}"
                );
            }

            // A count alert that Prism evaluates and forwards: the window is
            // the last five completed minutes, sent as RFC 3339 and resolved
            // again by the query node. It holds the one staged row that is not
            // in the current minute, which manifests would not show.
            let window = TimeRange::parse_human_time_at("5m", "now", stream.now).unwrap();
            let forwarded = stream
                .query(&sql, &window.start.to_rfc3339(), &window.end.to_rfc3339())
                .await;
            assert_eq!(forwarded.time_range.start, window.start);
            assert_eq!(forwarded.time_range.end, window.end);
            assert_eq!(forwarded.manifest_count_column(), None);
            assert_eq!(counted(&stream.run(&forwarded).await), 1);
        }

        stream.remove();
    }

    /// Whether optimization left a `Filter` above the scan of `query`, and the
    /// row limit it pushed into the scan.
    fn filter_and_fetch_at_scan(
        ctx: &datafusion::prelude::SessionContext,
        query: &super::Query,
    ) -> (bool, Option<usize>) {
        use datafusion::common::tree_node::TreeNode;
        use datafusion::logical_expr::LogicalPlan;

        let plan = ctx
            .state()
            .optimize(&query.final_logical_plan(&None))
            .unwrap();
        let mut filter = false;
        let mut fetch = None;
        plan.apply(|node| {
            match node {
                LogicalPlan::Filter(_) => filter = true,
                LogicalPlan::TableScan(scan) => fetch = scan.fetch,
                _ => {}
            }
            Ok(super::TreeNodeRecursion::Continue)
        })
        .unwrap();
        (filter, fetch)
    }

    #[tokio::test]
    async fn test_limit_reaches_the_scan_for_a_live_query_range() {
        let stream = StagedStream::new().await;
        let limited = format!("SELECT * FROM {} LIMIT 1", stream.name);

        // The provider reports both bounds of a live range as exact, so no
        // filter stays above the scan and the limit is pushed into it.
        for end_time in ["now", "now+2m", "now-1m"] {
            let query = stream.query(&limited, "5m", end_time).await;
            assert_eq!(
                filter_and_fetch_at_scan(&stream.ctx, &query),
                (false, Some(1)),
                "5m to {end_time}"
            );
        }
        let query = stream.query(&limited, "5m", "now").await;
        assert_eq!(row_count(&stream.run(&query).await), 1);

        // Mid-minute time bounds on the partition column are now also handled
        // as `Exact` (enforced on boundary/staging scans while interior files
        // skip decoding the time column), so `LIMIT 1` reaches the scan here too.
        let unaligned = stream
            .query_over(
                &limited,
                TimeRange::new(stream.minute - Duration::minutes(5), stream.now),
            )
            .await;
        assert_eq!(
            filter_and_fetch_at_scan(&stream.ctx, &unaligned),
            (false, Some(1))
        );
        assert_eq!(row_count(&stream.run(&unaligned).await), 1);

        // Non-partition predicates remain `Inexact`, so a `Filter` stays above
        // the scan and `LIMIT` is not pushed into `TableScan`.
        let filtered = format!("SELECT * FROM {} WHERE id > 0 LIMIT 1", stream.name);
        let filtered_query = stream.query(&filtered, "5m", "now").await;
        assert_eq!(
            filter_and_fetch_at_scan(&stream.ctx, &filtered_query),
            (true, None)
        );

        stream.remove();
    }

    fn count_test_session() -> datafusion::prelude::SessionContext {
        use std::sync::Arc;

        use arrow_array::{ArrayRef, Int64Array, StringArray};

        let ctx = datafusion::prelude::SessionContext::new();
        let batch = RecordBatch::try_from_iter(vec![
            ("a", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
            (
                "host",
                Arc::new(StringArray::from(vec!["x", "y"])) as ArrayRef,
            ),
        ])
        .unwrap();
        ctx.register_batch("t", batch).unwrap();
        ctx
    }

    /// A range that ended long ago, so staging does not come into it.
    fn published_range() -> TimeRange {
        TimeRange::parse_human_time("2024-01-01T00:00:00Z", "2024-01-01T01:00:00Z").unwrap()
    }

    #[tokio::test]
    async fn test_manifest_count_shortcut_matches_no_query_planned_from_sql() {
        // `is_logical_plan_count_without_filters` looks for a projection of a
        // column named `count(*)`. DataFusion plans `COUNT(*)` as the aggregate
        // `count(Int64(1))` and projects it as `count(Int64(1)) AS count(*)`,
        // so the column under the alias never has that name and no SQL query
        // takes the manifest shortcut: every count is executed, staging
        // included. This pins that. If a DataFusion upgrade makes one of these
        // match again, `manifest_count_column` still keeps ranges that reach
        // staging away from the shortcut (the test below).
        let ctx = count_test_session();

        for sql in [
            "SELECT COUNT(*) FROM t",
            "select count(*) from t",
            "SELECT COUNT(*) AS n FROM t",
            "SELECT COUNT(*) FROM t GROUP BY host",
            "SELECT COUNT(1) FROM t",
            "SELECT COUNT(a) FROM t",
            "SELECT COUNT(*) FROM t WHERE a > 1",
            "SELECT COUNT(*), MAX(a) FROM t",
            "SELECT host, COUNT(*) FROM t GROUP BY host",
            "SELECT COUNT(*) FROM t LIMIT 1",
            "SELECT COUNT(*) FROM t AS x",
            "SELECT * FROM t",
        ] {
            let query = super::Query {
                raw_logical_plan: ctx.state().create_logical_plan(sql).await.unwrap(),
                time_range: published_range(),
                filter_tag: None,
            };
            assert_eq!(query.is_logical_plan_count_without_filters(), None, "{sql}");
            assert_eq!(query.manifest_count_column(), None, "{sql}");
        }

        let plan = ctx
            .state()
            .create_logical_plan("SELECT COUNT(*) FROM t")
            .await
            .unwrap();
        let plan = plan.display_indent().to_string();
        assert!(plan.contains("count(Int64(1)) AS count(*)"), "{plan}");
    }

    #[tokio::test]
    async fn test_manifest_count_shortcut_is_not_used_for_a_range_that_reaches_staging() {
        use datafusion::common::Column;
        use datafusion::functions_aggregate::count::count_all;
        use datafusion::logical_expr::{Expr, LogicalPlanBuilder};

        // The plan shape the shortcut was written for: a projection of the
        // column `count(*)` over an ungrouped aggregate over a table scan.
        let ctx = count_test_session();
        let scan = ctx.table("t").await.unwrap().into_unoptimized_plan();
        let bare_count = LogicalPlanBuilder::from(scan)
            .aggregate(Vec::<Expr>::new(), vec![count_all()])
            .unwrap()
            .project(vec![Expr::Column(Column::from_name("count(*)"))])
            .unwrap()
            .build()
            .unwrap();
        let query_over = |time_range| super::Query {
            raw_logical_plan: bare_count.clone(),
            time_range,
            filter_tag: None,
        };

        // Wholly published: answered from manifests.
        for range in [
            published_range(),
            TimeRange::parse_query_time("2h", "now-1h").unwrap(),
        ] {
            let query = query_over(range);
            assert_eq!(
                query.manifest_count_column().map(String::as_str),
                Some("count(*)")
            );
        }

        // Reaching the staging window: executed, so staged rows are counted.
        // The last range is the window of a SQL alert, as Prism forwards it.
        let alert_window = TimeRange::parse_human_time("5m", "now").unwrap();
        for range in [
            TimeRange::parse_query_time("5m", "now").unwrap(),
            TimeRange::parse_query_time("1h", "now+2m").unwrap(),
            TimeRange::parse_query_time("1h", "now-2m").unwrap(),
            TimeRange::parse_query_time(
                &alert_window.start.to_rfc3339(),
                &alert_window.end.to_rfc3339(),
            )
            .unwrap(),
        ] {
            let query = query_over(range);
            assert_eq!(
                query
                    .is_logical_plan_count_without_filters()
                    .map(String::as_str),
                Some("count(*)")
            );
            assert_eq!(
                query.manifest_count_column(),
                None,
                "{:?}",
                query.time_range
            );
        }
    }

    #[tokio::test]
    async fn test_counts_manifest_rejects_oversized_default_before_stream_access() {
        let request = counts_request_for_minutes(None, 10_001 * 1440);
        let range = TimeRange::parse_human_time(&request.start_time, &request.end_time).unwrap();
        assert!(request.get_bounds(&range).is_err());
        let error = request.get_bin_density(&None).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "CustomError: numBins must be between 1 and 10000 (inclusive)"
        );
    }

    #[tokio::test]
    async fn test_counts_methods_reject_invalid_num_bins_before_stream_access() {
        for num_bins in [0, MAX_COUNT_BINS + 1, 1_000_000_000, u64::MAX] {
            let mut request = counts_request_for_minutes(Some(num_bins), 60);
            // Invalid times prove explicit limits are checked before any other work.
            request.start_time = "invalid".to_string();
            request.end_time = "invalid".to_string();
            let error = request.get_bin_density(&None).await.unwrap_err();
            assert_eq!(
                error.to_string(),
                "CustomError: numBins must be between 1 and 10000 (inclusive)"
            );

            request.conditions = Some(CountConditions {
                conditions: None,
                group_by: None,
                top_k: None,
            });
            let error = request
                .get_df_sql("p_timestamp".to_string())
                .await
                .unwrap_err();
            assert_eq!(
                error.to_string(),
                "CustomError: numBins must be between 1 and 10000 (inclusive)"
            );
        }
    }

    #[tokio::test]
    async fn test_counts_sql_preserves_default_intervals_for_valid_num_bins() {
        for (minutes, interval) in [
            (60, "1m"),
            (300, "1m"),
            (301, "5m"),
            (1440, "5m"),
            (1441, "1h"),
            (14_399, "1h"),
            (14_400, "1d"),
            (14_401, "1d"),
        ] {
            for num_bins in [None, Some(1), Some(MAX_COUNT_BINS)] {
                let mut request = counts_request_for_minutes(num_bins, minutes);
                request.conditions = Some(CountConditions {
                    conditions: None,
                    group_by: None,
                    top_k: None,
                });
                let sql = request.get_df_sql("p_timestamp".to_string()).await.unwrap();
                assert!(sql.contains(&format!("DATE_BIN('{interval}',")));
                assert!(sql.contains(&format!("INTERVAL '{interval}'")));
            }
        }
    }

    #[tokio::test]
    async fn test_counts_sql_applies_top_k_to_group_by() {
        let request = CountsRequest {
            stream: "logs".to_string(),
            start_time: "2024-01-01T00:00:00Z".to_string(),
            end_time: "2024-01-01T01:00:00Z".to_string(),
            num_bins: None,
            conditions: Some(CountConditions {
                conditions: None,
                group_by: Some(vec!["host".to_string(), "service.name".to_string()]),
                top_k: Some(5),
            }),
        };

        let sql = request.get_df_sql("p_timestamp".to_string()).await.unwrap();

        assert!(sql.starts_with("WITH grouped_counts AS"));
        assert!(sql.contains("SELECT \"host\", \"service.name\" FROM grouped_counts"));
        assert!(sql.contains("GROUP BY \"host\", \"service.name\""));
        assert!(sql.contains("ORDER BY SUM(\"count\") DESC LIMIT 5"));
        assert!(sql.contains(
            "(gc.\"host\" = tg.\"host\" OR (gc.\"host\" IS NULL AND tg.\"host\" IS NULL))"
        ));
        assert!(sql.contains("ORDER BY gc._bin_end_time_, gc.\"host\", gc.\"service.name\""));
    }

    #[tokio::test]
    async fn test_counts_sql_defaults_top_k_for_group_by() {
        let request = CountsRequest {
            stream: "logs".to_string(),
            start_time: "2024-01-01T00:00:00Z".to_string(),
            end_time: "2024-01-01T01:00:00Z".to_string(),
            num_bins: None,
            conditions: Some(CountConditions {
                conditions: None,
                group_by: Some(vec!["host".to_string()]),
                top_k: None,
            }),
        };

        let sql = request.get_df_sql("p_timestamp".to_string()).await.unwrap();

        assert!(sql.starts_with("WITH grouped_counts AS"));
        assert!(sql.contains("ORDER BY SUM(\"count\") DESC LIMIT 10"));
    }

    #[tokio::test]
    async fn test_counts_top_k_sql_resolves_source_stream() {
        let request = CountsRequest {
            stream: "logs".to_string(),
            start_time: "2024-01-01T00:00:00Z".to_string(),
            end_time: "2024-01-01T01:00:00Z".to_string(),
            num_bins: None,
            conditions: Some(CountConditions {
                conditions: None,
                group_by: Some(vec!["host".to_string()]),
                top_k: Some(5),
            }),
        };

        let sql = request.get_df_sql("p_timestamp".to_string()).await.unwrap();
        let streams = resolve_stream_names(&sql).unwrap();

        assert_eq!(streams, vec!["logs"]);
    }

    #[tokio::test]
    async fn test_counts_sql_rejects_zero_top_k_for_group_by() {
        let request = CountsRequest {
            stream: "logs".to_string(),
            start_time: "2024-01-01T00:00:00Z".to_string(),
            end_time: "2024-01-01T01:00:00Z".to_string(),
            num_bins: None,
            conditions: Some(CountConditions {
                conditions: None,
                group_by: Some(vec!["host".to_string()]),
                top_k: Some(0),
            }),
        };

        let err = request
            .get_df_sql("p_timestamp".to_string())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("topK must be greater than 0"));
    }

    #[test]
    fn test_flat_simple() {
        let val = vec![
            json!({
                "COUNT(*)": 1
            }),
            json!({
                "COUNT(*)": 2
            }),
            json!({
                "COUNT(*)": 3
            }),
        ];

        let out = flatten_objects_for_count(val);
        assert_eq!(out, vec![json!({"COUNT(*)": 6})]);
    }

    #[test]
    fn test_flat_empty() {
        let val = vec![];
        let out = flatten_objects_for_count(val.clone());
        assert_eq!(val, out);
    }

    #[test]
    fn test_flat_same_multi() {
        let val = vec![json!({"COUNT(ALPHA)": 1}), json!({"COUNT(ALPHA)": 2})];
        let out = flatten_objects_for_count(val.clone());
        assert_eq!(vec![json!({"COUNT(ALPHA)": 3})], out);
    }

    #[test]
    fn test_flat_diff_multi() {
        let val = vec![json!({"COUNT(ALPHA)": 1}), json!({"COUNT(BETA)": 2})];
        let out = flatten_objects_for_count(val.clone());
        assert_eq!(out, val);
    }

    #[test]
    fn test_flat_fail() {
        let val = vec![
            json!({
                "Num": 1
            }),
            json!({
                "Num": 2
            }),
            json!({
                "Num": 3
            }),
        ];

        let out = flatten_objects_for_count(val.clone());
        assert_eq!(val, out);
    }

    #[test]
    fn test_flat_multi_key() {
        let val = vec![
            json!({
                "Num": 1,
                "COUNT(*)": 1
            }),
            json!({
                "Num": 2,
                "COUNT(*)": 2
            }),
            json!({
                "Num": 3,
                "COUNT(*)": 3
            }),
        ];

        let out = flatten_objects_for_count(val.clone());
        assert_eq!(val, out);
    }
}

#[cfg(test)]
mod memory_pool_tests {
    use super::resolve_query_memory_pool;
    use crate::option::Mode;

    #[test]
    fn mode_all_caps_query_pool_at_half_effective_memory_and_mode_query_keeps_85_percent() {
        let limit = 8 * 1024 * 1024 * 1024u64; // 8 GiB
        assert_eq!(
            resolve_query_memory_pool(None, Mode::All, limit),
            (limit as usize, 0.50)
        );
        assert_eq!(
            resolve_query_memory_pool(None, Mode::Query, limit),
            (limit as usize, 0.70)
        );
        assert_eq!(
            resolve_query_memory_pool(None, Mode::Ingest, limit),
            (limit as usize, 0.70)
        );
        // Explicit P_QUERY_MEMORY_LIMIT overrides mode defaults.
        let explicit = 2 * 1024 * 1024 * 1024usize;
        assert_eq!(
            resolve_query_memory_pool(Some(explicit), Mode::All, limit),
            (explicit, 1.0)
        );
        assert_eq!(
            resolve_query_memory_pool(Some(explicit), Mode::Query, limit),
            (explicit, 1.0)
        );
    }
}

#[cfg(test)]
mod predicate_cache_tests {
    use super::{
        DEFAULT_PARQUET_PREDICATE_CACHE_SIZE, parse_parquet_predicate_cache_size,
        resolve_parquet_predicate_cache_size,
    };

    const MIB: usize = 1024 * 1024;
    const GIB: usize = 1024 * MIB;

    #[test]
    fn default_is_64_mib_and_all_readers_stay_within_a_quarter_of_the_pool() {
        assert_eq!(DEFAULT_PARQUET_PREDICATE_CACHE_SIZE, 64 * MIB);

        // A pool with room for it: the default, however large the pool.
        for (pool, partitions) in [(64 * GIB, 32), (8 * GIB, 16), (4 * GIB, 16), (GIB, 1)] {
            assert_eq!(
                resolve_parquet_predicate_cache_size(None, pool, partitions),
                64 * MIB,
                "{pool} / {partitions}"
            );
        }
        // Where the readers of one query would together exceed a quarter of
        // the pool, each gets its share of that quarter.
        assert_eq!(
            resolve_parquet_predicate_cache_size(None, 4 * GIB, 32),
            32 * MIB
        );
        assert_eq!(
            resolve_parquet_predicate_cache_size(None, 2 * GIB, 16),
            32 * MIB
        );
        for (pool, partitions) in [
            (4 * GIB, 32),
            (2 * GIB, 16),
            (8 * GIB, 64),
            (3 * GIB, 24),
            (GIB, 64),
            (512 * MIB, 32),
        ] {
            let size = resolve_parquet_predicate_cache_size(None, pool, partitions);
            assert!(size * partitions <= pool / 4, "{pool} / {partitions}");
        }
        // Small or zero pools never exceed the quarter-pool bound via a hard floor.
        assert_eq!(resolve_parquet_predicate_cache_size(None, GIB, 64), 4 * MIB);
        assert_eq!(
            resolve_parquet_predicate_cache_size(None, 512 * MIB, 32),
            4 * MIB
        );
        assert_eq!(resolve_parquet_predicate_cache_size(None, 0, 8), 0);
        assert_eq!(
            resolve_parquet_predicate_cache_size(None, GIB, usize::MAX),
            0
        );
        // No partition count divides by zero.
        assert_eq!(
            resolve_parquet_predicate_cache_size(None, 64 * GIB, 0),
            64 * MIB
        );
    }

    #[test]
    fn configured_size_is_used_as_it_is() {
        // The former fixed size, the cache turned off, and a size below the
        // least the default would be lowered to.
        for configured in [GIB, 0, MIB, 64 * MIB] {
            for (pool, partitions) in [(64 * GIB, 32), (512 * MIB, 64)] {
                assert_eq!(
                    resolve_parquet_predicate_cache_size(Some(configured), pool, partitions),
                    configured
                );
            }
        }
    }

    #[test]
    fn size_is_read_as_a_number_of_bytes() {
        assert_eq!(parse_parquet_predicate_cache_size(None), None);
        assert_eq!(parse_parquet_predicate_cache_size(Some("")), None);
        assert_eq!(parse_parquet_predicate_cache_size(Some("  ")), None);
        assert_eq!(
            parse_parquet_predicate_cache_size(Some("134217728")),
            Some(128 * MIB)
        );
        assert_eq!(parse_parquet_predicate_cache_size(Some(" 0\n")), Some(0));
        // Not a number of bytes: the default applies.
        for invalid in ["64MiB", "-1", "1e6", "0x10", "many"] {
            assert_eq!(
                parse_parquet_predicate_cache_size(Some(invalid)),
                None,
                "{invalid}"
            );
        }
    }
}

#[cfg(test)]
mod query_spill_tests {
    use std::{fs, path::Path};

    use super::{
        DATAFUSION_SPILL_DIR_PREFIX, QUERY_SPILL_DIR_NAME, QUERY_SPILL_OWNER_LOCK,
        QUERY_SPILL_OWNER_MARKER, QuerySpillDir, query_disk_manager,
    };

    fn names(dir: &Path) -> Vec<String> {
        let mut names = fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        names.sort();
        names
    }

    #[test]
    fn spill_files_are_created_in_the_claimed_directory() {
        let staging = tempfile::tempdir().unwrap();
        let claimed = QuerySpillDir::claim(staging.path()).unwrap();
        assert_eq!(claimed.path, staging.path().join(QUERY_SPILL_DIR_NAME));
        // A name no stream or tenant directory in staging can have.
        assert!(QUERY_SPILL_DIR_NAME.starts_with('.'));
        assert_eq!(names(staging.path()), [QUERY_SPILL_DIR_NAME]);

        let disk_manager = query_disk_manager(Some(claimed.path.as_path())).unwrap();
        assert!(disk_manager.tmp_files_enabled());
        let temp_dirs = disk_manager.temp_dir_paths();
        assert_eq!(temp_dirs.len(), 1);
        assert_eq!(temp_dirs[0].parent(), Some(claimed.path.as_path()));
        let spill = disk_manager.create_tmp_file("a test").unwrap();
        let spill_path = spill.path().expect("a local spill file").to_path_buf();
        assert!(spill_path.starts_with(&temp_dirs[0]), "{spill_path:?}");
        assert!(spill_path.exists());

        // The files go with the file, the directory with the disk manager.
        drop(spill);
        assert!(!spill_path.exists());
        drop(disk_manager);
        assert_eq!(names(&claimed.path), [QUERY_SPILL_OWNER_LOCK]);
    }

    #[test]
    fn claim_removes_abandoned_spill_directories_and_nothing_else() {
        let staging = tempfile::tempdir().unwrap();
        let spill_dir = staging.path().join(QUERY_SPILL_DIR_NAME);
        let abandoned = spill_dir.join(format!("{DATAFUSION_SPILL_DIR_PREFIX}Ab3xYz"));
        fs::create_dir_all(abandoned.join("nested")).unwrap();
        fs::write(
            spill_dir.join(QUERY_SPILL_OWNER_LOCK),
            QUERY_SPILL_OWNER_MARKER,
        )
        .unwrap();
        fs::write(abandoned.join(".tmpQ1w2E3"), [0u8; 4096]).unwrap();
        fs::write(abandoned.join("nested/.tmpR4t5Y6"), b"spilled").unwrap();
        // Not the name of a spill directory, or not a directory.
        fs::create_dir(spill_dir.join("keep")).unwrap();
        fs::write(spill_dir.join("keep/file"), b"kept").unwrap();
        fs::write(
            spill_dir.join(format!("{DATAFUSION_SPILL_DIR_PREFIX}file")),
            b"kept",
        )
        .unwrap();
        // Neither is anything beside the spill directory.
        let stream = staging.path().join("stream");
        fs::create_dir(&stream).unwrap();
        fs::write(stream.join("minute.data.arrows"), b"staged").unwrap();
        fs::create_dir(
            staging
                .path()
                .join(format!("{DATAFUSION_SPILL_DIR_PREFIX}stream")),
        )
        .unwrap();

        let claimed = QuerySpillDir::claim(staging.path()).unwrap();
        assert_eq!(
            names(&spill_dir),
            [
                QUERY_SPILL_OWNER_LOCK.to_owned(),
                format!("{DATAFUSION_SPILL_DIR_PREFIX}file"),
                "keep".to_owned(),
            ]
        );
        assert_eq!(fs::read(spill_dir.join("keep/file")).unwrap(), b"kept");
        assert_eq!(
            names(staging.path()),
            [
                QUERY_SPILL_DIR_NAME.to_owned(),
                format!("{DATAFUSION_SPILL_DIR_PREFIX}stream"),
                "stream".to_owned(),
            ]
        );
        assert_eq!(
            fs::read(stream.join("minute.data.arrows")).unwrap(),
            b"staged"
        );
        drop(claimed);
    }

    #[test]
    fn claim_does_not_delete_unmarked_or_symlinked_spill_directories() {
        let staging = tempfile::tempdir().unwrap();
        let spill_dir = staging.path().join(QUERY_SPILL_DIR_NAME);
        let preexisting = spill_dir.join(format!("{DATAFUSION_SPILL_DIR_PREFIX}preexisting"));
        fs::create_dir_all(&preexisting).unwrap();
        fs::write(preexisting.join("keep.arrows"), b"staged").unwrap();

        // Without an existing ownership marker, claim writes the marker but does
        // not recursively remove pre-existing datafusion-* directories.
        let claimed = QuerySpillDir::claim(staging.path()).unwrap();
        assert!(preexisting.exists());
        drop(claimed);

        #[cfg(unix)]
        {
            let staging2 = tempfile::tempdir().unwrap();
            let target = staging2.path().join("real_stream_dir");
            let child = target.join(format!("{DATAFUSION_SPILL_DIR_PREFIX}victim"));
            fs::create_dir_all(&child).unwrap();
            fs::write(child.join("staged.arrows"), b"keep").unwrap();
            std::os::unix::fs::symlink(&target, staging2.path().join(QUERY_SPILL_DIR_NAME))
                .unwrap();
            assert!(QuerySpillDir::claim(staging2.path()).is_err());
            assert!(child.join("staged.arrows").exists());
        }
    }

    #[test]
    fn directory_of_a_running_owner_is_neither_claimed_nor_cleaned() {
        let staging = tempfile::tempdir().unwrap();
        let owner = QuerySpillDir::claim(staging.path()).unwrap();
        let disk_manager = query_disk_manager(Some(owner.path.as_path())).unwrap();
        let in_use = disk_manager.temp_dir_paths().remove(0);
        fs::write(in_use.join(".tmpInUse"), b"spilling").unwrap();

        // The lock is held through another handle, as another process holds it.
        let error = QuerySpillDir::claim(staging.path()).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
        assert_eq!(fs::read(in_use.join(".tmpInUse")).unwrap(), b"spilling");

        // Once the owner is gone, the next process claims and cleans it.
        std::mem::forget(disk_manager);
        drop(owner);
        let next = QuerySpillDir::claim(staging.path()).unwrap();
        assert!(!in_use.exists());
        assert_eq!(names(&next.path), [QUERY_SPILL_OWNER_LOCK]);
    }

    #[test]
    fn unusable_directory_leaves_spilling_to_the_default() {
        assert!(query_disk_manager(None).is_none());

        let staging = tempfile::tempdir().unwrap();
        let file = staging.path().join("not-a-directory");
        fs::write(&file, b"").unwrap();
        // Neither can be created below a file.
        assert!(QuerySpillDir::claim(&file).is_err());
        let below = file.join("spill");
        assert!(query_disk_manager(Some(below.as_path())).is_none());
    }
}

mod small_file_cache;

#[cfg(test)]
mod tenant_table_scope_tests {
    use super::{resolve_stream_names, resolve_stream_names_for_tenant};

    #[test]
    fn unqualified_and_own_schema_references_are_accepted() {
        let tenant = Some("acme".to_owned());
        assert_eq!(
            resolve_stream_names_for_tenant("select * from logs", &tenant).unwrap(),
            vec!["logs"]
        );
        assert_eq!(
            resolve_stream_names_for_tenant("select * from acme.logs", &tenant).unwrap(),
            vec!["logs"]
        );
        assert_eq!(
            resolve_stream_names_for_tenant("select * from datafusion.acme.logs", &tenant).unwrap(),
            vec!["logs"]
        );
        assert_eq!(
            resolve_stream_names_for_tenant("select * from public.logs", &None).unwrap(),
            vec!["logs"]
        );
    }

    #[test]
    fn another_tenants_schema_is_rejected_before_planning() {
        let tenant = Some("acme".to_owned());
        // The bare-name resolver sees only `logs`, which is why it cannot be
        // the authorization input for a tenant-confined caller.
        assert_eq!(
            resolve_stream_names("select * from other.logs").unwrap(),
            vec!["logs"]
        );
        for sql in [
            "select * from other.logs",
            "select * from \"other\".\"logs\"",
            "select * from public.logs",
            "select * from datafusion.other.logs",
            "select * from othercatalog.acme.logs",
            "select a.x from logs a join other.logs b on a.x = b.x",
            "select * from logs where x in (select x from other.logs)",
            "with c as (select * from other.logs) select * from c",
        ] {
            assert!(
                resolve_stream_names_for_tenant(sql, &tenant).is_err(),
                "accepted: {sql}"
            );
        }
        // The default tenant cannot reach into a named tenant either.
        assert!(resolve_stream_names_for_tenant("select * from acme.logs", &None).is_err());
    }
}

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
mod listing_table_builder;
pub mod stream_schema_provider;

use actix_web::Either;
use arrow_schema::SchemaRef;
use chrono::NaiveDateTime;
use chrono::{DateTime, Duration, Utc};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::SchemaProvider;
use datafusion::common::TableReference;
use datafusion::common::{
    Column,
    tree_node::{Transformed, TreeNode, TreeNodeRecursion},
};
use datafusion::config::Dialect;
use datafusion::error::DataFusionError;
use datafusion::execution::disk_manager::DiskManager;
use datafusion::execution::memory_pool::{FairSpillPool, TrackConsumersPool};
use datafusion::execution::{
    RecordBatchStream, SendableRecordBatchStream, SessionState, SessionStateBuilder,
};
use datafusion::logical_expr::expr::Alias;
use datafusion::logical_expr::{
    Aggregate, Analyze, Explain, Filter, Limit, LogicalPlan, LogicalPlanBuilder, PlanType,
    Projection, ScalarUDF, TableSource, ToStringifiedPlan,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, collect_partitioned, execute_stream_partitioned,
};
use datafusion::prelude::*;
use datafusion::sql::parser::DFParser;
use datafusion::sql::resolve::resolve_table_references;
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use futures::{Stream, StreamExt};
use itertools::Itertools;
use once_cell::sync::{Lazy, OnceCell};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::ops::Bound;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::task::{Context, Poll};
use sysinfo::{MemoryRefreshKind, RefreshKind, System};
use tokio::runtime::Runtime;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use self::error::ExecuteError;
pub use self::stream_schema_provider::PartialTimeFilter;
use self::stream_schema_provider::{
    GlobalSchemaProvider, HotTierStreamKey,
    guarded_hot_tier_table_source as default_guarded_hot_tier_table_source,
    hot_tier_stream_key as default_hot_tier_stream_key,
};
use crate::alerts::alerts_utils::get_filter_string;
use crate::catalog::Snapshot as CatalogSnapshot;
use crate::catalog::column::{Int64Type, TypedStatistics};
use crate::catalog::manifest::Manifest;
use crate::catalog::snapshot::Snapshot;
use crate::cli::{DEFAULT_MAX_CONCURRENT_QUERIES, detected_memory_limit};
use crate::event::DEFAULT_TIMESTAMP_KEY;
use crate::handlers::http::query::QueryError;
use crate::hottier::{GLOBAL_HOTTIER, HotTierQueryGuard};
use crate::metrics::increment_bytes_scanned_in_query_by_date;
use crate::option::Mode;
use crate::parseable::{DEFAULT_TENANT, PARSEABLE};
use crate::rbac::policy::{MandatoryQueryFilters, validate_query_against_mandatory_filters};
use crate::storage::{ObjectStorage, ObjectStorageProvider, ObjectStoreFormat};
use crate::utils::Conditions;
use crate::utils::time::{DATE_BIN_EPOCH_ANCHOR, TimeRange, count_api_bin_interval};

/// Boxed record-batch stream used as the streaming half of query results.
type BoxedBatchStream = SendableRecordBatchStream;

/// Result type returned by query execution: batches or a stream, field names, and admission guard.
type QueryResult = Result<
    (
        Either<Vec<RecordBatch>, BoxedBatchStream>,
        Vec<String>,
        Arc<QueryAdmissionGuard>,
    ),
    ExecuteError,
>;
const DEFAULT_COUNTS_TOP_K: usize = 10;
const DEFAULT_QUERY_MEMORY_PERCENT: u64 = 85;
const MEMORY_PRESSURE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(100);
const MEMORY_PRESSURE_RESUME_THRESHOLD_RATIO: f64 = 0.9;

#[derive(Clone, Copy)]
enum QueryAdmissionMode {
    Shared,
    Exclusive,
}

impl QueryAdmissionMode {
    fn permits(self, max_concurrent_queries: u32) -> u32 {
        match self {
            Self::Shared => 1,
            Self::Exclusive => max_concurrent_queries,
        }
    }
}

fn max_concurrent_queries() -> u32 {
    PARSEABLE
        .options
        .max_concurrent_queries
        .unwrap_or(DEFAULT_MAX_CONCURRENT_QUERIES)
}

fn default_query_memory_pool_size(total_memory: u64) -> usize {
    usize::try_from(total_memory.saturating_mul(DEFAULT_QUERY_MEMORY_PERCENT) / 100)
        .unwrap_or(usize::MAX)
        .max(1)
}

fn should_check_memory_pressure(enabled: bool, threshold: f32) -> bool {
    enabled && threshold < 100.0
}

fn is_count_projection(expr: &Expr) -> bool {
    match expr {
        Expr::Column(column) => column.name.eq_ignore_ascii_case("count(*)"),
        Expr::Alias(alias) => is_count_projection(&alias.expr),
        _ => false,
    }
}

pub static SCHEMA_PROVIDER: OnceCell<Box<dyn ParseableSchemaProvider>> = OnceCell::new();

/// Additional physical optimizer rules registered by enterprise/plugins.
/// Must be populated BEFORE `QUERY_SESSION_STATE` is first accessed.
pub static ADDITIONAL_PHYSICAL_OPTIMIZER_RULES: Lazy<
    RwLock<Vec<Arc<dyn datafusion::physical_optimizer::PhysicalOptimizerRule + Send + Sync>>>,
> = Lazy::new(|| RwLock::new(Vec::new()));

pub static QUERY_SESSION_STATE: Lazy<SessionState> =
    Lazy::new(|| Query::create_session_state(PARSEABLE.storage()));

/// Dedicated multi-threaded runtime to run all queries on
pub static QUERY_RUNTIME: Lazy<Runtime> =
    Lazy::new(|| Runtime::new().expect("Runtime should be constructible"));

static QUERY_ADMISSION: Lazy<Arc<tokio::sync::Semaphore>> = Lazy::new(|| {
    Arc::new(tokio::sync::Semaphore::new(
        max_concurrent_queries() as usize
    ))
});

static MEMORY_PRESSURE_VICTIM: AtomicBool = AtomicBool::new(false);

struct MemoryPressureVictim;

impl Drop for MemoryPressureVictim {
    fn drop(&mut self) {
        MEMORY_PRESSURE_VICTIM.store(false, Ordering::Release);
    }
}

fn memory_pressure_limit(total_memory: u64, threshold: f32) -> u64 {
    (total_memory as f64 * threshold as f64 / 100.0) as u64
}

fn memory_pressure_resume_threshold(total_memory: u64, threshold: f32) -> u64 {
    (memory_pressure_limit(total_memory, threshold) as f64 * MEMORY_PRESSURE_RESUME_THRESHOLD_RATIO)
        as u64
}

async fn monitor_memory_pressure(
    monitor_stop: CancellationToken,
    pressure_cancellation: CancellationToken,
    cancelled_for_memory_pressure: Arc<AtomicBool>,
) {
    let limit = memory_pressure_limit(
        detected_memory_limit(),
        PARSEABLE.options.memory_utilization_threshold,
    );

    loop {
        tokio::select! {
            _ = monitor_stop.cancelled() => return,
            _ = tokio::time::sleep(MEMORY_PRESSURE_POLL_INTERVAL) => {}
        }

        if current_memory_usage() < limit
            || MEMORY_PRESSURE_VICTIM
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            continue;
        }

        let _victim = MemoryPressureVictim;
        if current_memory_usage() < limit {
            continue;
        }

        tracing::warn!(
            memory_usage = current_memory_usage(),
            memory_limit = limit,
            "Cancelling query because memory utilization threshold was exceeded"
        );
        cancelled_for_memory_pressure.store(true, Ordering::Release);
        pressure_cancellation.cancel();

        // Keep the victim claim until the cancelled query has dropped its guard. This lets
        // its allocations unwind before another query is selected if pressure remains high.
        monitor_stop.cancelled().await;
        return;
    }
}

#[cfg(not(target_env = "msvc"))]
fn reclaim_allocator_memory() {
    let Ok(narenas) = tikv_jemalloc_ctl::arenas::narenas::read() else {
        return;
    };

    for arena in 0..narenas {
        let name = format!("arena.{arena}.purge\0");
        unsafe {
            let _ = tikv_jemalloc_sys::mallctl(
                name.as_ptr().cast(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                0,
            );
        }
    }
}

#[cfg(target_env = "msvc")]
fn reclaim_allocator_memory() {}

/// Holds a query execution slot until result serialization has released its memory.
pub struct QueryAdmissionGuard {
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    monitor_stop: CancellationToken,
    pressure_cancellation: CancellationToken,
    cancelled_for_memory_pressure: Arc<AtomicBool>,
}

impl QueryAdmissionGuard {
    /// Stops memory-pressure cancellation while retaining the query admission permit.
    pub fn stop_memory_pressure_monitor(&self) {
        self.monitor_stop.cancel();
    }
}

impl Drop for QueryAdmissionGuard {
    fn drop(&mut self) {
        self.monitor_stop.cancel();
        let Some(permit) = self.permit.take() else {
            return;
        };
        let reclaim_memory = self.cancelled_for_memory_pressure.load(Ordering::Acquire);
        drop(permit);

        if reclaim_memory {
            QUERY_RUNTIME.spawn(async {
                let _ = tokio::task::spawn_blocking(reclaim_allocator_memory).await;
            });
        }
    }
}

async fn acquire_query_admission(
    mode: QueryAdmissionMode,
) -> Result<QueryAdmissionGuard, ExecuteError> {
    // Queue behind active queries. The request or SQL timeout remains responsible for
    // cancellation; a short admission timeout creates retry storms under concurrent load.
    let permit = QUERY_ADMISSION
        .clone()
        .acquire_many_owned(mode.permits(max_concurrent_queries()))
        .await
        .map_err(|_| ExecuteError::AdmissionTimeout)?;

    let check_memory_pressure = should_check_memory_pressure(
        PARSEABLE.options.resource_check_enabled,
        PARSEABLE.options.memory_utilization_threshold,
    );

    if check_memory_pressure {
        wait_for_memory_headroom().await;
    }

    let monitor_stop = CancellationToken::new();
    let pressure_cancellation = CancellationToken::new();
    let cancelled_for_memory_pressure = Arc::new(AtomicBool::new(false));
    if check_memory_pressure {
        QUERY_RUNTIME.spawn(monitor_memory_pressure(
            monitor_stop.clone(),
            pressure_cancellation.clone(),
            cancelled_for_memory_pressure.clone(),
        ));
    }

    Ok(QueryAdmissionGuard {
        permit: Some(permit),
        monitor_stop,
        pressure_cancellation,
        cancelled_for_memory_pressure,
    })
}

fn should_retry_exclusively(is_streaming: bool, error: &ExecuteError) -> bool {
    !is_streaming
        && (matches!(error, ExecuteError::ServerBusy)
            || matches!(
                error,
                ExecuteError::Datafusion(error)
                    if matches!(error.find_root(), DataFusionError::ResourcesExhausted(_))
            ))
}

async fn execute_attempt(
    query: &Query,
    is_streaming: bool,
    tenant_id: &Option<String>,
    query_admission: QueryAdmissionGuard,
) -> QueryResult {
    let pressure_cancellation = query_admission.pressure_cancellation.clone();
    tokio::select! {
        biased;
        _ = pressure_cancellation.cancelled() => Err(ExecuteError::ServerBusy),
        result = query.execute(is_streaming, tenant_id, query_admission) => result,
    }
}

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

fn get_schema_provider(tenant_id: &Option<String>) -> Box<dyn SchemaProvider> {
    if let Some(provider) = SCHEMA_PROVIDER.get() {
        provider.new_provider(Some(PARSEABLE.storage().get_object_store()), tenant_id)
    } else {
        Box::new(GlobalSchemaProvider {
            storage: PARSEABLE.storage().get_object_store(),
            tenant_id: tenant_id.to_owned(),
        })
    }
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
        let schema_provider = get_schema_provider(&Some(tenant_id.to_owned()));
        self.session_context
            .write()
            .expect("SessionContext should be writeable")
            .catalog("datafusion")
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

fn current_memory_usage() -> u64 {
    if let Some(usage) = [
        "/sys/fs/cgroup/memory.current",
        "/sys/fs/cgroup/memory/memory.usage_in_bytes",
    ]
    .into_iter()
    .find_map(|path| {
        std::fs::read_to_string(path)
            .ok()?
            .trim()
            .parse::<u64>()
            .ok()
    }) {
        return usage;
    }

    let system = System::new_with_specifics(
        RefreshKind::nothing().with_memory(MemoryRefreshKind::everything()),
    );
    system
        .cgroup_limits()
        .map_or_else(|| system.used_memory(), |cgroup| cgroup.rss)
}

async fn wait_for_memory_headroom() {
    let memory_limit = detected_memory_limit();
    let resume_threshold = memory_pressure_resume_threshold(
        memory_limit,
        PARSEABLE.options.memory_utilization_threshold,
    );

    while current_memory_usage() >= resume_threshold {
        tokio::time::sleep(MEMORY_PRESSURE_POLL_INTERVAL).await;
    }
}

async fn run_with_query_timeout(
    future: impl std::future::Future<Output = QueryResult>,
    sql_timeout: u64,
) -> QueryResult {
    tokio::time::timeout(std::time::Duration::from_secs(sql_timeout), future)
        .await
        .map_err(|error| ExecuteError::Timeout(error, sql_timeout))?
}

/// This function executes a query on the dedicated runtime, ensuring that the query is not isolated to a single thread/CPU
/// at a time and has access to the entire thread pool, enabling better concurrent processing, and thus quicker results.
pub async fn execute(query: Query, is_streaming: bool, tenant_id: &Option<String>) -> QueryResult {
    let id = tenant_id.clone();
    let sql_timeout = PARSEABLE.options.sql_timeout;

    let mut task = AbortQueryOnDrop(QUERY_RUNTIME.spawn(async move {
        run_with_query_timeout(
            async {
                let query_admission = acquire_query_admission(QueryAdmissionMode::Shared).await?;
                let result = execute_attempt(&query, is_streaming, &id, query_admission).await;
                let Err(error) = result else {
                    return result;
                };
                if !should_retry_exclusively(is_streaming, &error) {
                    return Err(error);
                }

                tracing::warn!(
                    %error,
                    "Retrying memory-constrained query with exclusive admission"
                );
                let exclusive_admission =
                    acquire_query_admission(QueryAdmissionMode::Exclusive).await?;
                execute_attempt(&query, is_streaming, &id, exclusive_admission).await
            },
            sql_timeout,
        )
        .await
    }));
    (&mut task.0)
        .await
        .expect("The Join should have been successful")
}

/// Stops forwarding as soon as the HTTP response is dropped. The bounded
/// channel lets response backpressure reach every DataFusion partition.
async fn forward_partition_batches(
    mut stream: SendableRecordBatchStream,
    tx: tokio::sync::mpsc::Sender<Result<RecordBatch, DataFusionError>>,
    cancellation: CancellationToken,
    cancelled_for_memory_pressure: Arc<AtomicBool>,
    cancellation_error_sent: Arc<AtomicBool>,
) {
    let mut cancelled = false;
    loop {
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                cancelled = true;
                break;
            },
            _ = tx.closed() => break,
            next = stream.next() => match next {
                Some(batch) => {
                    tokio::select! {
                        biased;
                        _ = cancellation.cancelled() => {
                            cancelled = true;
                            break;
                        },
                        _ = tx.closed() => break,
                        result = tx.send(batch) => {
                            if result.is_err() {
                                break;
                            }
                        }
                    }
                }
                None => break,
            },
        }
    }

    // Release the DataFusion stream and its reservations before waiting for channel capacity.
    drop(stream);
    if cancelled
        && cancelled_for_memory_pressure.load(Ordering::Acquire)
        && !cancellation_error_sent.swap(true, Ordering::AcqRel)
    {
        let _ = tx
            .send(Err(DataFusionError::ResourcesExhausted(
                "Query cancelled because memory utilization threshold was exceeded".to_owned(),
            )))
            .await;
    }
}

// A query request by client
#[derive(Debug)]
pub struct Query {
    pub raw_logical_plan: LogicalPlan,
    pub time_range: TimeRange,
    pub filter_tag: Option<Vec<String>>,
    pub mandatory_filters: MandatoryQueryFilters,
}

pub fn verify_read_only_plan(plan: &LogicalPlan) -> Result<(), DataFusionError> {
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_copy(false)
        .with_allow_statements(false)
        .verify_plan(plan)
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
                    let schema_provider = get_schema_provider(&Some(t.to_owned()));
                    let _ = catalog.register_schema(t, schema_provider.into());
                }
            }
        } else {
            // register just one schema
            let schema_provider = get_schema_provider(&None);
            let _ = catalog.register_schema(
                &state.config_options().catalog.default_schema,
                schema_provider.into(),
            );
        }

        SessionContext::new_with_state(state)
    }

    pub fn create_session_state(storage: Arc<dyn ObjectStorageProvider>) -> SessionState {
        let runtime_config = storage
            .get_datafusion_runtime()
            .with_disk_manager_builder(DiskManager::builder())
            .with_metadata_cache_limit(PARSEABLE.options.parquet_metadata_cache_size);

        let pool_size = PARSEABLE
            .options
            .query_memory_pool_size
            .unwrap_or_else(|| default_query_memory_pool_size(detected_memory_limit()));

        let memory_pool =
            TrackConsumersPool::new(FairSpillPool::new(pool_size), NonZeroUsize::new(5).unwrap());
        let runtime_config = runtime_config.with_memory_pool(Arc::new(memory_pool));
        let runtime = Arc::new(runtime_config.build().unwrap());

        // All the config options are explained here -
        // https://datafusion.apache.org/user-guide/configs.html
        let mut config = SessionConfig::default()
            .with_parquet_pruning(true)
            .with_prefer_existing_sort(true)
            .with_collect_statistics(true)
            //batch size has been made configurable via environment variable
            // default value is 8192
            .with_batch_size(PARSEABLE.options.execution_batch_size)
            .with_target_partitions(PARSEABLE.options.target_partitions as usize);

        // Use PostgreSQL dialect for SQL executionF to support PostgreSQL syntax only
        config.options_mut().sql_parser.dialect = Dialect::PostgreSQL;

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
            .max_predicate_cache_size = Some(1024 * 1024 * 1024);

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
            .with_runtime_env(runtime);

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
        skip(self, is_streaming, tenant_id, query_admission),
        fields(
            db.system.name = "datafusion",
            db.operation.name = "SELECT",
        )
    )]
    async fn execute(
        &self,
        is_streaming: bool,
        tenant_id: &Option<String>,
        query_admission: QueryAdmissionGuard,
    ) -> QueryResult {
        let ctx = QUERY_SESSION.get_ctx();
        let mut logical_plan = self.final_logical_plan(tenant_id)?;
        let (hot_tier_guards, guarded_hot_tier_streams) =
            hot_tier_query_guards(&logical_plan, &self.time_range).await?;
        if !guarded_hot_tier_streams.is_empty() {
            logical_plan = enable_hot_tier_reads(logical_plan, &guarded_hot_tier_streams)?;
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
            let query_admission = Arc::new(query_admission);
            return Ok((Either::Left(vec![]), fields, query_admission));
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

            let partition_streams = execute_stream_partitioned(plan.clone(), task_ctx)?;
            let (tx, rx) = tokio::sync::mpsc::channel(output_partitions.max(1));
            let cancellation = query_admission.pressure_cancellation.clone();
            let cancelled_for_memory_pressure =
                query_admission.cancelled_for_memory_pressure.clone();
            let cancellation_error_sent = Arc::new(AtomicBool::new(false));

            for stream in partition_streams {
                let monitored =
                    PartitionedMetricMonitor::new(stream, monitor_state.clone(), tenant_id.clone());
                let span = tracing::Span::current();
                tokio::spawn(
                    forward_partition_batches(
                        Box::pin(monitored),
                        tx.clone(),
                        cancellation.clone(),
                        cancelled_for_memory_pressure.clone(),
                        cancellation_error_sent.clone(),
                    )
                    .instrument(span),
                );
            }
            drop(tx);

            let final_stream =
                RecordBatchStreamAdapter::new(plan.schema(), ReceiverStream::new(rx));
            Either::Right(Box::pin(final_stream) as SendableRecordBatchStream)
        };

        Ok((results, fields, Arc::new(query_admission)))
    }

    pub async fn get_dataframe(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<DataFrame, ExecuteError> {
        let df = QUERY_SESSION
            .get_ctx()
            .execute_logical_plan(self.final_logical_plan(tenant_id)?)
            .await?;

        Ok(df)
    }

    /// return logical plan with all time filters applied through
    fn final_logical_plan(&self, tenant_id: &Option<String>) -> Result<LogicalPlan, ExecuteError> {
        validate_query_against_mandatory_filters(&self.raw_logical_plan, &self.mandatory_filters)
            .map_err(ExecuteError::Unauthorized)?;
        // see https://github.com/apache/arrow-datafusion/pull/8400
        // this can be eliminated in later version of datafusion but with slight caveat
        // transform cannot modify stringified plans by itself
        // we by knowing this plan is not in the optimization procees chose to overwrite the stringified plan

        Ok(match self.raw_logical_plan.clone() {
            LogicalPlan::Analyze(plan) => {
                let policy_filtered =
                    inject_mandatory_filters(plan.input.as_ref().clone(), &self.mandatory_filters)?;
                let transformed = transform(
                    policy_filtered,
                    self.time_range.start.naive_utc(),
                    self.time_range.end.naive_utc(),
                    tenant_id,
                );
                LogicalPlan::Analyze(Analyze {
                    verbose: plan.verbose,
                    format: plan.format,
                    input: Arc::new(default_latest_order(transformed.data)),
                    schema: plan.schema,
                    analyze_level: plan.analyze_level,
                    analyze_categories: plan.analyze_categories,
                })
            }
            LogicalPlan::Explain(plan) => {
                let policy_filtered =
                    inject_mandatory_filters(plan.plan.as_ref().clone(), &self.mandatory_filters)?;
                let transformed = transform(
                    policy_filtered,
                    self.time_range.start.naive_utc(),
                    self.time_range.end.naive_utc(),
                    tenant_id,
                );
                let transformed = default_latest_order(transformed.data);
                LogicalPlan::Explain(Explain {
                    explain_format: plan.explain_format,
                    verbose: plan.verbose,
                    show_statistics: plan.show_statistics,
                    stringified_plans: vec![
                        transformed.to_stringified(PlanType::InitialLogicalPlan),
                    ],
                    plan: Arc::new(transformed),
                    schema: plan.schema,
                    logical_optimization_succeeded: plan.logical_optimization_succeeded,
                })
            }
            x => {
                let policy_filtered = inject_mandatory_filters(x, &self.mandatory_filters)?;
                let transformed = transform(
                    policy_filtered,
                    self.time_range.start.naive_utc(),
                    self.time_range.end.naive_utc(),
                    tenant_id,
                );
                default_latest_order(transformed.data)
            }
        })
    }

    /// Evaluates to Some("count(*)") | Some("column_name") if the logical plan is a Projection: SELECT COUNT(*) | SELECT COUNT(*) as column_name
    pub fn is_logical_plan_count_without_filters(&self) -> Option<&String> {
        if !self.mandatory_filters.is_empty() {
            return None;
        }

        // Check if the raw logical plan is a Projection: SELECT
        let LogicalPlan::Projection(Projection { input, expr, .. }) = &self.raw_logical_plan else {
            return None;
        };
        // Check if the input of the Projection is an ungrouped Aggregate: COUNT(*)
        let LogicalPlan::Aggregate(Aggregate {
            input, group_expr, ..
        }) = &**input
        else {
            return None;
        };
        if !group_expr.is_empty() {
            return None;
        }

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
            }) if is_count_projection(inner_expr) => Some(alias_name),
            // Unsupported expression type
            _ => None,
        }
    }
}

/// Apply the UI/API default for event-list queries: newest rows first.
///
/// This is deliberately limited to a top-level, bounded row-preserving query.
/// Aggregate, time-series, distinct, window, set-operation, and explicitly
/// sorted plans do not match this shape and retain their SQL ordering semantics.
/// `LogicalPlanBuilder::sort` carries `p_timestamp` through an existing
/// projection as a hidden column and projects it away again after sorting.
fn default_latest_order(plan: LogicalPlan) -> LogicalPlan {
    let LogicalPlan::Limit(limit) = &plan else {
        return plan;
    };
    if limit.fetch.is_none() {
        return plan;
    }
    let Some(timestamp_column) = event_timestamp_column(limit.input.as_ref()) else {
        return plan;
    };

    let sorted = sort_event_rows(limit.input.as_ref(), &timestamp_column);
    let Ok(sorted) = sorted else {
        return plan;
    };

    LogicalPlan::Limit(Limit {
        skip: limit.skip.clone(),
        fetch: limit.fetch.clone(),
        input: Arc::new(sorted),
    })
}

/// Insert the sort below projections so a projected alias named
/// `p_timestamp` cannot shadow the source event timestamp.
fn sort_event_rows(
    plan: &LogicalPlan,
    timestamp_column: &Column,
) -> datafusion::common::Result<LogicalPlan> {
    if let LogicalPlan::Projection(projection) = plan {
        let sorted_input = sort_event_rows(projection.input.as_ref(), timestamp_column)?;
        return LogicalPlanBuilder::from(sorted_input)
            .project(projection.expr.clone())?
            .build();
    }

    LogicalPlanBuilder::from(plan.clone())
        .sort([Expr::Column(timestamp_column.clone()).sort(false, false)])?
        .build()
}

/// Return the qualified timestamp for a single-table plan made exclusively of
/// row-preserving nodes. Qualification distinguishes the source timestamp from
/// a projected user alias also named `p_timestamp`.
fn event_timestamp_column(plan: &LogicalPlan) -> Option<Column> {
    match plan {
        LogicalPlan::Projection(projection) if !projection.expr.iter().any(contains_subquery) => {
            event_timestamp_column(projection.input.as_ref())
        }
        LogicalPlan::Filter(filter) if !contains_subquery(&filter.predicate) => {
            event_timestamp_column(filter.input.as_ref())
        }
        LogicalPlan::SubqueryAlias(alias) => {
            event_timestamp_column(alias.input.as_ref())?;
            Some(Column::new(
                Some(alias.alias.clone()),
                DEFAULT_TIMESTAMP_KEY,
            ))
        }
        LogicalPlan::TableScan(scan) => (!scan.filters.iter().any(contains_subquery)
            && scan
                .source
                .schema()
                .fields()
                .iter()
                .any(|field| field.name() == DEFAULT_TIMESTAMP_KEY))
        .then(|| Column::new(Some(scan.table_name.clone()), DEFAULT_TIMESTAMP_KEY)),
        _ => None,
    }
}

fn contains_subquery(expr: &Expr) -> bool {
    expr.exists(|expr| {
        Ok(matches!(
            expr,
            Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::SetComparison(_)
                | Expr::ScalarSubquery(_)
        ))
    })
    .unwrap_or(true)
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
    /// optional number of bins to divide the time range into
    pub num_bins: Option<u64>,
    /// Conditions
    pub conditions: Option<CountConditions>,
}

/// Rows newer than this may still sit in staging, outside manifests.
const COUNTS_STAGING_WINDOW_MINUTES: i64 = 5;
/// Prevent caller-controlled bin counts from causing excessive allocations or SQL expansion.
const MAX_COUNT_BINS: u64 = 10_000;

fn quote_identifier(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

impl CountsRequest {
    /// This function is supposed to read maninfest files for the given stream,
    /// get the sum of `num_rows` between the `startTime` and `endTime`,
    /// divide that by number of bins and return in a manner acceptable for the console
    pub async fn get_bin_density(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<Vec<CountsRecord>, QueryError> {
        let time_partition = PARSEABLE
            .get_stream(&self.stream, tenant_id)
            .map_err(|err| anyhow::Error::msg(err.to_string()))?
            .get_time_partition()
            .unwrap_or_else(|| DEFAULT_TIMESTAMP_KEY.to_owned());
        // get time range
        let time_range =
            TimeRange::parse_human_time(&self.start_time, &self.end_time)?.into_minute_aligned();
        let all_manifest_files = get_manifest_list(&self.stream, &time_range, tenant_id).await?;
        // get bounds
        let counts = self.get_bounds(&time_range)?;

        // we have start and end times for each bin
        // we also have all the manifest files for the given time range
        // now we iterate over start and end times for each bin
        // then we iterate over the manifest files which are within that time range
        // we sum up the num_rows
        let mut counts_records = Vec::new();

        for bin in counts {
            // extract start and end time to compare
            // Sum up the number of rows that fall within the bin
            let count: u64 = all_manifest_files
                .iter()
                .flat_map(|m| &m.files)
                .filter_map(|f| {
                    if f.columns.iter().any(|c| {
                        c.name == time_partition
                            && c.stats.as_ref().is_some_and(|stats| match stats {
                                TypedStatistics::Int(Int64Type { min, .. }) => {
                                    let min = DateTime::from_timestamp_millis(*min).unwrap();
                                    bin.start <= min && bin.end >= min // Determines if a column matches the bin's time range.
                                }
                                _ => false,
                            })
                    }) {
                        Some(f.num_rows)
                    } else {
                        None
                    }
                })
                .sum();

            counts_records.push(CountsRecord {
                start_time: bin.start.to_rfc3339(),
                end_time: bin.end.to_rfc3339(),
                count,
            });
        }
        Ok(counts_records)
    }

    /// Calculate the end time for each bin based on the number of bins
    fn get_bounds(&self, time_range: &TimeRange) -> Result<Vec<TimeBounds>, QueryError> {
        let duration = time_range.end.signed_duration_since(time_range.start);
        let total_nanos = duration
            .num_nanoseconds()
            .ok_or_else(|| QueryError::CustomError("counts time range is too large".to_string()))?;
        if total_nanos <= 0 {
            return Err(QueryError::CustomError(
                "counts end time must be after start time".to_string(),
            ));
        }

        let nanos_per_minute = Duration::minutes(1).num_nanoseconds().unwrap();
        let total_minutes = (total_nanos as u64).div_ceil(nanos_per_minute as u64);

        let (num_bins, default_bin_nanos) = if let Some(num_bins) = self.num_bins {
            (num_bins, None)
        } else {
            let bin_minutes = if total_minutes <= 60 * 5 {
                // till 5 hours, 1 bin = 1 min
                1
            } else if total_minutes <= 60 * 24 {
                // till 1 day, 1 bin = 5 min
                5
            } else if total_minutes <= 60 * 24 * 10 {
                // till 10 days, 1 bin = 1 hour
                60
            } else {
                // > 10 days, 1 bin = 1 day
                1440
            };
            let bin_nanos = Duration::minutes(bin_minutes).num_nanoseconds().unwrap();
            (
                (total_nanos as u64).div_ceil(bin_nanos as u64),
                Some(bin_nanos),
            )
        };

        if num_bins == 0 {
            return Err(QueryError::CustomError(
                "numBins must be greater than 0".to_string(),
            ));
        }
        if num_bins > MAX_COUNT_BINS {
            return Err(QueryError::CustomError(format!(
                "numBins cannot exceed {MAX_COUNT_BINS}"
            )));
        }
        let num_bins_i64 = i64::try_from(num_bins)
            .map_err(|_| QueryError::CustomError("numBins is too large".to_string()))?;
        if num_bins_i64 > total_nanos {
            return Err(QueryError::CustomError(
                "numBins is too large for the requested time range".to_string(),
            ));
        }

        let quotient = total_nanos / num_bins_i64;
        let remainder = total_nanos % num_bins_i64;
        let mut bounds = Vec::with_capacity(num_bins as usize);
        let mut start = time_range.start;

        for index in 0..num_bins_i64 {
            let end = if index == num_bins_i64 - 1 {
                time_range.end
            } else if let Some(bin_nanos) = default_bin_nanos {
                start + Duration::nanoseconds(bin_nanos)
            } else {
                let width = quotient + i64::from(index < remainder);
                start + Duration::nanoseconds(width)
            };
            bounds.push(TimeBounds { start, end });
            start = end;
        }

        Ok(bounds)
    }

    /// True when the range ends at "now", whose minute in progress is cut off
    /// by the minute-truncated end.
    fn ends_now(&self) -> bool {
        self.end_time.trim().eq_ignore_ascii_case("now")
    }

    /// Adds the bin still filling (from the last bin's end, one bin wide) when the
    /// range ends at "now". Returns whether a bin was added; fill it with
    /// `recount_staging_tail`, and drop it if that fails.
    pub fn push_current_bin(&self, counts: &mut Vec<CountsRecord>) -> bool {
        if !self.ends_now() {
            return false;
        }
        let parse = |t: &str| {
            DateTime::parse_from_rfc3339(t)
                .ok()
                .map(|t| t.with_timezone(&Utc))
        };
        let (Some(first), Some(last)) = (counts.first(), counts.last()) else {
            return false;
        };
        let (Some(start), Some(end), Some(last_end)) = (
            parse(&first.start_time),
            parse(&first.end_time),
            parse(&last.end_time),
        ) else {
            return false;
        };
        counts.push(CountsRecord {
            start_time: last_end.to_rfc3339(),
            end_time: (last_end + (end - start)).to_rfc3339(),
            count: 0,
        });
        true
    }

    /// Manifests miss rows still in staging. Recount the bins that overlap the
    /// staging window with SQL, which reads object store and staging, so these
    /// bins replace the manifest counts. `run` executes the SQL and returns rows.
    pub async fn recount_staging_tail<F, Fut>(
        &self,
        tenant_id: &Option<String>,
        counts: &mut [CountsRecord],
        run: F,
    ) -> Result<(), QueryError>
    where
        F: FnOnce(crate::handlers::http::query::Query) -> Fut,
        Fut: std::future::Future<Output = Result<Vec<Value>, QueryError>>,
    {
        let parse = |t: &str| {
            DateTime::parse_from_rfc3339(t)
                .map(|t| t.with_timezone(&Utc))
                .map_err(|e| QueryError::CustomError(e.to_string()))
        };
        let bins = counts
            .iter()
            .map(|c| Ok((parse(&c.start_time)?, parse(&c.end_time)?)))
            .collect::<Result<Vec<_>, QueryError>>()?;

        let now = Utc::now().timestamp();
        let cutoff = DateTime::from_timestamp(now - now % 60, 0).unwrap_or_default()
            - Duration::minutes(COUNTS_STAGING_WINDOW_MINUTES);
        let Some(first) = bins.iter().position(|(_, end)| *end > cutoff) else {
            return Ok(());
        };
        let Some(&(_, tail_end)) = bins.last() else {
            return Ok(());
        };

        let time_partition = PARSEABLE
            .get_stream(&self.stream, tenant_id)
            .map_err(|err| anyhow::Error::msg(err.to_string()))?
            .get_time_partition()
            .unwrap_or_else(|| DEFAULT_TIMESTAMP_KEY.to_owned());
        let sql = format!(
            "SELECT to_unixtime(date_trunc('minute', {})) AS minute, COUNT(*) AS count FROM {} GROUP BY minute",
            quote_identifier(&time_partition),
            quote_identifier(&self.stream),
        );
        let rows = run(crate::handlers::http::query::Query {
            query: sql,
            start_time: bins[first].0.to_rfc3339(),
            end_time: tail_end.to_rfc3339(),
            send_null: false,
            fields: true,
            streaming: false,
            filter_tags: None,
        })
        .await?;

        let mut tail = vec![0u64; bins.len() - first];
        for row in &rows {
            let (Some(minute), Some(count)) = (
                row.get("minute").and_then(Value::as_i64),
                row.get("count").and_then(Value::as_u64),
            ) else {
                continue;
            };
            let Some(minute) = DateTime::from_timestamp(minute, 0) else {
                continue;
            };
            if let Some(i) = bins[first..]
                .iter()
                .position(|(start, end)| *start <= minute && minute < *end)
            {
                tail[i] += count;
            }
        }
        for (record, count) in counts[first..].iter_mut().zip(tail) {
            record.count = count;
        }
        Ok(())
    }

    /// Build counts SQL with request-aligned bins. Used when row policies require scanning data
    /// even though the caller did not supply count conditions.
    pub async fn get_policy_df_sql(&self, time_column: String) -> Result<String, QueryError> {
        let time_range = TimeRange::parse_human_time(&self.start_time, &self.end_time)?;
        let table_ref = quote_identifier(&self.stream);
        let time_column_ref = format!("{}.{}", table_ref, quote_identifier(&time_column));
        let queries = self
            .get_bounds(&time_range)?
            .into_iter()
            .map(|bound| {
                let start = bound.start.naive_utc();
                let end = bound.end.naive_utc();
                format!(
                    "SELECT CAST(TIMESTAMP '{start}' AS TEXT) AS _bin_start_time_, TIMESTAMP '{end}' AS _bin_end_time_, COUNT(*) AS count FROM {table_ref} WHERE {time_column_ref} >= TIMESTAMP '{start}' AND {time_column_ref} < TIMESTAMP '{end}'"
                )
            })
            .join(" UNION ALL ");

        Ok(format!("{queries} ORDER BY _bin_end_time_"))
    }

    /// This function will get executed only if self.conditions is some
    pub async fn get_df_sql(&self, time_column: String) -> Result<String, QueryError> {
        // unwrap because we have asserted that it is some
        let count_conditions = self.conditions.as_ref().unwrap();

        let time_range = TimeRange::parse_human_time(&self.start_time, &self.end_time)?;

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

/// Response for the counts API
#[derive(Debug, Serialize, Clone, Deserialize)]
pub struct CountsResponse {
    /// Fields in the log stream
    pub fields: Vec<String>,
    /// Records in the response
    pub records: Vec<CountsRecord>,
}

pub fn resolve_stream_names(sql: &str) -> Result<Vec<String>, anyhow::Error> {
    let normalized_sql = sql.replace('`', "\"");
    let dialect = &PostgreSqlDialect {};
    let statement = DFParser::parse_sql_with_dialect(&normalized_sql, dialect)?
        .pop_back()
        .ok_or(anyhow::anyhow!("Failed to parse sql"))?;
    let (table_refs, _) = resolve_table_references(&statement, true)?;
    let mut tables = Vec::new();
    for table in table_refs {
        if !matches!(table, TableReference::Bare { .. }) {
            return Err(anyhow::anyhow!(
                "Catalog or schema-qualified table references are not allowed"
            ));
        }
        tables.push(table.table().to_string());
    }
    Ok(tables)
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

    let mut all_manifest_files = Vec::new();
    for manifest_item in merged_snapshot.manifests(&time_filter) {
        let manifest_opt = PARSEABLE
            .metastore
            .get_manifest(
                stream_name,
                manifest_item.time_lower_bound,
                manifest_item.time_upper_bound,
                Some(manifest_item.manifest_path.clone()),
                tenant_id,
            )
            .await?;
        let manifest = manifest_opt.ok_or_else(|| {
            QueryError::CustomError(format!(
                "Manifest not found for {stream_name} [{} - {}], path- {}",
                manifest_item.time_lower_bound,
                manifest_item.time_upper_bound,
                manifest_item.manifest_path
            ))
        })?;
        all_manifest_files.push(manifest);
    }

    Ok(all_manifest_files)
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

pub fn inject_mandatory_filters(
    plan: LogicalPlan,
    mandatory_filters: &MandatoryQueryFilters,
) -> datafusion::error::Result<LogicalPlan> {
    if mandatory_filters.is_empty() {
        return Ok(plan);
    }

    let transformed = plan.transform_up_with_subqueries(&|plan| match plan {
        LogicalPlan::TableScan(table) => {
            let Some(filter) = mandatory_filters.get(table.table_name.table()) else {
                return Ok(Transformed::no(LogicalPlan::TableScan(table)));
            };
            let filter = Filter::try_new(filter.clone(), Arc::new(LogicalPlan::TableScan(table)))?;
            Ok(Transformed::yes(LogicalPlan::Filter(filter)))
        }
        _ => Ok(Transformed::no(plan)),
    })?;
    Ok(transformed.data)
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
        #[error("Not enough memory available to serve the request")]
        ServerBusy,
        #[error("All query execution slots are busy")]
        AdmissionTimeout,
        #[error("{0}")]
        Unauthorized(String),
    }

    impl actix_web::ResponseError for ExecuteError {
        fn status_code(&self) -> StatusCode {
            match self {
                ExecuteError::ObjectStorage(_) => StatusCode::INTERNAL_SERVER_ERROR,
                ExecuteError::Datafusion(_) => StatusCode::INTERNAL_SERVER_ERROR,
                ExecuteError::StreamNotFound(_) => StatusCode::NOT_FOUND,
                ExecuteError::Timeout(_, _) => StatusCode::REQUEST_TIMEOUT,
                ExecuteError::ServerBusy => StatusCode::SERVICE_UNAVAILABLE,
                ExecuteError::AdmissionTimeout => StatusCode::SERVICE_UNAVAILABLE,
                ExecuteError::Unauthorized(_) => StatusCode::FORBIDDEN,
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
        AbortQueryOnDrop, DataFusionError, QueryAdmissionGuard, QueryAdmissionMode, RecordBatch,
        RecordBatchStreamAdapter, default_latest_order, default_query_memory_pool_size,
        forward_partition_batches, is_count_projection, memory_pressure_limit,
        memory_pressure_resume_threshold, run_with_query_timeout, should_check_memory_pressure,
        should_retry_exclusively,
    };
    use crate::query::error::ExecuteError;
    use crate::query::{
        CountConditions, CountsRequest, MAX_COUNT_BINS, flatten_objects_for_count,
        resolve_stream_names, verify_read_only_plan,
    };
    use crate::utils::time::TimeRange;

    #[tokio::test]
    async fn read_only_plan_rejects_session_changes() {
        let state = datafusion::prelude::SessionContext::new().state();
        let plan = state
            .create_logical_plan("SET datafusion.execution.batch_size = 100")
            .await
            .unwrap();
        assert!(matches!(
            verify_read_only_plan(&plan),
            Err(DataFusionError::Plan(_))
        ));
    }

    #[test]
    fn default_query_pool_matches_main() {
        assert_eq!(
            default_query_memory_pool_size(1024 * 1024 * 1024),
            1024 * 1024 * 1024 * 85 / 100
        );
    }

    #[test]
    fn memory_pressure_check_is_disabled_at_full_threshold() {
        assert!(!should_check_memory_pressure(true, 100.0));
        assert!(!should_check_memory_pressure(false, 80.0));
        assert!(should_check_memory_pressure(true, 80.0));
    }

    #[test]
    fn memory_pressure_uses_hysteresis_for_new_queries() {
        let gib = 1024 * 1024 * 1024;
        let pressure_limit = memory_pressure_limit(32 * gib, 70.0);
        assert_eq!(
            memory_pressure_resume_threshold(32 * gib, 70.0),
            (pressure_limit as f64 * 0.9) as u64
        );
    }

    #[test]
    fn only_batch_memory_failures_use_exclusive_retry() {
        let exhausted = ExecuteError::Datafusion(DataFusionError::ResourcesExhausted(
            "test pool exhausted".to_owned(),
        ));
        let wrapped_exhausted = ExecuteError::Datafusion(DataFusionError::Context(
            "collect partition".to_owned(),
            Box::new(DataFusionError::ResourcesExhausted(
                "test pool exhausted".to_owned(),
            )),
        ));
        assert!(should_retry_exclusively(false, &exhausted));
        assert!(should_retry_exclusively(false, &wrapped_exhausted));
        assert!(should_retry_exclusively(false, &ExecuteError::ServerBusy));
        assert!(!should_retry_exclusively(true, &exhausted));
        assert!(!should_retry_exclusively(true, &ExecuteError::ServerBusy));
    }

    #[tokio::test]
    async fn exclusive_admission_owns_every_query_slot() {
        let max_concurrent_queries = 5;
        let semaphore =
            std::sync::Arc::new(tokio::sync::Semaphore::new(max_concurrent_queries as usize));
        let exclusive = semaphore
            .clone()
            .acquire_many_owned(QueryAdmissionMode::Exclusive.permits(max_concurrent_queries))
            .await
            .unwrap();

        assert!(semaphore.clone().try_acquire_owned().is_err());
        drop(exclusive);
        assert!(semaphore.try_acquire_owned().is_ok());
    }

    #[tokio::test]
    async fn query_timeout_includes_admission_wait() {
        let semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let _active_query = semaphore.clone().acquire_owned().await.unwrap();

        let result = run_with_query_timeout(
            async move {
                let _queued_query = semaphore.acquire_owned().await.unwrap();
                unreachable!("the queued query should time out before admission")
            },
            0,
        )
        .await;

        assert!(matches!(result, Err(ExecuteError::Timeout(_, 0))));
    }

    #[test]
    fn nested_count_alias_is_still_a_count_projection() {
        let expr = datafusion::prelude::col("count(*)")
            .alias("count(*)")
            .alias("rows");
        assert!(is_count_projection(&expr));
    }

    #[tokio::test]
    async fn bounded_event_rows_default_to_latest_without_returning_timestamp() {
        use std::sync::Arc;

        use datafusion::arrow::{
            array::{Int64Array, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use datafusion::datasource::MemTable;
        use datafusion::prelude::SessionContext;

        let schema = Arc::new(Schema::new(vec![
            Field::new("p_timestamp", DataType::Int64, false),
            Field::new("message", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 3, 2])),
                Arc::new(StringArray::from(vec!["old", "newest", "middle"])),
            ],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        let context = SessionContext::new();
        context.register_table("logs", Arc::new(table)).unwrap();

        let raw = context
            .state()
            .create_logical_plan("SELECT message FROM logs LIMIT 2")
            .await
            .unwrap();
        let plan = default_latest_order(raw);
        let display = plan.display_indent().to_string();
        assert!(
            display.contains("Sort: logs.p_timestamp DESC NULLS LAST"),
            "{display}"
        );
        assert_eq!(
            plan.schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["message"]
        );

        let batches = context
            .execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let messages = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .iter()
                    .map(|value| value.unwrap().to_owned())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(messages, ["newest", "middle"]);

        let alias_plan = context
            .state()
            .create_logical_plan("SELECT message AS p_timestamp FROM logs LIMIT 2")
            .await
            .unwrap();
        let alias_plan = default_latest_order(alias_plan);
        let display = alias_plan.display_indent().to_string();
        assert!(
            display.contains("Sort: logs.p_timestamp DESC NULLS LAST"),
            "{display}"
        );
        let batches = context
            .execute_logical_plan(alias_plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let messages = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .iter()
                    .map(|value| value.unwrap().to_owned())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(messages, ["newest", "middle"]);
    }

    #[tokio::test]
    async fn default_latest_does_not_change_aggregate_or_explicit_order() {
        use std::sync::Arc;

        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::MemTable;
        use datafusion::prelude::SessionContext;

        let schema = Arc::new(Schema::new(vec![
            Field::new("p_timestamp", DataType::Int64, false),
            Field::new("message", DataType::Utf8, false),
        ]));
        let table = MemTable::try_new(schema.clone(), vec![vec![]]).unwrap();
        let other = MemTable::try_new(schema, vec![vec![]]).unwrap();
        let context = SessionContext::new();
        context.register_table("logs", Arc::new(table)).unwrap();
        context.register_table("other", Arc::new(other)).unwrap();

        let aggregate = context
            .state()
            .create_logical_plan("SELECT COUNT(*) FROM logs LIMIT 1")
            .await
            .unwrap();
        let aggregate = default_latest_order(aggregate);
        assert!(!aggregate.display_indent().to_string().contains("Sort:"));

        let explicit = context
            .state()
            .create_logical_plan("SELECT message FROM logs ORDER BY message ASC LIMIT 2")
            .await
            .unwrap();
        let explicit = default_latest_order(explicit);
        let display = explicit.display_indent().to_string();
        assert!(
            display.contains("Sort: logs.message ASC NULLS LAST"),
            "{display}"
        );
        assert!(!display.contains("p_timestamp DESC"), "{display}");

        let join = context
            .state()
            .create_logical_plan(
                "SELECT logs.message FROM logs JOIN other ON logs.message = other.message LIMIT 2",
            )
            .await
            .unwrap();
        let join = default_latest_order(join);
        assert!(!join.display_indent().to_string().contains("Sort:"));

        let subquery = context
            .state()
            .create_logical_plan(
                "SELECT message FROM logs WHERE p_timestamp > (SELECT MAX(p_timestamp) FROM other) LIMIT 2",
            )
            .await
            .unwrap();
        let subquery = default_latest_order(subquery);
        assert!(!subquery.display_indent().to_string().contains("Sort:"));
    }

    #[tokio::test]
    async fn query_admission_releases_with_last_owner() {
        let semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let monitor_stop = tokio_util::sync::CancellationToken::new();
        let pressure_cancellation = tokio_util::sync::CancellationToken::new();
        let permit = std::sync::Arc::new(QueryAdmissionGuard {
            permit: Some(semaphore.clone().acquire_owned().await.unwrap()),
            monitor_stop: monitor_stop.clone(),
            pressure_cancellation: pressure_cancellation.clone(),
            cancelled_for_memory_pressure: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(
                false,
            )),
        });
        let response = permit.clone();

        drop(permit);
        assert!(semaphore.clone().try_acquire_owned().is_err());

        drop(response);
        assert!(semaphore.try_acquire_owned().is_ok());
        assert!(monitor_stop.is_cancelled());
        assert!(!pressure_cancellation.is_cancelled());
    }

    #[tokio::test]
    async fn stopping_pressure_monitor_retains_query_admission() {
        let semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let monitor_stop = tokio_util::sync::CancellationToken::new();
        let permit = QueryAdmissionGuard {
            permit: Some(semaphore.clone().acquire_owned().await.unwrap()),
            monitor_stop: monitor_stop.clone(),
            pressure_cancellation: tokio_util::sync::CancellationToken::new(),
            cancelled_for_memory_pressure: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(
                false,
            )),
        };

        permit.stop_memory_pressure_monitor();

        assert!(monitor_stop.is_cancelled());
        assert!(semaphore.clone().try_acquire_owned().is_err());
        drop(permit);
        assert!(semaphore.try_acquire_owned().is_ok());
    }

    #[tokio::test]
    async fn partition_scan_stops_when_receiver_drops() {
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
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let worker = tokio::spawn(forward_partition_batches(
            Box::pin(stream),
            tx,
            tokio_util::sync::CancellationToken::new(),
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        ));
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
    async fn memory_pressure_cancels_stream_with_resource_error() {
        let schema = std::sync::Arc::new(datafusion::arrow::datatypes::Schema::empty());
        let pending = futures::stream::pending::<Result<RecordBatch, DataFusionError>>();
        let stream = RecordBatchStreamAdapter::new(schema, pending);
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let cancellation = tokio_util::sync::CancellationToken::new();
        let cancelled_for_memory_pressure =
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        let worker = tokio::spawn(forward_partition_batches(
            Box::pin(stream),
            tx,
            cancellation.clone(),
            cancelled_for_memory_pressure,
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        ));

        cancellation.cancel();
        let result = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("cancellation error must arrive")
            .expect("stream must send a cancellation error");
        assert!(matches!(
            result,
            Err(DataFusionError::ResourcesExhausted(_))
        ));
        worker.await.expect("partition worker must stop");
    }

    #[tokio::test]
    async fn memory_pressure_interrupts_blocked_partition_send() {
        struct SignalOnDrop(Option<tokio::sync::oneshot::Sender<()>>);
        impl Drop for SignalOnDrop {
            fn drop(&mut self) {
                if let Some(sender) = self.0.take() {
                    let _ = sender.send(());
                }
            }
        }

        let schema = std::sync::Arc::new(datafusion::arrow::datatypes::Schema::empty());
        let batch_schema = schema.clone();
        let (stream_dropped_tx, stream_dropped_rx) = tokio::sync::oneshot::channel();
        let stream_drop_signal = SignalOnDrop(Some(stream_dropped_tx));
        let (second_batch_tx, second_batch_rx) = tokio::sync::oneshot::channel();
        let mut second_batch_tx = Some(second_batch_tx);
        let mut batch_index = 0;
        let batches = futures::stream::poll_fn(move |_| {
            let _keep_drop_signal_alive = &stream_drop_signal;
            if batch_index >= 2 {
                return std::task::Poll::Pending;
            }
            batch_index += 1;
            if batch_index == 2
                && let Some(sender) = second_batch_tx.take()
            {
                let _ = sender.send(());
            }
            std::task::Poll::Ready(Some(Ok(RecordBatch::new_empty(batch_schema.clone()))))
        });
        let stream = RecordBatchStreamAdapter::new(schema, batches);
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let cancellation = tokio_util::sync::CancellationToken::new();
        let worker = tokio::spawn(forward_partition_batches(
            Box::pin(stream),
            tx,
            cancellation.clone(),
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true)),
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        ));

        tokio::time::timeout(std::time::Duration::from_secs(1), second_batch_rx)
            .await
            .expect("second batch must be polled")
            .expect("second batch poll notification must arrive");
        cancellation.cancel();

        tokio::time::timeout(std::time::Duration::from_secs(1), stream_dropped_rx)
            .await
            .expect("stream must be dropped while the output channel is full")
            .expect("stream drop notification must arrive");

        assert!(
            rx.recv()
                .await
                .expect("first batch must be buffered")
                .is_ok()
        );
        assert!(matches!(
            rx.recv().await.expect("cancellation error must arrive"),
            Err(DataFusionError::ResourcesExhausted(_))
        ));
        worker.await.expect("partition worker must stop");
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

    #[test]
    fn current_bin_only_when_ending_now() {
        use super::CountsRecord;

        let request = |end_time: &str| CountsRequest {
            stream: "logs".to_string(),
            start_time: "10m".to_string(),
            end_time: end_time.to_string(),
            num_bins: None,
            conditions: None,
        };
        let bins = || {
            vec![
                CountsRecord {
                    start_time: "2024-01-01T00:00:00+00:00".to_string(),
                    end_time: "2024-01-01T00:05:00+00:00".to_string(),
                    count: 1,
                },
                CountsRecord {
                    start_time: "2024-01-01T00:05:00+00:00".to_string(),
                    end_time: "2024-01-01T00:07:00+00:00".to_string(),
                    count: 2,
                },
            ]
        };

        // One regular bin wide, starting where the last (remainder) bin ends.
        let mut counts = bins();
        assert!(request("now").push_current_bin(&mut counts));
        assert_eq!(counts[2].start_time, "2024-01-01T00:07:00+00:00");
        assert_eq!(counts[2].end_time, "2024-01-01T00:12:00+00:00");
        assert_eq!(counts[2].count, 0);

        let mut counts = bins();
        assert!(!request("2024-01-01T00:07:00Z").push_current_bin(&mut counts));
        assert_eq!(counts.len(), 2);
        assert!(!request("now").push_current_bin(&mut Vec::new()));
    }

    #[test]
    fn count_bounds_include_partial_final_minute() {
        let request = CountsRequest {
            stream: "logs".to_string(),
            start_time: "2024-01-01T12:00:00Z".to_string(),
            end_time: "2024-01-01T12:01:30Z".to_string(),
            num_bins: None,
            conditions: None,
        };
        let range = TimeRange::parse_human_time(&request.start_time, &request.end_time).unwrap();

        let bounds = request.get_bounds(&range).unwrap();

        assert_eq!(bounds.len(), 2);
        assert_eq!(bounds[0].end.to_rfc3339(), "2024-01-01T12:01:00+00:00");
        assert_eq!(bounds[1].start, bounds[0].end);
        assert_eq!(bounds[1].end, range.end);
    }

    #[test]
    fn one_count_bin_covers_sub_minute_range() {
        let request = CountsRequest {
            stream: "logs".to_string(),
            start_time: "2024-01-01T12:00:00Z".to_string(),
            end_time: "2024-01-01T12:00:30Z".to_string(),
            num_bins: Some(1),
            conditions: None,
        };
        let range = TimeRange::parse_human_time(&request.start_time, &request.end_time).unwrap();

        let bounds = request.get_bounds(&range).unwrap();

        assert_eq!(bounds.len(), 1);
        assert_eq!(bounds[0].start, range.start);
        assert_eq!(bounds[0].end, range.end);
    }

    #[test]
    fn count_bounds_reject_excessive_bin_count() {
        let request = CountsRequest {
            stream: "logs".to_string(),
            start_time: "2024-01-01T00:00:00Z".to_string(),
            end_time: "2024-01-02T00:00:00Z".to_string(),
            num_bins: Some(MAX_COUNT_BINS + 1),
            conditions: None,
        };
        let range = TimeRange::parse_human_time(&request.start_time, &request.end_time).unwrap();

        let error = request
            .get_bounds(&range)
            .err()
            .expect("excessive bin count must be rejected");

        assert!(error.to_string().contains("numBins cannot exceed 10000"));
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

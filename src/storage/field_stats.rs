/*
 * Parseable Server (C) 2022 - 2027 Parseable, Inc.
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

use crate::event::USER_AGENT_KEY;
use crate::event::format::EventFormat;
use crate::event::format::LogSource;
use crate::event::format::LogSourceEntry;
use crate::event::format::json;
use crate::handlers::TelemetryType;
use crate::handlers::dataset_config::dataset_config;
use crate::handlers::http::cluster::send_query_request;
use crate::handlers::http::ingest::PostError;
use crate::handlers::http::middleware::CLUSTER_SECRET;
use crate::handlers::http::middleware::CLUSTER_SECRET_HEADER;
use crate::handlers::http::query::Query;
use crate::handlers::http::query::QueryError;
use crate::handlers::http::query::query;
use crate::metadata::SchemaVersion;
use crate::option::Mode;
use crate::parseable::DEFAULT_TENANT;
use crate::parseable::PARSEABLE;
use crate::parseable::data_format::DataFormat;
use crate::storage::ObjectStorageError;
use crate::storage::StreamType;
use crate::tenants::TENANT_METADATA;
use crate::utils::create_intracluster_auth_headermap;
use crate::utils::get_tenant_id_from_request;
use crate::utils::get_user_from_request;
use crate::utils::json::apply_generic_flattening_for_partition;
use actix_web::HttpRequest;
use actix_web::HttpResponse;
use actix_web::Responder;
use actix_web::body::MessageBody;
use actix_web::http::header::HeaderMap;
use actix_web::http::header::HeaderName;
use actix_web::http::header::HeaderValue;
use actix_web::web::Json;
use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::BinaryArray;
use arrow_array::BinaryViewArray;
use arrow_array::BooleanArray;
use arrow_array::Date32Array;
use arrow_array::Float64Array;
use arrow_array::Int64Array;
use arrow_array::LargeListArray;
use arrow_array::ListArray;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_array::StringViewArray;
use arrow_array::StructArray;
use arrow_array::TimestampMillisecondArray;
use arrow_schema::DataType;
use arrow_schema::Schema;
use arrow_schema::TimeUnit;
use chrono::DateTime;
use chrono::NaiveDateTime;
use chrono::Utc;
use indexmap::IndexMap;
use once_cell::sync::Lazy;
use rayon::prelude::*;
use rayon::{ThreadPool, ThreadPoolBuilder};
use regex::Regex;
use relative_path::RelativePathBuf;
use rustc_hash::FxHashMap;
use serde::Deserialize;
use serde::Serialize;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt::{Debug, Write as _};
use std::path::Path;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, sync_channel};
use std::thread::JoinHandle;
use std::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

pub const DATASET_STATS_STREAM_NAME: &str = "pstats";
const DATASET_STATS_CUSTOM_PARTITION: &str = "dataset_name";
const DATASET_STATS_QUERY_FIELDS: [&str; 7] = [
    "dataset_name",
    "field_stats_field_name",
    "field_stats_distinct_stats_distinct_value",
    "field_stats_distinct_stats_count",
    "field_stats_count",
    "stats_id",
    "p_timestamp",
];
const MIN_TRACKED_DISTINCT_VALUES_PER_FIELD: usize = 1024;
const MAX_TRACKED_DISTINCT_VALUES_PER_FIELD: usize = 10_000;
const NULL_VALUE: &str = "NULL";
const HLL_PRECISION_BITS: u32 = 12;
const HLL_REGISTER_COUNT: usize = 1 << HLL_PRECISION_BITS;
static FIELD_STATS_RAYON_POOL: Lazy<ThreadPool> = Lazy::new(|| {
    ThreadPoolBuilder::new()
        .thread_name(|index| format!("field-stats-{index}"))
        .build()
        .expect("field stats rayon pool should initialize")
});

#[derive(Serialize)]
struct DistinctStat {
    distinct_value: String,
    count: i64,
}

#[derive(Serialize)]
struct FieldStat {
    field_name: String,
    count: i64,
    distinct_count: i64,
    distinct_stats: Vec<DistinctStat>,
}

#[derive(Serialize)]
pub(crate) struct DatasetStats {
    dataset_name: String,
    stats_id: String,
    field_stats: Vec<FieldStat>,
}

pub(crate) enum FieldStatsSource {
    Local(std::path::PathBuf),
    Object(RelativePathBuf),
}

struct PreparedFieldStatsSource {
    path: std::path::PathBuf,
    remove_after_read: bool,
}

/// Keeps at most one decoded batch ahead of the statistics consumer. Parquet
/// decoding can therefore overlap field aggregation without buffering a whole
/// source file in memory.
struct PrefetchedFieldStatsBatches {
    receiver: Option<Receiver<Result<RecordBatch, String>>>,
    worker: Option<JoinHandle<()>>,
}

impl Iterator for PrefetchedFieldStatsBatches {
    type Item = Result<RecordBatch, String>;

    fn next(&mut self) -> Option<Self::Item> {
        self.receiver.as_ref()?.recv().ok()
    }
}

impl Drop for PrefetchedFieldStatsBatches {
    fn drop(&mut self) {
        // Closing the receiver releases a producer blocked on the one-batch channel.
        self.receiver.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn prefetch_field_stats_batches(
    reader: crate::parseable::data_format::FieldStatsReader,
) -> Result<PrefetchedFieldStatsBatches, PostError> {
    let (sender, receiver) = sync_channel(1);
    let worker = std::thread::Builder::new()
        .name("field-stats-decode".to_owned())
        .spawn(move || {
            for batch in reader {
                if sender
                    .send(batch.map_err(|error| error.to_string()))
                    .is_err()
                {
                    break;
                }
            }
        })
        .map_err(|error| {
            PostError::Invalid(anyhow::anyhow!(
                "Could not start field-stats decoder: {error}"
            ))
        })?;
    Ok(PrefetchedFieldStatsBatches {
        receiver: Some(receiver),
        worker: Some(worker),
    })
}

/// Calculates one aggregate statistics value from every data file belonging to
/// an eligible dataset minute. At most one object-store file is staged ahead
/// while the current file is consumed, so I/O and computation overlap without
/// retaining a whole prefix in memory. Hot-tier files are read directly.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn calculate_field_stats_for_sources(
    stream_name: &str,
    stats_id: String,
    sources: Vec<FieldStatsSource>,
    schema: &Schema,
    max_field_statistics: usize,
    tenant_id: &Option<String>,
    data_format: Arc<dyn DataFormat>,
    cancellation: CancellationToken,
) -> Result<Option<DatasetStats>, PostError> {
    if sources.is_empty() {
        return Ok(None);
    }

    let started_at = Instant::now();
    let file_count = sources.len();
    let object_store = PARSEABLE.storage().get_object_store();
    let include_nested_fields = dataset_config(stream_name, tenant_id).preserve_nested_json;
    let mut accumulator = FieldStatsAccumulator::new(
        stream_name,
        schema,
        max_field_statistics,
        include_nested_fields,
    );
    let temporary_directory = sources
        .iter()
        .any(|source| matches!(source, FieldStatsSource::Object(_)))
        .then(|| {
            tempfile::Builder::new()
                .prefix("field-stats-")
                .tempdir_in(PARSEABLE.options.staging_dir())
        })
        .transpose()
        .map_err(|error| {
            PostError::Invalid(anyhow::anyhow!(
                "Could not create field-stats staging directory: {error}"
            ))
        })?;

    let temporary_directory_path = temporary_directory
        .as_ref()
        .map(|directory| directory.path().to_owned());
    let mut sources = sources.into_iter().enumerate();
    let Some((first_index, first_source)) = sources.next() else {
        return Ok(None);
    };
    let mut prepared = prepare_field_stats_source(
        first_index,
        first_source,
        temporary_directory_path.as_deref(),
        Arc::clone(&object_store),
        tenant_id,
        data_format.extension(),
        &cancellation,
    )
    .await?;

    loop {
        let next_source = sources.next();
        let process = process_field_stats_source(
            accumulator,
            prepared,
            Arc::clone(&data_format),
            cancellation.clone(),
        );
        let prepare_next = async {
            match next_source {
                Some((index, source)) => prepare_field_stats_source(
                    index,
                    source,
                    temporary_directory_path.as_deref(),
                    Arc::clone(&object_store),
                    tenant_id,
                    data_format.extension(),
                    &cancellation,
                )
                .await
                .map(Some),
                None => Ok(None),
            }
        };
        let (processed, next_prepared) = tokio::join!(process, prepare_next);
        accumulator = processed?;
        let Some(next_prepared) = next_prepared? else {
            break;
        };
        prepared = next_prepared;
    }

    let field_stats = accumulator.finish();

    debug!(
        stream = %stream_name,
        stats_id = %stats_id,
        files = file_count,
        elapsed_ms = started_at.elapsed().as_millis(),
        "Dataset-stats minute calculation completed"
    );
    if field_stats.is_empty() {
        return Ok(None);
    }
    Ok(Some(DatasetStats {
        dataset_name: stream_name.to_owned(),
        stats_id,
        field_stats,
    }))
}

#[allow(clippy::too_many_arguments)]
async fn prepare_field_stats_source(
    index: usize,
    source: FieldStatsSource,
    temporary_directory: Option<&Path>,
    object_store: Arc<dyn crate::storage::ObjectStorage>,
    tenant_id: &Option<String>,
    extension: &str,
    cancellation: &CancellationToken,
) -> Result<PreparedFieldStatsSource, PostError> {
    if cancellation.is_cancelled() {
        return Err(PostError::Invalid(anyhow::anyhow!(
            "dataset-stats calculation cancelled"
        )));
    }
    match source {
        FieldStatsSource::Local(path) => Ok(PreparedFieldStatsSource {
            path,
            remove_after_read: false,
        }),
        FieldStatsSource::Object(object_path) => {
            if let Some(path) = object_store.local_manifest_path(&object_path) {
                return Ok(PreparedFieldStatsSource {
                    path,
                    remove_after_read: false,
                });
            }
            let directory = temporary_directory
                .expect("a temporary directory is created when object-store sources are present");
            let path = directory.join(format!("{index}.{extension}"));
            tokio::select! {
                result = object_store.parallel_chunked_download(
                    &object_path,
                    tenant_id,
                    path.clone(),
                ) => result?,
                _ = cancellation.cancelled() => {
                    return Err(PostError::Invalid(anyhow::anyhow!(
                        "dataset-stats calculation cancelled"
                    )));
                }
            }
            Ok(PreparedFieldStatsSource {
                path,
                remove_after_read: true,
            })
        }
    }
}

async fn process_field_stats_source(
    mut accumulator: FieldStatsAccumulator,
    source: PreparedFieldStatsSource,
    data_format: Arc<dyn DataFormat>,
    cancellation: CancellationToken,
) -> Result<FieldStatsAccumulator, PostError> {
    let source_path = source.path.clone();
    let processing_path = source.path.clone();
    let result = tokio::task::spawn_blocking(move || {
        let reader = data_format
            .field_stats_reader(&processing_path)
            .map_err(PostError::Invalid)?;
        let batches = prefetch_field_stats_batches(reader)?;
        accumulator.consume_batches(&processing_path, batches, Some(&cancellation))?;
        Ok::<_, PostError>(accumulator)
    })
    .await
    .map_err(|error| PostError::Invalid(anyhow::anyhow!("Field stats task failed: {error}")))?;

    if source.remove_after_read
        && let Err(error) = tokio::fs::remove_file(&source_path).await
    {
        warn!(path = %source_path.display(), %error, "Could not remove staged field-stats file");
    }
    result
}

/// Writes a calculated minute payload to this node's pstats shard.
pub(crate) async fn ingest_dataset_stats(
    stats: DatasetStats,
    p_timestamp: DateTime<Utc>,
    tenant_id: &Option<String>,
) -> Result<(), PostError> {
    let stats_value =
        serde_json::to_value(&stats).map_err(|e| ObjectStorageError::Invalid(e.into()))?;
    ensure_dataset_stats_stream(tenant_id).await?;
    let vec_json = apply_generic_flattening_for_partition(
        stats_value,
        None,
        None,
        Some(&DATASET_STATS_CUSTOM_PARTITION.to_string()),
    )?;
    let mut p_custom_fields = HashMap::new();
    p_custom_fields.insert(USER_AGENT_KEY.to_string(), "parseable".to_string());
    let schema = PARSEABLE
        .get_stream(DATASET_STATS_STREAM_NAME, tenant_id)?
        .get_schema_raw();
    for json in vec_json {
        let origin_size = crate::handlers::http::modal::utils::ingest_utils::json_byte_size(&json);
        json::Event {
            json,
            p_timestamp,
            preserve_nested_json: false,
        }
        .into_event(
            DATASET_STATS_STREAM_NAME.to_string(),
            origin_size,
            &schema,
            false,
            Some(&DATASET_STATS_CUSTOM_PARTITION.to_string()),
            None,
            SchemaVersion::V1,
            StreamType::Internal,
            &p_custom_fields,
            TelemetryType::Logs,
            tenant_id,
            false,
        )?
        .process()?;
    }
    Ok(())
}

/// Calculates field statistics for the stream and pushes them to the internal stats dataset.
/// This function creates a new internal stream for stats if it doesn't exist.
/// It collects statistics for each field in the stream
pub async fn calculate_field_stats(
    stream_name: &str,
    parquet_path: &Path,
    schema: &Schema,
    max_field_statistics: usize,
    tenant_id: &Option<String>,
    data_format: Arc<dyn DataFormat>,
) -> Result<bool, PostError> {
    let started_at = Instant::now();
    let result = calculate_field_stats_inner(
        stream_name,
        parquet_path,
        schema,
        max_field_statistics,
        tenant_id,
        data_format,
    )
    .await;
    log_stats_calculation_time(stream_name, parquet_path, started_at, &result);

    result
}

async fn calculate_field_stats_inner(
    stream_name: &str,
    parquet_path: &Path,
    schema: &Schema,
    max_field_statistics: usize,
    tenant_id: &Option<String>,
    data_format: Arc<dyn DataFormat>,
) -> Result<bool, PostError> {
    // create datetime from timestamp present in parquet path
    let parquet_ts = extract_datetime_from_parquet_path_regex(parquet_path).map_err(|e| {
        PostError::Invalid(anyhow::anyhow!(
            "Failed to extract datetime from parquet path: {}",
            e
        ))
    })?;
    let field_stats = collect_all_field_stats(
        stream_name,
        parquet_path,
        schema,
        max_field_statistics,
        data_format,
    )
    .await?;
    let mut stats_calculated = false;
    let stats = DatasetStats {
        dataset_name: stream_name.to_string(),
        stats_id: parquet_path.to_string_lossy().to_string(),
        field_stats,
    };
    if stats.field_stats.is_empty() {
        return Ok(stats_calculated);
    }
    stats_calculated = true;
    let stats_value =
        serde_json::to_value(&stats).map_err(|e| ObjectStorageError::Invalid(e.into()))?;
    ensure_dataset_stats_stream(tenant_id).await?;
    let vec_json = apply_generic_flattening_for_partition(
        stats_value,
        None,
        None,
        Some(&DATASET_STATS_CUSTOM_PARTITION.to_string()),
    )?;
    let mut p_custom_fields = HashMap::new();
    p_custom_fields.insert(USER_AGENT_KEY.to_string(), "parseable".to_string());
    let schema = PARSEABLE
        .get_stream(DATASET_STATS_STREAM_NAME, tenant_id)?
        .get_schema_raw();
    for json in vec_json {
        let origin_size = crate::handlers::http::modal::utils::ingest_utils::json_byte_size(&json);
        json::Event {
            json,
            p_timestamp: parquet_ts,
            preserve_nested_json: false,
        }
        .into_event(
            DATASET_STATS_STREAM_NAME.to_string(),
            origin_size,
            &schema,
            false,
            Some(&DATASET_STATS_CUSTOM_PARTITION.to_string()),
            None,
            SchemaVersion::V1,
            StreamType::Internal,
            &p_custom_fields,
            TelemetryType::Logs,
            tenant_id,
            false,
        )?
        .process()?;
    }
    Ok(stats_calculated)
}

fn log_stats_calculation_time(
    stream_name: &str,
    parquet_path: &Path,
    started_at: Instant,
    result: &Result<bool, PostError>,
) {
    let parquet_file = parquet_path
        .file_name()
        .and_then(|filename| filename.to_str())
        .unwrap_or("<unknown>");
    let elapsed_ms = started_at.elapsed().as_millis();
    if result.is_ok() {
        debug!(
            "Field stats calculation completed for parquet file {parquet_file} in {elapsed_ms} ms. stream={stream_name}"
        );
    } else {
        let err = result.as_ref().expect_err("result checked as error");
        warn!(
            "Field stats calculation failed for parquet file {parquet_file} after {elapsed_ms} ms. stream={stream_name}: {err}"
        );
    }
}

pub async fn ensure_dataset_stats_stream(tenant_id: &Option<String>) -> Result<(), PostError> {
    let log_source_entry = LogSourceEntry::new(LogSource::Json, HashSet::new());
    PARSEABLE
        .create_stream_if_not_exists(
            DATASET_STATS_STREAM_NAME,
            StreamType::Internal,
            Some(&DATASET_STATS_CUSTOM_PARTITION.to_string()),
            vec![log_source_entry],
            TelemetryType::Logs,
            tenant_id,
            vec![],
            vec![],
        )
        .await?;

    Ok(())
}

/// Decode and count local batches on the same blocking thread.
async fn collect_all_field_stats(
    stream_name: &str,
    file_path: &Path,
    schema: &Schema,
    max_field_statistics: usize,
    data_format: Arc<dyn DataFormat>,
) -> Result<Vec<FieldStat>, PostError> {
    let stream_name = stream_name.to_owned();
    let path = file_path.to_owned();
    let schema = schema.clone();
    tokio::task::spawn_blocking(move || {
        let reader = data_format
            .field_stats_reader(&path)
            .map_err(PostError::Invalid)?;
        collect_field_stats_from_batches(
            &stream_name,
            &path,
            reader.map(|batch| batch.map_err(|err| err.to_string())),
            &schema,
            max_field_statistics,
            false,
            None,
        )
    })
    .await
    .map_err(|e| PostError::Invalid(anyhow::anyhow!("Field stats task failed: {}", e)))?
}

#[derive(Debug)]
struct RootFieldStats {
    name: String,
    root_index: usize,
    node: FieldStatsNode,
    leaves: Vec<FieldLeafStats>,
}

#[derive(Debug)]
enum FieldStatsNode {
    Leaf(usize),
    Struct(Vec<StructFieldStats>),
    List(Box<FieldStatsNode>),
}

#[derive(Debug)]
struct StructFieldStats {
    name: String,
    /// Position in the current batch's struct. A field can be absent from a
    /// batch when schemas evolve, so this must not retain a stale position.
    index: Option<usize>,
    node: FieldStatsNode,
}

#[derive(Debug)]
struct FieldLeafStats {
    name: String,
    total: FieldCountState,
    batch: BatchFieldCountState,
    format_buffer: String,
}

impl FieldLeafStats {
    fn new(stream_name: &str, name: String, max_field_statistics: usize) -> Self {
        Self {
            total: FieldCountState::new(stream_name.to_owned(), name.clone(), max_field_statistics),
            batch: BatchFieldCountState::new(max_field_statistics),
            name,
            format_buffer: String::default(),
        }
    }

    fn record_str(&mut self, value: &str) {
        if self.batch.record_value(value) {
            // HyperLogLog is set based, so once per distinct value in a batch is sufficient.
            self.total.hll.add(value);
        }
    }

    fn finish_batch(&mut self) {
        self.total.total_count += self.batch.total_count;
        if self.batch.approximate {
            self.total.mark_approximate();
        }
        for (value, count) in self.batch.counts.drain() {
            self.total.track_value(Cow::Owned(value), count);
        }
        self.batch.reset();
    }

    fn into_field_stat(self, max_field_statistics: usize) -> Option<FieldStat> {
        if self.total.total_count == 0 {
            return None;
        }
        Some(FieldStat {
            field_name: self.name,
            count: self.total.total_count,
            distinct_count: self.total.distinct_count(),
            distinct_stats: self.total.into_distinct_stats(max_field_statistics),
        })
    }
}

#[derive(Debug)]
struct BatchFieldCountState {
    total_count: i64,
    counts: FxHashMap<String, i64>,
    max_tracked_values: usize,
    approximate: bool,
}

impl BatchFieldCountState {
    fn new(max_field_statistics: usize) -> Self {
        Self {
            total_count: 0,
            counts: FxHashMap::default(),
            max_tracked_values: tracked_distinct_value_limit(max_field_statistics),
            approximate: false,
        }
    }

    /// Records a value and returns whether it was newly observed in this batch.
    fn record_value(&mut self, value: &str) -> bool {
        self.total_count += 1;
        if let Some(existing_count) = self.counts.get_mut(value) {
            *existing_count += 1;
            return false;
        }
        if self.counts.len() < self.max_tracked_values {
            self.counts.insert(value.to_owned(), 1);
            return true;
        }

        self.approximate = true;
        // The value is not retained in the bounded batch map, but the global HLL must still see it.
        true
    }

    fn reset(&mut self) {
        self.total_count = 0;
        self.approximate = false;
    }
}

fn field_stats_roots(
    stream_name: &str,
    schema: &Schema,
    max_field_statistics: usize,
    include_nested_fields: bool,
) -> Vec<RootFieldStats> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(root_index, field)| {
            let mut leaves = Vec::new();
            let node = if include_nested_fields
                && matches!(
                    field.data_type(),
                    DataType::Struct(_) | DataType::List(_) | DataType::LargeList(_)
                ) {
                build_field_stats_node(
                    stream_name,
                    field.data_type(),
                    field.name().to_owned(),
                    max_field_statistics,
                    &mut leaves,
                )
            } else {
                leaves.push(FieldLeafStats::new(
                    stream_name,
                    field.name().to_owned(),
                    max_field_statistics,
                ));
                FieldStatsNode::Leaf(0)
            };
            RootFieldStats {
                name: field.name().to_owned(),
                root_index,
                node,
                leaves,
            }
        })
        .collect()
}

fn build_field_stats_node(
    stream_name: &str,
    data_type: &DataType,
    display_name: String,
    max_field_statistics: usize,
    leaves: &mut Vec<FieldLeafStats>,
) -> FieldStatsNode {
    match data_type {
        DataType::Struct(fields) => FieldStatsNode::Struct(
            fields
                .iter()
                .enumerate()
                .map(|(index, field)| StructFieldStats {
                    name: field.name().to_owned(),
                    index: Some(index),
                    node: build_field_stats_node(
                        stream_name,
                        field.data_type(),
                        format!("{display_name}/{}", field.name()),
                        max_field_statistics,
                        leaves,
                    ),
                })
                .collect(),
        ),
        DataType::List(item) | DataType::LargeList(item) => {
            FieldStatsNode::List(Box::new(build_field_stats_node(
                stream_name,
                item.data_type(),
                format!("{display_name}[]"),
                max_field_statistics,
                leaves,
            )))
        }
        _ => {
            let index = leaves.len();
            leaves.push(FieldLeafStats::new(
                stream_name,
                display_name,
                max_field_statistics,
            ));
            FieldStatsNode::Leaf(index)
        }
    }
}

fn collect_field_stats_from_batches(
    stream_name: &str,
    file_path: &Path,
    batches: impl Iterator<Item = Result<RecordBatch, String>>,
    schema: &Schema,
    max_field_statistics: usize,
    include_nested_fields: bool,
    cancellation: Option<&CancellationToken>,
) -> Result<Vec<FieldStat>, PostError> {
    let mut accumulator = FieldStatsAccumulator::new(
        stream_name,
        schema,
        max_field_statistics,
        include_nested_fields,
    );
    accumulator.consume_batches(file_path, batches, cancellation)?;
    Ok(accumulator.finish())
}

/// Retains only mergeable statistics while batches from multiple source files
/// are consumed. Source buffers and decoded record batches can therefore be
/// dropped before the next file is opened.
struct FieldStatsAccumulator {
    roots: Vec<RootFieldStats>,
    max_field_statistics: usize,
}

impl FieldStatsAccumulator {
    fn new(
        stream_name: &str,
        schema: &Schema,
        max_field_statistics: usize,
        include_nested_fields: bool,
    ) -> Self {
        Self {
            roots: field_stats_roots(
                stream_name,
                schema,
                max_field_statistics,
                include_nested_fields,
            ),
            max_field_statistics,
        }
    }

    fn consume_batches(
        &mut self,
        file_path: &Path,
        batches: impl Iterator<Item = Result<RecordBatch, String>>,
        cancellation: Option<&CancellationToken>,
    ) -> Result<(), PostError> {
        for batch in batches {
            if cancellation.is_some_and(CancellationToken::is_cancelled) {
                return Err(PostError::Invalid(anyhow::anyhow!(
                    "dataset-stats calculation cancelled"
                )));
            }
            let batch = match batch {
                Ok(batch) => batch,
                Err(e) => {
                    warn!(
                        "Skipping undecodable batch while calculating field stats for {}: {}",
                        file_path.display(),
                        e
                    );
                    continue;
                }
            };

            collect_batch_field_counts_parallel(&batch, &mut self.roots);
        }
        Ok(())
    }

    fn finish(self) -> Vec<FieldStat> {
        self.roots
            .into_iter()
            .flat_map(|root| root.leaves)
            .filter_map(|leaf| leaf.into_field_stat(self.max_field_statistics))
            .collect()
    }
}

fn collect_batch_field_counts_parallel(
    batch: &arrow_array::RecordBatch,
    roots: &mut [RootFieldStats],
) {
    FIELD_STATS_RAYON_POOL.install(|| {
        roots
            .par_iter_mut()
            .for_each(|root| collect_root_field_counts(batch, root));
    });
}

fn collect_root_field_counts(batch: &arrow_array::RecordBatch, root: &mut RootFieldStats) {
    let schema = batch.schema();
    let cached_name_matches = schema
        .fields()
        .get(root.root_index)
        .is_some_and(|field| field.name() == &root.name);
    if !cached_name_matches {
        let Ok(index) = schema.index_of(&root.name) else {
            return;
        };
        root.root_index = index;
    }
    let array = batch.column(root.root_index);
    let RootFieldStats { node, leaves, .. } = root;
    if matches!(node, FieldStatsNode::Leaf(0)) {
        collect_array_values(array, &mut leaves[0]);
    } else {
        resolve_nested_indices(array, node);
        for row in 0..array.len() {
            collect_nested_value(array, row, node, leaves);
        }
    }
    for leaf in leaves {
        leaf.finish_batch();
    }
}

/// Validates cached nested-field positions against the current batch schema.
/// Schema evolution can reorder struct children between source files, so the
/// cached index is reused only while it still points at the expected name.
fn resolve_nested_indices(array: &ArrayRef, node: &mut FieldStatsNode) {
    match node {
        FieldStatsNode::Leaf(_) => {}
        FieldStatsNode::Struct(children) => {
            let Some(structure) = array.as_any().downcast_ref::<StructArray>() else {
                return;
            };
            for child in children {
                let cached_name_matches = child
                    .index
                    .and_then(|index| structure.fields().get(index))
                    .is_some_and(|field| field.name() == &child.name);
                if !cached_name_matches {
                    child.index = structure
                        .fields()
                        .iter()
                        .position(|field| field.name() == &child.name);
                }
                if let Some(index) = child.index {
                    resolve_nested_indices(structure.column(index), &mut child.node);
                }
            }
        }
        FieldStatsNode::List(child) => {
            if let Some(values) = list_values(array) {
                resolve_nested_indices(values, child);
            }
        }
    }
}

fn collect_array_values(array: &ArrayRef, count: &mut FieldLeafStats) {
    let collected = match array.data_type() {
        DataType::Utf8 => collect_utf8_values(array, count),
        DataType::Utf8View => collect_utf8_view_values(array, count),
        DataType::Binary => collect_binary_values(array, count),
        DataType::BinaryView => collect_binary_view_values(array, count),
        DataType::Boolean => collect_boolean_values(array, count),
        DataType::Int64 => collect_int64_values(array, count),
        DataType::Int32 => collect_int32_values(array, count),
        DataType::Int16 => collect_int16_values(array, count),
        DataType::Int8 => collect_int8_values(array, count),
        DataType::UInt64 => collect_uint64_values(array, count),
        DataType::UInt32 => collect_uint32_values(array, count),
        DataType::UInt16 => collect_uint16_values(array, count),
        DataType::UInt8 => collect_uint8_values(array, count),
        DataType::Float64 => collect_float64_values(array, count),
        DataType::Float32 => collect_float32_values(array, count),
        DataType::Date32 => collect_date32_values(array, count),
        DataType::Timestamp(TimeUnit::Millisecond, _) => collect_timestamp_values(array, count),
        _ => false,
    };
    if collected {
        return;
    }

    // Reuse one buffer for numeric, temporal, and list values. The batch map allocates only when
    // it observes a new distinct value instead of allocating one String per row.
    let mut buffer = std::mem::take(&mut count.format_buffer);
    for index in 0..array.len() {
        buffer.clear();
        format_arrow_value_into(array.as_ref(), index, &mut buffer);
        count.record_str(&buffer);
    }
    count.format_buffer = buffer;
}

macro_rules! display_value_collector {
    ($name:ident, $array_type:ty) => {
        fn $name(array: &ArrayRef, count: &mut FieldLeafStats) -> bool {
            let Some(array) = array.as_any().downcast_ref::<$array_type>() else {
                return false;
            };
            let mut buffer = std::mem::take(&mut count.format_buffer);
            for index in 0..array.len() {
                buffer.clear();
                if array.is_null(index) {
                    buffer.push_str(NULL_VALUE);
                } else {
                    let _ = write!(buffer, "{}", array.value(index));
                }
                count.record_str(&buffer);
            }
            count.format_buffer = buffer;
            true
        }
    };
}

display_value_collector!(collect_int64_values, Int64Array);
display_value_collector!(collect_int32_values, arrow_array::Int32Array);
display_value_collector!(collect_int16_values, arrow_array::Int16Array);
display_value_collector!(collect_int8_values, arrow_array::Int8Array);
display_value_collector!(collect_uint64_values, arrow_array::UInt64Array);
display_value_collector!(collect_uint32_values, arrow_array::UInt32Array);
display_value_collector!(collect_uint16_values, arrow_array::UInt16Array);
display_value_collector!(collect_uint8_values, arrow_array::UInt8Array);
display_value_collector!(collect_float64_values, Float64Array);
display_value_collector!(collect_float32_values, arrow_array::Float32Array);
display_value_collector!(collect_date32_values, Date32Array);

fn collect_utf8_values(array: &ArrayRef, count: &mut FieldLeafStats) -> bool {
    let Some(array) = array.as_any().downcast_ref::<StringArray>() else {
        return false;
    };
    for index in 0..array.len() {
        count.record_str(if array.is_null(index) {
            NULL_VALUE
        } else {
            array.value(index)
        });
    }
    true
}

fn collect_utf8_view_values(array: &ArrayRef, count: &mut FieldLeafStats) -> bool {
    let Some(array) = array.as_any().downcast_ref::<StringViewArray>() else {
        return false;
    };
    for index in 0..array.len() {
        count.record_str(if array.is_null(index) {
            NULL_VALUE
        } else {
            array.value(index)
        });
    }
    true
}

macro_rules! binary_value_collector {
    ($name:ident, $array_type:ty) => {
        fn $name(array: &ArrayRef, count: &mut FieldLeafStats) -> bool {
            let Some(array) = array.as_any().downcast_ref::<$array_type>() else {
                return false;
            };
            for index in 0..array.len() {
                if array.is_null(index) {
                    count.record_str(NULL_VALUE);
                } else {
                    count.record_str(String::from_utf8_lossy(array.value(index)).as_ref());
                }
            }
            true
        }
    };
}

binary_value_collector!(collect_binary_values, BinaryArray);
binary_value_collector!(collect_binary_view_values, BinaryViewArray);

fn collect_boolean_values(array: &ArrayRef, count: &mut FieldLeafStats) -> bool {
    let Some(array) = array.as_any().downcast_ref::<BooleanArray>() else {
        return false;
    };
    for index in 0..array.len() {
        count.record_str(if array.is_null(index) {
            NULL_VALUE
        } else if array.value(index) {
            "true"
        } else {
            "false"
        });
    }
    true
}

fn collect_timestamp_values(array: &ArrayRef, count: &mut FieldLeafStats) -> bool {
    let Some(array) = array.as_any().downcast_ref::<TimestampMillisecondArray>() else {
        return false;
    };
    let mut buffer = std::mem::take(&mut count.format_buffer);
    for index in 0..array.len() {
        buffer.clear();
        if array.is_null(index) {
            buffer.push_str(NULL_VALUE);
        } else if let Some(timestamp) = chrono::DateTime::from_timestamp_millis(array.value(index))
        {
            let _ = write!(
                buffer,
                "{}",
                timestamp.naive_utc().format("%Y-%m-%dT%H:%M:%S%.3f")
            );
        } else {
            buffer.push_str("INVALID_TIMESTAMP");
        }
        count.record_str(&buffer);
    }
    count.format_buffer = buffer;
    true
}

fn collect_nested_value(
    array: &ArrayRef,
    index: usize,
    node: &FieldStatsNode,
    leaves: &mut [FieldLeafStats],
) {
    if array.is_null(index) {
        record_null_for_leaves(node, leaves);
        return;
    }
    match node {
        FieldStatsNode::Leaf(leaf_index) => {
            record_array_value(&mut leaves[*leaf_index], array, index);
        }
        FieldStatsNode::Struct(children) => {
            let Some(structure) = array.as_any().downcast_ref::<StructArray>() else {
                return;
            };
            for child in children {
                if let Some(child_index) = child.index {
                    collect_nested_value(structure.column(child_index), index, &child.node, leaves);
                }
            }
        }
        FieldStatsNode::List(child) => {
            let Some(values) = list_values(array) else {
                return;
            };
            let Some((start, end)) = list_range(array, index) else {
                return;
            };
            for child_index in start..end {
                collect_nested_value(values, child_index, child, leaves);
            }
        }
    }
}

fn record_null_for_leaves(node: &FieldStatsNode, leaves: &mut [FieldLeafStats]) {
    match node {
        FieldStatsNode::Leaf(index) => leaves[*index].record_str(NULL_VALUE),
        FieldStatsNode::Struct(children) => {
            for child in children {
                record_null_for_leaves(&child.node, leaves);
            }
        }
        FieldStatsNode::List(child) => record_null_for_leaves(child, leaves),
    }
}

fn list_values(list: &ArrayRef) -> Option<&ArrayRef> {
    list.as_any()
        .downcast_ref::<ListArray>()
        .map(ListArray::values)
        .or_else(|| {
            list.as_any()
                .downcast_ref::<LargeListArray>()
                .map(LargeListArray::values)
        })
}

fn list_range(list: &ArrayRef, row: usize) -> Option<(usize, usize)> {
    if let Some(list) = list.as_any().downcast_ref::<ListArray>() {
        let offsets = list.value_offsets();
        return Some((offsets[row] as usize, offsets[row + 1] as usize));
    }
    let list = list.as_any().downcast_ref::<LargeListArray>()?;
    let offsets = list.value_offsets();
    Some((offsets[row] as usize, offsets[row + 1] as usize))
}

fn record_array_value(count: &mut FieldLeafStats, array: &ArrayRef, index: usize) {
    match array.data_type() {
        DataType::Utf8 => {
            if let Some(array) = array.as_any().downcast_ref::<StringArray>() {
                count.record_str(array.value(index));
                return;
            }
        }
        DataType::Utf8View => {
            if let Some(array) = array.as_any().downcast_ref::<StringViewArray>() {
                count.record_str(array.value(index));
                return;
            }
        }
        _ => {}
    }
    let mut buffer = std::mem::take(&mut count.format_buffer);
    buffer.clear();
    format_arrow_value_into(array.as_ref(), index, &mut buffer);
    count.record_str(&buffer);
    count.format_buffer = buffer;
}

#[derive(Debug)]
struct FieldCountState {
    stream_name: String,
    field_name: String,
    total_count: i64,
    counts: FxHashMap<String, i64>,
    hll: HyperLogLog,
    max_tracked_values: usize,
    /// Lower bound on the smallest count currently in `counts`. Tracked counts only ever grow, so a
    /// stale value stays a valid lower bound. Lets `track_value` reject candidates that cannot
    /// possibly evict anything without paying for a linear scan of `counts`.
    min_count_hint: i64,
    approximate: bool,
    log_cardinality_cap: bool,
}

impl FieldCountState {
    fn new(stream_name: String, field_name: String, max_field_statistics: usize) -> Self {
        Self::new_with_logging(stream_name, field_name, max_field_statistics, true)
    }

    fn new_with_logging(
        stream_name: String,
        field_name: String,
        max_field_statistics: usize,
        log_cardinality_cap: bool,
    ) -> Self {
        Self {
            stream_name,
            field_name,
            total_count: 0,
            counts: FxHashMap::default(),
            hll: HyperLogLog::new(),
            max_tracked_values: tracked_distinct_value_limit(max_field_statistics),
            min_count_hint: i64::MAX,
            approximate: false,
            log_cardinality_cap,
        }
    }

    #[cfg(test)]
    fn merge_counts(&mut self, counts: HashMap<String, i64>) {
        for (value, count) in counts {
            self.hll.add(&value);
            self.total_count += count;
            self.track_value(Cow::Owned(value), count);
        }
    }

    fn track_value(&mut self, value: Cow<'_, str>, count: i64) {
        if let Some(existing_count) = self.counts.get_mut(value.as_ref()) {
            *existing_count += count;
            return;
        }

        if self.counts.len() < self.max_tracked_values {
            self.min_count_hint = self.min_count_hint.min(count);
            self.counts.insert(value.into_owned(), count);
            return;
        }

        self.mark_approximate();

        // `min_count_hint` is a lower bound on the smallest tracked count, so a candidate that
        // cannot beat the hint cannot beat the real minimum either. This short-circuits the common
        // high-cardinality case (every row a fresh value with count 1) before the linear scan.
        if count <= self.min_count_hint {
            return;
        }

        if let Some((min_value, min_count)) = self.current_min_value() {
            // Every retained entry has a count >= the evicted minimum, and the inserted candidate
            // is strictly greater, so the old minimum remains a valid lower bound.
            self.min_count_hint = min_count;
            if count > min_count {
                self.counts.remove(&min_value);
                self.counts.insert(value.into_owned(), count);
            }
        }
    }

    fn mark_approximate(&mut self) {
        if !self.approximate {
            self.approximate = true;
            if self.log_cardinality_cap {
                debug!(
                    "Field stats cardinality cap reached for stream {} field {}. Tracking bounded top-value candidates with max_tracked_values={}",
                    self.stream_name, self.field_name, self.max_tracked_values
                );
            }
        }
    }

    fn current_min_value(&self) -> Option<(String, i64)> {
        self.counts
            .iter()
            .min_by(|(left_value, left_count), (right_value, right_count)| {
                left_count
                    .cmp(right_count)
                    .then_with(|| right_value.cmp(left_value))
            })
            .map(|(value, count)| (value.clone(), *count))
    }

    fn distinct_count(&self) -> i64 {
        if self.approximate {
            (self.hll.estimate().round() as i64).max(self.counts.len() as i64)
        } else {
            self.counts.len() as i64
        }
    }

    fn into_distinct_stats(self, max_field_statistics: usize) -> Vec<DistinctStat> {
        let mut distinct_stats = self
            .counts
            .into_iter()
            .map(|(distinct_value, count)| DistinctStat {
                distinct_value,
                count,
            })
            .collect::<Vec<_>>();
        let compare = |left: &DistinctStat, right: &DistinctStat| {
            right
                .count
                .cmp(&left.count)
                .then_with(|| left.distinct_value.cmp(&right.distinct_value))
        };
        if max_field_statistics < distinct_stats.len() {
            if max_field_statistics == 0 {
                distinct_stats.clear();
                return distinct_stats;
            }
            distinct_stats.select_nth_unstable_by(max_field_statistics, compare);
            distinct_stats.truncate(max_field_statistics);
        }
        distinct_stats.sort_by(compare);
        distinct_stats
    }
}

fn tracked_distinct_value_limit(max_field_statistics: usize) -> usize {
    max_field_statistics.clamp(
        MIN_TRACKED_DISTINCT_VALUES_PER_FIELD,
        MAX_TRACKED_DISTINCT_VALUES_PER_FIELD,
    )
}

#[derive(Debug)]
struct HyperLogLog {
    registers: Vec<u8>,
}

impl HyperLogLog {
    fn new() -> Self {
        Self {
            registers: vec![0; HLL_REGISTER_COUNT],
        }
    }

    fn add(&mut self, value: &str) {
        let hash = hash_field_value(value);
        let register_index = (hash >> (u64::BITS - HLL_PRECISION_BITS)) as usize;
        let rank = ((hash << HLL_PRECISION_BITS).leading_zeros() + 1)
            .min(u64::BITS - HLL_PRECISION_BITS + 1) as u8;
        self.registers[register_index] = self.registers[register_index].max(rank);
    }

    fn estimate(&self) -> f64 {
        let register_count = HLL_REGISTER_COUNT as f64;
        let zero_registers = self
            .registers
            .iter()
            .filter(|register| **register == 0)
            .count();
        let harmonic_sum = self
            .registers
            .iter()
            .map(|register| 2_f64.powi(-(*register as i32)))
            .sum::<f64>();
        let raw_estimate = hll_alpha(register_count) * register_count.powi(2) / harmonic_sum;

        if raw_estimate <= 2.5 * register_count && zero_registers > 0 {
            register_count * (register_count / zero_registers as f64).ln()
        } else {
            raw_estimate
        }
    }
}

fn hll_alpha(register_count: f64) -> f64 {
    match HLL_REGISTER_COUNT {
        16 => 0.673,
        32 => 0.697,
        64 => 0.709,
        _ => 0.7213 / (1.0 + 1.079 / register_count),
    }
}

fn hash_field_value(value: &str) -> u64 {
    xxhash_rust::xxh3::xxh3_64(value.as_bytes())
}

/// Appends one Arrow value to a reusable buffer.
fn format_arrow_value_into(array: &dyn Array, idx: usize, output: &mut String) {
    if array.is_null(idx) {
        output.push_str(NULL_VALUE);
        return;
    }

    macro_rules! write_downcast {
        ($ty:ty, $body:expr) => {{
            if let Some(array) = array.as_any().downcast_ref::<$ty>() {
                $body(array);
            } else {
                warn!(
                    "Expected {} for {:?}, but found {:?}",
                    stringify!($ty),
                    array.data_type(),
                    array.data_type()
                );
                output.push_str("UNSUPPORTED");
            }
        }};
    }

    match array.data_type() {
        DataType::Utf8 => write_downcast!(StringArray, |array: &StringArray| {
            output.push_str(array.value(idx));
        }),
        DataType::Utf8View => write_downcast!(StringViewArray, |array: &StringViewArray| {
            output.push_str(array.value(idx));
        }),
        DataType::Binary => write_downcast!(BinaryArray, |array: &BinaryArray| {
            output.push_str(String::from_utf8_lossy(array.value(idx)).as_ref());
        }),
        DataType::BinaryView => write_downcast!(BinaryViewArray, |array: &BinaryViewArray| {
            output.push_str(String::from_utf8_lossy(array.value(idx)).as_ref());
        }),
        DataType::Int64 => write_downcast!(Int64Array, |array: &Int64Array| {
            let _ = write!(output, "{}", array.value(idx));
        }),
        DataType::Int32 => write_downcast!(
            arrow_array::Int32Array,
            |array: &arrow_array::Int32Array| {
                let _ = write!(output, "{}", array.value(idx));
            }
        ),
        DataType::Int16 => write_downcast!(
            arrow_array::Int16Array,
            |array: &arrow_array::Int16Array| {
                let _ = write!(output, "{}", array.value(idx));
            }
        ),
        DataType::Int8 => {
            write_downcast!(arrow_array::Int8Array, |array: &arrow_array::Int8Array| {
                let _ = write!(output, "{}", array.value(idx));
            })
        }
        DataType::UInt64 => write_downcast!(
            arrow_array::UInt64Array,
            |array: &arrow_array::UInt64Array| {
                let _ = write!(output, "{}", array.value(idx));
            }
        ),
        DataType::UInt32 => write_downcast!(
            arrow_array::UInt32Array,
            |array: &arrow_array::UInt32Array| {
                let _ = write!(output, "{}", array.value(idx));
            }
        ),
        DataType::UInt16 => write_downcast!(
            arrow_array::UInt16Array,
            |array: &arrow_array::UInt16Array| {
                let _ = write!(output, "{}", array.value(idx));
            }
        ),
        DataType::UInt8 => write_downcast!(
            arrow_array::UInt8Array,
            |array: &arrow_array::UInt8Array| {
                let _ = write!(output, "{}", array.value(idx));
            }
        ),
        DataType::Float64 => write_downcast!(Float64Array, |array: &Float64Array| {
            let _ = write!(output, "{}", array.value(idx));
        }),
        DataType::Float32 => write_downcast!(
            arrow_array::Float32Array,
            |array: &arrow_array::Float32Array| {
                let _ = write!(output, "{}", array.value(idx));
            }
        ),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            write_downcast!(
                TimestampMillisecondArray,
                |array: &TimestampMillisecondArray| {
                    if let Some(timestamp) =
                        chrono::DateTime::from_timestamp_millis(array.value(idx))
                    {
                        let _ = write!(
                            output,
                            "{}",
                            timestamp.naive_utc().format("%Y-%m-%dT%H:%M:%S%.3f")
                        );
                    } else {
                        output.push_str("INVALID_TIMESTAMP");
                    }
                }
            );
        }
        DataType::Date32 => write_downcast!(Date32Array, |array: &Date32Array| {
            let _ = write!(output, "{}", array.value(idx));
        }),
        DataType::Boolean => write_downcast!(BooleanArray, |array: &BooleanArray| {
            output.push_str(if array.value(idx) { "true" } else { "false" });
        }),
        DataType::List(_field) => {
            write_downcast!(
                arrow_array::ListArray,
                |list_array: &arrow_array::ListArray| {
                    let child_array = list_array.values();
                    let offsets = list_array.value_offsets();
                    let start = offsets[idx] as usize;
                    let end = offsets[idx + 1] as usize;
                    output.push('[');
                    for index in start..end {
                        if index > start {
                            output.push_str(", ");
                        }
                        format_arrow_value_into(child_array.as_ref(), index, output);
                    }
                    output.push(']');
                }
            );
        }
        DataType::LargeList(_field) => {
            write_downcast!(LargeListArray, |list_array: &LargeListArray| {
                let child_array = list_array.values();
                let offsets = list_array.value_offsets();
                let start = offsets[idx] as usize;
                let end = offsets[idx + 1] as usize;
                output.push('[');
                for index in start..end {
                    if index > start {
                        output.push_str(", ");
                    }
                    format_arrow_value_into(child_array.as_ref(), index, output);
                }
                output.push(']');
            });
        }
        DataType::Null => output.push_str(NULL_VALUE),
        _ => {
            warn!(
                "Unsupported array type for statistics: {:?}",
                array.data_type()
            );
            output.push_str("UNSUPPORTED");
        }
    }
}

#[inline(always)]
pub fn extract_datetime_from_parquet_path_regex(
    parquet_path: &Path,
) -> Result<DateTime<Utc>, Box<dyn std::error::Error>> {
    let filename = parquet_path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or("Invalid filename")?;

    // Regex to match date=YYYY-MM-DD.hour=HH.minute=MM pattern
    let re = Regex::new(r"date=(\d{4}-\d{2}-\d{2})\.hour=(\d{1,2})\.minute=(\d{1,2})")?;

    if let Some(captures) = re.captures(filename) {
        let date = &captures[1];
        let hour = &captures[2];
        let minute = &captures[3];

        // Create datetime string
        let datetime_str = format!("{} {}:{}:00", date, hour, minute);

        // Parse the datetime
        let naive_dt = NaiveDateTime::parse_from_str(&datetime_str, "%Y-%m-%d %H:%M:%S")?;
        let datetime = DateTime::<Utc>::from_naive_utc_and_offset(naive_dt, Utc);

        Ok(datetime)
    } else {
        Err("Could not parse datetime from filename".into())
    }
}

/// Request for stats, received from API/SQL query.
#[derive(Debug, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct DataSetStatsRequest {
    /// Name of the stream to get stats for
    pub dataset_name: String,
    /// Included start time for stats query
    pub start_time: String,
    /// Excluded end time for stats query
    pub end_time: String,
    /// Fields list to fetch stats for
    /// If empty, stats for all fields will be returned
    #[serde(default)]
    pub fields: Vec<String>,
    /// Offset for pagination of distinct values (default: 0)
    pub offset: Option<u64>,
    /// Limit for number of distinct values per field (default: 5)
    pub limit: Option<u64>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct FieldStats {
    field_count: f64,
    distinct_count: f64,
    distinct_values: IndexMap<String, f64>,
}

#[derive(Serialize, Deserialize)]
pub struct QueryRow {
    field_name: String,
    field_count: f64,
    distinct_count: f64,
    distinct_value: String,
    distinct_value_count: f64,
}

fn is_dataset_stats_schema_ready(schema: &Schema) -> bool {
    DATASET_STATS_QUERY_FIELDS
        .iter()
        .all(|field| schema.field_with_name(field).is_ok())
}

async fn is_dataset_stats_stream_ready(tenant_id: &Option<String>) -> Result<bool, QueryError> {
    let schema_is_ready = || {
        PARSEABLE
            .get_stream(DATASET_STATS_STREAM_NAME, tenant_id)
            .is_ok_and(|stream| is_dataset_stats_schema_ready(&stream.get_schema()))
    };

    if schema_is_ready() {
        return Ok(true);
    }

    let stream_exists = PARSEABLE
        .create_stream_and_schema_from_storage(DATASET_STATS_STREAM_NAME, tenant_id)
        .await
        .map_err(|error| QueryError::Anyhow(error.into()))?;

    Ok(stream_exists && schema_is_ready())
}

/// API handler to get the field stats for a dataset
/// If `fields` is empty, stats for all fields will be returned
/// If `fields` is provided, stats for those fields will be returned
pub async fn get_dataset_stats(
    req: HttpRequest,
    dataset_stats_request: Json<DataSetStatsRequest>,
) -> Result<impl Responder, QueryError> {
    let offset = dataset_stats_request.offset.unwrap_or(0);
    let limit = dataset_stats_request.limit.unwrap_or(5);
    let tenant_id = get_tenant_id_from_request(&req);

    // The pstats stream may be absent when statistics collection is disabled or before the
    // first parquet file is processed. Until then, field statistics are unavailable rather
    // than an invalid query. Query and Prism modes may load an existing pstats stream here.
    if matches!(
        PARSEABLE.options.mode,
        Mode::All | Mode::Query | Mode::Prism
    ) && (!PARSEABLE.options.collect_dataset_stats
        || !is_dataset_stats_stream_ready(&tenant_id).await?)
    {
        return Ok(HttpResponse::Ok().json(HashMap::<String, FieldStats>::new()));
    }

    let sql = if dataset_stats_request.fields.is_empty() {
        build_stats_sql(&dataset_stats_request.dataset_name, None, offset, limit)
    } else {
        build_stats_sql(
            &dataset_stats_request.dataset_name,
            Some(&dataset_stats_request.fields),
            offset,
            limit,
        )
    };

    // create query request
    let query_request = Query {
        query: sql,
        start_time: dataset_stats_request.start_time.clone(),
        end_time: dataset_stats_request.end_time.clone(),
        filter_tags: None,
        fields: false,
        streaming: false,
        send_null: false,
    };

    let rows: Vec<QueryRow> = match &PARSEABLE.options.mode {
        Mode::Query | Mode::All => {
            let response = query(req, query_request).await?;
            let body_bytes = response.into_body().try_into_bytes().map_err(|_| {
                QueryError::CustomError("error in converting response to bytes".to_string())
            })?;

            let body_str = std::str::from_utf8(&body_bytes).map_err(|_| {
                QueryError::CustomError("error in converting response bytes to string".to_string())
            })?;
            serde_json::from_str(body_str).map_err(|e| QueryError::CustomError(e.to_string()))?
        }
        Mode::Prism => {
            let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
            let auth = if let Some((_, hash)) = CLUSTER_SECRET.get() {
                let mut map = actix_web::http::header::HeaderMap::new();
                if let Some(header) = TENANT_METADATA.get_global_query_auth(tenant) {
                    map.insert(
                        HeaderName::from_static("authorization"),
                        HeaderValue::from_str(&header).unwrap(),
                    );
                }
                let userid = get_user_from_request(&req).unwrap();
                map.insert(
                    HeaderName::from_static(CLUSTER_SECRET_HEADER),
                    HeaderValue::from_str(hash).unwrap(),
                );
                map.insert(
                    HeaderName::from_static("intra-cluster-tenant"),
                    HeaderValue::from_str(tenant).unwrap(),
                );
                map.insert(
                    HeaderName::from_static("intra-cluster-userid"),
                    HeaderValue::from_str(&userid).unwrap(),
                );
                Some(map)
            } else {
                let auth = create_intracluster_auth_headermap(
                    req.headers(),
                    "",
                    &get_user_from_request(&req).unwrap(),
                );
                let mut map = HeaderMap::new();

                for (key, value) in auth.iter() {
                    if let Ok(name) = HeaderName::from_bytes(key.as_str().as_bytes())
                        && let Ok(val) = HeaderValue::from_bytes(value.as_bytes())
                    {
                        map.insert(name, val);
                    }
                }
                Some(map)
            };

            let response = match send_query_request(auth, &query_request, &tenant_id).await {
                Ok((query_response, _)) => query_response,
                Err(err) => {
                    error!("{:?}", err);
                    return Err(err);
                }
            };
            serde_json::from_value(response).map_err(|e| QueryError::CustomError(e.to_string()))?
        }
        _ => {
            return Err(QueryError::CustomError(
                "Dataset Stats not allowed on this server mode".into(),
            ));
        }
    };

    let field_stats = transform_query_results(rows)?;
    let response = HttpResponse::Ok().json(field_stats);

    Ok(response)
}

pub fn transform_query_results(
    rows: Vec<QueryRow>,
) -> Result<HashMap<String, FieldStats>, QueryError> {
    let mut field_map: HashMap<String, FieldStats> = HashMap::new();

    for row in rows {
        let field_stats = field_map
            .entry(row.field_name.clone())
            .or_insert_with(|| FieldStats {
                field_count: row.field_count,
                distinct_count: row.distinct_count,
                distinct_values: IndexMap::new(),
            });

        field_stats
            .distinct_values
            .insert(row.distinct_value, row.distinct_value_count);
    }

    //sort field_stats distinct_values by distinct_value_count in descending order
    for field_stats in field_map.values_mut() {
        field_stats.distinct_values.sort_by(|_k1, v1, _k2, v2| {
            v2.partial_cmp(v1).unwrap_or(std::cmp::Ordering::Equal) // Descending order
        });
    }

    Ok(field_map)
}

/// Builds the SQL query to get field stats for a dataset.
/// If `fields` is `None`, stats for all fields will be returned.
/// If `fields` is `Some`, stats for those fields will be returned.
/// `offset` and `limit` control pagination of distinct values per field.
pub fn build_stats_sql(
    dataset_name: &str,
    fields: Option<&[String]>,
    offset: u64,
    limit: u64,
) -> String {
    let fields_filter = if let Some(fields) = fields {
        if !fields.is_empty() {
            let quoted_fields: Vec<String> = fields
                .iter()
                .map(|f| format!("'{}'", f.replace('\'', "''")))
                .collect();
            format!(
                "AND  field_stats_field_name IN ({})",
                quoted_fields.join(", ")
            )
        } else {
            String::default()
        }
    } else {
        String::default()
    };
    let dataset_name = dataset_name.replace('"', "\"\"");

    // Calculate the row number range based on offset and limit
    let rn_start = offset;
    let rn_end = offset + limit;

    format!(
        "WITH
  ranked_values AS (
    SELECT
      field_name,
      distinct_value,
      SUM(distinct_value_count) AS distinct_value_count,
      ROW_NUMBER() OVER (
        PARTITION BY
          field_name
        ORDER BY
          SUM(distinct_value_count) DESC,
          distinct_value ASC
      ) AS rn
    FROM
      (
        SELECT
          field_stats_field_name AS field_name,
          field_stats_distinct_stats_distinct_value AS distinct_value,
          stats_id,
          MAX(field_stats_distinct_stats_count) AS distinct_value_count
        FROM
          {DATASET_STATS_STREAM_NAME}
        WHERE
          dataset_name = '{dataset_name}'
          AND field_stats_distinct_stats_distinct_value IS NOT NULL
          {fields_filter}
        GROUP BY
          field_stats_field_name,
          field_stats_distinct_stats_distinct_value,
          stats_id
      ) deduplicated_values
    GROUP BY
      field_name,
      distinct_value
  ),
  top_values AS (
    SELECT
      *
    FROM
      ranked_values
    WHERE
      rn > {rn_start}
      AND rn <= {rn_end}
  ),
  field_distincts AS (
    SELECT
      field_name,
      COUNT(*) AS total_distinct_count
    FROM
      ranked_values
    GROUP BY
      field_name
  ),
  field_totals AS (
    SELECT
      field_stats_field_name,
      SUM(field_count) AS total_field_count
    FROM
      (
        SELECT
          field_stats_field_name,
          stats_id,
          MAX(field_stats_count) AS field_count
        FROM
          {DATASET_STATS_STREAM_NAME}
        WHERE
          dataset_name = '{dataset_name}'
          {fields_filter}
        GROUP BY
          field_stats_field_name,
          stats_id
      ) field_file_totals
    GROUP BY
      field_stats_field_name
  )
SELECT
  tv.field_name,
  ft.total_field_count AS field_count,
  fd.total_distinct_count AS distinct_count,
  tv.distinct_value,
  tv.distinct_value_count
FROM
  top_values tv
  JOIN field_totals ft ON tv.field_name = ft.field_stats_field_name
  JOIN field_distincts fd ON tv.field_name = fd.field_name
ORDER BY
  tv.field_name,
  tv.distinct_value_count DESC"
    )
}
#[cfg(test)]
mod tests {
    use std::{collections::HashMap, fs::OpenOptions, path::Path, sync::Arc};

    use arrow::buffer::OffsetBuffer;
    use arrow_array::types::Int64Type;
    use arrow_array::{
        Array, BooleanArray, Float64Array, Int64Array, ListArray, RecordBatch, StringArray,
        StringViewArray, StructArray, TimestampMillisecondArray,
    };
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
    use temp_dir::TempDir;

    use crate::parseable::data_format::DataFormat;
    use crate::parseable::data_format::parquet_data_format::ParquetDataFormat;
    use crate::storage::field_stats::{
        DATASET_STATS_QUERY_FIELDS, FieldCountState, FieldLeafStats, FieldStatsAccumulator,
        NULL_VALUE, build_stats_sql, collect_all_field_stats, collect_array_values,
        field_stats_roots, is_dataset_stats_schema_ready,
    };

    #[test]
    fn preserved_nested_schema_exposes_scalar_leaf_targets() {
        let attributes = DataType::Struct(
            vec![
                Arc::new(Field::new("server.address", DataType::Utf8, true)),
                Arc::new(Field::new("server.port", DataType::Int64, true)),
            ]
            .into(),
        );
        let exemplars = DataType::List(Arc::new(Field::new(
            "item",
            DataType::Struct(vec![Arc::new(Field::new("trace_id", DataType::Utf8, true))].into()),
            true,
        )));
        let schema = Schema::new(vec![
            Field::new("attributes", attributes, true),
            Field::new("exemplars", exemplars, true),
        ]);

        let names = field_stats_roots("test_stream", &schema, 10, true)
            .into_iter()
            .flat_map(|root| root.leaves.into_iter().map(|leaf| leaf.name))
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            vec![
                "attributes/server.address",
                "attributes/server.port",
                "exemplars[]/trace_id"
            ]
        );
        assert_eq!(
            field_stats_roots("test_stream", &schema, 10, false)
                .into_iter()
                .flat_map(|root| root.leaves)
                .count(),
            2
        );
    }

    #[test]
    fn preserved_nested_schema_expands_lists_inside_structs() {
        let edge = DataType::Struct(
            vec![
                Arc::new(Field::new("source", DataType::Utf8, true)),
                Arc::new(Field::new("target", DataType::Utf8, true)),
                Arc::new(Field::new("weight", DataType::Float64, true)),
            ]
            .into(),
        );
        let topology = DataType::Struct(
            vec![Arc::new(Field::new(
                "edges",
                DataType::List(Arc::new(Field::new("item", edge, true))),
                true,
            ))]
            .into(),
        );
        let schema = Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(vec![Arc::new(Field::new("topology", topology, true))].into()),
            true,
        )]);

        let names = field_stats_roots("test_stream", &schema, 10, true)
            .into_iter()
            .flat_map(|root| root.leaves.into_iter().map(|leaf| leaf.name))
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            vec![
                "payload/topology/edges[]/source",
                "payload/topology/edges[]/target",
                "payload/topology/edges[]/weight",
            ]
        );
    }

    #[test]
    fn preserved_nested_values_share_traversal_and_keep_leaf_counts() {
        let address_field = Arc::new(Field::new("server.address", DataType::Utf8, true));
        let port_field = Arc::new(Field::new("server.port", DataType::Int64, true));
        let attributes = StructArray::from(vec![
            (
                Arc::clone(&address_field),
                Arc::new(StringArray::from(vec![Some("one"), Some("two"), None])) as Arc<dyn Array>,
            ),
            (
                Arc::clone(&port_field),
                Arc::new(Int64Array::from(vec![Some(1), Some(2), None])) as Arc<dyn Array>,
            ),
        ]);
        let numbers = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(vec![Some(1), Some(2)]),
            None,
            Some(Vec::<Option<i64>>::new()),
        ]);
        // Deliberately use different root and struct-child order in the target schema. Parquet
        // files do not have to share the metastore schema's positional ordering.
        let target_attributes = DataType::Struct(
            vec![
                Arc::new(Field::new("server.port", DataType::Int64, true)),
                Arc::new(Field::new("server.address", DataType::Utf8, true)),
            ]
            .into(),
        );
        let target_schema = Schema::new(vec![
            Field::new("attributes", target_attributes, true),
            Field::new("numbers", numbers.data_type().clone(), true),
        ]);
        let batch_schema = Arc::new(Schema::new(vec![
            Field::new("numbers", numbers.data_type().clone(), true),
            Field::new("attributes", attributes.data_type().clone(), true),
        ]));
        let batch =
            RecordBatch::try_new(batch_schema, vec![Arc::new(numbers), Arc::new(attributes)])
                .expect("valid nested batch");
        let mut accumulator = FieldStatsAccumulator::new("test_stream", &target_schema, 10, true);
        accumulator
            .consume_batches(Path::new("nested.parquet"), [Ok(batch)].into_iter(), None)
            .expect("nested batch should be counted");

        let stats = accumulator.finish();
        let counts = stats
            .into_iter()
            .map(|stat| (stat.field_name, (stat.count, stat.distinct_count)))
            .collect::<HashMap<_, _>>();
        assert_eq!(counts["attributes/server.address"], (3, 3));
        assert_eq!(counts["attributes/server.port"], (3, 3));
        // Two list items plus one NULL list; an empty list contributes no value.
        assert_eq!(counts["numbers[]"], (3, 3));
    }

    #[test]
    fn missing_nested_child_does_not_reuse_a_stale_position() {
        let target_struct = DataType::Struct(
            vec![
                Arc::new(Field::new("a", DataType::Utf8, true)),
                Arc::new(Field::new("b", DataType::Utf8, true)),
            ]
            .into(),
        );
        let target_schema = Schema::new(vec![Field::new("payload", target_struct, true)]);

        let a = Arc::new(Field::new("a", DataType::Utf8, true));
        let first_struct = StructArray::from(vec![(
            Arc::clone(&a),
            Arc::new(StringArray::from(vec![Some("first-a")])) as Arc<dyn Array>,
        )]);
        let first = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "payload",
                first_struct.data_type().clone(),
                true,
            )])),
            vec![Arc::new(first_struct)],
        )
        .unwrap();

        let b = Arc::new(Field::new("b", DataType::Utf8, true));
        let second_struct = StructArray::from(vec![
            (
                Arc::clone(&b),
                Arc::new(StringArray::from(vec![Some("second-b")])) as Arc<dyn Array>,
            ),
            (
                a,
                Arc::new(StringArray::from(vec![Some("second-a")])) as Arc<dyn Array>,
            ),
        ]);
        let second = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "payload",
                second_struct.data_type().clone(),
                true,
            )])),
            vec![Arc::new(second_struct)],
        )
        .unwrap();

        let mut accumulator = FieldStatsAccumulator::new("test_stream", &target_schema, 10, true);
        accumulator
            .consume_batches(
                Path::new("nested.parquet"),
                [Ok(first), Ok(second)].into_iter(),
                None,
            )
            .unwrap();
        let counts = accumulator
            .finish()
            .into_iter()
            .map(|stat| (stat.field_name, stat.count))
            .collect::<HashMap<_, _>>();
        assert_eq!(counts["payload/a"], 2);
        assert_eq!(counts["payload/b"], 1);
    }

    async fn create_test_parquet_with_data() -> (TempDir, std::path::PathBuf) {
        let temp_dir = TempDir::new().unwrap();
        let file_path = temp_dir.path().join("test_data.parquet");
        let schema = Arc::new(create_test_schema());

        // Create test data with various patterns
        let id_array = Int64Array::from(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
        let name_array = StringArray::from(vec![
            Some("Alice"),
            Some("Bob"),
            Some("Alice"),
            Some("Charlie"),
            Some("Alice"),
            Some("Bob"),
            Some("David"),
            None,
            Some("Eve"),
            Some("Frank"),
        ]);
        let score_array = Float64Array::from(vec![
            Some(95.5),
            Some(87.2),
            Some(95.5),
            Some(78.9),
            Some(92.1),
            Some(88.8),
            Some(91.0),
            None,
            Some(89.5),
            Some(94.2),
        ]);
        let active_array = BooleanArray::from(vec![
            Some(true),
            Some(false),
            Some(true),
            Some(true),
            Some(true),
            Some(false),
            Some(true),
            None, // null value
            Some(false),
            Some(true),
        ]);
        let timestamp_array = TimestampMillisecondArray::from(vec![
            Some(1640995200000),
            Some(1640995260000),
            Some(1640995200000),
            Some(1640995320000),
            Some(1640995380000),
            Some(1640995440000),
            Some(1640995500000),
            None,
            Some(1640995560000),
            Some(1640995620000),
        ]);
        // Field with single value (all same)
        let single_value_array = StringArray::from(vec![
            Some("constant"),
            Some("constant"),
            Some("constant"),
            Some("constant"),
            Some("constant"),
            Some("constant"),
            Some("constant"),
            Some("constant"),
            Some("constant"),
            Some("constant"),
        ]);

        // Create List<Int64> field
        let int_list_data = Int64Array::from(vec![
            1, 2, 3, 4, 5, 1, 2, 3, 6, 7, 8, 9, 1, 4, 5, 10, 11, 12, 13, 14, 1, 2, 12, 13, 14, 1, 2,
        ]);
        let int_list_offsets =
            OffsetBuffer::new(vec![0, 3, 5, 8, 12, 13, 15, 17, 17, 20, 22].into());
        let int_list_field = Arc::new(Field::new("item", DataType::Int64, false));
        let int_list_array = ListArray::new(
            int_list_field,
            int_list_offsets,
            Arc::new(int_list_data),
            None,
        );

        // Create List<Float64> field
        let float_list_data = Float64Array::from(vec![
            1.1, 2.2, 3.3, 4.4, 5.5, 1.1, 2.2, 6.6, 7.7, 8.8, 9.9, 3.3, 4.4, 5.5, 10.0, 11.1, 12.2,
            13.3,
        ]);
        let float_list_offsets =
            OffsetBuffer::new(vec![0, 2, 5, 7, 8, 11, 14, 15, 15, 17, 18].into());
        let float_list_field = Arc::new(Field::new("item", DataType::Float64, false));
        let float_list_array = ListArray::new(
            float_list_field,
            float_list_offsets,
            Arc::new(float_list_data),
            None,
        );

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(id_array),
                Arc::new(name_array),
                Arc::new(score_array),
                Arc::new(active_array),
                Arc::new(timestamp_array),
                Arc::new(single_value_array),
                Arc::new(int_list_array),
                Arc::new(float_list_array),
            ],
        )
        .unwrap();
        let props = WriterProperties::new();
        let mut parquet_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(file_path.clone())
            .unwrap();
        let mut writer =
            ArrowWriter::try_new(&mut parquet_file, schema.clone(), Some(props.clone())).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        (temp_dir, file_path)
    }

    fn create_test_schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
            Field::new("active", DataType::Boolean, true),
            Field::new(
                "created_at",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("single_value", DataType::Utf8, true),
            Field::new_list(
                "int_list",
                Arc::new(Field::new("item", DataType::Int64, false)),
                true,
            ),
            Field::new_list(
                "float_list",
                Arc::new(Field::new("item", DataType::Float64, false)),
                true,
            ),
        ])
    }

    fn create_dataset_stats_query_schema() -> Arc<Schema> {
        Arc::new(Schema::new(
            DATASET_STATS_QUERY_FIELDS
                .iter()
                .map(|name| Field::new(*name, DataType::Utf8, true))
                .collect::<Vec<_>>(),
        ))
    }

    #[test]
    fn test_build_stats_sql_uses_file_ids_and_deduped_distinct_values() {
        let sql = build_stats_sql(
            "astronomy-shop-logs",
            Some(&["p_log_category".to_string()]),
            0,
            5,
        );

        assert!(sql.contains("COUNT(*) AS total_distinct_count"));
        assert!(sql.contains("stats_id"));
        assert!(sql.contains("MAX(field_stats_count) AS field_count"));
        assert!(sql.contains("MAX(field_stats_distinct_stats_count) AS distinct_value_count"));
        assert!(sql.contains("SUM(field_count) AS total_field_count"));
        assert!(sql.contains("AND field_stats_distinct_stats_distinct_value IS NOT NULL"));
        assert!(sql.contains("field_stats_field_name IN ('p_log_category')"));
        assert!(sql.contains("fd.total_distinct_count AS distinct_count"));
        assert!(!sql.contains("stats_id,\n          p_timestamp"));
        assert!(!sql.contains("SUM(field_stats_distinct_stats_count) AS total_field_count"));
        assert!(!sql.contains("SUM(field_stats_distinct_count)"));
    }

    #[test]
    fn test_dataset_stats_schema_readiness() {
        assert!(!is_dataset_stats_schema_ready(&Schema::empty()));

        let ready_schema = create_dataset_stats_query_schema();
        assert!(is_dataset_stats_schema_ready(&ready_schema));

        let incomplete_schema = Schema::new(
            DATASET_STATS_QUERY_FIELDS
                .iter()
                .filter(|name| **name != "stats_id")
                .map(|name| Field::new(*name, DataType::Utf8, true))
                .collect::<Vec<_>>(),
        );
        assert!(!is_dataset_stats_schema_ready(&incomplete_schema));
    }

    #[tokio::test]
    async fn test_collect_all_field_stats_from_parquet_single_pass() {
        let (_temp_dir, parquet_path) = create_test_parquet_with_data().await;
        let schema = create_test_schema();

        let field_stats = collect_all_field_stats(
            "test_stream",
            &parquet_path,
            &schema,
            50,
            Arc::new(ParquetDataFormat),
        )
        .await
        .unwrap();
        let name_stats = field_stats
            .iter()
            .find(|stats| stats.field_name == "name")
            .unwrap();
        assert_eq!(name_stats.count, 10);
        assert_eq!(name_stats.distinct_count, 7);
        assert_eq!(name_stats.distinct_stats[0].distinct_value, "Alice");
        assert_eq!(name_stats.distinct_stats[0].count, 3);
        assert!(
            name_stats
                .distinct_stats
                .iter()
                .any(|stat| stat.distinct_value == "NULL" && stat.count == 1)
        );

        let active_stats = field_stats
            .iter()
            .find(|stats| stats.field_name == "active")
            .unwrap();
        assert_eq!(active_stats.count, 10);
        assert_eq!(active_stats.distinct_count, 3);
        assert_eq!(active_stats.distinct_stats[0].distinct_value, "true");
        assert_eq!(active_stats.distinct_stats[0].count, 6);

        let int_list_stats = field_stats
            .iter()
            .find(|stats| stats.field_name == "int_list")
            .unwrap();
        assert_eq!(int_list_stats.count, 10);
        assert_eq!(int_list_stats.distinct_count, 8);
        assert!(
            int_list_stats
                .distinct_stats
                .iter()
                .any(|stat| stat.distinct_value == "[]" && stat.count == 1)
        );
    }

    #[tokio::test]
    async fn field_stats_accumulator_merges_sequential_files() {
        let (_temp_dir, parquet_path) = create_test_parquet_with_data().await;
        let schema = create_test_schema();
        let mut accumulator = FieldStatsAccumulator::new("test_stream", &schema, 50, false);

        for _ in 0..2 {
            let reader = ParquetDataFormat.field_stats_reader(&parquet_path).unwrap();
            accumulator
                .consume_batches(
                    &parquet_path,
                    reader.map(|batch| batch.map_err(|error| error.to_string())),
                    None,
                )
                .unwrap();
        }

        let field_stats = accumulator.finish();
        let name_stats = field_stats
            .iter()
            .find(|stats| stats.field_name == "name")
            .unwrap();
        assert_eq!(name_stats.count, 20);
        assert_eq!(name_stats.distinct_count, 7);
        assert_eq!(name_stats.distinct_stats[0].distinct_value, "Alice");
        assert_eq!(name_stats.distinct_stats[0].count, 6);
    }

    #[test]
    fn test_field_count_state_caps_high_cardinality_values() {
        let mut state =
            FieldCountState::new("test_stream".to_string(), "request_id".to_string(), 2);
        state.max_tracked_values = 8;

        for index in 0..100 {
            let mut counts = HashMap::new();
            counts.insert(format!("uuid-{index}"), 1);
            state.merge_counts(counts);
        }

        assert!(state.approximate);
        assert_eq!(state.total_count, 100);
        assert_eq!(state.counts.len(), 8);
        assert!(state.distinct_count() > 80);
        assert_eq!(state.into_distinct_stats(50).len(), 8);
    }

    #[test]
    fn test_field_count_state_only_evicts_for_stronger_candidate() {
        let mut state = FieldCountState::new("test_stream".to_string(), "status".to_string(), 3);
        state.max_tracked_values = 3;

        let mut initial_counts = HashMap::new();
        initial_counts.insert("A".to_string(), 100);
        initial_counts.insert("B".to_string(), 50);
        initial_counts.insert("C".to_string(), 30);
        state.merge_counts(initial_counts);

        let mut weak_candidate = HashMap::new();
        weak_candidate.insert("D".to_string(), 1);
        state.merge_counts(weak_candidate);

        assert!(state.counts.contains_key("C"));
        assert!(!state.counts.contains_key("D"));

        let mut strong_candidate = HashMap::new();
        strong_candidate.insert("E".to_string(), 31);
        state.merge_counts(strong_candidate);

        assert!(!state.counts.contains_key("C"));
        assert!(state.counts.contains_key("E"));
    }

    /// `track_value` skips the linear minimum scan when a candidate cannot beat `min_count_hint`.
    /// The hint is only a lower bound, so it must never reject a candidate that would really evict:
    /// here the tracked minimum climbs above the hint before the candidates arrive.
    #[test]
    fn test_field_count_state_eviction_survives_stale_min_hint() {
        let mut state = FieldCountState::new("test_stream".to_string(), "status".to_string(), 3);
        state.max_tracked_values = 3;

        for (value, count) in [("A", 1), ("B", 2), ("C", 3)] {
            state.merge_counts(HashMap::from([(value.to_string(), count)]));
        }
        // Grow the smallest tracked value so the real minimum (B = 2) exceeds the hint (1).
        state.merge_counts(HashMap::from([("A".to_string(), 9)]));
        assert_eq!(state.counts.get("A"), Some(&10));

        // Ties with the real minimum must not evict.
        state.merge_counts(HashMap::from([("D".to_string(), 2)]));
        assert!(!state.counts.contains_key("D"));
        assert!(state.counts.contains_key("B"));

        // A candidate above the real minimum must still evict, despite the stale hint.
        state.merge_counts(HashMap::from([("E".to_string(), 3)]));
        assert!(!state.counts.contains_key("B"));
        assert_eq!(state.counts.get("E"), Some(&3));
        assert_eq!(state.counts.len(), 3);
    }

    /// The `Utf8`/`Utf8View` fast paths in `collect_array_values` bypass formatting, so
    /// they must agree with it on both real values and nulls.
    #[test]
    fn test_collect_array_values_string_fast_path_matches_generic_path() {
        let values = vec![Some("alpha"), Some("beta"), None, Some("alpha")];
        let utf8: Arc<dyn Array> = Arc::new(StringArray::from(values.clone()));
        let utf8_view: Arc<dyn Array> = Arc::new(StringViewArray::from(values));

        for (name, array) in [("utf8", utf8), ("utf8_view", utf8_view)] {
            let mut leaf = FieldLeafStats::new("test_stream", name.to_owned(), 10);
            collect_array_values(&array, &mut leaf);
            leaf.finish_batch();
            let state = leaf.total;

            assert_eq!(state.total_count, 4, "{name}");
            assert_eq!(state.counts.get("alpha"), Some(&2), "{name}");
            assert_eq!(state.counts.get("beta"), Some(&1), "{name}");
            assert_eq!(state.counts.get(NULL_VALUE), Some(&1), "{name}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn bench_field_stats_high_cardinality() {
        use std::time::Instant;

        const ROWS: usize = 200_000;
        const HIGH_CARD_FIELDS: usize = 10;
        const LOW_CARD_FIELDS: usize = 10;

        let mut fields = Vec::new();
        for i in 0..HIGH_CARD_FIELDS {
            fields.push(Field::new(format!("trace_id_{i}"), DataType::Utf8, true));
        }
        for i in 0..LOW_CARD_FIELDS {
            fields.push(Field::new(format!("severity_{i}"), DataType::Utf8, true));
        }
        let schema = Arc::new(Schema::new(fields));

        let mut columns: Vec<Arc<dyn Array>> = Vec::new();
        for f in 0..HIGH_CARD_FIELDS {
            let vals: Vec<String> = (0..ROWS)
                .map(|r| format!("7f3a9c2e1b8d4f6a{f:02}{r:010}"))
                .collect();
            columns.push(Arc::new(StringArray::from(vals)));
        }
        for f in 0..LOW_CARD_FIELDS {
            let vals: Vec<String> = (0..ROWS).map(|r| format!("sev-{f}-{}", r % 8)).collect();
            columns.push(Arc::new(StringArray::from(vals)));
        }

        let batch = RecordBatch::try_new(schema.clone(), columns).expect("valid batch");
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("bench.parquet");
        let file = std::fs::File::create(&path).unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(100_000))
            .build();
        let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        // warmup
        let stats_for =
            |path| collect_all_field_stats("bench", path, &schema, 50, Arc::new(ParquetDataFormat));
        let _ = stats_for(&path).await.unwrap();

        let started = Instant::now();
        let runs = 3;
        for _ in 0..runs {
            let stats = stats_for(&path).await.unwrap();
            assert_eq!(stats.len(), HIGH_CARD_FIELDS + LOW_CARD_FIELDS);
        }
        let per_run = started.elapsed() / runs;
        println!(
            "BENCH rows={ROWS} fields={} per_run={:?} rows_per_sec={:.0}",
            HIGH_CARD_FIELDS + LOW_CARD_FIELDS,
            per_run,
            ROWS as f64 / per_run.as_secs_f64()
        );
    }
}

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

use crate::event::USER_AGENT_KEY;
use crate::event::format::EventFormat;
use crate::event::format::LogSource;
use crate::event::format::LogSourceEntry;
use crate::event::format::json;
use crate::handlers::TelemetryType;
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
use arrow_array::BinaryArray;
use arrow_array::BinaryViewArray;
use arrow_array::BooleanArray;
use arrow_array::Date32Array;
use arrow_array::Float64Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_array::StringViewArray;
use arrow_array::TimestampMillisecondArray;
use arrow_schema::DataType;
use arrow_schema::Schema;
use arrow_schema::TimeUnit;
use chrono::DateTime;
use chrono::NaiveDateTime;
use chrono::Utc;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::prelude::SessionContext;
use futures_util::StreamExt;
use indexmap::IndexMap;
use once_cell::sync::Lazy;
#[cfg(test)]
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rayon::prelude::*;
use rayon::{ThreadPool, ThreadPoolBuilder};
use regex::Regex;
use rustc_hash::FxHashMap;
use serde::Deserialize;
use serde::Serialize;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
#[cfg(test)]
use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;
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

#[derive(Serialize, Debug)]
struct DistinctStat {
    distinct_value: String,
    count: i64,
}

#[derive(Serialize, Debug)]
struct FieldStat {
    field_name: String,
    count: i64,
    distinct_count: i64,
    distinct_stats: Vec<DistinctStat>,
}

#[derive(Serialize, Debug)]
struct DatasetStats {
    dataset_name: String,
    stats_id: String,
    field_stats: Vec<FieldStat>,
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

async fn ensure_dataset_stats_stream(tenant_id: &Option<String>) -> Result<(), PostError> {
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

/// Reads the file through its data format's scan and counts every field.
async fn collect_all_field_stats(
    stream_name: &str,
    file_path: &Path,
    schema: &Schema,
    max_field_statistics: usize,
    data_format: Arc<dyn DataFormat>,
) -> Result<Vec<FieldStat>, PostError> {
    let mut batches = scan_local_file(data_format.as_ref(), file_path, schema)
        .await
        .map_err(|e| PostError::Invalid(anyhow::anyhow!(e)))?;

    // Decode on this task, count on a blocking thread; the bound keeps few batches in memory.
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Result<RecordBatch, String>>(2);
    let stream_name = stream_name.to_string();
    let display_path = file_path.to_path_buf();
    let schema = schema.clone();
    let counter = tokio::task::spawn_blocking(move || {
        collect_field_stats_from_batches(
            &stream_name,
            &display_path,
            std::iter::from_fn(|| rx.blocking_recv()),
            &schema,
            max_field_statistics,
        )
    });
    while let Some(batch) = batches.next().await {
        if tx.send(batch.map_err(|e| e.to_string())).await.is_err() {
            break;
        }
    }
    drop(tx);
    counter
        .await
        .map_err(|e| PostError::Invalid(anyhow::anyhow!("Field stats task failed: {}", e)))?
}

/// Streams every row of a local data file through `data_format`'s scan.
async fn scan_local_file(
    data_format: &dyn DataFormat,
    file_path: &Path,
    schema: &Schema,
) -> Result<SendableRecordBatchStream, DataFusionError> {
    let size = std::fs::metadata(file_path)?.len();
    let state = SessionContext::new().state();
    let schema = Arc::new(schema.clone());
    let (file_format, file_source) =
        data_format.scan_components(&state, &ObjectStoreUrl::local_filesystem(), schema, None)?;
    let file = PartitionedFile::new(file_path.display().to_string(), size);
    let conf = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), file_source)
        .with_file_groups(vec![FileGroup::new(vec![file])])
        .build();
    let plan = file_format.create_physical_plan(&state, conf).await?;
    let plan = Arc::new(CoalescePartitionsExec::new(plan));
    plan.execute(0, state.task_ctx())
}

#[cfg(test)]
fn collect_all_field_stats_from_parquet_blocking(
    stream_name: &str,
    parquet_path: &Path,
    schema: &Schema,
    max_field_statistics: usize,
) -> Result<Vec<FieldStat>, PostError> {
    let file = File::open(parquet_path).map_err(|e| {
        PostError::Invalid(anyhow::anyhow!(
            "Failed to open parquet file for field stats: {}",
            e
        ))
    })?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| PostError::Invalid(anyhow::anyhow!(e)))?
        .build()
        .map_err(|e| PostError::Invalid(anyhow::anyhow!(e)))?;
    collect_field_stats_from_batches(
        stream_name,
        parquet_path,
        reader.map(|batch| batch.map_err(|e| e.to_string())),
        schema,
        max_field_statistics,
    )
}

fn collect_field_stats_from_batches(
    stream_name: &str,
    file_path: &Path,
    batches: impl Iterator<Item = Result<RecordBatch, String>>,
    schema: &Schema,
    max_field_statistics: usize,
) -> Result<Vec<FieldStat>, PostError> {
    let field_names: Vec<String> = schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let mut field_counts: HashMap<String, FieldCountState> = field_names
        .iter()
        .map(|field_name| {
            (
                field_name.clone(),
                FieldCountState::new(
                    stream_name.to_string(),
                    field_name.clone(),
                    max_field_statistics,
                ),
            )
        })
        .collect();

    for batch in batches {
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

        let batch_field_counts = collect_batch_field_counts_parallel(
            stream_name,
            &batch,
            &field_names,
            max_field_statistics,
        );

        for (field_name, batch_field_count) in batch_field_counts {
            merge_field_counts(&mut field_counts, &field_name, batch_field_count);
        }
    }

    Ok(field_names
        .into_iter()
        .filter_map(|field_name| {
            let state = field_counts.remove(&field_name)?;
            if state.total_count == 0 {
                return None;
            }

            Some(FieldStat {
                field_name,
                count: state.total_count,
                distinct_count: state.distinct_count(),
                distinct_stats: state.into_distinct_stats(max_field_statistics),
            })
        })
        .collect())
}

fn collect_batch_field_counts_parallel(
    stream_name: &str,
    batch: &arrow_array::RecordBatch,
    field_names: &[String],
    max_field_statistics: usize,
) -> Vec<(String, FieldCountState)> {
    FIELD_STATS_RAYON_POOL.install(|| {
        field_names
            .par_iter()
            .filter_map(|field_name| {
                collect_field_counts(stream_name, batch, field_name, max_field_statistics)
            })
            .collect()
    })
}

fn collect_field_counts(
    stream_name: &str,
    batch: &arrow_array::RecordBatch,
    field_name: &str,
    max_field_statistics: usize,
) -> Option<(String, FieldCountState)> {
    let array = batch.column_by_name(field_name)?;
    let mut field_count = FieldCountState::new_for_batch(
        stream_name.to_string(),
        field_name.to_string(),
        max_field_statistics,
    );

    // Fast paths for the string-like types that dominate log payloads. These read the value as a
    // borrowed `&str` straight out of the Arrow buffer, so a `String` is only allocated when the
    // value is actually inserted into the tracked-values map.
    match array.data_type() {
        DataType::Utf8 => {
            if let Some(arr) = array.as_any().downcast_ref::<StringArray>() {
                for row_index in 0..arr.len() {
                    if arr.is_null(row_index) {
                        field_count.record_value(Cow::Borrowed(NULL_VALUE));
                    } else {
                        field_count.record_value(Cow::Borrowed(arr.value(row_index)));
                    }
                }
                return Some((field_name.to_string(), field_count));
            }
        }
        DataType::Utf8View => {
            if let Some(arr) = array.as_any().downcast_ref::<StringViewArray>() {
                for row_index in 0..arr.len() {
                    if arr.is_null(row_index) {
                        field_count.record_value(Cow::Borrowed(NULL_VALUE));
                    } else {
                        field_count.record_value(Cow::Borrowed(arr.value(row_index)));
                    }
                }
                return Some((field_name.to_string(), field_count));
            }
        }
        _ => {}
    }

    for row_index in 0..array.len() {
        let value = format_arrow_value(array.as_ref(), row_index);
        field_count.record_value(Cow::Owned(value));
    }

    Some((field_name.to_string(), field_count))
}

fn merge_field_counts(
    field_counts: &mut HashMap<String, FieldCountState>,
    field_name: &str,
    batch_field_count: FieldCountState,
) {
    let field_total = field_counts
        .get_mut(field_name)
        .expect("field_counts initialized for each field");

    field_total.merge_state(batch_field_count);
}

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

    fn new_for_batch(stream_name: String, field_name: String, max_field_statistics: usize) -> Self {
        Self::new_with_logging(stream_name, field_name, max_field_statistics, false)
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

    fn record_value(&mut self, value: Cow<'_, str>) {
        self.hll.add(value.as_ref());
        self.total_count += 1;
        self.track_value(value, 1);
    }

    #[cfg(test)]
    fn merge_counts(&mut self, counts: HashMap<String, i64>) {
        for (value, count) in counts {
            self.hll.add(&value);
            self.total_count += count;
            self.track_value(Cow::Owned(value), count);
        }
    }

    fn merge_state(&mut self, state: FieldCountState) {
        self.hll.merge(&state.hll);
        self.total_count += state.total_count;

        if state.approximate {
            self.mark_approximate();
        }

        for (value, count) in state.counts {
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
        distinct_stats.sort_by(|left, right| {
            right
                .count
                .cmp(&left.count)
                .then_with(|| left.distinct_value.cmp(&right.distinct_value))
        });
        distinct_stats.truncate(max_field_statistics);
        distinct_stats
    }
}

fn tracked_distinct_value_limit(max_field_statistics: usize) -> usize {
    max_field_statistics.clamp(
        MIN_TRACKED_DISTINCT_VALUES_PER_FIELD,
        MAX_TRACKED_DISTINCT_VALUES_PER_FIELD,
    )
}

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

    fn merge(&mut self, other: &Self) {
        for (register, other_register) in self.registers.iter_mut().zip(other.registers.iter()) {
            *register = (*register).max(*other_register);
        }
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

macro_rules! try_downcast {
    ($ty:ty, $arr:expr, $body:expr) => {
        if let Some(arr) = $arr.as_any().downcast_ref::<$ty>() {
            $body(arr)
        } else {
            warn!(
                "Expected {} for {:?}, but found {:?}",
                stringify!($ty),
                $arr.data_type(),
                $arr.data_type()
            );
            "UNSUPPORTED".to_string()
        }
    };
}

/// Function to format an Arrow value at a given index into a string.
/// Handles null values and different data types by downcasting the array to the appropriate type.
fn format_arrow_value(array: &dyn Array, idx: usize) -> String {
    if array.is_null(idx) {
        return "NULL".to_string();
    }

    match array.data_type() {
        DataType::Utf8 => try_downcast!(StringArray, array, |arr: &StringArray| arr
            .value(idx)
            .to_string()),
        DataType::Utf8View => try_downcast!(StringViewArray, array, |arr: &StringViewArray| arr
            .value(idx)
            .to_string()),
        DataType::Binary => try_downcast!(BinaryArray, array, |arr: &BinaryArray| {
            String::from_utf8_lossy(arr.value(idx)).to_string()
        }),
        DataType::BinaryView => try_downcast!(BinaryViewArray, array, |arr: &BinaryViewArray| {
            String::from_utf8_lossy(arr.value(idx)).to_string()
        }),
        DataType::Int64 => try_downcast!(Int64Array, array, |arr: &Int64Array| arr
            .value(idx)
            .to_string()),
        DataType::Int32 => try_downcast!(
            arrow_array::Int32Array,
            array,
            |arr: &arrow_array::Int32Array| arr.value(idx).to_string()
        ),
        DataType::Int16 => try_downcast!(
            arrow_array::Int16Array,
            array,
            |arr: &arrow_array::Int16Array| arr.value(idx).to_string()
        ),
        DataType::Int8 => try_downcast!(
            arrow_array::Int8Array,
            array,
            |arr: &arrow_array::Int8Array| arr.value(idx).to_string()
        ),
        DataType::UInt64 => try_downcast!(
            arrow_array::UInt64Array,
            array,
            |arr: &arrow_array::UInt64Array| arr.value(idx).to_string()
        ),
        DataType::UInt32 => try_downcast!(
            arrow_array::UInt32Array,
            array,
            |arr: &arrow_array::UInt32Array| arr.value(idx).to_string()
        ),
        DataType::UInt16 => try_downcast!(
            arrow_array::UInt16Array,
            array,
            |arr: &arrow_array::UInt16Array| arr.value(idx).to_string()
        ),
        DataType::UInt8 => try_downcast!(
            arrow_array::UInt8Array,
            array,
            |arr: &arrow_array::UInt8Array| arr.value(idx).to_string()
        ),
        DataType::Float64 => try_downcast!(Float64Array, array, |arr: &Float64Array| arr
            .value(idx)
            .to_string()),
        DataType::Float32 => try_downcast!(
            arrow_array::Float32Array,
            array,
            |arr: &arrow_array::Float32Array| arr.value(idx).to_string()
        ),
        DataType::Timestamp(TimeUnit::Millisecond, _) => try_downcast!(
            TimestampMillisecondArray,
            array,
            |arr: &TimestampMillisecondArray| {
                let timestamp = arr.value(idx);
                chrono::DateTime::from_timestamp_millis(timestamp)
                    .map(|dt| dt.naive_utc().format("%Y-%m-%dT%H:%M:%S%.3f").to_string())
                    .unwrap_or_else(|| "INVALID_TIMESTAMP".to_string())
            }
        ),
        DataType::Date32 => try_downcast!(Date32Array, array, |arr: &Date32Array| arr
            .value(idx)
            .to_string()),
        DataType::Boolean => try_downcast!(BooleanArray, array, |arr: &BooleanArray| if arr
            .value(idx)
        {
            "true".to_string()
        } else {
            "false".to_string()
        }),
        DataType::List(_field) => try_downcast!(
            arrow_array::ListArray,
            array,
            |list_array: &arrow_array::ListArray| {
                let child_array = list_array.values();
                let offsets = list_array.value_offsets();
                let start = offsets[idx] as usize;
                let end = offsets[idx + 1] as usize;

                let formatted_values: Vec<String> = (start..end)
                    .map(|i| format_arrow_value(child_array.as_ref(), i))
                    .collect();

                format!("[{}]", formatted_values.join(", "))
            }
        ),
        DataType::Null => "NULL".to_string(),
        _ => {
            warn!(
                "Unsupported array type for statistics: {:?}",
                array.data_type()
            );
            "UNSUPPORTED".to_string()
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
      field_stats_field_name AS field_name,
      field_stats_distinct_stats_distinct_value AS distinct_value,
      SUM(field_stats_distinct_stats_count) AS distinct_value_count,
      ROW_NUMBER() OVER (
        PARTITION BY
          field_stats_field_name
        ORDER BY
          SUM(field_stats_distinct_stats_count) DESC,
          field_stats_distinct_stats_distinct_value ASC
      ) AS rn
    FROM
      {DATASET_STATS_STREAM_NAME}
    WHERE
      dataset_name = '{dataset_name}'
      AND field_stats_distinct_stats_distinct_value IS NOT NULL
      {fields_filter}
    GROUP BY
      field_stats_field_name,
      field_stats_distinct_stats_distinct_value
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
          p_timestamp,
          MAX(field_stats_count) AS field_count
        FROM
          {DATASET_STATS_STREAM_NAME}
        WHERE
          dataset_name = '{dataset_name}'
          {fields_filter}
        GROUP BY
          field_stats_field_name,
          stats_id,
          p_timestamp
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
    use std::{collections::HashMap, fs::OpenOptions, sync::Arc};

    use arrow::buffer::OffsetBuffer;
    use arrow_array::{
        Array, BooleanArray, Float64Array, Int64Array, ListArray, RecordBatch, StringArray,
        StringViewArray, TimestampMillisecondArray,
    };
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
    use temp_dir::TempDir;

    use crate::storage::field_stats::{
        DATASET_STATS_QUERY_FIELDS, FieldCountState, NULL_VALUE, build_stats_sql,
        collect_all_field_stats_from_parquet_blocking, collect_field_counts,
        is_dataset_stats_schema_ready,
    };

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
        assert!(sql.contains("SUM(field_count) AS total_field_count"));
        assert!(sql.contains("AND field_stats_distinct_stats_distinct_value IS NOT NULL"));
        assert!(sql.contains("field_stats_field_name IN ('p_log_category')"));
        assert!(sql.contains("fd.total_distinct_count AS distinct_count"));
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

    #[test]
    fn test_collect_all_field_stats_from_parquet_single_pass() {
        let (_temp_dir, parquet_path) = tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(create_test_parquet_with_data());
        let schema = create_test_schema();

        let field_stats = collect_all_field_stats_from_parquet_blocking(
            "test_stream",
            &parquet_path,
            &schema,
            50,
        )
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

    /// The `Utf8`/`Utf8View` fast paths in `collect_field_counts` bypass `format_arrow_value`, so
    /// they must agree with it on both real values and nulls.
    #[test]
    fn test_collect_field_counts_string_fast_path_matches_generic_path() {
        let values = vec![Some("alpha"), Some("beta"), None, Some("alpha")];
        let utf8: Arc<dyn Array> = Arc::new(StringArray::from(values.clone()));
        let utf8_view: Arc<dyn Array> = Arc::new(StringViewArray::from(values));

        for (name, array) in [("utf8", utf8), ("utf8_view", utf8_view)] {
            let schema = Arc::new(Schema::new(vec![Field::new(
                name,
                array.data_type().clone(),
                true,
            )]));
            let batch = RecordBatch::try_new(schema, vec![array]).expect("valid batch");
            let (_, state) =
                collect_field_counts("test_stream", &batch, name, 10).expect("column exists");

            assert_eq!(state.total_count, 4, "{name}");
            assert_eq!(state.counts.get("alpha"), Some(&2), "{name}");
            assert_eq!(state.counts.get("beta"), Some(&1), "{name}");
            assert_eq!(state.counts.get(NULL_VALUE), Some(&1), "{name}");
        }
    }

    #[test]
    #[ignore]
    fn bench_field_stats_high_cardinality() {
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
        let _ = collect_all_field_stats_from_parquet_blocking("bench", &path, &schema, 50).unwrap();

        let started = Instant::now();
        let runs = 3;
        for _ in 0..runs {
            let stats =
                collect_all_field_stats_from_parquet_blocking("bench", &path, &schema, 50).unwrap();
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

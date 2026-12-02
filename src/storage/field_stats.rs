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
use crate::handlers::http::modal::utils::ingest_utils::json_byte_size;
use crate::handlers::http::query::Query;
use crate::handlers::http::query::QueryError;
use crate::handlers::http::query::query;
use crate::metadata::SchemaVersion;
use crate::option::Mode;
use crate::parseable::DEFAULT_TENANT;
use crate::parseable::PARSEABLE;
use crate::rbac::Users;
use crate::rbac::role::Permission;
use crate::storage::ObjectStorageError;
use crate::storage::StreamType;
use crate::tenants::TENANT_METADATA;
use crate::utils::actix::extract_session_key_from_req;
use crate::utils::get_tenant_id_from_request;
use crate::utils::get_user_from_request;
use crate::utils::header_parsing::{
    HeaderBuildError, ParseHeaderError, generated_text_header_value,
};
use crate::utils::json::flatten::FlattenLimits;
use crate::utils::json::flatten::validate_custom_partition;
use crate::utils::user_auth_for_datasets;
use actix_web::HttpRequest;
use actix_web::HttpResponse;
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
use indexmap::IndexMap;
use once_cell::sync::Lazy;
use parking_lot::Mutex;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rayon::prelude::*;
use rayon::{ThreadPool, ThreadPoolBuilder};
use regex::Regex;
use rustc_hash::FxHashMap;
use serde::Deserialize;
use serde::Serialize;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet, hash_map::Entry};
use std::fmt::{Debug, Write as _};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::{Duration, Instant};
use tracing::{debug, error, warn};

pub const DATASET_STATS_STREAM_NAME: &str = "pstats";
const DATASET_STATS_CUSTOM_PARTITION: &str = "dataset_name";
/// Columns the dataset stats query reads. Until the stats stream has all of
/// them there is nothing to query.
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
const FIELD_STATS_THREADS_VAR: &str = "FIELD_STATS_THREADS";

/// Threads for `FIELD_STATS_RAYON_POOL`: a positive override, else half the
/// CPUs clamped to 2..=8 (matching `LOG_CONVERSION_THREADPOOL`) so field-stats
/// calculation cannot starve HTTP ingest of CPU cores.
fn field_stats_threads(var: Option<&str>, cpus: usize) -> usize {
    var.and_then(|var| var.trim().parse::<usize>().ok())
        .filter(|&threads| threads > 0)
        .unwrap_or_else(|| (cpus / 2).clamp(2, 8))
}

pub(crate) static FIELD_STATS_RAYON_POOL: Lazy<ThreadPool> = Lazy::new(|| {
    let threads = field_stats_threads(
        std::env::var(FIELD_STATS_THREADS_VAR).ok().as_deref(),
        num_cpus::get(),
    );
    ThreadPoolBuilder::new()
        .num_threads(threads)
        .thread_name(|index| format!("field-stats-{index}"))
        .build()
        .expect("field stats rayon pool should initialize")
});

/// Runs parallel field-stats work on a bounded Rayon pool without cross-pool
/// oversubscription or deadlocks:
/// - If already executing inside a Rayon pool (e.g. `LOG_CONVERSION_THREADPOOL`
///   during periodic Parquet conversion), run directly on the current pool so
///   Rayon work-stealing stays within that pool's `cpus/2` budget and never
///   blocks a conversion thread waiting on a second pool.
/// - Otherwise (e.g. Tokio `spawn_blocking` fallback or sequential startup
///   conversion), run on the bounded `FIELD_STATS_RAYON_POOL`.
fn run_in_field_stats_pool<R: Send>(op: impl FnOnce() -> R + Send) -> R {
    if rayon::current_thread_index().is_some() {
        op()
    } else {
        FIELD_STATS_RAYON_POOL.install(op)
    }
}

#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct DistinctStat {
    pub distinct_value: String,
    pub count: i64,
}

#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct FieldStat {
    pub field_name: String,
    pub count: i64,
    pub distinct_count: i64,
    pub distinct_stats: Vec<DistinctStat>,
}

const MAX_STAGED_FIELD_STATS_CACHE_ENTRIES: usize = 4096;
const STAGED_FIELD_STATS_CACHE_TTL: Duration = Duration::from_secs(900);

/// Approximate bytes of tracked distinct values an inline
/// [`FieldStatsAccumulator`] may retain for one converted file. A conversion
/// whose accumulator grows past it (or whose counts become approximate, see
/// [`FieldStatsAccumulator::exceeds_inline_budget`]) drops the accumulator
/// and leaves the statistics to the post-write reread of the Parquet file.
/// It also bounds the size of one entry in the staged statistics cache.
pub const MAX_INLINE_FIELD_STATS_BYTES: usize = 16 * 1024 * 1024;

/// Approximate bytes all staged statistics cache entries may hold together,
/// so statistics waiting for a lagging upload cannot pin unbounded strings.
const MAX_STAGED_FIELD_STATS_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// Approximate heap overhead of one tracked distinct value besides its text:
/// the `String` header, its count and the hash table slot.
const TRACKED_VALUE_OVERHEAD_BYTES: usize =
    std::mem::size_of::<String>() + std::mem::size_of::<i64>() + 8;

struct CachedFieldStats {
    max_field_statistics: usize,
    stats: Vec<FieldStat>,
    /// Heap bytes charged for this entry, including its key and headers.
    bytes: usize,
    inserted_at: Instant,
}

/// Heap allocations owned by the finished statistics, including unused capacity.
fn field_stats_bytes(stats: &Vec<FieldStat>) -> usize {
    stats.capacity() * size_of::<FieldStat>()
        + stats.iter().map(field_stat_value_bytes).sum::<usize>()
}

fn field_stat_value_bytes(stat: &FieldStat) -> usize {
    stat.field_name.capacity()
        + stat.distinct_stats.capacity() * size_of::<DistinctStat>()
        + stat
            .distinct_stats
            .iter()
            .map(|value| value.distinct_value.capacity())
            .sum::<usize>()
}

#[derive(Default)]
struct StagedFieldStatsCache {
    // Oldest first. Removing and reinserting a path resets its age.
    entries: IndexMap<PathBuf, CachedFieldStats>,
    bytes: usize,
}

impl StagedFieldStatsCache {
    fn remove(&mut self, path: &Path) -> Option<CachedFieldStats> {
        let entry = self.entries.shift_remove(path)?;
        self.bytes -= entry.bytes;
        Some(entry)
    }

    fn insert(
        &mut self,
        path: &Path,
        max_field_statistics: usize,
        stats: Vec<FieldStat>,
        bytes: usize,
    ) {
        self.remove(path);
        if bytes > MAX_INLINE_FIELD_STATS_BYTES {
            debug!(path = %path.display(), bytes, "Not caching staged field statistics over the inline byte budget");
            return;
        }
        let bytes = bytes + path.as_os_str().len() + size_of::<(PathBuf, CachedFieldStats)>();
        if bytes > MAX_STAGED_FIELD_STATS_CACHE_BYTES {
            return;
        }
        let now = Instant::now();
        let mut evict = 0;
        for entry in self.entries.values() {
            if self.bytes + bytes <= MAX_STAGED_FIELD_STATS_CACHE_BYTES
                && self.entries.len() - evict < MAX_STAGED_FIELD_STATS_CACHE_ENTRIES
                && now.duration_since(entry.inserted_at) < STAGED_FIELD_STATS_CACHE_TTL
            {
                break;
            }
            self.bytes -= entry.bytes;
            evict += 1;
        }
        self.entries.drain(..evict);
        self.entries.insert(
            path.to_owned(),
            CachedFieldStats {
                max_field_statistics,
                stats,
                bytes,
                inserted_at: now,
            },
        );
        self.bytes += bytes;
    }
}

static STAGED_FIELD_STATS_CACHE: LazyLock<Mutex<StagedFieldStatsCache>> =
    LazyLock::new(Default::default);

/// Caches precomputed per-field statistics for a newly staged Parquet file so
/// post-upload field stats publication can consume them in memory without
/// re-opening and re-decoding the Parquet file from disk.
///
/// Entries are bounded in number, age and approximate bytes: an entry larger
/// than [`MAX_INLINE_FIELD_STATS_BYTES`] is not cached (the upload path then
/// reads the file back), and older entries are evicted so that all entries
/// together stay within `MAX_STAGED_FIELD_STATS_CACHE_BYTES`.
pub fn cache_staged_field_stats(path: &Path, max_field_statistics: usize, stats: Vec<FieldStat>) {
    let bytes = field_stats_bytes(&stats);
    STAGED_FIELD_STATS_CACHE
        .lock()
        .insert(path, max_field_statistics, stats, bytes);
}

/// Takes and removes cached field statistics for `path` if present, fresh, and computed
/// with the same `max_field_statistics` bound.
pub fn take_staged_field_stats(path: &Path, max_field_statistics: usize) -> Option<Vec<FieldStat>> {
    let cached = STAGED_FIELD_STATS_CACHE.lock().remove(path)?;
    if cached.inserted_at.elapsed() < STAGED_FIELD_STATS_CACHE_TTL
        && cached.max_field_statistics == max_field_statistics
    {
        Some(cached.stats)
    } else {
        None
    }
}

/// Removes any cached field statistics for `path` (e.g. when a staged file is retired).
pub fn evict_staged_field_stats(path: &Path) {
    STAGED_FIELD_STATS_CACHE.lock().remove(path);
}

/// Clears all cached staged field statistics under memory pressure and returns
/// the number of evicted entries.
pub fn clear_staged_field_stats_cache() -> usize {
    let old = std::mem::take(&mut *STAGED_FIELD_STATS_CACHE.lock());
    old.entries.len()
}

fn filter_field_stats_for_schema(cached: Vec<FieldStat>, schema: &Schema) -> Vec<FieldStat> {
    let mut by_name: HashMap<String, FieldStat> = cached
        .into_iter()
        .map(|stat| (stat.field_name.clone(), stat))
        .collect();
    schema
        .fields()
        .iter()
        .filter_map(|field| by_name.remove(field.name()))
        .collect()
}

#[derive(Serialize, Debug)]
struct DatasetStats {
    dataset_name: String,
    stats_id: String,
    field_stats: Vec<FieldStat>,
}

impl DatasetStats {
    /// The rows of the stats dataset for these stats, borrowed from them: what generic and
    /// then structural flattening (with `_`) make of the stats as JSON. A row for every
    /// distinct value of every field, in order, and a row for a field without any.
    fn rows(&self) -> impl Iterator<Item = StatsRow<'_>> {
        self.field_stats.iter().flat_map(move |field| {
            // Generic flattening makes an empty `distinct_stats` array a null
            let null = DistinctColumns::Null {
                field_stats_distinct_stats: (),
            };
            let no_distinct_values = field.distinct_stats.is_empty().then_some(null);
            field
                .distinct_stats
                .iter()
                .map(|stat| DistinctColumns::Value {
                    field_stats_distinct_stats_distinct_value: &stat.distinct_value,
                    field_stats_distinct_stats_count: stat.count,
                })
                .chain(no_distinct_values)
                .map(move |distinct| StatsRow {
                    dataset_name: &self.dataset_name,
                    stats_id: &self.stats_id,
                    field_stats_field_name: &field.field_name,
                    field_stats_count: field.count,
                    field_stats_distinct_count: field.distinct_count,
                    distinct,
                })
        })
    }
}

/// A row of the stats dataset, see `DatasetStats::rows`. The fields are in the order of the
/// flattened row, which the JSON of the row keeps.
#[derive(Serialize, Debug)]
struct StatsRow<'a> {
    dataset_name: &'a str,
    stats_id: &'a str,
    field_stats_field_name: &'a str,
    field_stats_count: i64,
    field_stats_distinct_count: i64,
    #[serde(flatten)]
    distinct: DistinctColumns<'a>,
}

#[derive(Serialize, Debug)]
#[serde(untagged)]
enum DistinctColumns<'a> {
    Value {
        field_stats_distinct_stats_distinct_value: &'a str,
        field_stats_distinct_stats_count: i64,
    },
    /// `"field_stats_distinct_stats": null`, for a field without distinct values
    Null { field_stats_distinct_stats: () },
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
) -> Result<bool, PostError> {
    let started_at = Instant::now();
    let result = calculate_field_stats_inner(
        stream_name,
        parquet_path,
        schema,
        max_field_statistics,
        tenant_id,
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
) -> Result<bool, PostError> {
    // create datetime from timestamp present in parquet path
    let parquet_ts = extract_datetime_from_parquet_path_regex(parquet_path).map_err(|e| {
        PostError::Invalid(anyhow::anyhow!(
            "Failed to extract datetime from parquet path: {}",
            e
        ))
    })?;
    let field_stats =
        resolve_field_stats(stream_name, parquet_path, schema, max_field_statistics).await?;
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
    ensure_dataset_stats_stream(tenant_id).await?;
    let mut p_custom_fields = HashMap::new();
    p_custom_fields.insert(USER_AGENT_KEY.to_string(), "parseable".to_string());
    let stats_stream = PARSEABLE.get_stream(DATASET_STATS_STREAM_NAME, tenant_id)?;
    let max_row_bytes = FlattenLimits::from_config().max_bytes_per_request;
    for_each_stats_event(
        &stats,
        max_row_bytes,
        MAX_STATS_EVENT_BYTES,
        parquet_ts,
        || stats_stream.get_schema_raw(),
        &p_custom_fields,
        tenant_id,
        |event| {
            event.process()?;
            Ok(())
        },
    )?;
    Ok(stats_calculated)
}

/// The rows of one file staged as one event hold at most this much compact JSON. Most files
/// fit in one event. A file whose statistics carry many large distinct values is staged as
/// several, so the memory held and the size of one Arrow batch stay bounded.
const MAX_STATS_EVENT_BYTES: u64 = 8 * 1024 * 1024;

/// All rows of a file have one dataset partition and one timestamp. Convert them together,
/// so that a newly encountered schema is inferred and committed once and not for every row.
/// Rows are grouped, in order, into events of at most `max_event_bytes` of compact JSON; a
/// single row over that is an event of its own. `schema` is read again for each event, as
/// processing the one before it may have committed new fields.
#[allow(clippy::too_many_arguments)]
fn for_each_stats_event(
    stats: &DatasetStats,
    max_row_bytes: usize,
    max_event_bytes: u64,
    parquet_ts: DateTime<Utc>,
    schema: impl Fn() -> HashMap<String, std::sync::Arc<arrow_schema::Field>>,
    custom_fields: &HashMap<String, String>,
    tenant_id: &Option<String>,
    mut process: impl FnMut(crate::event::Event) -> Result<(), PostError>,
) -> Result<(), PostError> {
    let mut rows = Vec::new();
    let mut origin_size = 0u64;
    let mut flush =
        |rows: &mut Vec<serde_json::Value>, origin_size: &mut u64| -> Result<(), PostError> {
            if rows.is_empty() {
                return Ok(());
            }
            process(stats_event(
                std::mem::take(rows),
                std::mem::take(origin_size),
                &stats.dataset_name,
                parquet_ts,
                &schema(),
                custom_fields,
                tenant_id,
            )?)
        };
    for_each_stats_row(stats, max_row_bytes, |row, size| {
        if origin_size.saturating_add(size) > max_event_bytes {
            flush(&mut rows, &mut origin_size)?;
        }
        rows.push(row);
        origin_size += size;
        Ok(())
    })?;
    flush(&mut rows, &mut origin_size)
}

/// One event for `rows`, which are rows of the stats dataset for `dataset_name`.
fn stats_event(
    rows: Vec<serde_json::Value>,
    origin_size: u64,
    dataset_name: &str,
    parquet_ts: DateTime<Utc>,
    schema: &HashMap<String, std::sync::Arc<arrow_schema::Field>>,
    custom_fields: &HashMap<String, String>,
    tenant_id: &Option<String>,
) -> Result<crate::event::Event, PostError> {
    // into_event's generic partition extraction accepts only individual objects.
    // Every row was validated by for_each_stats_row and has dataset_name as its partition.
    let mut event = json::Event {
        json: serde_json::Value::Array(rows),
        p_timestamp: parquet_ts,
    }
    .into_event(
        DATASET_STATS_STREAM_NAME.to_string(),
        origin_size,
        schema,
        false,
        None,
        None,
        SchemaVersion::V1,
        StreamType::Internal,
        custom_fields,
        TelemetryType::Logs,
        tenant_id,
        false,
    )?;
    event.custom_partition_values.insert(
        DATASET_STATS_CUSTOM_PARTITION.to_string(),
        dataset_name.to_owned(),
    );
    Ok(event)
}

/// Hands the rows of the stats dataset for `stats` (see `DatasetStats::rows`) to `process`
/// one at a time, each with its size as compact JSON. A row is measured before it is built,
/// and only built when it is at most `max_row_bytes`, so this holds one row of at most that
/// size at a time, however many fields and distinct values the stats have. A row over
/// it, which takes a distinct value or a field name of about that size, is skipped with a
/// warning, and the rows after it are still processed. Returns the number of rows skipped.
fn for_each_stats_row(
    stats: &DatasetStats,
    max_row_bytes: usize,
    mut process: impl FnMut(serde_json::Value, u64) -> Result<(), PostError>,
) -> Result<usize, PostError> {
    let custom_partition = DATASET_STATS_CUSTOM_PARTITION.to_string();
    let mut skipped = 0;
    for row in stats.rows() {
        let size = json_byte_size(&row);
        if size > max_row_bytes as u64 {
            warn!(
                "Skipping a field stats row of field {} for parquet file {} of stream {}: its {size} bytes of JSON are over P_MAX_FLATTEN_BYTES_PER_REQUEST ({max_row_bytes})",
                shortened(row.field_stats_field_name),
                stats.stats_id,
                stats.dataset_name
            );
            skipped += 1;
            continue;
        }
        let json = serde_json::to_value(&row).map_err(|e| ObjectStorageError::Invalid(e.into()))?;
        // As flattening validated the custom partition of every row
        validate_custom_partition(
            json.as_object().expect("a stats row is a JSON object"),
            Some(&custom_partition),
        )?;
        process(json, size)?;
    }
    Ok(skipped)
}

/// The first 128 characters of `name`, which can be of any length, for a log message
fn shortened(name: &str) -> Cow<'_, str> {
    match name.char_indices().nth(128) {
        Some((end, _)) => Cow::Owned(format!("{}...", &name[..end])),
        None => Cow::Borrowed(name),
    }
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
        // The caller warns about the error, with the stream, tenant and path
        let err = result.as_ref().expect_err("result checked as error");
        debug!(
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

async fn resolve_field_stats(
    stream_name: &str,
    parquet_path: &Path,
    schema: &Schema,
    max_field_statistics: usize,
) -> Result<Vec<FieldStat>, PostError> {
    if let Some(cached) = take_staged_field_stats(parquet_path, max_field_statistics) {
        return Ok(filter_field_stats_for_schema(cached, schema));
    }

    collect_all_field_stats_from_parquet(stream_name, parquet_path, schema, max_field_statistics)
        .await
}

async fn collect_all_field_stats_from_parquet(
    stream_name: &str,
    parquet_path: &Path,
    schema: &Schema,
    max_field_statistics: usize,
) -> Result<Vec<FieldStat>, PostError> {
    let stream_name = stream_name.to_string();
    let parquet_path = parquet_path.to_path_buf();
    let schema = schema.clone();

    tokio::task::spawn_blocking(move || {
        collect_all_field_stats_from_parquet_blocking(
            &stream_name,
            &parquet_path,
            &schema,
            max_field_statistics,
        )
    })
    .await
    .map_err(|e| PostError::Invalid(anyhow::anyhow!("Field stats task failed: {}", e)))?
}

/// Incrementally accumulates per-field statistics from Arrow `RecordBatch`es
/// using the exact same chunked counting logic as Parquet-backed field stats.
pub struct FieldStatsAccumulator {
    max_field_statistics: usize,
    field_counts: Vec<(String, FieldCountState)>,
}

impl FieldStatsAccumulator {
    pub fn new(stream_name: &str, schema: &Schema, max_field_statistics: usize) -> Self {
        let field_counts = schema
            .fields()
            .iter()
            .map(|field| {
                let name = field.name().clone();
                (
                    name.clone(),
                    FieldCountState::new(stream_name.to_string(), name, max_field_statistics),
                )
            })
            .collect();
        Self {
            max_field_statistics,
            field_counts,
        }
    }

    pub fn update(&mut self, batch: &RecordBatch) {
        self.update_fields(batch, false);
    }

    /// A conversion can discard this accumulator at the first overflow. Do not
    /// build a numeric sketch or format its keys just to discard the result.
    pub(crate) fn update_inline(mut self, batch: &RecordBatch, max_bytes: usize) -> Option<Self> {
        (self.update_fields(batch, true) && !self.exceeds_inline_budget(max_bytes)).then_some(self)
    }

    fn update_fields(&mut self, batch: &RecordBatch, exact_only: bool) -> bool {
        if batch.num_rows() == 0 {
            return true;
        }
        run_in_field_stats_pool(|| {
            self.field_counts
                .par_iter_mut()
                .map_init(BatchScratch::default, |scratch, (name, total)| {
                    batch.column_by_name(name).is_none_or(|array| {
                        accumulate_array_chunks(total, array.as_ref(), scratch, exact_only)
                    })
                })
                .all(|keep| keep)
        })
    }

    /// Whether any field has seen more distinct values than it tracks. Its
    /// top values are then approximate and depend on the order rows are
    /// counted in, so they can differ from a count of the written file when
    /// that file's rows are in another order (such as clustered files).
    pub fn is_approximate(&self) -> bool {
        self.field_counts
            .iter()
            .any(|(_, state)| state.hll.is_some())
    }

    /// Approximate heap bytes of the distinct values tracked by all fields.
    pub fn retained_bytes(&self) -> usize {
        self.field_counts
            .iter()
            .map(|(_, state)| state.retained_bytes)
            .fold(0, usize::saturating_add)
    }

    /// Whether statistics collected inline, while rows are written in
    /// another order than they are counted in, should be dropped and left to
    /// the post-write reread: when their counts became approximate, or when
    /// they retain more than `max_bytes` (see [`MAX_INLINE_FIELD_STATS_BYTES`]).
    pub fn exceeds_inline_budget(&self, max_bytes: usize) -> bool {
        self.is_approximate() || self.retained_bytes() > max_bytes
    }

    pub fn finish(self) -> Vec<FieldStat> {
        self.into_field_stats().collect()
    }

    /// Display strings (especially subnormal floats) can exceed the size of
    /// the native table. Bound the result as it is built, using the cache's
    /// own accounting, so an oversized result goes straight to the reread.
    pub(crate) fn finish_inline(self, max_bytes: usize) -> Option<Vec<FieldStat>> {
        let mut stats = Vec::new();
        let mut value_bytes = 0;
        for stat in self.into_field_stats() {
            value_bytes += field_stat_value_bytes(&stat);
            stats.push(stat);
            if value_bytes + stats.capacity() * size_of::<FieldStat>() > max_bytes {
                return None;
            }
        }
        Some(stats)
    }

    fn into_field_stats(self) -> impl Iterator<Item = FieldStat> {
        let max_field_statistics = self.max_field_statistics;
        self.field_counts
            .into_iter()
            .filter_map(move |(field_name, state)| {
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
    }
}

/// Computes field statistics directly from in-memory Arrow `RecordBatch`es,
/// reusing the exact counting and merge logic of Parquet-backed field stats.
pub fn compute_field_stats_from_batches(
    batches: &[RecordBatch],
    stream_name: &str,
    schema: &Schema,
    max_field_statistics: usize,
) -> Vec<FieldStat> {
    let mut accumulator = FieldStatsAccumulator::new(stream_name, schema, max_field_statistics);
    for batch in batches {
        accumulator.update(batch);
    }
    accumulator.finish()
}

// 32K amortizes scheduling without retaining the whole file. At 120 fixed-width
// columns this is ~30 MiB of decoded values; counting/cache state stays bounded.
const FIELD_STATS_BATCH_ROWS: usize = 32 * 1024;

fn collect_all_field_stats_from_parquet_blocking(
    stream_name: &str,
    parquet_path: &Path,
    schema: &Schema,
    max_field_statistics: usize,
) -> Result<Vec<FieldStat>, PostError> {
    collect_field_stats_with_batch_size(
        stream_name,
        parquet_path,
        schema,
        max_field_statistics,
        FIELD_STATS_BATCH_ROWS,
    )
}

fn collect_field_stats_with_batch_size(
    stream_name: &str,
    parquet_path: &Path,
    schema: &Schema,
    max_field_statistics: usize,
    batch_rows: usize,
) -> Result<Vec<FieldStat>, PostError> {
    let file = File::open(parquet_path).map_err(|e| {
        PostError::Invalid(anyhow::anyhow!(
            "Failed to open parquet file for field stats: {}",
            e
        ))
    })?;
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| PostError::Invalid(anyhow::anyhow!(e)))?
        .with_batch_size(batch_rows)
        .build()
        .map_err(|e| PostError::Invalid(anyhow::anyhow!(e)))?;
    let mut accumulator = FieldStatsAccumulator::new(stream_name, schema, max_field_statistics);

    for batch in &mut reader {
        let batch = match batch {
            Ok(batch) => batch,
            Err(e) => {
                warn!(
                    "Skipping undecodable parquet batch while calculating field stats for {}: {}",
                    parquet_path.display(),
                    e
                );
                continue;
            }
        };

        accumulator.update(&batch);
    }

    Ok(accumulator.finish())
}

/// Reusable per-worker scratch buffers for chunked field-stats accumulation.
/// Initialized once per participating Rayon thread per `RecordBatch`, eliminating
/// per-chunk `FieldCountState`, 4 KiB `HyperLogLog`, `FxHashMap`, and throwaway
/// `String` allocations.
#[derive(Default)]
struct BatchScratch<'a> {
    /// Borrowed string frequency map for `Utf8`/`Utf8View` 1,024-row chunks.
    str_counts: FxHashMap<&'a str, i64>,
    /// First-seen string order for rare order-sensitive chunks (transition or eviction).
    str_order: Vec<&'a str>,
    /// First-seen order is needed to reproduce the legacy chunk map on eviction.
    native_counts: IndexMap<Option<u64>, i64, rustc_hash::FxBuildHasher>,
    format_buf: String,
    /// Contiguous formatted-string arena + byte ranges for generic fallback and rare
    /// order-sensitive native chunks (avoids per-value heap `String` allocations).
    text_arena: String,
    text_ranges: Vec<(usize, usize)>,
}

#[inline]
fn timestamp_millis_key(v: i64) -> u64 {
    if chrono::DateTime::from_timestamp_millis(v).is_some() {
        v as u64
    } else {
        // Canonicalize all out-of-range timestamps, which all format to "INVALID_TIMESTAMP".
        i64::MIN as u64
    }
}

#[inline]
fn f64_canonical_bits(v: f64) -> u64 {
    if v.is_nan() {
        // Canonicalize all NaN bit patterns (which all format to "NaN"), while
        // keeping -0.0 and +0.0 distinct ("-0" vs "0").
        f64::NAN.to_bits()
    } else {
        v.to_bits()
    }
}

#[inline]
fn f32_canonical_bits(v: f32) -> u64 {
    if v.is_nan() {
        f32::NAN.to_bits() as u64
    } else {
        v.to_bits() as u64
    }
}

#[inline]
fn format_timestamp_millis_into(buf: &mut String, timestamp: i64) {
    if let Some(dt) = chrono::DateTime::from_timestamp_millis(timestamp) {
        let _ = write!(buf, "{}", dt.naive_utc().format("%Y-%m-%dT%H:%M:%S%.3f"));
    } else {
        buf.push_str("INVALID_TIMESTAMP");
    }
}

fn accumulate_str_chunk<'a>(
    total: &mut FieldCountState,
    scratch: &mut BatchScratch<'a>,
    len: usize,
    mut value_at: impl FnMut(usize) -> &'a str,
) {
    if len == 0 {
        return;
    }
    scratch.str_counts.clear();
    scratch.str_order.clear();
    let mut max_chunk_count = 0i64;
    for i in 0..len {
        let value = value_at(i);
        match scratch.str_counts.entry(value) {
            Entry::Occupied(mut occupied) => {
                let count = occupied.get_mut();
                *count += 1;
                if *count > max_chunk_count {
                    max_chunk_count = *count;
                }
            }
            Entry::Vacant(vacant) => {
                vacant.insert(1);
                scratch.str_order.push(value);
                if max_chunk_count == 0 {
                    max_chunk_count = 1;
                }
            }
        }
    }

    total.total_count += len as i64;

    // Order within a chunk can affect `total.counts` only when crossing
    // `max_tracked_values` (at most once per field) or when an unseen value in
    // this chunk repeats more than `total.min_count_hint` while `total.counts`
    // is already full. Otherwise merging is strictly order-independent.
    let needs_legacy_order = if total.counts.len() < total.max_tracked_values {
        total.counts.len() + scratch.str_counts.len() > total.max_tracked_values
    } else {
        max_chunk_count > total.min_count_hint
            && scratch.str_counts.iter().any(|(&value, &count)| {
                count > total.min_count_hint && !total.counts.contains_key(value)
            })
    };

    if needs_legacy_order {
        let mut ordered: FxHashMap<&'a str, i64> = FxHashMap::default();
        for &value in &scratch.str_order {
            let count = scratch.str_counts[value];
            ordered.insert(value, count);
        }
        for (value, count) in ordered {
            total.track_value(Cow::Borrowed(value), count);
        }
    } else {
        for (&value, &count) in &scratch.str_counts {
            total.track_value(Cow::Borrowed(value), count);
        }
    }
}

/// Within a field, native keys are equivalent exactly when their legacy display
/// strings are equal. Null has its own key and NaN payloads share one key.
#[derive(Clone, Copy, PartialEq, Eq)]
enum NativeKind {
    Signed,
    Unsigned,
    F32,
    F64,
    TimestampMillis,
    Bool,
}

impl NativeKind {
    fn format(self, key: Option<u64>, buf: &mut String) -> &str {
        buf.clear();
        let Some(bits) = key else { return NULL_VALUE };
        match self {
            Self::Signed => write!(buf, "{}", bits as i64).unwrap(),
            Self::Unsigned => write!(buf, "{bits}").unwrap(),
            Self::F32 => write!(buf, "{}", f32::from_bits(bits as u32)).unwrap(),
            Self::F64 => write!(buf, "{}", f64::from_bits(bits)).unwrap(),
            Self::TimestampMillis => format_timestamp_millis_into(buf, bits as i64),
            Self::Bool => return if bits == 0 { "false" } else { "true" },
        }
        buf.as_str()
    }
}

struct NativeCount {
    count: i64,
    // Once the sketch exists, retain the spelling used to seed it. Eviction
    // breaks ties lexicographically and can then compare labels without formatting.
    label: Option<Box<str>>,
}

struct NativeCounts {
    kind: NativeKind,
    values: FxHashMap<Option<u64>, NativeCount>,
}

impl NativeCounts {
    /// Count directly into the per-file map while it is exact. Only the first
    /// overflowing chunk needs replay: undo its prefix so the approximation
    /// can admit candidates in the historical string-map iteration order.
    fn count_exact(
        &mut self,
        keys: impl Iterator<Item = Option<u64>> + Clone,
        limit: usize,
    ) -> bool {
        for (row, key) in keys.clone().enumerate() {
            let full = self.values.len() == limit;
            match self.values.entry(key) {
                Entry::Occupied(mut entry) => entry.get_mut().count += 1,
                Entry::Vacant(entry) if !full => {
                    entry.insert(NativeCount {
                        count: 1,
                        label: None,
                    });
                }
                Entry::Vacant(_) => {
                    for key in keys.take(row) {
                        let count = &mut self.values.get_mut(&key).unwrap().count;
                        *count -= 1;
                        if *count == 0 {
                            self.values.remove(&key);
                        }
                    }
                    return false;
                }
            }
        }
        true
    }

    fn table_bytes(&self) -> usize {
        // Include empty buckets and control bytes in the inline budget.
        let buckets = (self.values.capacity() + 1).next_power_of_two();
        buckets * (size_of::<(Option<u64>, NativeCount)>() + 1)
    }

    fn into_labels(self, limit: usize) -> impl Iterator<Item = (String, i64)> {
        // Ties at the cutoff need their strings for lexicographic ordering.
        // Lower-frequency numeric keys need never be formatted.
        let minimum = if limit < self.values.len() {
            let mut counts: Vec<_> = self.values.values().map(|v| v.count).collect();
            let index = counts.len() - limit;
            *counts.select_nth_unstable(index).1
        } else {
            0
        };
        let mut buf = String::new();
        self.values
            .into_iter()
            .filter(move |(_, v)| v.count >= minimum)
            .map(move |(key, candidate)| {
                let label = candidate
                    .label
                    .map_or_else(|| self.kind.format(key, &mut buf).to_owned(), String::from);
                (label, candidate.count)
            })
    }
}

fn accumulate_native_chunk(
    total: &mut FieldCountState,
    scratch: &mut BatchScratch<'_>,
    kind: NativeKind,
    keys: impl ExactSizeIterator<Item = Option<u64>> + Clone,
    exact_only: bool,
) -> bool {
    if total.hll.is_none() {
        let native = total.native.as_mut().unwrap();
        if native.count_exact(keys.clone(), total.max_tracked_values) {
            total.total_count += keys.len() as i64;
            total.retained_bytes = native.table_bytes();
            return true;
        }
        if exact_only {
            return false;
        }
        total.min_count_hint = native
            .values
            .values()
            .map(|v| v.count)
            .min()
            .unwrap_or(i64::MAX);
    }
    total.total_count += keys.len() as i64;
    let chunk = &mut scratch.native_counts;
    chunk.clear();
    for key in keys {
        *chunk.entry(key).or_default() += 1;
    }

    let values = &total.native.as_ref().unwrap().values;
    let needs_legacy_order = values.len() < total.max_tracked_values
        || chunk
            .iter()
            .any(|(key, &count)| count > total.min_count_hint && !values.contains_key(key));
    if needs_legacy_order {
        // Crossing the cap or admitting a stronger candidate can make chunk
        // iteration order observable. Recreate the original string map in
        // first-seen order for this chunk only.
        scratch.text_arena.clear();
        scratch.text_ranges.clear();
        for &key in chunk.keys() {
            let start = scratch.text_arena.len();
            scratch
                .text_arena
                .push_str(kind.format(key, &mut scratch.format_buf));
            scratch.text_ranges.push((start, scratch.text_arena.len()));
        }
        let mut ordered = FxHashMap::default();
        for ((&key, &count), &(start, end)) in chunk.iter().zip(&scratch.text_ranges) {
            ordered.insert(&scratch.text_arena[start..end], (key, count));
        }
        for (label, (key, count)) in ordered {
            total.track_native(key, count, || label);
        }
    } else {
        for (&key, &count) in chunk.iter() {
            total.track_native(key, count, || kind.format(key, &mut scratch.format_buf));
        }
    }
    true
}

fn accumulate_generic_chunk(
    total: &mut FieldCountState,
    scratch: &mut BatchScratch<'_>,
    array: &dyn Array,
    offset: usize,
    chunk_len: usize,
) {
    if chunk_len == 0 {
        return;
    }
    scratch.text_arena.clear();
    scratch.text_ranges.clear();
    for i in 0..chunk_len {
        let start = scratch.text_arena.len();
        format_arrow_value_into(&mut scratch.text_arena, array, offset + i);
        let end = scratch.text_arena.len();
        scratch.text_ranges.push((start, end));
    }
    let mut chunk_counts: FxHashMap<&str, i64> = FxHashMap::default();
    for &(start, end) in &scratch.text_ranges {
        *chunk_counts
            .entry(&scratch.text_arena[start..end])
            .or_insert(0) += 1;
    }
    total.total_count += chunk_len as i64;
    for (value, count) in chunk_counts {
        total.track_value(Cow::Borrowed(value), count);
    }
}

fn accumulate_array_chunks<'a>(
    total: &mut FieldCountState,
    array: &'a dyn Array,
    scratch: &mut BatchScratch<'a>,
    exact_only: bool,
) -> bool {
    let len = array.len();
    if len == 0 {
        return true;
    }

    macro_rules! native_counts {
        ($ty:ty, $kind:ident, $key:expr) => {{
            let kind = NativeKind::$kind;
            if let Some(arr) = array.as_any().downcast_ref::<$ty>()
                && total.use_native(kind)
            {
                let has_nulls = arr.null_count() > 0;
                for offset in (0..len).step_by(MIN_TRACKED_DISTINCT_VALUES_PER_FIELD) {
                    let end = offset + (len - offset).min(MIN_TRACKED_DISTINCT_VALUES_PER_FIELD);
                    let keys = (offset..end).map(|idx| {
                        (!has_nulls || arr.is_valid(idx)).then(|| ($key)(arr.value(idx)))
                    });
                    if !accumulate_native_chunk(total, scratch, kind, keys, exact_only) {
                        return false;
                    }
                }
                return true;
            }
        }};
    }

    match array.data_type() {
        DataType::Int64 => native_counts!(Int64Array, Signed, |v| v as u64),
        DataType::Int32 => native_counts!(arrow_array::Int32Array, Signed, |v| v as u64),
        DataType::Int16 => native_counts!(arrow_array::Int16Array, Signed, |v| v as u64),
        DataType::Int8 => native_counts!(arrow_array::Int8Array, Signed, |v| v as u64),
        DataType::UInt64 => native_counts!(arrow_array::UInt64Array, Unsigned, |v| v),
        DataType::UInt32 => native_counts!(arrow_array::UInt32Array, Unsigned, u64::from),
        DataType::UInt16 => native_counts!(arrow_array::UInt16Array, Unsigned, u64::from),
        DataType::UInt8 => native_counts!(arrow_array::UInt8Array, Unsigned, u64::from),
        DataType::Float64 => native_counts!(Float64Array, F64, f64_canonical_bits),
        DataType::Float32 => native_counts!(arrow_array::Float32Array, F32, f32_canonical_bits),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            native_counts!(
                TimestampMillisecondArray,
                TimestampMillis,
                timestamp_millis_key
            )
        }
        DataType::Date32 => native_counts!(Date32Array, Signed, |v| v as u64),
        DataType::Boolean => native_counts!(BooleanArray, Bool, u64::from),
        _ => {}
    }
    // Batch schemas can change for a named field. In that case merge by
    // display string, including e.g. an integer 1 and the string "1".
    total.materialize_native();

    // Fast paths for the string-like types that dominate log payloads. Values are borrowed
    // straight out of the Arrow buffer into `scratch.str_counts`, so a heap `String` is only
    // allocated when a value is actually inserted into `total.counts`.
    match array.data_type() {
        DataType::Utf8 => {
            if let Some(arr) = array.as_any().downcast_ref::<StringArray>() {
                let has_nulls = arr.null_count() > 0;
                for offset in (0..len).step_by(MIN_TRACKED_DISTINCT_VALUES_PER_FIELD) {
                    let chunk_len = (len - offset).min(MIN_TRACKED_DISTINCT_VALUES_PER_FIELD);
                    if has_nulls {
                        accumulate_str_chunk(total, scratch, chunk_len, |i| {
                            let idx = offset + i;
                            if arr.is_null(idx) {
                                NULL_VALUE
                            } else {
                                arr.value(idx)
                            }
                        });
                    } else {
                        accumulate_str_chunk(total, scratch, chunk_len, |i| arr.value(offset + i));
                    }
                }
                return !exact_only || total.hll.is_none();
            }
        }
        DataType::Utf8View => {
            if let Some(arr) = array.as_any().downcast_ref::<StringViewArray>() {
                let has_nulls = arr.null_count() > 0;
                for offset in (0..len).step_by(MIN_TRACKED_DISTINCT_VALUES_PER_FIELD) {
                    let chunk_len = (len - offset).min(MIN_TRACKED_DISTINCT_VALUES_PER_FIELD);
                    if has_nulls {
                        accumulate_str_chunk(total, scratch, chunk_len, |i| {
                            let idx = offset + i;
                            if arr.is_null(idx) {
                                NULL_VALUE
                            } else {
                                arr.value(idx)
                            }
                        });
                    } else {
                        accumulate_str_chunk(total, scratch, chunk_len, |i| arr.value(offset + i));
                    }
                }
                return !exact_only || total.hll.is_none();
            }
        }
        DataType::Null => {
            for offset in (0..len).step_by(MIN_TRACKED_DISTINCT_VALUES_PER_FIELD) {
                let chunk_len = (len - offset).min(MIN_TRACKED_DISTINCT_VALUES_PER_FIELD) as i64;
                total.total_count += chunk_len;
                total.track_value(Cow::Borrowed(NULL_VALUE), chunk_len);
            }
            return !exact_only || total.hll.is_none();
        }
        _ => {}
    }

    for offset in (0..len).step_by(MIN_TRACKED_DISTINCT_VALUES_PER_FIELD) {
        let chunk_len = (len - offset).min(MIN_TRACKED_DISTINCT_VALUES_PER_FIELD);
        accumulate_generic_chunk(total, scratch, array, offset, chunk_len);
    }
    !exact_only || total.hll.is_none()
}

#[cfg(test)]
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
    let mut scratch = BatchScratch::default();
    if array.len() <= MIN_TRACKED_DISTINCT_VALUES_PER_FIELD {
        accumulate_array_chunks(&mut field_count, array.as_ref(), &mut scratch, false);
    } else {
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
            scratch.format_buf.clear();
            format_arrow_value_into(&mut scratch.format_buf, array.as_ref(), row_index);
            field_count.record_value(Cow::Borrowed(scratch.format_buf.as_str()));
        }
    }
    field_count.materialize_native();
    Some((field_name.to_string(), field_count))
}

#[cfg(test)]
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
    native: Option<NativeCounts>,
    hll: Option<HyperLogLog>,
    max_tracked_values: usize,
    /// Lower bound on the smallest count currently in `counts`. Tracked counts only ever grow, so a
    /// stale value stays a valid lower bound. Lets `track_value` reject candidates that cannot
    /// possibly evict anything without paying for a linear scan of `counts`.
    min_count_hint: i64,
    log_cardinality_cap: bool,
    /// Approximate heap bytes of the active candidate table and its labels.
    retained_bytes: usize,
}

impl FieldCountState {
    fn new(stream_name: String, field_name: String, max_field_statistics: usize) -> Self {
        Self::new_with_logging(stream_name, field_name, max_field_statistics, true)
    }

    #[cfg(test)]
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
            native: None,
            hll: None,
            max_tracked_values: tracked_distinct_value_limit(max_field_statistics),
            min_count_hint: i64::MAX,
            log_cardinality_cap,
            retained_bytes: 0,
        }
    }

    fn use_native(&mut self, kind: NativeKind) -> bool {
        if self.total_count == 0 {
            self.native = Some(NativeCounts {
                kind,
                values: FxHashMap::default(),
            });
        }
        self.native
            .as_ref()
            .is_some_and(|native| native.kind == kind)
    }

    fn materialize_native(&mut self) {
        let Some(native) = self.native.take() else {
            return;
        };
        self.min_count_hint = native
            .values
            .values()
            .map(|v| v.count)
            .min()
            .unwrap_or(i64::MAX);
        self.retained_bytes = 0;
        for (label, count) in native.into_labels(usize::MAX) {
            self.retained_bytes += label.len() + TRACKED_VALUE_OVERHEAD_BYTES;
            self.counts.insert(label, count);
        }
    }

    fn track_native<'a>(&mut self, key: Option<u64>, count: i64, label: impl FnOnce() -> &'a str) {
        let native = self.native.as_mut().unwrap();
        if let Some(candidate) = native.values.get_mut(&key) {
            candidate.count += count;
            return;
        }
        if native.values.len() < self.max_tracked_values {
            self.min_count_hint = self.min_count_hint.min(count);
            native
                .values
                .insert(key, NativeCount { count, label: None });
            self.retained_bytes = native.table_bytes();
            return;
        }

        // The sketch hashes xxh3_64 of the exact display bytes. Backfill the
        // bounded candidate set once, before the first unseen key is dropped.
        let hll = self.hll.get_or_insert_with(|| {
            let mut hll = HyperLogLog::new();
            let mut buf = String::new();
            for (&key, candidate) in &mut native.values {
                let text = native.kind.format(key, &mut buf);
                hll.add(text);
                candidate.label = Some(text.into());
                self.retained_bytes += text.len();
            }
            if self.log_cardinality_cap {
                debug!(stream = %self.stream_name, field = %self.field_name, "Field stats cardinality cap reached");
            }
            hll
        });
        let label = label();
        hll.add(label);
        if count <= self.min_count_hint {
            return;
        }
        let (&weakest, candidate) = native
            .values
            .iter()
            .min_by(|(_, a), (_, b)| a.count.cmp(&b.count).then_with(|| b.label.cmp(&a.label)))
            .unwrap();
        self.min_count_hint = candidate.count;
        if count > candidate.count {
            self.retained_bytes -= candidate.label.as_ref().unwrap().len();
            self.retained_bytes += label.len();
            native.values.remove(&weakest);
            native.values.insert(
                key,
                NativeCount {
                    count,
                    label: Some(label.into()),
                },
            );
        }
    }

    #[cfg(test)]
    fn record_value(&mut self, value: Cow<'_, str>) {
        self.total_count += 1;
        self.track_value(value, 1);
    }

    #[cfg(test)]
    fn merge_counts(&mut self, counts: HashMap<String, i64>) {
        for (value, count) in counts {
            self.total_count += count;
            self.track_value(Cow::Owned(value), count);
        }
    }

    #[cfg(test)]
    fn merge_state(&mut self, state: FieldCountState) {
        self.total_count += state.total_count;
        for (value, count) in state.counts {
            self.track_value(Cow::Owned(value), count);
        }
        if let Some(hll) = state.hll {
            self.sketch().merge(&hll);
        }
    }

    fn track_value(&mut self, value: Cow<'_, str>, count: i64) {
        if let Some(existing_count) = self.counts.get_mut(value.as_ref()) {
            *existing_count += count;
            return;
        }

        if self.counts.len() >= self.max_tracked_values || self.hll.is_some() {
            self.sketch().add(value.as_ref());
        }

        if self.counts.len() < self.max_tracked_values {
            self.min_count_hint = self.min_count_hint.min(count);
            self.retained_bytes = self
                .retained_bytes
                .saturating_add(value.len() + TRACKED_VALUE_OVERHEAD_BYTES);
            self.counts.insert(value.into_owned(), count);
            return;
        }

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
                self.retained_bytes = self
                    .retained_bytes
                    .saturating_sub(min_value.len())
                    .saturating_add(value.len());
                self.counts.insert(value.into_owned(), count);
            }
        }
    }

    /// Seed the sketch before an overflow can discard the first distinct value.
    fn sketch(&mut self) -> &mut HyperLogLog {
        self.hll.get_or_insert_with(|| {
            if self.log_cardinality_cap {
                debug!(
                    "Field stats cardinality cap reached for stream {} field {}. Tracking bounded top-value candidates with max_tracked_values={}",
                    self.stream_name, self.field_name, self.max_tracked_values
                );
            }
            let mut hll = HyperLogLog::new();
            for value in self.counts.keys() {
                hll.add(value);
            }
            hll
        })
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
        let tracked = self
            .native
            .as_ref()
            .map_or(self.counts.len(), |n| n.values.len()) as i64;
        if let Some(hll) = &self.hll {
            (hll.estimate().round() as i64).max(tracked)
        } else {
            tracked
        }
    }

    fn into_distinct_stats(self, max_field_statistics: usize) -> Vec<DistinctStat> {
        if max_field_statistics == 0 {
            return Vec::new();
        }
        let to_stat = |(distinct_value, count)| DistinctStat {
            distinct_value,
            count,
        };
        let mut distinct_stats: Vec<_> = if let Some(native) = self.native {
            native
                .into_labels(max_field_statistics)
                .map(to_stat)
                .collect()
        } else {
            self.counts.into_iter().map(to_stat).collect()
        };
        distinct_stats.sort_by(|left, right| {
            right
                .count
                .cmp(&left.count)
                .then_with(|| left.distinct_value.cmp(&right.distinct_value))
        });
        distinct_stats.truncate(max_field_statistics);
        distinct_stats.shrink_to_fit();
        distinct_stats
    }
}

fn tracked_distinct_value_limit(max_field_statistics: usize) -> usize {
    max_field_statistics.clamp(
        MIN_TRACKED_DISTINCT_VALUES_PER_FIELD,
        MAX_TRACKED_DISTINCT_VALUES_PER_FIELD,
    )
}

#[derive(Debug, PartialEq, Eq)]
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
        self.add_hash(hash_field_value(value));
    }

    fn add_hash(&mut self, hash: u64) {
        let register_index = (hash >> (u64::BITS - HLL_PRECISION_BITS)) as usize;
        let rank = ((hash << HLL_PRECISION_BITS).leading_zeros() + 1)
            .min(u64::BITS - HLL_PRECISION_BITS + 1) as u8;
        self.registers[register_index] = self.registers[register_index].max(rank);
    }

    #[cfg(test)]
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

macro_rules! try_downcast_into {
    ($ty:ty, $arr:expr, $buf:expr, $body:expr) => {
        if let Some(arr) = $arr.as_any().downcast_ref::<$ty>() {
            $body(arr);
        } else {
            warn!(
                "Expected {} for {:?}, but found {:?}",
                stringify!($ty),
                $arr.data_type(),
                $arr.data_type()
            );
            $buf.push_str("UNSUPPORTED");
        }
    };
}

/// Appends the formatted Arrow value at `idx` into `buf` without allocating a
/// per-row `String`.
fn format_arrow_value_into(buf: &mut String, array: &dyn Array, idx: usize) {
    if array.is_null(idx) {
        buf.push_str(NULL_VALUE);
        return;
    }

    match array.data_type() {
        DataType::Utf8 => try_downcast_into!(StringArray, array, buf, |arr: &StringArray| {
            buf.push_str(arr.value(idx));
        }),
        DataType::Utf8View => {
            try_downcast_into!(StringViewArray, array, buf, |arr: &StringViewArray| {
                buf.push_str(arr.value(idx));
            })
        }
        DataType::Binary => try_downcast_into!(BinaryArray, array, buf, |arr: &BinaryArray| {
            buf.push_str(&String::from_utf8_lossy(arr.value(idx)));
        }),
        DataType::BinaryView => {
            try_downcast_into!(BinaryViewArray, array, buf, |arr: &BinaryViewArray| {
                buf.push_str(&String::from_utf8_lossy(arr.value(idx)));
            })
        }
        DataType::Int64 => try_downcast_into!(Int64Array, array, buf, |arr: &Int64Array| {
            let _ = write!(buf, "{}", arr.value(idx));
        }),
        DataType::Int32 => try_downcast_into!(
            arrow_array::Int32Array,
            array,
            buf,
            |arr: &arrow_array::Int32Array| {
                let _ = write!(buf, "{}", arr.value(idx));
            }
        ),
        DataType::Int16 => try_downcast_into!(
            arrow_array::Int16Array,
            array,
            buf,
            |arr: &arrow_array::Int16Array| {
                let _ = write!(buf, "{}", arr.value(idx));
            }
        ),
        DataType::Int8 => try_downcast_into!(
            arrow_array::Int8Array,
            array,
            buf,
            |arr: &arrow_array::Int8Array| {
                let _ = write!(buf, "{}", arr.value(idx));
            }
        ),
        DataType::UInt64 => try_downcast_into!(
            arrow_array::UInt64Array,
            array,
            buf,
            |arr: &arrow_array::UInt64Array| {
                let _ = write!(buf, "{}", arr.value(idx));
            }
        ),
        DataType::UInt32 => try_downcast_into!(
            arrow_array::UInt32Array,
            array,
            buf,
            |arr: &arrow_array::UInt32Array| {
                let _ = write!(buf, "{}", arr.value(idx));
            }
        ),
        DataType::UInt16 => try_downcast_into!(
            arrow_array::UInt16Array,
            array,
            buf,
            |arr: &arrow_array::UInt16Array| {
                let _ = write!(buf, "{}", arr.value(idx));
            }
        ),
        DataType::UInt8 => try_downcast_into!(
            arrow_array::UInt8Array,
            array,
            buf,
            |arr: &arrow_array::UInt8Array| {
                let _ = write!(buf, "{}", arr.value(idx));
            }
        ),
        DataType::Float64 => try_downcast_into!(Float64Array, array, buf, |arr: &Float64Array| {
            let _ = write!(buf, "{}", arr.value(idx));
        }),
        DataType::Float32 => try_downcast_into!(
            arrow_array::Float32Array,
            array,
            buf,
            |arr: &arrow_array::Float32Array| {
                let _ = write!(buf, "{}", arr.value(idx));
            }
        ),
        DataType::Timestamp(TimeUnit::Millisecond, _) => try_downcast_into!(
            TimestampMillisecondArray,
            array,
            buf,
            |arr: &TimestampMillisecondArray| {
                format_timestamp_millis_into(buf, arr.value(idx));
            }
        ),
        DataType::Date32 => try_downcast_into!(Date32Array, array, buf, |arr: &Date32Array| {
            let _ = write!(buf, "{}", arr.value(idx));
        }),
        DataType::Boolean => try_downcast_into!(BooleanArray, array, buf, |arr: &BooleanArray| {
            buf.push_str(if arr.value(idx) { "true" } else { "false" });
        }),
        DataType::List(_field) => try_downcast_into!(
            arrow_array::ListArray,
            array,
            buf,
            |list_array: &arrow_array::ListArray| {
                let child_array = list_array.values();
                let offsets = list_array.value_offsets();
                let start = offsets[idx] as usize;
                let end = offsets[idx + 1] as usize;

                buf.push('[');
                for i in start..end {
                    if i > start {
                        buf.push_str(", ");
                    }
                    format_arrow_value_into(buf, child_array.as_ref(), i);
                }
                buf.push(']');
            }
        ),
        DataType::Null => buf.push_str(NULL_VALUE),
        _ => {
            warn!(
                "Unsupported array type for statistics: {:?}",
                array.data_type()
            );
            buf.push_str("UNSUPPORTED");
        }
    }
}

/// Function to format an Arrow value at a given index into a string.
#[cfg(test)]
fn format_arrow_value(array: &dyn Array, idx: usize) -> String {
    let mut buf = String::new();
    format_arrow_value_into(&mut buf, array, idx);
    buf
}

static PARQUET_DATETIME_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"date=(\d{4}-\d{2}-\d{2})\.hour=(\d{1,2})\.minute=(\d{1,2})")
        .expect("parquet datetime regex is valid")
});

#[inline(always)]
pub fn extract_datetime_from_parquet_path_regex(
    parquet_path: &Path,
) -> Result<DateTime<Utc>, Box<dyn std::error::Error>> {
    let filename = parquet_path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or("Invalid filename")?;

    if let Some(captures) = PARQUET_DATETIME_REGEX.captures(filename) {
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

/// Rejects a statistics request for a dataset the caller cannot query.
async fn authorize_stats_dataset(
    permissions: &[Permission],
    dataset_name: &str,
    tenant_id: &Option<String>,
) -> Result<(), QueryError> {
    // One outward response whether the dataset is forbidden or does not
    // exist, so the endpoint does not reveal which names are in use.
    user_auth_for_datasets(permissions, &[dataset_name.to_owned()], tenant_id)
        .await
        .map_err(|_| QueryError::Unauthorized)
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

    // Loads a stats stream this node has not seen yet, or (on query and prism
    // nodes) refreshes the schema of a resident one from storage.
    let stream_exists = PARSEABLE
        .create_stream_and_schema_from_storage(DATASET_STATS_STREAM_NAME, tenant_id)
        .await
        .map_err(|error| QueryError::Anyhow(error.into()))?;

    Ok(stream_exists && schema_is_ready())
}

/// True when there are no statistics to query on a node that serves them:
/// collection is disabled, or the stats stream does not exist yet (no Parquet
/// file has been processed) or does not have the queried columns yet.
async fn dataset_stats_unavailable(tenant_id: &Option<String>) -> Result<bool, QueryError> {
    if !matches!(
        PARSEABLE.options.mode,
        Mode::All | Mode::Query | Mode::Prism
    ) {
        return Ok(false);
    }
    Ok(!PARSEABLE.options.collect_dataset_stats
        || !is_dataset_stats_stream_ready(tenant_id).await?)
}

/// API handler to get the field stats for a dataset
/// If `fields` is empty, stats for all fields will be returned
/// If `fields` is provided, stats for those fields will be returned
pub async fn get_dataset_stats(
    req: HttpRequest,
    dataset_stats_request: Json<DataSetStatsRequest>,
) -> Result<HttpResponse, QueryError> {
    let offset = dataset_stats_request.offset.unwrap_or(0);
    let limit = dataset_stats_request.limit.unwrap_or(5);
    let tenant_id = get_tenant_id_from_request(&req)?;
    // The route only requires Query on some dataset. The statistics are read
    // from the shared internal stats stream, which every reader may query, so
    // the caller must also be allowed to query the dataset they describe.
    let session_key = extract_session_key_from_req(&req).map_err(|_| QueryError::Unauthorized)?;
    authorize_stats_dataset(
        &Users.get_permissions(&session_key),
        &dataset_stats_request.dataset_name,
        &tenant_id,
    )
    .await?;
    // Statistics that do not exist yet are an empty result, not a failed
    // query against a missing table. This answer is the same for every
    // dataset, and it is only given after the check above, so a caller who may
    // not query the dataset still gets the same "Unauthorized" as before.
    if dataset_stats_unavailable(&tenant_id).await? {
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
            let userid = get_user_from_request(&req).map_err(|_| QueryError::Unauthorized)?;
            let auth = if let Some((_, hash)) = CLUSTER_SECRET.get() {
                Some(prism_forwarding_headers(
                    hash,
                    tenant,
                    &userid,
                    TENANT_METADATA.get_global_query_auth(tenant).as_deref(),
                )?)
            } else {
                Some(prism_auth_without_secret(req.headers())?)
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

/// Auth for forwarding a Prism dataset-stats query to a querier without the
/// cluster secret: the caller's `Authorization` header, so the querier checks
/// the caller's own access. Anything else is rejected. A session cookie is
/// only valid on this node, and leaving the auth empty would make
/// `send_query_request` use the querier's own token and skip those checks.
fn prism_auth_without_secret(headers: &HeaderMap) -> Result<HeaderMap, QueryError> {
    let auth = headers
        .get(actix_web::http::header::AUTHORIZATION)
        .ok_or_else(|| {
            QueryError::CustomError(
                "P_CLUSTER_SECRET is required to forward this request to a querier".to_string(),
            )
        })?;
    let mut map = HeaderMap::new();
    map.insert(actix_web::http::header::AUTHORIZATION, auth.clone());
    Ok(map)
}

/// Headers for forwarding a Prism dataset-stats query to a querier with the
/// cluster secret. All values are server-side (stored global query auth,
/// cluster secret hash, the authenticated user id) apart from the tenant,
/// which was already validated from the request header.
fn prism_forwarding_headers(
    hash: &str,
    tenant: &str,
    userid: &str,
    global_query_auth: Option<&str>,
) -> Result<HeaderMap, HeaderBuildError> {
    let mut map = HeaderMap::new();
    if let Some(header) = global_query_auth {
        map.insert(
            HeaderName::from_static("authorization"),
            generated_text_header_value(header, "global query auth")?,
        );
    }
    map.insert(
        HeaderName::from_static(CLUSTER_SECRET_HEADER),
        generated_text_header_value(hash, "cluster secret hash")?,
    );
    map.insert(
        HeaderName::from_static("intra-cluster-tenant"),
        HeaderValue::from_str(tenant)
            .map_err(|_| HeaderBuildError::Input(ParseHeaderError::InvalidTenantId))?,
    );
    map.insert(
        HeaderName::from_static("intra-cluster-userid"),
        generated_text_header_value(userid, "user id")?,
    );
    Ok(map)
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
    use serde_json::json;
    use temp_dir::TempDir;

    use crate::handlers::http::modal::utils::ingest_utils::json_byte_size;
    use crate::storage::field_stats::{
        DATASET_STATS_CUSTOM_PARTITION, DatasetStats, DistinctStat, FieldCountState, FieldStat,
        NULL_VALUE, build_stats_sql, collect_all_field_stats_from_parquet_blocking,
        collect_field_counts, for_each_stats_row,
    };
    use crate::utils::json::apply_generic_flattening_for_partition;
    use crate::utils::json::flatten::{FlattenBudget, FlattenLimits, GENEROUS_LIMITS, legacy};

    #[test]
    fn differential_all_types_and_batches() {
        use super::*;
        use arrow_array::*;
        let n = FIELD_STATS_BATCH_ROWS * 2 + 137;
        let mut columns: Vec<Arc<dyn Array>> = Vec::new();
        macro_rules! primitive {
            ($ty:ty, $value:expr) => {
                columns.push(Arc::new(<$ty>::from_iter(
                    (0..n).map(|i| if i % 31 == 0 { None } else { Some(($value)(i)) }),
                )));
            };
        }
        primitive!(Int8Array, |i| (i % 17) as i8 - 8);
        primitive!(Int16Array, |i| (i % 17) as i16 - 8);
        primitive!(Int32Array, |i| (i % 17) as i32 - 8);
        primitive!(Int64Array, |i| (i % 17) as i64 - 8);
        primitive!(UInt8Array, |i| (i % 17) as u8);
        primitive!(UInt16Array, |i| (i % 17) as u16);
        primitive!(UInt32Array, |i| (i % 17) as u32);
        primitive!(UInt64Array, |i| (i % 17) as u64);
        primitive!(Float64Array, |i| [
            0.,
            -0.,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            1.234
        ][i % 6]);
        primitive!(Float32Array, |i| [
            0.,
            -0.,
            f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            1.234
        ][i % 6]);
        primitive!(TimestampMillisecondArray, |i| [
            i64::MIN,
            -1,
            0,
            1730000000123,
            i64::MAX
        ][i % 5]);
        primitive!(Date32Array, |i| (i % 17) as i32 - 8);
        primitive!(BooleanArray, |i| i % 2 == 0);
        let strings: Vec<_> = (0..n)
            .map(|i| [Some("NULL"), None, Some(""), Some("é\n")][i % 4])
            .collect();
        columns.push(Arc::new(StringArray::from(strings.clone())));
        columns.push(Arc::new(StringViewArray::from(strings)));
        let bytes: Vec<_> = (0..n)
            .map(|i| {
                [
                    Some(&b"abc"[..]),
                    None,
                    Some(&b"\xff"[..]),
                    Some(&b"\xfe"[..]),
                ][i % 4]
            })
            .collect();
        columns.push(Arc::new(BinaryArray::from(bytes.clone())));
        columns.push(Arc::new(BinaryViewArray::from(bytes)));
        columns.push(Arc::new(NullArray::new(n)));
        columns.push(Arc::new(ListArray::from_iter_primitive::<
            arrow_array::types::Int64Type,
            _,
            _,
        >((0..n).map(|i| {
            if i % 3 == 0 {
                None
            } else {
                Some(vec![Some((i % 7) as i64), None])
            }
        }))));
        // Above the cap: repeated high-cardinality app-like fields with known truth.
        primitive!(Int64Array, |i| (i % 3000) as i64);
        primitive!(Float64Array, |i| (i % 3000) as f64 / 7.);
        columns.push(Arc::new(StringArray::from_iter_values(
            (0..n).map(|i| format!("trace-{:08}", i % 3000)),
        )));
        let fields: Vec<_> = columns
            .iter()
            .enumerate()
            .map(|(i, a)| Field::new(format!("f{i}"), a.data_type().clone(), true))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        // Memoization alone must preserve counts, candidate eviction and every HLL register.
        for field in schema.fields() {
            let (_, old) = legacy_collect_field_counts("test", &batch, field.name(), 50).unwrap();
            let (_, new) = collect_field_counts("test", &batch, field.name(), 50).unwrap();
            assert_eq!(old.counts, new.counts);
            assert_eq!(old.hll, new.hll);
        }
        for offset in (0..n).step_by(1024) {
            let chunk = batch.slice(offset, (n - offset).min(1024));
            for field in schema.fields() {
                let (_, old) =
                    legacy_collect_field_counts("test", &chunk, field.name(), 50).unwrap();
                let (_, new) = collect_field_counts("test", &chunk, field.name(), 50).unwrap();
                assert_eq!(old.counts, new.counts);
                assert_eq!(old.hll, new.hll);
            }
        }
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("types.parquet");
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(19000))
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            schema.clone(),
            Some(props),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let old = legacy_collect_all_field_stats_from_parquet_blocking("test", &path, &schema, 50)
            .unwrap();
        let new =
            collect_all_field_stats_from_parquet_blocking("test", &path, &schema, 50).unwrap();
        for (index, (a, b)) in old.iter().zip(&new).enumerate() {
            assert_eq!(a.count, b.count);
            assert_eq!(a.distinct_count, b.distinct_count, "HLL {index}");
            assert_eq!(
                serde_json::to_value(a).unwrap(),
                serde_json::to_value(b).unwrap(),
                "field {index}"
            );
            if index >= 19 {
                let mut errors = Vec::new();
                for stats in [a, b] {
                    let mut error = 0;
                    for value in &stats.distinct_stats {
                        let truth = (0..n)
                            .filter(|&i| {
                                format_arrow_value(batch.column(index).as_ref(), i)
                                    == value.distinct_value
                            })
                            .count() as i64;
                        assert!(value.count <= truth);
                        error += truth - value.count;
                    }
                    errors.push(error);
                }
                // Keeping the original merge boundaries preserves the same approximation.
                assert_eq!(errors[0], errors[1]);
                println!(
                    "APPROX field={index} old/new retained undercount={errors:?}, distinct={}",
                    b.distinct_count
                );
            }
        }
        let missing = dir.path().join("missing");
        assert_eq!(
            legacy_collect_all_field_stats_from_parquet_blocking("t", &missing, &schema, 50)
                .unwrap_err()
                .to_string(),
            collect_all_field_stats_from_parquet_blocking("t", &missing, &schema, 50)
                .unwrap_err()
                .to_string()
        );
    }

    /// Strict differential harness for the very Parquet files used by the server benchmark.
    #[test]
    #[ignore]
    fn differential_benchmark_parquet() {
        use super::*;
        let path = std::env::var("FIELD_STATS_PARQUET").expect("FIELD_STATS_PARQUET path");
        let path = Path::new(&path);
        let schema = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
            .unwrap()
            .schema()
            .clone();
        let old =
            legacy_collect_all_field_stats_from_parquet_blocking("benchlogs", path, &schema, 50)
                .unwrap();
        let new =
            collect_all_field_stats_from_parquet_blocking("benchlogs", path, &schema, 50).unwrap();
        assert_eq!(
            serde_json::to_value(&old).unwrap(),
            serde_json::to_value(&new).unwrap()
        );
        // Ground truth for the reported top values, computed without cardinality caps.
        let mut truth: HashMap<String, HashMap<String, i64>> = HashMap::new();
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
            .unwrap()
            .with_batch_size(32768)
            .build()
            .unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
                let counts = truth.entry(field.name().clone()).or_default();
                for i in 0..array.len() {
                    *counts
                        .entry(format_arrow_value(array.as_ref(), i))
                        .or_default() += 1;
                }
            }
        }
        for field in &new {
            let counts = &truth[&field.field_name];
            let error: i64 = field
                .distinct_stats
                .iter()
                .map(|v| counts[&v.distinct_value] - v.count)
                .sum();
            assert!(
                field
                    .distinct_stats
                    .iter()
                    .all(|v| counts[&v.distinct_value] >= v.count)
            );
            println!(
                "GROUND_TRUTH field={} distinct_estimate={} truth={} reported_count_underestimate={error}",
                field.field_name,
                field.distinct_count,
                counts.len()
            );
        }
    }

    #[test]
    fn batched_event_matches_per_row_events() {
        use super::*;
        let ts = DateTime::from_timestamp_millis(1730000000000).unwrap();
        for stats in [uniform_stats(&[4, 2, 3]), uniform_stats(&[0, 2, 0])] {
            let custom = HashMap::from([(USER_AGENT_KEY.to_string(), "parseable".to_string())]);
            // The events for `stats`, grouping rows up to `max_event_bytes`, and how many
            // times the schema was read for them
            let events = |max_row_bytes, max_event_bytes, schema: &HashMap<_, _>| {
                let mut events = Vec::new();
                let reads = std::cell::Cell::new(0);
                for_each_stats_event(
                    &stats,
                    max_row_bytes,
                    max_event_bytes,
                    ts,
                    || {
                        reads.set(reads.get() + 1);
                        schema.clone()
                    },
                    &custom,
                    &None,
                    |event| {
                        events.push(event);
                        Ok(())
                    },
                )
                .unwrap();
                (events, reads.get())
            };
            let (mut whole, reads) = events(usize::MAX, u64::MAX, &HashMap::new());
            assert_eq!((whole.len(), reads), (1, 1));
            let event = whole.pop().unwrap();
            assert!(event.is_first_event); // one process call => at most one schema write
            let mut total = 0;
            for_each_stats_row(&stats, usize::MAX, |row, size| {
                let old = json::Event {
                    json: row,
                    p_timestamp: ts,
                }
                .into_event(
                    DATASET_STATS_STREAM_NAME.to_string(),
                    size,
                    &HashMap::new(),
                    false,
                    Some(&DATASET_STATS_CUSTOM_PARTITION.to_string()),
                    None,
                    SchemaVersion::V1,
                    StreamType::Internal,
                    &custom,
                    TelemetryType::Logs,
                    &None,
                    false,
                )?;
                // Union schema: absent null-only columns are equivalent to nulls in the batch.
                for (i, field) in old.rb.schema().fields().iter().enumerate() {
                    let new = event
                        .rb
                        .column_by_name(field.name())
                        .unwrap()
                        .slice(total, 1);
                    if old.rb.column(i).data_type() == &DataType::Null {
                        assert!(new.is_null(0));
                    } else {
                        assert_eq!(old.rb.column(i).to_data(), new.to_data());
                    }
                }
                assert_eq!(old.custom_partition_values, event.custom_partition_values);
                assert_eq!(old.parsed_timestamp, event.parsed_timestamp);
                total += 1;
                Ok(())
            })
            .unwrap();
            assert_eq!(total, event.rb.num_rows());
            let schema = event
                .rb
                .schema()
                .fields()
                .iter()
                .map(|f| (f.name().clone(), f.clone()))
                .collect();
            let known = events(usize::MAX, u64::MAX, &schema).0.pop().unwrap();
            assert_eq!(known.rb, event.rb);
            assert!(events(1, u64::MAX, &schema).0.is_empty());

            // A byte bound splits the rows into several events, in order and without loss,
            // and the schema is read again for each of them.
            let mut sizes = Vec::new();
            for_each_stats_row(&stats, usize::MAX, |_, size| {
                sizes.push(size);
                Ok(())
            })
            .unwrap();
            assert!(total >= 3, "{total}");
            for (bound, single_rows) in [(1, true), (sizes[0] + sizes[1], false)] {
                let (parts, reads) = events(usize::MAX, bound, &schema);
                assert_eq!(reads, parts.len());
                if single_rows {
                    assert_eq!(parts.len(), total);
                } else {
                    assert_eq!(parts[0].rb.num_rows(), 2);
                    assert!(parts.len() > 1 && parts.len() < total, "{}", parts.len());
                }
                let mut offset = 0;
                for part in &parts {
                    let rows = part.rb.num_rows();
                    for (i, field) in part.rb.schema().fields().iter().enumerate() {
                        let expected = known
                            .rb
                            .column_by_name(field.name())
                            .unwrap()
                            .slice(offset, rows);
                        if part.rb.column(i).data_type() == &DataType::Null {
                            assert_eq!(expected.logical_null_count(), rows);
                        } else {
                            assert_eq!(part.rb.column(i).to_data(), expected.to_data());
                        }
                    }
                    assert_eq!(part.custom_partition_values, known.custom_partition_values);
                    assert_eq!(part.parsed_timestamp, known.parsed_timestamp);
                    assert_eq!(
                        part.origin_size,
                        sizes[offset..offset + rows].iter().sum::<u64>()
                    );
                    offset += rows;
                }
                assert_eq!(offset, total);
            }
        }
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
    fn lazy_sketch_matches_eager_registers_across_evictions_and_compacts_top_values() {
        use super::{Cow, HyperLogLog, MIN_TRACKED_DISTINCT_VALUES_PER_FIELD};

        let mut state = FieldCountState::new("stream".into(), "field".into(), 50);
        let mut eager = HyperLogLog::new();
        let limit = MIN_TRACKED_DISTINCT_VALUES_PER_FIELD;
        for id in 0..limit {
            let value = format!("{id:04}");
            eager.add(&value);
            state.record_value(Cow::Owned(value));
        }
        state.record_value(Cow::Borrowed("0000"));
        assert!(state.hll.is_none());
        assert_eq!(state.total_count, (limit + 1) as i64);
        assert_eq!(state.distinct_count(), limit as i64);
        assert_eq!(state.counts["0000"], 2);

        for id in limit..(3 * limit) {
            let value = format!("{id:04}");
            eager.add(&value);
            state.track_value(Cow::Owned(value), 1);
        }
        eager.add("frequent");
        state.track_value(Cow::Borrowed("frequent"), 100);
        assert_eq!(state.hll.as_ref(), Some(&eager));
        assert_eq!(state.distinct_count(), eager.estimate().round() as i64);

        let top = state.into_distinct_stats(50);
        assert_eq!(top.len(), 50);
        assert_eq!(top.capacity(), 50);
        assert_eq!(
            (top[0].distinct_value.as_str(), top[0].count),
            ("frequent", 100)
        );
        assert_eq!((top[1].distinct_value.as_str(), top[1].count), ("0000", 2));
        assert_eq!(top[49].distinct_value, "0048");
    }

    #[test]
    fn staged_cache_charges_capacity_and_evicts_the_oldest_entry() {
        use super::{
            MAX_INLINE_FIELD_STATS_BYTES, MAX_STAGED_FIELD_STATS_CACHE_BYTES,
            StagedFieldStatsCache, field_stats_bytes,
        };
        use std::path::Path;

        let mut stats = Vec::with_capacity(8);
        let mut distinct_stats = Vec::with_capacity(50);
        distinct_stats.push(DistinctStat {
            distinct_value: String::with_capacity(64),
            count: 1,
        });
        stats.push(FieldStat {
            field_name: String::with_capacity(32),
            count: 1,
            distinct_count: 1,
            distinct_stats,
        });
        assert_eq!(
            field_stats_bytes(&stats),
            8 * size_of::<FieldStat>() + 50 * size_of::<DistinctStat>() + 32 + 64
        );

        let mut cache = StagedFieldStatsCache::default();
        for key in ["a", "b", "c", "d", "e"] {
            let stats =
                Vec::with_capacity((MAX_INLINE_FIELD_STATS_BYTES - 1024) / size_of::<FieldStat>());
            let bytes = field_stats_bytes(&stats);
            cache.insert(Path::new(key), 50, stats, bytes);
            assert!(cache.bytes <= MAX_STAGED_FIELD_STATS_CACHE_BYTES);
        }
        assert!(cache.remove(Path::new("a")).is_none());
        assert_eq!(cache.entries.len(), 4);
        for key in ["b", "c", "d", "e"] {
            assert!(cache.remove(Path::new(key)).is_some());
        }
        assert_eq!(cache.bytes, 0);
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

        assert!(state.hll.is_some());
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

        for rows in [1024, 8192, 32768, 65536] {
            let started = Instant::now();
            for _ in 0..3 {
                let stats =
                    super::collect_field_stats_with_batch_size("bench", &path, &schema, 50, rows)
                        .unwrap();
                assert_eq!(stats.len(), HIGH_CARD_FIELDS + LOW_CARD_FIELDS);
            }
            println!(
                "BATCH_BENCH rows={ROWS} fields={} batch={rows} mean_ms={:.3}",
                HIGH_CARD_FIELDS + LOW_CARD_FIELDS,
                started.elapsed().as_secs_f64() * 1000. / 3.
            );
        }
        let started = Instant::now();
        for _ in 0..3 {
            super::legacy_collect_all_field_stats_from_parquet_blocking(
                "bench", &path, &schema, 50,
            )
            .unwrap();
        }
        println!(
            "BATCH_BENCH legacy_mean_ms={:.3}",
            started.elapsed().as_secs_f64() * 1000. / 3.
        );
    }

    fn field_stat(name: &str, distinct_values: &[&str]) -> FieldStat {
        FieldStat {
            field_name: name.to_owned(),
            count: 10,
            distinct_count: distinct_values.len() as i64,
            distinct_stats: distinct_values
                .iter()
                .enumerate()
                .map(|(i, value)| DistinctStat {
                    distinct_value: (*value).to_owned(),
                    count: (distinct_values.len() - i) as i64,
                })
                .collect(),
        }
    }

    fn dataset_stats(field_stats: Vec<FieldStat>) -> DatasetStats {
        DatasetStats {
            dataset_name: "dataset".to_owned(),
            stats_id: "stats".to_owned(),
            field_stats,
        }
    }

    // `field{i}` with the distinct values `value0`, `value1`, ... up to `distinct_per_field[i]`
    fn uniform_stats(distinct_per_field: &[usize]) -> DatasetStats {
        dataset_stats(
            distinct_per_field
                .iter()
                .enumerate()
                .map(|(field, &distinct)| FieldStat {
                    field_name: format!("field{field}"),
                    count: 10,
                    distinct_count: distinct as i64,
                    distinct_stats: (0..distinct)
                        .map(|value| DistinctStat {
                            distinct_value: format!("value{value}"),
                            count: 1,
                        })
                        .collect(),
                })
                .collect(),
        )
    }

    // The rows `for_each_stats_row` hands over, with their sizes, and how many it skipped
    fn streamed_rows(
        stats: &DatasetStats,
        max_row_bytes: usize,
    ) -> (Vec<(serde_json::Value, u64)>, usize) {
        let mut rows = Vec::new();
        let skipped = for_each_stats_row(stats, max_row_bytes, |row, size| {
            rows.push((row, size));
            Ok(())
        })
        .unwrap();
        (rows, skipped)
    }

    // The rows the stats used to be ingested as: the stats as JSON, generically and then
    // structurally flattened by the oracle copies of those functions
    fn legacy_rows(stats: &DatasetStats) -> Vec<serde_json::Value> {
        let partition = DATASET_STATS_CUSTOM_PARTITION.to_string();
        legacy::generic_flattening(&serde_json::to_value(stats).unwrap())
            .unwrap()
            .into_iter()
            .map(|mut row| {
                legacy::flatten(&mut row, "_", Some(&partition), true).unwrap();
                row
            })
            .collect()
    }

    fn flatten_stats_payload(
        stats: &DatasetStats,
        limits: FlattenLimits,
    ) -> anyhow::Result<Vec<serde_json::Value>> {
        apply_generic_flattening_for_partition(
            serde_json::to_value(stats).unwrap(),
            None,
            None,
            Some(&DATASET_STATS_CUSTOM_PARTITION.to_string()),
            &mut FlattenBudget::new(limits),
        )
    }

    #[test]
    fn stats_rows_are_the_flattened_stats() {
        let cases = [
            dataset_stats(vec![field_stat("a", &["x", "y"])]),
            // A field without distinct values gets a row with a null `distinct_stats`
            dataset_stats(vec![
                field_stat("empty", &[]),
                field_stat("b", &["1"]),
                field_stat("also_empty", &[]),
            ]),
            dataset_stats(vec![field_stat(
                "esc\"aped\n",
                &["quo\"te", "back\\slash", "\u{1}ctl", "ünï", ""],
            )]),
            uniform_stats(&[3, 0, 2, 1]),
        ];
        for stats in cases {
            let (rows, skipped) =
                streamed_rows(&stats, FlattenLimits::DEFAULT.max_bytes_per_request);
            assert_eq!(skipped, 0);
            for (row, size) in &rows {
                assert_eq!(*size, json_byte_size(row));
            }
            let rows: Vec<_> = rows.into_iter().map(|(row, _)| row).collect();
            // Serialized, so that the order of the keys is compared too
            let expected = serde_json::to_string(&legacy_rows(&stats)).unwrap();
            assert_eq!(serde_json::to_string(&rows).unwrap(), expected);
            // The same as the stats flattened as one payload, which they were before
            let flattened = flatten_stats_payload(&stats, GENEROUS_LIMITS).unwrap();
            assert_eq!(serde_json::to_string(&flattened).unwrap(), expected);
        }

        let (rows, _) = streamed_rows(
            &dataset_stats(vec![field_stat("empty", &[]), field_stat("b", &["v"])]),
            FlattenLimits::DEFAULT.max_bytes_per_request,
        );
        let rows: Vec<_> = rows
            .iter()
            .map(|(row, _)| serde_json::to_string(row).unwrap())
            .collect();
        assert_eq!(
            rows,
            [
                r#"{"dataset_name":"dataset","stats_id":"stats","field_stats_field_name":"empty","field_stats_count":10,"field_stats_distinct_count":0,"field_stats_distinct_stats":null}"#,
                r#"{"dataset_name":"dataset","stats_id":"stats","field_stats_field_name":"b","field_stats_count":10,"field_stats_distinct_count":1,"field_stats_distinct_stats_distinct_value":"v","field_stats_distinct_stats_count":1}"#,
            ]
        );
    }

    #[test]
    fn stats_rows_keep_the_custom_partition_validation() {
        let mut stats = dataset_stats(vec![field_stat("a", &["x"])]);
        stats.dataset_name = "with.period".to_owned();
        let result = for_each_stats_row(
            &stats,
            FlattenLimits::DEFAULT.max_bytes_per_request,
            |_, _| unreachable!("a row with an invalid custom partition is not processed"),
        );
        assert!(result.is_err());
        assert!(flatten_stats_payload(&stats, GENEROUS_LIMITS).is_err());
    }

    #[test]
    fn stats_rows_over_one_byte_limit_are_all_processed() {
        // 1000 rows of about 225 bytes each, 225 KB together, against a limit of 512 bytes
        let stats = uniform_stats(&[25; 40]);
        let max_row_bytes = 512;
        let (rows, skipped) = streamed_rows(&stats, max_row_bytes);
        assert_eq!((rows.len(), skipped), (1000, 0));
        assert!(rows.iter().all(|(_, size)| *size <= max_row_bytes as u64));
        let total: u64 = rows.iter().map(|(_, size)| size).sum();
        assert!(total > 400 * max_row_bytes as u64, "{total}");
        assert_eq!(
            serde_json::to_string(&rows.into_iter().map(|(row, _)| row).collect::<Vec<_>>())
                .unwrap(),
            serde_json::to_string(&legacy_rows(&stats)).unwrap()
        );
        // Flattened as one payload under the same limit, nothing was ingested
        let limits = FlattenLimits {
            max_rows_per_event: 1000,
            max_rows_per_request: 1000,
            max_bytes_per_request: max_row_bytes,
        };
        assert!(flatten_stats_payload(&stats, limits).is_err());
    }

    #[test]
    fn stats_rows_skip_only_a_row_over_the_byte_limit() {
        let long_value = "v".repeat(600);
        let long_name = "f".repeat(600);
        let stats = dataset_stats(vec![
            field_stat("a", &["x", long_value.as_str(), "y"]),
            field_stat(&long_name, &["z"]),
            field_stat("b", &[]),
        ]);
        let (rows, skipped) = streamed_rows(&stats, 512);
        assert_eq!(skipped, 2);
        let kept: Vec<_> = rows
            .iter()
            .map(|(row, _)| {
                (
                    row["field_stats_field_name"].clone(),
                    row.get("field_stats_distinct_stats_distinct_value")
                        .cloned(),
                    row["field_stats_distinct_count"].clone(),
                )
            })
            .collect();
        assert_eq!(
            kept,
            [
                (json!("a"), Some(json!("x")), json!(3)),
                (json!("a"), Some(json!("y")), json!(3)),
                (json!("b"), None, json!(0)),
            ]
        );
        // The rows kept are those the stats were flattened into
        let legacy: Vec<_> = legacy_rows(&stats)
            .into_iter()
            .filter(|row| json_byte_size(row) <= 512)
            .collect();
        assert_eq!(
            serde_json::to_string(&rows.into_iter().map(|(row, _)| row).collect::<Vec<_>>())
                .unwrap(),
            serde_json::to_string(&legacy).unwrap()
        );
    }

    #[test]
    fn stats_rows_of_the_widest_payload_fit_the_default_byte_limit() {
        // Far more rows than the limits for ingested events allow, each processed on its own
        let fields = 300;
        let max_field_statistics = 50;
        let stats = uniform_stats(&[max_field_statistics; 300]);
        let mut rows = 0;
        let mut first = None;
        let skipped = for_each_stats_row(
            &stats,
            FlattenLimits::DEFAULT.max_bytes_per_request,
            |row, _| {
                if first.is_none() {
                    first = Some(row);
                }
                rows += 1;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!((rows, skipped), (fields * max_field_statistics, 0));
        assert_eq!(
            first.unwrap()["field_stats_distinct_stats_distinct_value"],
            "value0"
        );
    }

    #[test]
    fn compute_field_stats_from_batches_matches_parquet_decode() {
        use super::{compute_field_stats_from_batches, extract_datetime_from_parquet_path_regex};

        let schema = Arc::new(Schema::new(vec![
            Field::new("level", DataType::Utf8, true),
            Field::new("status", DataType::Int64, true),
            Field::new("latency", DataType::Float64, true),
            Field::new("ok", DataType::Boolean, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true),
            Field::new("trace_id", DataType::Utf8, true),
        ]));

        let make_batch = |start: usize, len: usize| -> RecordBatch {
            let levels = StringArray::from_iter(
                (start..start + len)
                    .map(|i| [Some("info"), Some("warn"), Some("error"), None][i % 4]),
            );
            let statuses = Int64Array::from_iter((start..start + len).map(|i| {
                if i % 11 == 0 {
                    None
                } else {
                    Some([200, 201, 404, 500][i % 4])
                }
            }));
            let latencies = Float64Array::from_iter((start..start + len).map(|i| {
                if i % 7 == 0 {
                    None
                } else {
                    Some((i % 13) as f64 * 0.5)
                }
            }));
            let oks = BooleanArray::from_iter(
                (start..start + len).map(|i| if i % 9 == 0 { None } else { Some(i % 2 == 0) }),
            );
            let ts = TimestampMillisecondArray::from_iter(
                (start..start + len).map(|i| Some(1_730_000_000_000 + (i % 5) as i64 * 1000)),
            );
            let trace_ids = StringArray::from_iter_values(
                (start..start + len).map(|i| format!("trace-{:05}", i % 1500)),
            );

            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(levels),
                    Arc::new(statuses),
                    Arc::new(latencies),
                    Arc::new(oks),
                    Arc::new(ts),
                    Arc::new(trace_ids),
                ],
            )
            .unwrap()
        };

        let batches = vec![make_batch(0, 2500), make_batch(2500, 1750)];
        let dir = TempDir::new().unwrap();
        let path = dir
            .path()
            .join("date=2026-11-28.hour=09.minute=15.host.data.parquet");
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2500))
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            schema.clone(),
            Some(props),
        )
        .unwrap();
        for batch in &batches {
            writer.write(batch).unwrap();
        }
        writer.close().unwrap();

        let from_batches = compute_field_stats_from_batches(&batches, "logs", &schema, 50);
        let from_parquet =
            collect_all_field_stats_from_parquet_blocking("logs", &path, &schema, 50).unwrap();

        assert_eq!(from_batches, from_parquet);
        assert_eq!(
            serde_json::to_value(&from_batches).unwrap(),
            serde_json::to_value(&from_parquet).unwrap()
        );

        // Exercise cached regex on the same filename.
        let dt = extract_datetime_from_parquet_path_regex(&path).unwrap();
        assert_eq!(dt.to_rfc3339(), "2026-11-28T09:15:00+00:00");
    }

    #[tokio::test]
    async fn staged_field_stats_cache_handoff_and_schema_filtering() {
        use super::{
            cache_staged_field_stats, compute_field_stats_from_batches, resolve_field_stats,
        };

        let full_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            full_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![Some("x"), Some("y"), Some("x")])),
                Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(1)])),
            ],
        )
        .unwrap();
        let expected = compute_field_stats_from_batches(&[batch], "logs", &full_schema, 50);

        // Non-existent path proves `resolve_field_stats` serves purely from memory on cache hit.
        let virtual_path = std::path::PathBuf::from(format!(
            "/nonexistent/date=2026-11-28.hour=10.minute=05.{}.parquet",
            uuid::Uuid::new_v4()
        ));
        cache_staged_field_stats(&virtual_path, 50, expected.clone());

        let reordered_schema = Schema::new(vec![
            Field::new("b", DataType::Int64, true),
            Field::new("missing_in_file", DataType::Utf8, true),
            Field::new("a", DataType::Utf8, true),
        ]);
        let resolved = resolve_field_stats("logs", &virtual_path, &reordered_schema, 50)
            .await
            .unwrap();
        assert_eq!(resolved, vec![expected[1].clone(), expected[0].clone()]);

        // Entry is consumed on first read, so a second call falls back to disk and errors.
        assert!(
            resolve_field_stats("logs", &virtual_path, &full_schema, 50)
                .await
                .is_err()
        );

        // Mismatched max_field_statistics rejects cached stats and falls back to disk.
        cache_staged_field_stats(&virtual_path, 25, expected);
        assert!(
            resolve_field_stats("logs", &virtual_path, &full_schema, 50)
                .await
                .is_err()
        );
    }

    #[test]
    fn floating_point_zero_signs_and_nan_payloads_keep_their_legacy_counts() {
        use super::compute_field_stats_from_batches;
        use arrow_array::Float32Array;

        let floats = Float32Array::from(vec![
            Some(0.),
            Some(-0.),
            Some(-0.),
            Some(f32::NAN),
            Some(f32::from_bits(0xff80_0001)),
            Some(f32::INFINITY),
            Some(f32::NEG_INFINITY),
            None,
        ]);
        let doubles = Float64Array::from_iter(floats.iter().map(|v| v.map(f64::from)));
        let batch = RecordBatch::try_from_iter([
            ("f32", Arc::new(floats) as arrow_array::ArrayRef),
            ("f64", Arc::new(doubles) as arrow_array::ArrayRef),
        ])
        .unwrap();
        let schema = batch.schema();
        let stats = compute_field_stats_from_batches(&[batch], "zero", &schema, 8);
        for field in stats {
            assert_eq!(field.distinct_count, 6);
            assert_eq!(
                field
                    .distinct_stats
                    .iter()
                    .map(|s| (s.distinct_value.as_str(), s.count))
                    .collect::<Vec<_>>(),
                [
                    ("-0", 2),
                    ("NaN", 2),
                    ("-inf", 1),
                    ("0", 1),
                    ("NULL", 1),
                    ("inf", 1)
                ]
            );
        }
    }

    #[test]
    fn native_numeric_counts_and_hll_match_legacy_display_bytes() {
        use super::{FieldStatsAccumulator, HyperLogLog, format_arrow_value};
        use arrow_array::{Float32Array, UInt64Array};

        let schema = Arc::new(Schema::new(vec![
            Field::new("f64", DataType::Float64, true),
            Field::new("f32", DataType::Float32, true),
            Field::new("i64", DataType::Int64, true),
            Field::new("u64", DataType::UInt64, true),
        ]));
        let n = 1800;
        let doubles = [
            0.,
            -0.,
            f64::from_bits(1),
            -f64::from_bits(1),
            f64::NAN,
            f64::from_bits(0xfff0_0000_0000_0001),
            f64::INFINITY,
            f64::MAX,
        ];
        let singles = [
            0.,
            -0.,
            f32::from_bits(1),
            -f32::from_bits(1),
            f32::NAN,
            f32::from_bits(0xff80_0001),
            f32::NEG_INFINITY,
            f32::MAX,
        ];
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from_iter((0..n).map(|i| {
                    (i % 29 != 0).then(|| {
                        if i % 4 == 0 {
                            doubles[(i / 4) % 8]
                        } else {
                            (i as f64) / 7.
                        }
                    })
                }))),
                Arc::new(Float32Array::from_iter((0..n).map(|i| {
                    (i % 29 != 0).then(|| {
                        if i % 4 == 0 {
                            singles[(i / 4) % 8]
                        } else {
                            (i as f32) / 7.
                        }
                    })
                }))),
                Arc::new(Int64Array::from_iter_values((0..n).map(|i| {
                    if i % 2 == 0 {
                        i64::MIN + i as i64
                    } else {
                        i64::MAX - i as i64
                    }
                }))),
                Arc::new(UInt64Array::from_iter_values(
                    (0..n).map(|i| u64::MAX - i as u64),
                )),
            ],
        )
        .unwrap();
        let batches = [batch.slice(0, 773), batch.slice(773, n - 773)];
        let new = || FieldStatsAccumulator::new("numeric", &schema, 64);
        let mut acc = new();
        acc.update(&batches[0]);
        for (_, field) in &acc.field_counts {
            assert!(field.counts.is_empty());
            assert!(
                field
                    .native
                    .as_ref()
                    .unwrap()
                    .values
                    .values()
                    .all(|v| v.label.is_none())
            );
        }
        let exact = legacy_compute_field_stats_from_batches(&batches[..1], "numeric", &schema, 64);
        let bytes = acc.retained_bytes();
        assert_eq!(
            new().update_inline(&batches[0], bytes).unwrap().finish(),
            exact
        );
        assert!(new().update_inline(&batches[0], bytes - 1).is_none());
        assert!(new().update_inline(&batch, usize::MAX).is_none());

        acc.update(&batches[1]);
        for ((_, state), column) in acc.field_counts.iter().zip(batch.columns()) {
            let mut eager = HyperLogLog::new();
            for row in 0..n {
                eager.add(&format_arrow_value(column.as_ref(), row));
            }
            assert_eq!(state.hll.as_ref(), Some(&eager));
        }
        assert_eq!(
            acc.finish(),
            legacy_compute_field_stats_from_batches(&batches, "numeric", &schema, 64)
        );
    }

    #[test]
    fn inline_budget_includes_final_float_display_strings() {
        use super::{FieldStatsAccumulator, field_stats_bytes};
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Float64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Float64Array::from_iter_values(
                (1..65).map(f64::from_bits),
            ))],
        )
        .unwrap();
        let collect = || {
            FieldStatsAccumulator::new("subnormals", &schema, 64)
                .update_inline(&batch, usize::MAX)
                .unwrap()
        };
        let native_bytes = collect().retained_bytes();
        let exact = collect().finish_inline(usize::MAX).unwrap();
        let bytes = field_stats_bytes(&exact);
        assert!(bytes > native_bytes);
        assert_eq!(collect().finish_inline(bytes).unwrap(), exact);
        assert!(collect().finish_inline(bytes - 1).is_none());
    }

    #[test]
    fn changing_numeric_field_type_merges_by_display_value() {
        use super::compute_field_stats_from_batches;
        use arrow_array::ArrayRef;
        let batch = |array: ArrayRef| RecordBatch::try_from_iter([("v", array)]).unwrap();
        // The same name can reach the accumulator under different batch
        // schemas. "1" and "NULL" must retain the identities they had as numbers.
        for rows in [32, 1100] {
            let batches = [
                batch(Arc::new(Int64Array::from_iter(
                    (0..rows).map(|i| (i != 0).then_some(i)),
                ))),
                batch(Arc::new(Float64Array::from(vec![
                    Some(1.),
                    None,
                    Some(-0.),
                    Some(0.),
                ]))),
                batch(Arc::new(StringArray::from(vec!["1", "NULL", "-0", "0"]))),
            ];
            let schema = batches[0].schema();
            assert_eq!(
                compute_field_stats_from_batches(&batches, "mixed", &schema, 20),
                legacy_compute_field_stats_from_batches(&batches, "mixed", &schema, 20)
            );
        }
    }

    #[test]
    fn accumulator_reports_retained_bytes_and_approximate_mode() {
        use super::{
            FieldStatsAccumulator, MAX_INLINE_FIELD_STATS_BYTES, TRACKED_VALUE_OVERHEAD_BYTES,
        };

        let schema = Schema::new(vec![Field::new("v", DataType::Utf8, true)]);
        let batch_of = |values: std::ops::Range<usize>| {
            RecordBatch::try_new(
                Arc::new(schema.clone()),
                vec![Arc::new(StringArray::from_iter_values(
                    values.map(|value| format!("{value:0100}")),
                ))],
            )
            .unwrap()
        };
        let mut accumulator = FieldStatsAccumulator::new("s", &schema, 5);
        assert_eq!(accumulator.retained_bytes(), 0);
        assert!(!accumulator.exceeds_inline_budget(0));

        // 1,000 distinct 100-byte values: exact, and counted by their bytes.
        accumulator.update(&batch_of(0..1000));
        let exact = 1000 * (100 + TRACKED_VALUE_OVERHEAD_BYTES);
        assert_eq!(accumulator.retained_bytes(), exact);
        assert!(!accumulator.is_approximate());
        assert!(!accumulator.exceeds_inline_budget(MAX_INLINE_FIELD_STATS_BYTES));
        assert!(accumulator.exceeds_inline_budget(exact - 1));
        // Repeated values add no bytes.
        accumulator.update(&batch_of(0..1000));
        assert_eq!(accumulator.retained_bytes(), exact);

        // Past the 1,024 tracked values the counts are approximate, and the
        // tracked bytes stay bounded by the tracked-value limit.
        accumulator.update(&batch_of(1000..5000));
        assert!(accumulator.is_approximate());
        assert!(accumulator.exceeds_inline_budget(MAX_INLINE_FIELD_STATS_BYTES));
        assert_eq!(
            accumulator.retained_bytes(),
            1024 * (100 + TRACKED_VALUE_OVERHEAD_BYTES)
        );
    }

    #[test]
    fn staged_cache_skips_statistics_over_the_inline_budget() {
        use super::{
            MAX_INLINE_FIELD_STATS_BYTES, cache_staged_field_stats, field_stats_bytes,
            take_staged_field_stats,
        };

        let stats_of = |value_bytes: usize| {
            vec![FieldStat {
                field_name: "message".to_string(),
                count: 1,
                distinct_count: 1,
                distinct_stats: vec![DistinctStat {
                    distinct_value: "m".repeat(value_bytes),
                    count: 1,
                }],
            }]
        };
        let path = std::path::PathBuf::from(format!(
            "/nonexistent/budget.{}.parquet",
            uuid::Uuid::new_v4()
        ));
        let small = stats_of(16);
        assert!(field_stats_bytes(&small) < 1024);
        cache_staged_field_stats(&path, 5, small.clone());
        assert_eq!(take_staged_field_stats(&path, 5), Some(small.clone()));

        // An oversized entry is not cached, and does not keep an older one.
        cache_staged_field_stats(&path, 5, small);
        let large = stats_of(MAX_INLINE_FIELD_STATS_BYTES + 1);
        assert!(field_stats_bytes(&large) > MAX_INLINE_FIELD_STATS_BYTES);
        cache_staged_field_stats(&path, 5, large);
        assert_eq!(take_staged_field_stats(&path, 5), None);
    }

    #[test]
    fn extract_datetime_from_parquet_path_regex_cached() {
        use super::extract_datetime_from_parquet_path_regex;

        let dt_padded = extract_datetime_from_parquet_path_regex(std::path::Path::new(
            "/staging/date=2026-07-04.hour=03.minute=09.node.data.parquet",
        ))
        .unwrap();
        assert_eq!(dt_padded.to_rfc3339(), "2026-07-04T03:09:00+00:00");

        let dt_single_digit = extract_datetime_from_parquet_path_regex(std::path::Path::new(
            "/staging/date=2026-07-04.hour=3.minute=9.node.data.parquet",
        ))
        .unwrap();
        assert_eq!(dt_single_digit, dt_padded);

        assert!(
            extract_datetime_from_parquet_path_regex(std::path::Path::new(
                "/staging/not_a_timestamped_file.parquet"
            ))
            .is_err()
        );
    }

    fn legacy_compute_field_stats_from_batches(
        batches: &[RecordBatch],
        stream_name: &str,
        schema: &Schema,
        max_field_statistics: usize,
    ) -> Vec<FieldStat> {
        use super::{
            MIN_TRACKED_DISTINCT_VALUES_PER_FIELD, legacy_collect_batch_field_counts_parallel,
            merge_field_counts,
        };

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
            if batch.num_rows() == 0 {
                continue;
            }
            for offset in (0..batch.num_rows()).step_by(MIN_TRACKED_DISTINCT_VALUES_PER_FIELD) {
                let chunk = batch.slice(
                    offset,
                    (batch.num_rows() - offset).min(MIN_TRACKED_DISTINCT_VALUES_PER_FIELD),
                );
                let batch_field_counts = legacy_collect_batch_field_counts_parallel(
                    stream_name,
                    &chunk,
                    &field_names,
                    max_field_statistics,
                );
                for (field_name, batch_field_count) in batch_field_counts {
                    merge_field_counts(&mut field_counts, &field_name, batch_field_count);
                }
            }
        }

        field_names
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
            .collect()
    }

    #[test]
    fn accumulator_matches_legacy_high_cardinality_columns() {
        use super::compute_field_stats_from_batches;

        let schema = Arc::new(Schema::new(vec![
            Field::new("utf8_unique", DataType::Utf8, true),
            Field::new("utf8_view_unique", DataType::Utf8View, true),
            Field::new("int64_unique", DataType::Int64, true),
            Field::new("float64_unique", DataType::Float64, true),
            Field::new(
                "ts_unique",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("utf8_sparse_nulls", DataType::Utf8, true),
            Field::new("int64_sparse_nulls", DataType::Int64, true),
        ]));

        let make_batch = |start: usize, len: usize| -> RecordBatch {
            let utf8_unique =
                StringArray::from_iter_values((start..start + len).map(|i| format!("req-{i:06}")));
            let utf8_view_unique = StringViewArray::from_iter_values(
                (start..start + len).map(|i| format!("span-view-{i:06}-payload")),
            );
            let int64_unique = Int64Array::from_iter_values((start..start + len).map(|i| i as i64));
            let float64_unique =
                Float64Array::from_iter_values((start..start + len).map(|i| i as f64 * 0.125));
            let ts_unique = TimestampMillisecondArray::from_iter_values(
                (start..start + len).map(|i| 1_730_000_000_000 + i as i64),
            );
            let utf8_sparse_nulls = StringArray::from_iter((start..start + len).map(|i| {
                if i % 97 == 0 {
                    None
                } else {
                    Some(format!("u-{i:06}"))
                }
            }));
            let int64_sparse_nulls = Int64Array::from_iter(
                (start..start + len).map(|i| if i % 53 == 0 { None } else { Some(i as i64) }),
            );

            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(utf8_unique),
                    Arc::new(utf8_view_unique),
                    Arc::new(int64_unique),
                    Arc::new(float64_unique),
                    Arc::new(ts_unique),
                    Arc::new(utf8_sparse_nulls),
                    Arc::new(int64_sparse_nulls),
                ],
            )
            .unwrap()
        };

        // 12,345 rows (>10,000) split across uneven batches that straddle 1,024-row chunks.
        let batches = vec![
            make_batch(0, 3_100),
            make_batch(3_100, 4_500),
            make_batch(7_600, 4_745),
        ];

        let actual = compute_field_stats_from_batches(&batches, "high_card", &schema, 50);
        let expected = legacy_compute_field_stats_from_batches(&batches, "high_card", &schema, 50);

        assert_eq!(actual, expected);
        for stat in &actual {
            assert_eq!(stat.count, 12_345, "field {}", stat.field_name);
            assert!(
                stat.distinct_count > 10_000,
                "field {} HLL estimate too low: {}",
                stat.field_name,
                stat.distinct_count
            );
        }
    }

    #[test]
    fn accumulator_matches_legacy_zipfian_and_repeated_tail_across_chunk_boundaries() {
        use super::compute_field_stats_from_batches;

        let schema = Arc::new(Schema::new(vec![
            Field::new("utf8_tail_evict", DataType::Utf8, true),
            Field::new("utf8_view_zipf", DataType::Utf8View, true),
            Field::new("int64_tail_evict", DataType::Int64, true),
            Field::new("float64_tail_evict", DataType::Float64, true),
            Field::new(
                "ts_tail_evict",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
        ]));

        // Build 5,120 rows (5 full 1,024-row chunks) plus a 333-row partial chunk:
        // - Chunk 0 fills all 1,024 tracked slots (counts of 1, plus a couple repeated keys).
        // - Chunks 1..5 start each 1,024-row chunk with 40 unique values (past any 32-row
        //   prefix probe) followed by repeated tail bursts that exceed `min_count_hint` and
        //   force evictions and lexicographical tie-breaking!
        let total_rows = 5 * 1024 + 333;
        let mut s_vals: Vec<Option<String>> = Vec::with_capacity(total_rows);
        let mut sv_vals: Vec<Option<String>> = Vec::with_capacity(total_rows);
        let mut i_vals: Vec<Option<i64>> = Vec::with_capacity(total_rows);
        let mut f_vals: Vec<Option<f64>> = Vec::with_capacity(total_rows);
        let mut ts_vals: Vec<Option<i64>> = Vec::with_capacity(total_rows);

        for row in 0..total_rows {
            let chunk = row / 1024;
            let pos = row % 1024;

            if chunk == 0 {
                // Leave 12 slots open after chunk 0 (by repeating one value 13 times)
                // so chunk 1 exercises the transition-chunk overflow path too.
                let id = if pos < 13 { 0 } else { pos };
                s_vals.push(Some(format!("val-{id:05}")));
                i_vals.push(Some(id as i64));
                f_vals.push(Some(id as f64 + 0.25));
                ts_vals.push(Some(1_730_000_000_000 + id as i64 * 1000));
            } else if pos < 45 {
                // High-cardinality prefix (>32 unique items).
                let id = chunk * 10_000 + pos;
                s_vals.push(Some(format!("prefix-{id:06}")));
                i_vals.push(Some(id as i64));
                f_vals.push(Some(id as f64 + 0.5));
                ts_vals.push(Some(1_730_100_000_000 + id as i64 * 1000));
            } else if pos < 95 {
                // Repeated unseen tail burst (50 occurrences -> must evict weak entries).
                let burst_id = 900_000 + chunk;
                s_vals.push(Some(format!("burst-{burst_id}")));
                i_vals.push(Some(burst_id as i64));
                f_vals.push(Some(burst_id as f64));
                ts_vals.push(Some(1_730_200_000_000 + burst_id as i64 * 1000));
            } else if pos < 145 {
                // Second repeated unseen burst with identical count (50) to test tie-breaking.
                let burst_id = 800_000 + chunk;
                s_vals.push(Some(format!("burst-{burst_id}")));
                i_vals.push(Some(burst_id as i64));
                f_vals.push(Some(burst_id as f64));
                ts_vals.push(Some(1_730_200_000_000 + burst_id as i64 * 1000));
            } else if pos < 200 {
                // Repeated existing values from chunk 0 (growing counts above initial hint).
                let existing = (pos % 10) + 20;
                s_vals.push(Some(format!("val-{existing:05}")));
                i_vals.push(Some(existing as i64));
                f_vals.push(Some(existing as f64 + 0.25));
                ts_vals.push(Some(1_730_000_000_000 + existing as i64 * 1000));
            } else {
                // Mix of unique noise and nulls.
                if pos % 73 == 0 {
                    s_vals.push(None);
                    i_vals.push(None);
                    f_vals.push(None);
                    ts_vals.push(None);
                } else {
                    let id = chunk * 10_000 + pos;
                    s_vals.push(Some(format!("noise-{id:06}")));
                    i_vals.push(Some(id as i64));
                    f_vals.push(Some(id as f64 + 0.75));
                    ts_vals.push(Some(1_730_300_000_000 + id as i64 * 1000));
                }
            }

            // Zipfian-like distribution across 2,500 distinct values for Utf8View.
            let zipf_bucket = if row % 5 == 0 {
                row % 16
            } else if row % 3 == 0 {
                16 + (row % 200)
            } else {
                216 + (row % 2_300)
            };
            sv_vals.push(if row % 89 == 0 {
                None
            } else {
                Some(format!("zipf-{zipf_bucket:04}"))
            });
        }

        let full_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(s_vals)),
                Arc::new(StringViewArray::from(sv_vals)),
                Arc::new(Int64Array::from(i_vals)),
                Arc::new(Float64Array::from(f_vals)),
                Arc::new(TimestampMillisecondArray::from(ts_vals)),
            ],
        )
        .unwrap();

        // Test both single large batch and multi-batch splits that align/misalign with 1024.
        for batches in [
            vec![full_batch.clone()],
            vec![
                full_batch.slice(0, 2048),
                full_batch.slice(2048, 1500),
                full_batch.slice(3548, total_rows - 3548),
            ],
        ] {
            let actual = compute_field_stats_from_batches(&batches, "zipf_stream", &schema, 30);
            let expected =
                legacy_compute_field_stats_from_batches(&batches, "zipf_stream", &schema, 30);
            assert_eq!(actual, expected);

            // Confirm repeated tail bursts actually evicted weak entries and landed in top stats.
            let int_stat = actual
                .iter()
                .find(|s| s.field_name == "int64_tail_evict")
                .unwrap();
            assert!(
                int_stat
                    .distinct_stats
                    .iter()
                    .any(|d| d.distinct_value == "900001" && d.count == 50),
                "expected repeated tail burst 900001 with count 50 in {:?}",
                int_stat.distinct_stats
            );
        }
    }

    #[test]
    fn accumulator_handles_nulls_nans_signed_zero_empty_batches_and_wide_schemas() {
        use super::{FieldStatsAccumulator, compute_field_stats_from_batches};
        use arrow_array::{Float32Array, NullArray};

        // 1. NaN bit patterns, -0.0 vs +0.0, invalid timestamps, and all-null columns.
        let edge_schema = Arc::new(Schema::new(vec![
            Field::new("f64_edge", DataType::Float64, true),
            Field::new("f32_edge", DataType::Float32, true),
            Field::new(
                "ts_edge",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("all_null", DataType::Null, true),
        ]));

        // Include distinct NaN bit patterns and out-of-range timestamps, crossing 1,024 cap
        // so canonicalization is exercised both below and above capacity.
        let n = 2_200;
        let f64_vals: Vec<Option<f64>> = (0..n)
            .map(|i| match i {
                0..=1050 => Some(i as f64 + 10.0),
                1051..=1060 => Some(0.0),
                1061..=1075 => Some(-0.0),
                1076..=1085 => Some(f64::NAN),
                1086..=1095 => Some(-f64::NAN),
                1096..=1105 => Some(f64::from_bits(0x7ff8_0000_0000_0001)),
                1106..=1115 => Some(f64::from_bits(0xfff8_0000_0000_0002)),
                1116..=1120 => None,
                _ => Some((i % 7) as f64),
            })
            .collect();
        let f32_vals: Vec<Option<f32>> = (0..n)
            .map(|i| match i {
                0..=1050 => Some(i as f32 + 10.0),
                1051..=1060 => Some(0.0_f32),
                1061..=1075 => Some(-0.0_f32),
                1076..=1085 => Some(f32::NAN),
                1086..=1095 => Some(-f32::NAN),
                1096..=1105 => Some(f32::from_bits(0x7fc0_0001)),
                1106..=1110 => None,
                _ => Some((i % 5) as f32),
            })
            .collect();
        let ts_vals: Vec<Option<i64>> = (0..n)
            .map(|i| match i {
                0..=1050 => Some(1_730_000_000_000 + i as i64),
                1051..=1065 => Some(i64::MIN),
                1066..=1080 => Some(i64::MAX),
                1081..=1090 => Some(i64::MIN + 1),
                1091..=1100 => None,
                _ => Some(0),
            })
            .collect();

        let empty_edge = RecordBatch::new_empty(edge_schema.clone());
        let edge_batch = RecordBatch::try_new(
            edge_schema.clone(),
            vec![
                Arc::new(Float64Array::from(f64_vals)),
                Arc::new(Float32Array::from(f32_vals)),
                Arc::new(TimestampMillisecondArray::from(ts_vals)),
                Arc::new(NullArray::new(n)),
            ],
        )
        .unwrap();

        let batches = vec![empty_edge.clone(), edge_batch, empty_edge.clone()];
        let actual = compute_field_stats_from_batches(&batches, "edges", &edge_schema, 50);
        let expected = legacy_compute_field_stats_from_batches(&batches, "edges", &edge_schema, 50);
        assert_eq!(actual, expected);

        // Verify -0 and 0 remain distinct and all NaN bit patterns aggregated into "NaN".
        let f64_stat = actual.iter().find(|s| s.field_name == "f64_edge").unwrap();
        assert!(
            f64_stat
                .distinct_stats
                .iter()
                .any(|d| d.distinct_value == "-0" && d.count == 15)
        );
        assert!(
            f64_stat
                .distinct_stats
                .iter()
                .any(|d| d.distinct_value == "NaN" && d.count == 40)
        );
        let ts_stat = actual.iter().find(|s| s.field_name == "ts_edge").unwrap();
        assert!(
            ts_stat
                .distinct_stats
                .iter()
                .any(|d| d.distinct_value == "INVALID_TIMESTAMP" && d.count == 40)
        );

        // All-empty batches yield no field stats.
        assert!(
            compute_field_stats_from_batches(&[empty_edge], "edges", &edge_schema, 50).is_empty()
        );

        // 2. Wide schema (128 columns) with partial batches where some columns are absent.
        let wide_fields: Vec<Field> = (0..128)
            .map(|i| {
                let dt = match i % 4 {
                    0 => DataType::Utf8,
                    1 => DataType::Utf8View,
                    2 => DataType::Int64,
                    _ => DataType::Float64,
                };
                Field::new(format!("col_{i:03}"), dt, true)
            })
            .collect();
        let wide_schema = Arc::new(Schema::new(wide_fields));
        let rows = 2_300;
        let wide_cols: Vec<Arc<dyn Array>> = (0..128)
            .map(|c| -> Arc<dyn Array> {
                match c % 4 {
                    0 => Arc::new(StringArray::from_iter_values(
                        (0..rows).map(|r| format!("c{c}-{}", r % (10 + c * 15))),
                    )),
                    1 => Arc::new(StringViewArray::from_iter_values(
                        (0..rows).map(|r| format!("v{c}-{}", r % (5 + c * 11))),
                    )),
                    2 => Arc::new(Int64Array::from_iter_values(
                        (0..rows).map(|r| (r % (7 + c * 13)) as i64),
                    )),
                    _ => Arc::new(Float64Array::from_iter_values(
                        (0..rows).map(|r| (r % (9 + c * 17)) as f64 * 0.5),
                    )),
                }
            })
            .collect();
        let wide_batch = RecordBatch::try_new(wide_schema.clone(), wide_cols).unwrap();

        let mut acc = FieldStatsAccumulator::new("wide", &wide_schema, 20);
        acc.update(&wide_batch);
        let wide_actual = acc.finish();
        let wide_expected =
            legacy_compute_field_stats_from_batches(&[wide_batch], "wide", &wide_schema, 20);
        assert_eq!(wide_actual, wide_expected);
        assert_eq!(wide_actual.len(), 128);
    }

    #[test]
    fn field_stats_thread_pool_bounds_and_nested_pool_reuse() {
        use super::{
            FIELD_STATS_RAYON_POOL, FIELD_STATS_THREADS_VAR, compute_field_stats_from_batches,
            field_stats_threads, run_in_field_stats_pool,
        };
        use rayon::ThreadPoolBuilder;
        use rayon::prelude::*;

        // Default `(cpus / 2).clamp(2, 8)` across core counts.
        assert_eq!(field_stats_threads(None, 1), 2);
        assert_eq!(field_stats_threads(None, 2), 2);
        assert_eq!(field_stats_threads(None, 4), 2);
        assert_eq!(field_stats_threads(None, 6), 3);
        assert_eq!(field_stats_threads(None, 8), 4);
        assert_eq!(field_stats_threads(None, 12), 6);
        assert_eq!(field_stats_threads(None, 16), 8);
        assert_eq!(field_stats_threads(None, 64), 8);

        // Positive `FIELD_STATS_THREADS` overrides work; invalid/zero fall back to default.
        assert_eq!(field_stats_threads(Some("1"), 16), 1);
        assert_eq!(field_stats_threads(Some(" 5 "), 16), 5);
        assert_eq!(field_stats_threads(Some("12"), 4), 12);
        assert_eq!(field_stats_threads(Some("0"), 16), 8);
        assert_eq!(field_stats_threads(Some("-2"), 8), 4);
        assert_eq!(field_stats_threads(Some(""), 8), 4);
        assert_eq!(field_stats_threads(Some("many"), 4), 2);

        // Live pool matches configured bound.
        assert_eq!(
            FIELD_STATS_RAYON_POOL.current_num_threads(),
            field_stats_threads(
                std::env::var(FIELD_STATS_THREADS_VAR).ok().as_deref(),
                num_cpus::get()
            )
        );

        // Outside Rayon, `run_in_field_stats_pool` runs on `field-stats-*` threads.
        let outside_names: Vec<String> = run_in_field_stats_pool(|| {
            (0..32)
                .into_par_iter()
                .map(|_| std::thread::current().name().unwrap_or_default().to_owned())
                .collect()
        });
        assert!(
            outside_names
                .iter()
                .all(|name| name.starts_with("field-stats-")),
            "{outside_names:?}"
        );

        // Inside a caller's bounded Rayon pool (like `LOG_CONVERSION_THREADPOOL`),
        // `run_in_field_stats_pool` reuses that pool directly without jumping pools or deadlocking.
        let caller_pool = ThreadPoolBuilder::new()
            .num_threads(2)
            .thread_name(|idx| format!("caller-pool-{idx}"))
            .build()
            .unwrap();
        let nested_names: Vec<String> = caller_pool.install(|| {
            run_in_field_stats_pool(|| {
                (0..32)
                    .into_par_iter()
                    .map(|_| std::thread::current().name().unwrap_or_default().to_owned())
                    .collect()
            })
        });
        assert!(
            nested_names
                .iter()
                .all(|name| name.starts_with("caller-pool-")),
            "{nested_names:?}"
        );

        // Even inside a 1-thread Rayon pool, `FieldStatsAccumulator` completes without deadlock
        // and matches the legacy implementation.
        let single_thread_pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, true),
            Field::new("n", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from_iter_values(
                    (0..2_500).map(|i| format!("k-{}", i % 1_200)),
                )),
                Arc::new(Int64Array::from_iter_values((0..2_500).map(|i| i as i64))),
            ],
        )
        .unwrap();
        let nested_stats = single_thread_pool.install(|| {
            compute_field_stats_from_batches(std::slice::from_ref(&batch), "nested", &schema, 25)
        });
        let legacy_stats = legacy_compute_field_stats_from_batches(&[batch], "nested", &schema, 25);
        assert_eq!(nested_stats, legacy_stats);
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(16))]

        #[test]
        fn proptest_accumulator_matches_legacy_across_random_batches(
            seed in proptest::prelude::any::<u64>(),
            batch_lens in proptest::collection::vec(0usize..=2_200, 1..=4),
            cardinality in proptest::sample::select(vec![5usize, 1020, 1024, 1500, 3000]),
            null_mod in proptest::sample::select(vec![0usize, 17, 64]),
        ) {
            use super::compute_field_stats_from_batches;

            let schema = Arc::new(Schema::new(vec![
                Field::new("s", DataType::Utf8, true),
                Field::new("sv", DataType::Utf8View, true),
                Field::new("i", DataType::Int64, true),
                Field::new("f", DataType::Float64, true),
                Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true),
            ]));

            let mut state = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut next_u64 = || {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                state
            };

            let mut batches = Vec::with_capacity(batch_lens.len());
            for len in batch_lens {
                if len == 0 {
                    batches.push(RecordBatch::new_empty(schema.clone()));
                    continue;
                }
                let mut s_col = Vec::with_capacity(len);
                let mut sv_col = Vec::with_capacity(len);
                let mut i_col = Vec::with_capacity(len);
                let mut f_col = Vec::with_capacity(len);
                let mut ts_col = Vec::with_capacity(len);

                // Pick a per-batch burst key to exercise repeated tails and evictions.
                let burst_key = (next_u64() as usize) % (cardinality * 2 + 1);
                for row in 0..len {
                    let r = next_u64() as usize;
                    let is_null = null_mod > 0 && (r % null_mod == 0);
                    let key = if row % 37 == 0 {
                        burst_key
                    } else {
                        r % cardinality
                    };
                    if is_null {
                        s_col.push(None);
                        sv_col.push(None);
                        i_col.push(None);
                        f_col.push(None);
                        ts_col.push(None);
                    } else {
                        s_col.push(Some(format!("v-{key}")));
                        sv_col.push(Some(format!("vw-{key}")));
                        i_col.push(Some(key as i64 - 500));
                        let fv = match key % 25 {
                            0 => 0.0,
                            1 => -0.0,
                            2 => f64::NAN,
                            3 => -f64::NAN,
                            _ => key as f64 * 0.25,
                        };
                        f_col.push(Some(fv));
                        let tsv = if key % 31 == 0 {
                            i64::MIN
                        } else if key % 31 == 1 {
                            i64::MAX
                        } else {
                            1_730_000_000_000 + key as i64 * 100
                        };
                        ts_col.push(Some(tsv));
                    }
                }

                batches.push(
                    RecordBatch::try_new(
                        schema.clone(),
                        vec![
                            Arc::new(StringArray::from(s_col)),
                            Arc::new(StringViewArray::from(sv_col)),
                            Arc::new(Int64Array::from(i_col)),
                            Arc::new(Float64Array::from(f_col)),
                            Arc::new(TimestampMillisecondArray::from(ts_col)),
                        ],
                    )
                    .unwrap(),
                );
            }

            let actual = compute_field_stats_from_batches(&batches, "prop", &schema, 25);
            let expected = legacy_compute_field_stats_from_batches(&batches, "prop", &schema, 25);
            proptest::prop_assert_eq!(actual, expected);
        }
    }
}

#[cfg(test)]
mod forwarding_header_tests {
    use super::*;

    #[test]
    fn prism_auth_without_secret_forwards_only_authorization() {
        let mut headers = HeaderMap::new();
        headers.insert(
            actix_web::http::header::AUTHORIZATION,
            HeaderValue::from_static("Basic dXNlcjpwYXNz"),
        );
        headers.insert(
            actix_web::http::header::COOKIE,
            HeaderValue::from_static("session=abc"),
        );
        let map = prism_auth_without_secret(&headers).unwrap();
        assert_eq!(map.get("authorization").unwrap(), "Basic dXNlcjpwYXNz");
        assert_eq!(map.len(), 1);
    }

    #[test]
    fn prism_auth_without_secret_rejects_cookie_and_api_key_callers() {
        for (name, value) in [("cookie", "session=abc"), ("x-api-key", "key")] {
            let mut headers = HeaderMap::new();
            headers.insert(
                HeaderName::from_static(name),
                HeaderValue::from_static(value),
            );
            assert!(matches!(
                prism_auth_without_secret(&headers),
                Err(QueryError::CustomError(_))
            ));
        }
    }

    #[test]
    fn prism_forwarding_headers_include_auth_secret_tenant_and_user() {
        let map = prism_forwarding_headers("hash", "acme", "alice", Some("Basic abc"))
            .expect("valid values build headers");
        assert_eq!(map.get("authorization").unwrap(), "Basic abc");
        assert_eq!(map.get(CLUSTER_SECRET_HEADER).unwrap(), "hash");
        assert_eq!(map.get("intra-cluster-tenant").unwrap(), "acme");
        assert_eq!(map.get("intra-cluster-userid").unwrap(), "alice");
    }

    #[test]
    fn prism_forwarding_headers_skip_missing_global_auth() {
        let map = prism_forwarding_headers("hash", "acme", "alice", None).unwrap();
        assert!(map.get("authorization").is_none());
    }

    #[test]
    fn prism_forwarding_headers_reject_invalid_stored_values_as_internal() {
        for (hash, user, auth, field) in [
            ("ha\nsh", "alice", None, "cluster secret hash"),
            ("hash", "al\nice", None, "user id"),
            ("hash", "alice", Some("Basic\r\nx"), "global query auth"),
        ] {
            let err = prism_forwarding_headers(hash, "acme", user, auth).unwrap_err();
            assert!(matches!(err, HeaderBuildError::Internal(f) if f == field));
            let status = actix_web::ResponseError::status_code(&QueryError::from(err));
            assert_eq!(status, actix_web::http::StatusCode::INTERNAL_SERVER_ERROR);
        }
    }

    #[test]
    fn prism_forwarding_headers_reject_unreadable_stored_text_as_internal() {
        // `HeaderValue::from_str` accepts the non-ASCII values but the querier's `to_str` doesn't
        for value in ["josé", "用户", "ctl\u{1}"] {
            let auth = format!("Basic {value}");
            for (hash, user, auth, field) in [
                (value, "alice", None, "cluster secret hash"),
                ("hash", value, None, "user id"),
                ("hash", "alice", Some(auth.as_str()), "global query auth"),
            ] {
                let err = prism_forwarding_headers(hash, "acme", user, auth).unwrap_err();
                assert!(matches!(err, HeaderBuildError::Internal(f) if f == field));
                assert!(!err.to_string().contains(value));
                let status = actix_web::ResponseError::status_code(&QueryError::from(err));
                assert_eq!(status, actix_web::http::StatusCode::INTERNAL_SERVER_ERROR);
            }
        }
    }

    #[test]
    fn prism_forwarding_headers_reject_invalid_tenant_as_input() {
        let err = prism_forwarding_headers("hash", "ac\nme", "alice", None).unwrap_err();
        assert!(matches!(
            err,
            HeaderBuildError::Input(ParseHeaderError::InvalidTenantId)
        ));
        let status = actix_web::ResponseError::status_code(&QueryError::from(err));
        assert_eq!(status, actix_web::http::StatusCode::BAD_REQUEST);
    }
}

#[cfg(test)]
fn legacy_collect_all_field_stats_from_parquet_blocking(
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
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| PostError::Invalid(anyhow::anyhow!(e)))?
        .build()
        .map_err(|e| PostError::Invalid(anyhow::anyhow!(e)))?;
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

    for batch in &mut reader {
        let batch = match batch {
            Ok(batch) => batch,
            Err(e) => {
                warn!(
                    "Skipping undecodable parquet batch while calculating field stats for {}: {}",
                    parquet_path.display(),
                    e
                );
                continue;
            }
        };

        let batch_field_counts = legacy_collect_batch_field_counts_parallel(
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

#[cfg(test)]
fn legacy_collect_batch_field_counts_parallel(
    stream_name: &str,
    batch: &arrow_array::RecordBatch,
    field_names: &[String],
    max_field_statistics: usize,
) -> Vec<(String, FieldCountState)> {
    FIELD_STATS_RAYON_POOL.install(|| {
        field_names
            .par_iter()
            .filter_map(|field_name| {
                legacy_collect_field_counts(stream_name, batch, field_name, max_field_statistics)
            })
            .collect()
    })
}

#[cfg(test)]
fn legacy_collect_field_counts(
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

#[cfg(test)]
mod stats_dataset_authorization_tests {
    use super::{
        DATASET_STATS_QUERY_FIELDS, DATASET_STATS_STREAM_NAME, DataSetStatsRequest,
        authorize_stats_dataset, get_dataset_stats, is_dataset_stats_schema_ready,
        is_dataset_stats_stream_ready,
    };
    use crate::handlers::http::query::QueryError;
    use crate::rbac::map::SessionKey;
    use crate::rbac::role::{Action, ParseableResourceType, Permission};
    use actix_web::HttpMessage;
    use actix_web::body::MessageBody;
    use actix_web::http::StatusCode;
    use actix_web::web::Json;
    use arrow_schema::{DataType, Field, Schema};

    // `rbac::map::init` reads stored users, so tests create the maps directly.
    fn session_with(permissions: Vec<Permission>) -> SessionKey {
        use crate::rbac::map::{SESSIONS, Sessions, USER_GROUPS, USERS, UserGroups};
        USERS.get_or_init(|| parking_lot::RwLock::new(crate::rbac::map::Users::default()));
        SESSIONS.get_or_init(|| parking_lot::RwLock::new(Sessions::default()));
        USER_GROUPS.get_or_init(|| parking_lot::RwLock::new(UserGroups::default()));
        let key = SessionKey::SessionId(ulid::Ulid::new());
        crate::rbac::map::mut_sessions().track_new(
            format!("stats-user-{key:?}"),
            key.clone(),
            chrono::DateTime::<chrono::Utc>::MAX_UTC,
            permissions,
            &None,
        );
        key
    }

    async fn request_stats(
        session: Option<SessionKey>,
        dataset: &str,
    ) -> Result<actix_web::HttpResponse, QueryError> {
        crate::parseable::install_default_test_parseable();
        let req = actix_web::test::TestRequest::default().to_http_request();
        if let Some(session) = session {
            req.extensions_mut().insert(session);
        }
        let body: DataSetStatsRequest = serde_json::from_value(serde_json::json!({
            "datasetName": dataset,
            "startTime": "1h",
            "endTime": "now",
        }))
        .unwrap();
        get_dataset_stats(req, Json(body)).await
    }

    #[test]
    fn stats_schema_is_ready_only_with_every_queried_column() {
        assert!(!is_dataset_stats_schema_ready(&Schema::empty()));

        let fields = |skip: &str| {
            Schema::new(
                DATASET_STATS_QUERY_FIELDS
                    .iter()
                    .filter(|name| **name != skip)
                    .map(|name| Field::new(*name, DataType::Utf8, true))
                    .collect::<Vec<_>>(),
            )
        };
        assert!(is_dataset_stats_schema_ready(&fields("")));
        assert!(!is_dataset_stats_schema_ready(&fields("stats_id")));
    }

    /// The handler tests below run with collection off, so they never get as
    /// far as looking for the stats stream. This does.
    #[tokio::test]
    async fn stats_stream_is_ready_only_once_it_has_the_queried_columns() {
        use crate::parseable::PARSEABLE;
        crate::parseable::install_default_test_parseable();
        let tenant = |name: &str| Some(format!("stats-ready-{name}-{}", ulid::Ulid::new()));
        let register = |tenant: &Option<String>, columns: &[&str]| {
            let schema = columns
                .iter()
                .map(|name| {
                    (
                        (*name).to_owned(),
                        std::sync::Arc::new(Field::new(*name, DataType::Utf8, true)),
                    )
                })
                .collect();
            PARSEABLE.streams.get_or_create(
                PARSEABLE.options.clone(),
                DATASET_STATS_STREAM_NAME.to_owned(),
                crate::metadata::LogStreamMetadata {
                    schema,
                    ..Default::default()
                },
                None,
                tenant,
            );
        };

        // No stats stream in memory or in storage: a server that has not
        // processed a Parquet file yet
        let absent = tenant("absent");
        assert!(!is_dataset_stats_stream_ready(&absent).await.unwrap());

        // Created, but nothing written to it yet
        let empty = tenant("empty");
        register(&empty, &[]);
        assert!(!is_dataset_stats_stream_ready(&empty).await.unwrap());

        // Written by a version that did not record every column the query reads
        let incomplete = tenant("incomplete");
        register(&incomplete, &DATASET_STATS_QUERY_FIELDS[..6]);
        assert!(!is_dataset_stats_stream_ready(&incomplete).await.unwrap());

        let complete = tenant("complete");
        register(&complete, &DATASET_STATS_QUERY_FIELDS);
        assert!(is_dataset_stats_stream_ready(&complete).await.unwrap());
    }

    // The test server has no stats stream (and collection off by default), the
    // state of a fresh standalone server or one run with
    // `P_COLLECT_DATASET_STATS=false`.
    #[tokio::test]
    async fn authorized_caller_gets_empty_stats_before_any_exist() {
        let session = session_with(vec![Permission::Resource(
            Action::Query,
            Some(ParseableResourceType::All),
        )]);

        let response = request_stats(Some(session), "stats-not-collected-yet")
            .await
            .expect("an empty result, not a query error");

        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().try_into_bytes().unwrap();
        assert_eq!(body.as_ref(), b"{}");
    }

    #[tokio::test]
    async fn forbidden_dataset_stays_unauthorized_while_stats_are_unavailable() {
        let session = session_with(vec![Permission::Resource(
            Action::Query,
            Some(ParseableResourceType::Stream("allowed-stream".to_owned())),
        )]);

        // Neither a dataset the caller may not query nor one that does not
        // exist may be told apart from the other by the empty response.
        let result = request_stats(Some(session), "some-other-stream").await;

        assert!(matches!(result, Err(QueryError::Unauthorized)));
    }

    #[tokio::test]
    async fn caller_without_a_session_stays_unauthorized_while_stats_are_unavailable() {
        let result = request_stats(None, "any-stream").await;

        assert!(matches!(result, Err(QueryError::Unauthorized)));
    }

    #[tokio::test]
    async fn caller_without_query_access_stays_unauthorized_while_stats_are_unavailable() {
        let session = session_with(vec![Permission::Resource(
            Action::Ingest,
            Some(ParseableResourceType::All),
        )]);

        let result = request_stats(Some(session), "any-stream").await;

        assert!(matches!(result, Err(QueryError::Unauthorized)));
    }

    #[tokio::test]
    async fn named_stream_reader_cannot_read_stats_of_another_dataset() {
        crate::parseable::install_default_test_parseable();
        let permissions = [Permission::Resource(
            Action::Query,
            Some(ParseableResourceType::Stream("allowed-stream".to_owned())),
        )];

        let result = authorize_stats_dataset(&permissions, "some-other-stream", &None).await;

        assert!(matches!(result, Err(QueryError::Unauthorized)));
    }

    #[tokio::test]
    async fn ingest_only_role_cannot_read_stats() {
        let permissions = [Permission::Resource(
            Action::Ingest,
            Some(ParseableResourceType::All),
        )];

        let result = authorize_stats_dataset(&permissions, "any-stream", &None).await;

        assert!(matches!(result, Err(QueryError::Unauthorized)));
    }

    #[tokio::test]
    async fn all_datasets_reader_can_read_stats() {
        let permissions = [Permission::Resource(
            Action::Query,
            Some(ParseableResourceType::All),
        )];

        assert!(
            authorize_stats_dataset(&permissions, "any-stream", &None)
                .await
                .is_ok()
        );
    }
}

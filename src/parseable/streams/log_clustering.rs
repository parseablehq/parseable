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

//! Opt-in severity clustering for log Parquet row groups.
//!
//! When `P_LOG_SEVERITY_CLUSTER_COLUMN` is set, the log conversion path
//! buffers exactly one row group of rows (the same rows the unclustered
//! writer would have placed in that row group), computes a stable order by
//! `(cluster columns ASC NULLS LAST, time column DESC NULLS LAST)` and writes
//! the rows in that order, gathered in small batches from the buffer. Row-group membership, and therefore row-group time ranges,
//! are unchanged; only the order of rows inside each row group differs.
//! Pages of a selective severity value then become contiguous, which lets
//! Parquet page indexes and late materialization skip most projected pages.
//!
//! Clustered files declare no `sorting_columns`: per-row-group order is not
//! a file-level timestamp order, and Parseable never trusts footer ordering.
//!
//! Conversion runs [`write_clustered_log_parquet_on_pool`]: the row groups of
//! a file are read, clustered and encoded as a pipeline on the log conversion
//! pool, each row group's columns in parallel, with the same bytes as the
//! sequential [`write_clustered_log_parquet`], which remains the
//! memory-bounded fallback for row groups too large to pipeline.
//!
//! Memory is bounded by the rows themselves, not only by the schema: rows stop
//! accumulating into a clustered row group once their Arrow data reaches
//! [`CLUSTER_ROW_GROUP_MAX_BYTES`] (so a row group of large string payloads
//! has fewer rows than the target), and once a row group's finished rows
//! retain more than [`CLUSTER_OVERLAP_MAX_RETAINED_BYTES`], the rest of the
//! file is read and encoded one row group at a time.

use std::{
    io::Write,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
    time::Instant,
};

use arrow::{
    buffer::NullBuffer,
    compute::{concat, interleave},
    datatypes::ArrowNativeType,
    row::{RowConverter, SortField},
};
use arrow_array::{
    Array, ArrayRef, DictionaryArray, LargeStringArray, RecordBatch, StringArray, StringViewArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
    types::{
        ArrowDictionaryKeyType, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
        UInt32Type, UInt64Type,
    },
};
use arrow_schema::{ArrowError, DataType, Schema, SortOptions, TimeUnit};
use parquet::{
    arrow::{
        ArrowWriter,
        arrow_writer::{
            ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory, compute_leaves,
        },
    },
    errors::ParquetError,
    file::{metadata::ParquetMetaData, properties::WriterProperties, writer::SerializedFileWriter},
};
use rayon::{
    iter::{
        IndexedParallelIterator, IntoParallelIterator, IntoParallelRefIterator, ParallelIterator,
    },
    slice::ParallelSliceMut,
};
use rustc_hash::FxHashMap;

use super::{
    DecodedLogBatches, LOG_PARALLEL_ENCODE_MIN_ROWS, LOG_PARALLEL_ROW_GROUP_MAX_ADAPTED_BYTES,
    LOG_PARALLEL_WAVE_SOFT_BYTES, LogBatchFinisher, LogRowGroup, LogRowGroupSource,
    log_batch_bytes_per_row, log_batch_data_bytes, log_columns_per_rayon_task,
    merged_schema_adapted_row_bytes,
};
#[cfg(test)]
use super::{LogPipelineStage, record_log_pipeline_thread};
use crate::{
    event::{DEFAULT_TIMESTAMP_KEY, format::LogSource},
    handlers::TelemetryType,
    parseable::staging::StagingError,
    storage::{
        StreamType,
        field_stats::{FieldStatsAccumulator, MAX_INLINE_FIELD_STATS_BYTES},
    },
};

/// Arrow data at which rows stop accumulating into a clustered row group.
///
/// A clustered row group is buffered whole before it is ordered, so its rows
/// must be bounded in bytes as well as in count: at 2 KiB per row, a group of
/// the default 262,144 rows would hold 512 MiB. A group closes at the row
/// target or once its rows reach this many bytes, whichever comes first, so
/// row groups of ordinary rows keep exactly the rows the unclustered writer
/// gives them, and only groups of large rows are cut short. Rows are counted
/// at the data size per row of the batch they come from, as the unclustered
/// writer counts them against `row_group_bytes`.
pub(super) const CLUSTER_ROW_GROUP_MAX_BYTES: usize = LOG_PARALLEL_ROW_GROUP_MAX_ADAPTED_BYTES;

/// Retained memory of one clustered row group's finished rows above which
/// the rest of a file is written without overlap: one row group is read,
/// then clustered and encoded, then appended, and no other is read while it
/// is held. Measured from the allocations the finished rows keep alive, so
/// string payloads, adapter padding and shared buffers all count.
pub(super) const CLUSTER_OVERLAP_MAX_RETAINED_BYTES: usize = LOG_PARALLEL_WAVE_SOFT_BYTES;

/// Memory limits of one clustered conversion. Tests lower them to exercise
/// the large-row paths with small inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ClusterMemoryLimits {
    /// See [`CLUSTER_ROW_GROUP_MAX_BYTES`].
    pub(super) row_group_max_bytes: usize,
    /// See [`CLUSTER_OVERLAP_MAX_RETAINED_BYTES`].
    pub(super) overlap_max_retained_bytes: usize,
    /// Inline field statistics are dropped, and left to the post-write
    /// reread of the file, once they retain more than this or become
    /// approximate: see `FieldStatsAccumulator::exceeds_inline_budget`.
    pub(super) inline_stats_max_bytes: usize,
}

impl Default for ClusterMemoryLimits {
    fn default() -> Self {
        Self {
            row_group_max_bytes: CLUSTER_ROW_GROUP_MAX_BYTES,
            overlap_max_retained_bytes: CLUSTER_OVERLAP_MAX_RETAINED_BYTES,
            inline_stats_max_bytes: MAX_INLINE_FIELD_STATS_BYTES,
        }
    }
}

/// Column positions in the merged conversion schema used to cluster one file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct LogClusterKey {
    pub(super) cluster_indices: Vec<usize>,
    pub(super) time_idx: Option<usize>,
}

/// Why a configured clustering column was not applied to a conversion output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum LogClusterSkip {
    /// No column configured: the default, existing behaviour.
    Disabled,
    /// Metrics, traces, internal or other non-log streams.
    NotApplicable,
    /// The merged schema of this output does not contain the column.
    MissingColumn,
    /// The column exists with a type that clustering does not support.
    UnsupportedType(DataType),
}

/// True for stream kinds whose Parquet layout clustering may change.
pub(super) fn stream_is_applicable(
    stream_type: StreamType,
    telemetry_type: TelemetryType,
    log_sources: impl IntoIterator<Item = LogSource>,
) -> bool {
    if stream_type != StreamType::UserDefined || telemetry_type != TelemetryType::Logs {
        return false;
    }
    // A logs-typed stream that has ever received metric, trace or internal
    // payloads keeps the existing writer (metrics have their own sort).
    !log_sources.into_iter().any(|source| {
        matches!(
            source,
            LogSource::OtelMetrics | LogSource::OtelTraces | LogSource::Pmeta
        )
    })
}

/// Types whose physical order is cheap to compute and meaningful for
/// equality predicates: strings (including dictionary/view encodings)
/// and integers such as OTel `severity_number`, plus Booleans in composite keys.
fn is_supported_cluster_type(data_type: &DataType, composite: bool) -> bool {
    match data_type {
        // Legacy single-column candidates skip Booleans, including when a
        // later fallback is present.
        DataType::Boolean => composite,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => true,
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => true,
        DataType::Dictionary(_, value) => {
            matches!(
                value.as_ref(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
        }
        _ => false,
    }
}

/// Commas separate fallback candidates. A candidate joined with `+` requires
/// every component in this output's merged schema, in the configured order.
pub(super) fn resolve_cluster_key(
    configured_column: Option<&str>,
    applicable: bool,
    merged_schema: &Schema,
    time_partition: Option<&str>,
) -> Result<LogClusterKey, LogClusterSkip> {
    let column = configured_column.ok_or(LogClusterSkip::Disabled)?;
    if !applicable {
        return Err(LogClusterSkip::NotApplicable);
    }
    let mut skipped = LogClusterSkip::MissingColumn;
    'candidates: for candidate in column.split(',') {
        let composite = candidate.contains('+');
        let mut cluster_indices = Vec::new();
        for name in candidate.split('+') {
            let Ok(index) = merged_schema.index_of(name) else {
                continue 'candidates;
            };
            let data_type = merged_schema.field(index).data_type();
            if !is_supported_cluster_type(data_type, composite) {
                tracing::warn!(
                    column = name,
                    %data_type,
                    "Log severity clustering candidate skipped: unsupported column type"
                );
                skipped = LogClusterSkip::UnsupportedType(data_type.clone());
                continue 'candidates;
            }
            cluster_indices.push(index);
        }
        let time_idx = merged_schema
            .index_of(time_partition.unwrap_or(DEFAULT_TIMESTAMP_KEY))
            .ok()
            .filter(|&idx| {
                matches!(
                    merged_schema.field(idx).data_type(),
                    DataType::Timestamp(_, _)
                )
            });
        return Ok(LogClusterKey {
            cluster_indices,
            time_idx,
        });
    }
    Err(skipped)
}

/// Rows per reordered batch handed to the Parquet writer. A multiple of the
/// writer's default mini-batch (1,024 rows), so page boundaries match writing
/// the whole reordered row group at once.
pub(super) const CLUSTER_OUTPUT_BATCH_ROWS: usize = 8192;

/// Cap on distinct cluster values for the packed-integer fast path.
/// Above this cardinality, sorting falls back to Arrow's `RowConverter`.
pub(super) const MAX_FAST_CLUSTER_CARDINALITY: usize = 4096;

/// Packed rank sentinel for NULL cluster values. Strictly greater than any
/// valid rank (`0..MAX_FAST_CLUSTER_CARDINALITY`) and fits in both the 31-bit
/// rank field of a packed `u128` key and the 32-bit rank field of `u64`.
const NULL_CLUSTER_RANK: u32 = (1u32 << 31) - 1;

/// Unpopulated slot sentinel for per-batch dictionary rank caches.
const UNSEEN_DICT_ENTRY: u32 = u32::MAX;

/// Mask covering the lower 97 bits of a packed `u128` key
/// (`time_is_null: 1 | inv_timestamp: 64 | row_idx: 32`).
const PACKED_U128_LOW_MASK: u128 = (1u128 << 97) - 1;

fn is_fast_string_cluster_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => true,
        DataType::Dictionary(key, value) => {
            matches!(
                key.as_ref(),
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
            ) && matches!(
                value.as_ref(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
        }
        _ => false,
    }
}

/// Maps signed `i64` timestamps to unsigned `u64` keys whose ascending order
/// equals descending timestamp order (`i64::MAX -> 0`, `i64::MIN -> u64::MAX`).
#[inline]
fn invert_timestamp(ts: i64) -> u64 {
    (ts as u64) ^ 0x7FFF_FFFF_FFFF_FFFF
}

/// Packs `(rank, time_is_null, inv_timestamp, row_idx)` into a single `u128`
/// whose natural unsigned order equals `(rank ASC, time DESC NULLS LAST, row_idx ASC)`:
/// - bits `[127..97]` (31 bits): cluster rank (`0..4096`, or `NULL_CLUSTER_RANK`)
/// - bit  `[96]`      (1 bit):  `1` if timestamp is NULL, `0` otherwise
/// - bits `[95..32]`  (64 bits): inverted timestamp (`0` when timestamp is NULL)
/// - bits `[31..0]`   (32 bits): original row index for exact stability
#[inline]
fn pack_u128_key(rank: u32, time_is_null: bool, inv_ts: u64, row_idx: u32) -> u128 {
    ((rank as u128) << 97)
        | ((time_is_null as u128) << 96)
        | ((inv_ts as u128) << 32)
        | (row_idx as u128)
}

/// Packs `(rank, row_idx)` into a single `u64` when no secondary time column
/// is present.
#[inline]
fn pack_u64_key(rank: u32, row_idx: u32) -> u64 {
    ((rank as u64) << 32) | (row_idx as u64)
}

fn timestamp_values_and_nulls(array: &dyn Array) -> Option<(&[i64], Option<&NullBuffer>)> {
    match array.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => {
            let a = array.as_any().downcast_ref::<TimestampSecondArray>()?;
            Some((
                a.values().as_ref(),
                a.nulls().filter(|n| n.null_count() > 0),
            ))
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let a = array.as_any().downcast_ref::<TimestampMillisecondArray>()?;
            Some((
                a.values().as_ref(),
                a.nulls().filter(|n| n.null_count() > 0),
            ))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let a = array.as_any().downcast_ref::<TimestampMicrosecondArray>()?;
            Some((
                a.values().as_ref(),
                a.nulls().filter(|n| n.null_count() > 0),
            ))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let a = array.as_any().downcast_ref::<TimestampNanosecondArray>()?;
            Some((
                a.values().as_ref(),
                a.nulls().filter(|n| n.null_count() > 0),
            ))
        }
        _ => None,
    }
}

struct StringInterner<'a> {
    map: FxHashMap<&'a [u8], u32>,
    distinct: Vec<&'a [u8]>,
    last: Option<(&'a [u8], u32)>,
}

impl<'a> StringInterner<'a> {
    fn new() -> Self {
        Self {
            map: FxHashMap::default(),
            distinct: Vec::new(),
            last: None,
        }
    }

    #[inline]
    fn intern(&mut self, bytes: &'a [u8]) -> Option<u32> {
        if let Some((last_bytes, last_id)) = self.last
            && last_bytes == bytes
        {
            return Some(last_id);
        }
        let id = if let Some(&id) = self.map.get(bytes) {
            id
        } else {
            if self.distinct.len() >= MAX_FAST_CLUSTER_CARDINALITY {
                return None;
            }
            let id = self.distinct.len() as u32;
            self.distinct.push(bytes);
            self.map.insert(bytes, id);
            id
        };
        self.last = Some((bytes, id));
        Some(id)
    }

    /// Returns `Some(temp_to_rank)` mapping each temporary ID to its
    /// lexicographical UTF-8 byte rank, or `None` when temporary IDs are
    /// already in strictly increasing lexicographical order.
    fn finish_ranks(self) -> Option<Vec<u32>> {
        let len = self.distinct.len();
        if len <= 1 || self.distinct.windows(2).all(|w| w[0] < w[1]) {
            return None;
        }
        let mut order: Vec<u32> = (0..len as u32).collect();
        order.sort_unstable_by(|&a, &b| self.distinct[a as usize].cmp(self.distinct[b as usize]));
        let mut temp_to_rank = vec![0u32; len];
        for (rank, &temp_id) in order.iter().enumerate() {
            temp_to_rank[temp_id as usize] = rank as u32;
        }
        Some(temp_to_rank)
    }
}

enum StringValues<'a> {
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
}

impl<'a> StringValues<'a> {
    fn try_from_array(array: &'a dyn Array) -> Option<Self> {
        match array.data_type() {
            DataType::Utf8 => array.as_any().downcast_ref().map(Self::Utf8),
            DataType::LargeUtf8 => array.as_any().downcast_ref().map(Self::LargeUtf8),
            DataType::Utf8View => array.as_any().downcast_ref().map(Self::Utf8View),
            _ => None,
        }
    }

    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Utf8(a) => a.len(),
            Self::LargeUtf8(a) => a.len(),
            Self::Utf8View(a) => a.len(),
        }
    }

    #[inline]
    fn nulls(&self) -> Option<&NullBuffer> {
        match self {
            Self::Utf8(a) => a.nulls().filter(|n| n.null_count() > 0),
            Self::LargeUtf8(a) => a.nulls().filter(|n| n.null_count() > 0),
            Self::Utf8View(a) => a.nulls().filter(|n| n.null_count() > 0),
        }
    }

    #[inline]
    fn value_bytes(&self, index: usize) -> &'a [u8] {
        match self {
            Self::Utf8(a) => a.value(index).as_bytes(),
            Self::LargeUtf8(a) => a.value(index).as_bytes(),
            Self::Utf8View(a) => a.value(index).as_bytes(),
        }
    }
}

fn intern_string_slice<'a>(
    len: usize,
    nulls: Option<&NullBuffer>,
    value_at: impl Fn(usize) -> &'a [u8],
    interner: &mut StringInterner<'a>,
    mut on_rank: impl FnMut(usize, u32),
) -> bool {
    match nulls {
        None => {
            for i in 0..len {
                let Some(id) = interner.intern(value_at(i)) else {
                    return false;
                };
                on_rank(i, id);
            }
        }
        Some(nulls) => {
            for i in 0..len {
                let id = if nulls.is_null(i) {
                    NULL_CLUSTER_RANK
                } else {
                    let Some(id) = interner.intern(value_at(i)) else {
                        return false;
                    };
                    id
                };
                on_rank(i, id);
            }
        }
    }
    true
}

fn intern_dictionary_column<'a, K: ArrowDictionaryKeyType>(
    dict: &'a DictionaryArray<K>,
    interner: &mut StringInterner<'a>,
    mut on_rank: impl FnMut(usize, u32),
) -> bool {
    let Some(values) = StringValues::try_from_array(dict.values().as_ref()) else {
        return false;
    };
    let keys = dict.keys();
    let key_nulls = keys.nulls().filter(|n| n.null_count() > 0);
    let val_nulls = values.nulls();
    let key_slice = keys.values();
    let values_len = values.len();

    // Populate per-dictionary-entry cache lazily so unreferenced entries in
    // sliced dictionaries never count toward the cardinality cap.
    let mut local_ids = if values_len <= keys.len() {
        vec![UNSEEN_DICT_ENTRY; values_len]
    } else {
        Vec::new()
    };

    for (i, &raw_key) in key_slice.iter().enumerate() {
        if key_nulls.is_some_and(|nulls| nulls.is_null(i)) {
            on_rank(i, NULL_CLUSTER_RANK);
            continue;
        }
        let Some(dict_idx) = raw_key.to_usize() else {
            return false;
        };
        if dict_idx >= values_len {
            return false;
        }
        let id = if let Some(slot) = local_ids.get_mut(dict_idx) {
            if *slot == UNSEEN_DICT_ENTRY {
                *slot = if val_nulls.is_some_and(|nulls| nulls.is_null(dict_idx)) {
                    NULL_CLUSTER_RANK
                } else {
                    let Some(id) = interner.intern(values.value_bytes(dict_idx)) else {
                        return false;
                    };
                    id
                };
            }
            *slot
        } else if val_nulls.is_some_and(|nulls| nulls.is_null(dict_idx)) {
            NULL_CLUSTER_RANK
        } else {
            let Some(id) = interner.intern(values.value_bytes(dict_idx)) else {
                return false;
            };
            id
        };
        on_rank(i, id);
    }
    true
}

fn intern_cluster_column<'a>(
    array: &'a dyn Array,
    interner: &mut StringInterner<'a>,
    on_rank: impl FnMut(usize, u32),
) -> bool {
    match array.data_type() {
        DataType::Utf8 => {
            let Some(a) = array.as_any().downcast_ref::<StringArray>() else {
                return false;
            };
            intern_string_slice(
                a.len(),
                a.nulls().filter(|n| n.null_count() > 0),
                |i| a.value(i).as_bytes(),
                interner,
                on_rank,
            )
        }
        DataType::LargeUtf8 => {
            let Some(a) = array.as_any().downcast_ref::<LargeStringArray>() else {
                return false;
            };
            intern_string_slice(
                a.len(),
                a.nulls().filter(|n| n.null_count() > 0),
                |i| a.value(i).as_bytes(),
                interner,
                on_rank,
            )
        }
        DataType::Utf8View => {
            let Some(a) = array.as_any().downcast_ref::<StringViewArray>() else {
                return false;
            };
            intern_string_slice(
                a.len(),
                a.nulls().filter(|n| n.null_count() > 0),
                |i| a.value(i).as_bytes(),
                interner,
                on_rank,
            )
        }
        DataType::Dictionary(key_type, _) => match key_type.as_ref() {
            DataType::Int8 => array
                .as_any()
                .downcast_ref::<DictionaryArray<Int8Type>>()
                .is_some_and(|d| intern_dictionary_column(d, interner, on_rank)),
            DataType::Int16 => array
                .as_any()
                .downcast_ref::<DictionaryArray<Int16Type>>()
                .is_some_and(|d| intern_dictionary_column(d, interner, on_rank)),
            DataType::Int32 => array
                .as_any()
                .downcast_ref::<DictionaryArray<Int32Type>>()
                .is_some_and(|d| intern_dictionary_column(d, interner, on_rank)),
            DataType::Int64 => array
                .as_any()
                .downcast_ref::<DictionaryArray<Int64Type>>()
                .is_some_and(|d| intern_dictionary_column(d, interner, on_rank)),
            DataType::UInt8 => array
                .as_any()
                .downcast_ref::<DictionaryArray<UInt8Type>>()
                .is_some_and(|d| intern_dictionary_column(d, interner, on_rank)),
            DataType::UInt16 => array
                .as_any()
                .downcast_ref::<DictionaryArray<UInt16Type>>()
                .is_some_and(|d| intern_dictionary_column(d, interner, on_rank)),
            DataType::UInt32 => array
                .as_any()
                .downcast_ref::<DictionaryArray<UInt32Type>>()
                .is_some_and(|d| intern_dictionary_column(d, interner, on_rank)),
            DataType::UInt64 => array
                .as_any()
                .downcast_ref::<DictionaryArray<UInt64Type>>()
                .is_some_and(|d| intern_dictionary_column(d, interner, on_rank)),
            _ => false,
        },
        _ => false,
    }
}

/// Fast packed-integer sort for the common single low-cardinality string
/// cluster column + optional timestamp column (`DESC NULLS LAST`).
///
/// Returns:
/// - `None` when the key/types or cardinality are ineligible (caller falls
///   back to Arrow's `RowConverter`).
/// - `Some(None)` when the rows are already in cluster order.
/// - `Some(Some(indices))` with the exact stable row permutation.
pub(super) fn try_fast_cluster_indices(
    buffer: &[RecordBatch],
    rows_len: usize,
    key: &LogClusterKey,
) -> Option<Option<Vec<u32>>> {
    let [cluster_idx] = key.cluster_indices.as_slice() else {
        return None;
    };
    let schema = buffer.first()?.schema();
    if !is_fast_string_cluster_type(schema.fields().get(*cluster_idx)?.data_type()) {
        return None;
    }
    if let Some(time_idx) = key.time_idx
        && !matches!(
            schema.fields().get(time_idx)?.data_type(),
            DataType::Timestamp(_, _)
        )
    {
        return None;
    }
    if rows_len < 2 {
        return Some(None);
    }
    if rows_len > u32::MAX as usize
        || buffer.iter().map(RecordBatch::num_rows).sum::<usize>() != rows_len
    {
        return None;
    }

    let mut interner = StringInterner::new();
    match key.time_idx {
        Some(time_idx) => {
            let mut keys: Vec<u128> = Vec::with_capacity(rows_len);
            let mut prev_key = 0u128;
            let mut sorted_if_identity = true;

            for batch in buffer {
                if batch.num_rows() == 0 {
                    continue;
                }
                let (ts_values, ts_nulls) =
                    timestamp_values_and_nulls(batch.column(time_idx).as_ref())?;
                let base_row = keys.len() as u32;
                let ok = match ts_nulls {
                    None => intern_cluster_column(
                        batch.column(*cluster_idx).as_ref(),
                        &mut interner,
                        |i, temp_rank| {
                            let packed = pack_u128_key(
                                temp_rank,
                                false,
                                invert_timestamp(ts_values[i]),
                                base_row + i as u32,
                            );
                            if packed < prev_key {
                                sorted_if_identity = false;
                            }
                            prev_key = packed;
                            keys.push(packed);
                        },
                    ),
                    Some(nulls) => intern_cluster_column(
                        batch.column(*cluster_idx).as_ref(),
                        &mut interner,
                        |i, temp_rank| {
                            let (time_null, inv_ts) = if nulls.is_null(i) {
                                (true, 0)
                            } else {
                                (false, invert_timestamp(ts_values[i]))
                            };
                            let packed =
                                pack_u128_key(temp_rank, time_null, inv_ts, base_row + i as u32);
                            if packed < prev_key {
                                sorted_if_identity = false;
                            }
                            prev_key = packed;
                            keys.push(packed);
                        },
                    ),
                };
                if !ok {
                    return None;
                }
            }

            if let Some(temp_to_rank) = interner.finish_ranks() {
                for key in &mut keys {
                    let temp_id = (*key >> 97) as u32;
                    if temp_id != NULL_CLUSTER_RANK {
                        let rank = temp_to_rank[temp_id as usize];
                        *key = (*key & PACKED_U128_LOW_MASK) | ((rank as u128) << 97);
                    }
                }
            } else if sorted_if_identity {
                return Some(None);
            }

            keys.par_sort_unstable();
            Some(Some(keys.into_iter().map(|k| k as u32).collect()))
        }
        None => {
            let mut keys: Vec<u64> = Vec::with_capacity(rows_len);
            let mut prev_key = 0u64;
            let mut sorted_if_identity = true;

            for batch in buffer {
                if batch.num_rows() == 0 {
                    continue;
                }
                let base_row = keys.len() as u32;
                let ok = intern_cluster_column(
                    batch.column(*cluster_idx).as_ref(),
                    &mut interner,
                    |i, temp_rank| {
                        let packed = pack_u64_key(temp_rank, base_row + i as u32);
                        if packed < prev_key {
                            sorted_if_identity = false;
                        }
                        prev_key = packed;
                        keys.push(packed);
                    },
                );
                if !ok {
                    return None;
                }
            }

            if let Some(temp_to_rank) = interner.finish_ranks() {
                for key in &mut keys {
                    let temp_id = (*key >> 32) as u32;
                    if temp_id != NULL_CLUSTER_RANK {
                        let rank = temp_to_rank[temp_id as usize];
                        *key = ((rank as u64) << 32) | (*key & u32::MAX as u64);
                    }
                }
            } else if sorted_if_identity {
                return Some(None);
            }

            keys.par_sort_unstable();
            Some(Some(keys.into_iter().map(|k| k as u32).collect()))
        }
    }
}

/// General-purpose row-encoded sort via Arrow `RowConverter`, used for
/// composite keys, non-string cluster types, and high-cardinality string
/// columns (above [`MAX_FAST_CLUSTER_CARDINALITY`]).
pub(super) fn cluster_indices_row_converter(
    buffer: &[RecordBatch],
    rows_len: usize,
    key: &LogClusterKey,
) -> Result<Option<Vec<u32>>, ArrowError> {
    if rows_len < 2 {
        return Ok(None);
    }
    if rows_len > u32::MAX as usize {
        return Err(ArrowError::ComputeError(format!(
            "Cannot represent {rows_len} cluster sort indices as UInt32"
        )));
    }
    let key_column = |idx: usize| -> Result<ArrayRef, ArrowError> {
        if let [batch] = buffer {
            return Ok(batch.column(idx).clone());
        }
        let parts: Vec<&dyn Array> = buffer.iter().map(|b| b.column(idx).as_ref()).collect();
        concat(&parts)
    };
    let mut arrays =
        Vec::with_capacity(key.cluster_indices.len() + usize::from(key.time_idx.is_some()));
    let mut fields = Vec::with_capacity(arrays.capacity());
    for (idx, descending) in key
        .cluster_indices
        .iter()
        .map(|&idx| (idx, false))
        .chain(key.time_idx.map(|idx| (idx, true)))
    {
        let array = key_column(idx)?;
        fields.push(SortField::new_with_options(
            array.data_type().clone(),
            SortOptions {
                descending,
                nulls_first: false,
            },
        ));
        arrays.push(array);
    }
    let converter = RowConverter::new(fields)?;
    let rows = converter.convert_columns(&arrays)?;
    drop(arrays);
    let mut indices = (0..rows_len as u32).collect::<Vec<_>>();
    // Stable: equal keys keep the converter's input order.
    indices.par_sort_by(|a, b| rows.row(*a as usize).cmp(&rows.row(*b as usize)));
    if indices
        .iter()
        .enumerate()
        .all(|(position, index)| position == *index as usize)
    {
        return Ok(None);
    }
    Ok(Some(indices))
}

/// Stable row permutation for the cluster columns ascending, then time descending,
/// with nulls last throughout. Only the key columns are concatenated when
/// falling back to `RowConverter`. Returns `None` when the rows are already in
/// that order.
pub(super) fn cluster_indices(
    buffer: &[RecordBatch],
    rows_len: usize,
    key: &LogClusterKey,
) -> Result<Option<Vec<u32>>, ArrowError> {
    if rows_len < 2 {
        return Ok(None);
    }
    if rows_len > u32::MAX as usize {
        return Err(ArrowError::ComputeError(format!(
            "Cannot represent {rows_len} cluster sort indices as UInt32"
        )));
    }
    if let Some(fast) = try_fast_cluster_indices(buffer, rows_len, key) {
        return Ok(fast);
    }
    cluster_indices_row_converter(buffer, rows_len, key)
}

/// Clusters one row group's buffered slices and passes the reordered rows to
/// `emit` in order, in batches of at most `output_rows` rows.
///
/// Rows are gathered straight from the buffered slices with `interleave`, so
/// no concatenated copy of the row group and no full reordered copy is held:
/// the extra memory is the buffered input plus one output batch. Rows that
/// are already in cluster order are emitted as the buffered slices.
/// Returns the time spent ordering and gathering rows (excluding `emit`).
pub(super) fn cluster_row_group_into(
    buffer: Vec<RecordBatch>,
    key: &LogClusterKey,
    output_rows: usize,
    mut emit: impl FnMut(RecordBatch) -> Result<(), StagingError>,
) -> Result<Duration, StagingError> {
    let started = Instant::now();
    let rows_len: usize = buffer.iter().map(RecordBatch::num_rows).sum();
    let ordered = cluster_indices(&buffer, rows_len, key)?;
    let mut spent = started.elapsed();
    let Some(indices) = ordered else {
        for batch in buffer {
            emit(batch)?;
        }
        return Ok(spent);
    };
    let schema = buffer[0].schema();
    // Start offset of each buffered slice in the concatenated row space.
    let starts: Vec<usize> = buffer
        .iter()
        .scan(0, |next, batch| {
            let start = *next;
            *next += batch.num_rows();
            Some(start)
        })
        .collect();
    let output_rows = output_rows.max(1);
    let mut positions: Vec<(usize, usize)> = Vec::with_capacity(output_rows.min(rows_len));
    for chunk in indices.chunks(output_rows) {
        let chunk_started = Instant::now();
        positions.clear();
        positions.extend(chunk.iter().map(|index| {
            let index = *index as usize;
            let slice = starts.partition_point(|start| *start <= index) - 1;
            (slice, index - starts[slice])
        }));
        let columns: Vec<ArrayRef> = (0..schema.fields().len())
            .into_par_iter()
            .map(|column| {
                let values: Vec<&dyn Array> =
                    buffer.iter().map(|b| b.column(column).as_ref()).collect();
                interleave(&values, &positions)
            })
            .collect::<Result<_, _>>()?;
        let batch = RecordBatch::try_new(schema.clone(), columns)?;
        spent += chunk_started.elapsed();
        emit(batch)?;
    }
    Ok(spent)
}

/// Concatenates one row group's slices and returns them clustered. Test-only
/// convenience over [`cluster_row_group_into`].
#[cfg(test)]
pub(super) fn cluster_row_group(
    schema: &Arc<Schema>,
    buffer: Vec<RecordBatch>,
    key: &LogClusterKey,
) -> Result<RecordBatch, StagingError> {
    let mut out = Vec::new();
    cluster_row_group_into(buffer, key, CLUSTER_OUTPUT_BATCH_ROWS, |batch| {
        out.push(batch);
        Ok(())
    })?;
    Ok(arrow::compute::concat_batches(schema, &out)?)
}

#[derive(Debug, Default, Clone, Copy)]
pub(super) struct LogClusterWriteStats {
    pub(super) rows: usize,
    /// Clustered row groups: groups of `target_rows` rows, or fewer for the
    /// last one and for groups cut at [`CLUSTER_ROW_GROUP_MAX_BYTES`]. The
    /// writer's own limits may split one into several Parquet row groups, as
    /// `ArrowWriter` would.
    pub(super) row_groups: usize,
    /// Time spent ordering rows, and in the sequential writer gathering them;
    /// the parallel writer gathers each column as it encodes it.
    pub(super) cluster_duration: Duration,
    /// Clustered row groups the writer's limits split into several Parquet
    /// row groups.
    pub(super) split_row_groups: usize,
    /// Clustered row groups the parallel writer encoded twice: column by
    /// column, then again batch by batch because the writer's byte limit
    /// split them. After the first, the rest of the file's row groups are
    /// encoded batch by batch straight away.
    pub(super) reencoded_row_groups: usize,
    /// Whether the file was written by the sequential writer because one of
    /// its row groups was estimated too large to pipeline.
    pub(super) sequential: bool,
    /// Whether the parallel writer stopped overlapping reading, encoding and
    /// appending because a row group's rows retained more than
    /// [`CLUSTER_OVERLAP_MAX_RETAINED_BYTES`].
    pub(super) serial: bool,
    pub(super) columns_per_task: usize,
    pub(super) prepare_duration: Duration,
    pub(super) encode_duration: Duration,
    pub(super) append_duration: Duration,
    pub(super) close_duration: Duration,
}

/// Writes log batches to `file`, clustering each row group of exactly
/// `target_rows` rows (the final group may be partial). Row-group membership
/// matches what `ArrowWriter` would produce for the same input sequence.
///
/// This is the sequential writer: one row group is buffered and written at a
/// time. [`write_clustered_log_parquet_on_pool`] writes the same bytes and
/// falls back to it for row groups too large to pipeline; tests use it as
/// the reference.
#[cfg(test)]
pub(super) fn write_clustered_log_parquet<W: Write + Send>(
    file: &mut W,
    records: impl Iterator<Item = Result<RecordBatch, ArrowError>>,
    schema: &Arc<Schema>,
    props: &WriterProperties,
    target_rows: usize,
    key: &LogClusterKey,
) -> Result<LogClusterWriteStats, StagingError> {
    // Finished batches have every column of the merged schema.
    let records = records.map(|record| {
        record.map(|batch| {
            let bytes_per_row = log_batch_bytes_per_row(&batch, 0, 0);
            (batch, bytes_per_row)
        })
    });
    write_clustered_log_parquet_sequential(
        file,
        records,
        schema,
        props,
        target_rows,
        CLUSTER_ROW_GROUP_MAX_BYTES,
        key,
    )
    .map(|(_, stats)| stats)
}

/// Writes `records`, each finished batch with the bytes per row its rows
/// count against `max_bytes` (see `log_batch_bytes_per_row`), one clustered
/// row group at a time. A row group closes at `target_rows` rows or once its
/// rows reach `max_bytes`, as [`LogRowGroupSource`] cuts them for the
/// parallel writer.
fn write_clustered_log_parquet_sequential<W: Write + Send>(
    file: &mut W,
    records: impl Iterator<Item = Result<(RecordBatch, usize), ArrowError>>,
    schema: &Arc<Schema>,
    props: &WriterProperties,
    target_rows: usize,
    max_bytes: usize,
    key: &LogClusterKey,
) -> Result<(ParquetMetaData, LogClusterWriteStats), StagingError> {
    if target_rows == 0 {
        return Err(zero_target_error());
    }
    let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props.clone()))?;
    let mut stats = LogClusterWriteStats::default();
    let mut buffer: Vec<RecordBatch> = Vec::new();
    let mut buffered_rows = 0;
    let mut buffered_bytes = 0usize;

    let emit = |buffer: Vec<RecordBatch>,
                writer: &mut ArrowWriter<&mut W>,
                stats: &mut LogClusterWriteStats|
     -> Result<(), StagingError> {
        let mut rows = 0;
        let spent = cluster_row_group_into(buffer, key, CLUSTER_OUTPUT_BATCH_ROWS, |batch| {
            rows += batch.num_rows();
            writer.write(&batch)?;
            Ok(())
        })?;
        stats.cluster_duration += spent;
        stats.rows += rows;
        stats.row_groups += 1;
        // The batches are exactly one row group; close it explicitly so the
        // group boundary never depends on the writer's own limits.
        writer.flush()?;
        Ok(())
    };

    for record in records {
        let (record, bytes_per_row) = record?;
        let bytes_per_row = bytes_per_row.max(1);
        let record_rows = record.num_rows();
        let mut offset = 0;
        while offset < record_rows {
            // An empty row group takes a row whatever its size, so a row
            // larger than the limit is still written.
            let rows_within_bytes = (max_bytes.saturating_sub(buffered_bytes) / bytes_per_row)
                .max(usize::from(buffered_rows == 0));
            let rows = (target_rows - buffered_rows)
                .min(record_rows - offset)
                .min(rows_within_bytes);
            if rows > 0 {
                buffer.push(record.slice(offset, rows));
                buffered_rows += rows;
                buffered_bytes = buffered_bytes.saturating_add(rows.saturating_mul(bytes_per_row));
                offset += rows;
            }
            // A batch whose rows do not all fit closes the row group.
            if offset < record_rows || buffered_rows == target_rows || buffered_bytes >= max_bytes {
                emit(std::mem::take(&mut buffer), &mut writer, &mut stats)?;
                buffered_rows = 0;
                buffered_bytes = 0;
            }
        }
    }
    if buffered_rows > 0 {
        emit(buffer, &mut writer, &mut stats)?;
    }
    let close_started = Instant::now();
    let metadata = writer.close()?;
    stats.close_duration = close_started.elapsed();
    Ok((metadata, stats))
}

fn zero_target_error() -> StagingError {
    ParquetError::General("Parquet row-group target must be greater than zero".to_string()).into()
}

/// Decoded rows a wave of row groups may hold while the next wave is read.
/// A larger wave is encoded before more rows are read, so a conversion of
/// large rows holds one wave of decoded rows at a time, as the sequential
/// writer holds one row group.
const CLUSTER_READ_AHEAD_MAX_BYTES: usize = LOG_PARALLEL_WAVE_SOFT_BYTES;

/// What a clustered conversion wrote.
pub(super) struct ClusteredParquetOutput {
    pub(super) metadata: ParquetMetaData,
    /// The statistics passed in, updated with every row in source order.
    pub(super) stats: Option<FieldStatsAccumulator>,
    pub(super) write_stats: LogClusterWriteStats,
}

/// Writes a clustered log conversion on `pool`, with the bytes
/// [`write_clustered_log_parquet`] writes for the finished `batches`.
///
/// Row groups are cut from the batches at exactly `target_rows` rows, as the
/// sequential writer cuts them, and read, clustered and encoded in waves of
/// up to `in_flight` row groups: while one wave is clustered and encoded,
/// each row group's columns in parallel, the previous wave is appended and
/// the next one read. As in the unclustered log writer, the steps are joined
/// on the pool rather than passed between threads, so a pool whose every
/// thread converts a stream cannot deadlock.
///
/// Each column of a row group is given to its column writer in the batches
/// the sequential writer gives `ArrowWriter`: the buffered slices when they
/// are already in cluster order, else gathers of
/// [`CLUSTER_OUTPUT_BATCH_ROWS`] rows. Its pages are therefore the same, and
/// a gather of one column is all a column task holds beyond the buffered
/// rows. When `ArrowWriter` would split the row group by the writer's row or
/// byte limits, the row group is encoded again batch by batch, as it would.
///
/// Once the writer's limits split one row group, the rest are encoded batch
/// by batch straight away rather than encoded twice.
///
/// Memory: rows stop accumulating into a row group once their Arrow data
/// reaches [`CLUSTER_ROW_GROUP_MAX_BYTES`], in both writers. A row group
/// estimated larger than the unclustered writer's parallel ceiling under the
/// merged schema is written by the sequential writer, which holds one row
/// group at a time (as are files written with content-defined chunking);
/// above the wave target, waves hold one row group; a wave whose decoded
/// rows exceed the read-ahead budget is encoded before the next one is read;
/// and once a row group's finished rows retain more than
/// [`CLUSTER_OVERLAP_MAX_RETAINED_BYTES`], the rest of the file is read,
/// encoded and appended one row group at a time.
///
/// `stats`, when given, sees every finished batch whole and in source order.
/// It is dropped, releasing its values, as soon as it exceeds the inline
/// budget or becomes approximate (its top values could then differ from a
/// count of the clustered file); the caller then computes the statistics
/// from the written file.
#[allow(clippy::too_many_arguments)]
pub(super) fn write_clustered_log_parquet_on_pool<W: Write + Send>(
    pool: &rayon::ThreadPool,
    file: &mut W,
    batches: DecodedLogBatches,
    finisher: LogBatchFinisher,
    schema: &Arc<Schema>,
    props: &WriterProperties,
    target_rows: usize,
    key: &LogClusterKey,
    in_flight: usize,
    stats: Option<FieldStatsAccumulator>,
    part_path: &std::path::Path,
) -> Result<ClusteredParquetOutput, StagingError> {
    write_clustered_log_parquet_on_pool_with_limits(
        pool,
        file,
        batches,
        finisher,
        schema,
        props,
        target_rows,
        key,
        in_flight,
        stats,
        part_path,
        ClusterMemoryLimits::default(),
    )
}

/// [`write_clustered_log_parquet_on_pool`] under `limits`.
#[allow(clippy::too_many_arguments)]
pub(super) fn write_clustered_log_parquet_on_pool_with_limits<W: Write + Send>(
    pool: &rayon::ThreadPool,
    file: &mut W,
    batches: DecodedLogBatches,
    finisher: LogBatchFinisher,
    schema: &Arc<Schema>,
    props: &WriterProperties,
    target_rows: usize,
    key: &LogClusterKey,
    in_flight: usize,
    stats: Option<FieldStatsAccumulator>,
    part_path: &std::path::Path,
    limits: ClusterMemoryLimits,
) -> Result<ClusteredParquetOutput, StagingError> {
    #[cfg(not(test))]
    let _ = part_path;
    if target_rows == 0 {
        return Err(zero_target_error());
    }
    let merged_columns = schema.fields().len();
    let merged_row_bytes = merged_schema_adapted_row_bytes(schema.as_ref());
    let estimated_rg_bytes = target_rows.saturating_mul(merged_row_bytes);

    // `install` keeps every parallel step, including sorting and gathering
    // in the sequential writer, on the conversion pool.
    pool.install(|| {
        // Content-defined chunking keeps per-column chunker state inside
        // `ArrowWriter` that column writers alone do not reproduce.
        if estimated_rg_bytes > LOG_PARALLEL_ROW_GROUP_MAX_ADAPTED_BYTES
            || props.content_defined_chunking().is_some()
        {
            return write_clustered_decoded_sequential(
                file,
                batches,
                finisher,
                schema,
                props,
                target_rows,
                key,
                stats,
                limits,
            );
        }

        let mut in_flight = if estimated_rg_bytes > LOG_PARALLEL_WAVE_SOFT_BYTES {
            1
        } else {
            in_flight.max(1)
        };
        let arrow_writer = ArrowWriter::try_new(&mut *file, schema.clone(), Some(props.clone()))?;
        let (mut writer, factory) = arrow_writer.into_serialized_writer()?;
        let mut leaves_per_field = vec![0usize; schema.fields().len()];
        let parquet_schema = writer.schema_descr();
        for leaf in 0..parquet_schema.num_columns() {
            leaves_per_field[parquet_schema.get_column_root_idx(leaf)] += 1;
        }
        let encoder = ClusteredRowGroupEncoder {
            factory: &factory,
            schema,
            leaves_per_field: &leaves_per_field,
            columns_per_task: log_columns_per_rayon_task(
                schema.fields().len(),
                rayon::current_num_threads(),
            ),
            key,
            max_rows: props.max_row_group_row_count(),
            max_bytes: props.max_row_group_bytes(),
            split_fallback: AtomicBool::new(false),
            #[cfg(test)]
            part_path,
        };
        // Row groups are cut at the sequential writer's boundaries: by row
        // count, or by the clustered row-group byte cap for large rows. The
        // writer's own byte limit applies after clustering.
        let mut source = LogRowGroupSource::new(
            batches,
            finisher,
            target_rows,
            Some(limits.row_group_max_bytes),
            stats,
        )
        .with_merged_schema(merged_columns, merged_row_bytes)
        .with_inline_stats_budget(limits.inline_stats_max_bytes, true)
        .measuring_retained_bytes();
        let mut write_stats = LogClusterWriteStats {
            columns_per_task: encoder.columns_per_task,
            ..Default::default()
        };
        let prepare = |source: &mut LogRowGroupSource<DecodedLogBatches>,
                       in_flight: usize,
                       write_stats: &mut LogClusterWriteStats| {
            #[cfg(test)]
            record_log_pipeline_thread(part_path, LogPipelineStage::Prepare);
            let started = Instant::now();
            let row_groups = source.next_row_groups(in_flight);
            write_stats.prepare_duration += started.elapsed();
            row_groups
        };
        let mut next_append_index = 0;
        let mut append = |writer: &mut SerializedFileWriter<_>,
                          encoded: Vec<EncodedClusteredRowGroup>,
                          write_stats: &mut LogClusterWriteStats| {
            #[cfg(test)]
            record_log_pipeline_thread(part_path, LogPipelineStage::Append);
            let started = Instant::now();
            let appended =
                append_clustered_row_groups(writer, encoded, &mut next_append_index, write_stats);
            write_stats.append_duration += started.elapsed();
            appended
        };

        let mut next_index = 0;
        let mut row_groups = prepare(&mut source, in_flight, &mut write_stats)?;
        let mut encoded = Vec::new();
        while !row_groups.is_empty() {
            let first_index = next_index;
            next_index += row_groups.len();
            if !write_stats.serial
                && row_groups
                    .iter()
                    .any(|row_group| row_group.retained_bytes > limits.overlap_max_retained_bytes)
            {
                // Large rows: from here on, hold one row group at a time.
                write_stats.serial = true;
                in_flight = 1;
            }
            if write_stats.serial {
                append(&mut writer, std::mem::take(&mut encoded), &mut write_stats)?;
                for (offset, row_group) in row_groups.into_iter().enumerate() {
                    let started = Instant::now();
                    let encoded_row_group =
                        encoder.encode_row_group(row_group, first_index + offset);
                    write_stats.encode_duration += started.elapsed();
                    append(&mut writer, vec![encoded_row_group?], &mut write_stats)?;
                }
                row_groups = if source.is_exhausted() {
                    Vec::new()
                } else {
                    prepare(&mut source, in_flight, &mut write_stats)?
                };
                continue;
            }
            let read_ahead = wave_data_bytes(&row_groups).max(wave_retained_bytes(&row_groups))
                <= CLUSTER_READ_AHEAD_MAX_BYTES;
            let overlap = !encoded.is_empty() || (read_ahead && !source.is_exhausted());
            let file_side = || {
                let appended = append(&mut writer, std::mem::take(&mut encoded), &mut write_stats);
                // Nothing more is read for a file that cannot be written.
                let prepared = if read_ahead && appended.is_ok() && !source.is_exhausted() {
                    prepare(&mut source, in_flight, &mut write_stats)
                } else {
                    Ok(Vec::new())
                };
                (appended, prepared)
            };
            let encode_side = || {
                let started = Instant::now();
                let encoded = encoder.encode_row_groups(row_groups, first_index);
                (encoded, started.elapsed())
            };
            // The side that owns the file and the readers runs here; the
            // encoding side is taken by another pool thread when one is
            // free, and otherwise runs here afterwards.
            let ((appended, prepared), (encoded_row_groups, encode_duration)) = if overlap {
                rayon::join(file_side, encode_side)
            } else {
                ((Ok(()), Ok(Vec::new())), encode_side())
            };
            appended?;
            write_stats.encode_duration += encode_duration;
            encoded = encoded_row_groups?;
            row_groups = prepared?;
            if !read_ahead && !source.is_exhausted() {
                // The rows of a large wave are released before more are read.
                row_groups = prepare(&mut source, in_flight, &mut write_stats)?;
            }
        }
        append(&mut writer, encoded, &mut write_stats)?;
        let stats = source.stats.take();
        drop(source);

        let close_started = Instant::now();
        let metadata = writer.close()?;
        write_stats.close_duration = close_started.elapsed();
        Ok(ClusteredParquetOutput {
            metadata,
            stats,
            write_stats,
        })
    })
}

/// Writes decoded log batches with the sequential writer, one clustered row
/// group at a time, finishing each batch as it is read: the fallback of
/// [`write_clustered_log_parquet_on_pool_with_limits`], with its row groups
/// and bytes. Run it on the conversion pool.
#[allow(clippy::too_many_arguments)]
pub(super) fn write_clustered_decoded_sequential<W: Write + Send>(
    file: &mut W,
    batches: DecodedLogBatches,
    mut finisher: LogBatchFinisher,
    schema: &Arc<Schema>,
    props: &WriterProperties,
    target_rows: usize,
    key: &LogClusterKey,
    stats: Option<FieldStatsAccumulator>,
    limits: ClusterMemoryLimits,
) -> Result<ClusteredParquetOutput, StagingError> {
    let merged_columns = schema.fields().len();
    let merged_row_bytes = merged_schema_adapted_row_bytes(schema.as_ref());
    let mut stats = stats;
    let stats_ref = &mut stats;
    let records = batches.map(|(reader, batch)| {
        let batch = batch?;
        // Counted as the parallel writer's source counts it, from the
        // decoded batch, so both writers cut the same row groups.
        let bytes_per_row = log_batch_bytes_per_row(&batch, merged_columns, merged_row_bytes);
        let mut finished = finisher.finish(vec![(reader, batch)])?;
        let batch = finished.pop().ok_or_else(|| {
            ArrowError::ComputeError("Finishing a log batch returned no batch".into())
        })?;
        let over_budget = stats_ref.as_mut().is_some_and(|stats| {
            stats.update(&batch);
            stats.exceeds_inline_budget(limits.inline_stats_max_bytes)
        });
        if over_budget {
            // Releases the tracked values now, not at the end of the file.
            *stats_ref = None;
        }
        Ok((batch, bytes_per_row))
    });
    let (metadata, mut write_stats) = write_clustered_log_parquet_sequential(
        file,
        records,
        schema,
        props,
        target_rows,
        limits.row_group_max_bytes,
        key,
    )?;
    write_stats.sequential = true;
    Ok(ClusteredParquetOutput {
        metadata,
        stats,
        write_stats,
    })
}

/// Bytes of Arrow data in the decoded rows of a wave.
fn wave_data_bytes(row_groups: &[LogRowGroup]) -> usize {
    row_groups
        .iter()
        .flat_map(|row_group| &row_group.batches)
        .map(log_batch_data_bytes)
        .fold(0, usize::saturating_add)
}

/// Bytes of the allocations the decoded rows of a wave keep alive.
fn wave_retained_bytes(row_groups: &[LogRowGroup]) -> usize {
    row_groups
        .iter()
        .map(|row_group| row_group.retained_bytes)
        .fold(0, usize::saturating_add)
}

/// Appends encoded clustered row groups to the file in their order.
fn append_clustered_row_groups<W: Write + Send>(
    writer: &mut SerializedFileWriter<W>,
    encoded: Vec<EncodedClusteredRowGroup>,
    next_index: &mut usize,
    write_stats: &mut LogClusterWriteStats,
) -> Result<(), StagingError> {
    for row_group in encoded {
        if row_group.index != *next_index {
            return Err(ParquetError::General(format!(
                "Clustered row group {} cannot be appended in place of {}",
                row_group.index, next_index
            ))
            .into());
        }
        *next_index += 1;
        write_stats.rows += row_group.rows;
        write_stats.row_groups += 1;
        write_stats.split_row_groups += usize::from(row_group.parts.len() > 1);
        write_stats.reencoded_row_groups += usize::from(row_group.reencoded);
        write_stats.cluster_duration += row_group.cluster_duration;
        for chunks in row_group.parts {
            let mut row_group_writer = writer.next_row_group()?;
            for chunk in chunks {
                chunk.append_to_row_group(&mut row_group_writer)?;
            }
            row_group_writer.close()?;
        }
    }
    Ok(())
}

/// The order in which the buffered rows of one row group are written.
enum ClusteredOrder {
    /// Already in cluster order: the buffered slices are written as they are.
    Unchanged,
    /// The (buffered slice, row) of every output row, in output order. Rows
    /// are gathered [`CLUSTER_OUTPUT_BATCH_ROWS`] at a time.
    Gathered(Vec<(usize, usize)>),
}

/// One buffered row group and the batches its clustered rows are written in:
/// those [`cluster_row_group_into`] emits for the same buffer.
struct ClusteredRowGroupPlan {
    buffer: Vec<RecordBatch>,
    order: ClusteredOrder,
    batch_rows: Vec<usize>,
}

impl ClusteredRowGroupPlan {
    fn new(
        mut buffer: Vec<RecordBatch>,
        rows: usize,
        key: &LogClusterKey,
    ) -> Result<Self, StagingError> {
        buffer.retain(|batch| batch.num_rows() > 0);
        let Some(indices) = cluster_indices(&buffer, rows, key)? else {
            let batch_rows = buffer.iter().map(RecordBatch::num_rows).collect();
            return Ok(Self {
                buffer,
                order: ClusteredOrder::Unchanged,
                batch_rows,
            });
        };
        let starts: Vec<usize> = buffer
            .iter()
            .scan(0, |next, batch| {
                let start = *next;
                *next += batch.num_rows();
                Some(start)
            })
            .collect();
        let positions: Vec<(usize, usize)> = indices
            .par_iter()
            .with_min_len(CLUSTER_OUTPUT_BATCH_ROWS)
            .map(|index| {
                let index = *index as usize;
                let slice = starts.partition_point(|start| *start <= index) - 1;
                (slice, index - starts[slice])
            })
            .collect();
        let batch_rows = positions
            .chunks(CLUSTER_OUTPUT_BATCH_ROWS)
            .map(<[_]>::len)
            .collect();
        Ok(Self {
            buffer,
            order: ClusteredOrder::Gathered(positions),
            batch_rows,
        })
    }

    /// Column `field` of output batch `batch`.
    fn column(&self, field: usize, batch: usize) -> Result<ArrayRef, ArrowError> {
        match &self.order {
            ClusteredOrder::Unchanged => Ok(self.buffer[batch].column(field).clone()),
            ClusteredOrder::Gathered(positions) => {
                let start = batch * CLUSTER_OUTPUT_BATCH_ROWS;
                let end = (start + CLUSTER_OUTPUT_BATCH_ROWS).min(positions.len());
                let values: Vec<&dyn Array> = self
                    .buffer
                    .iter()
                    .map(|buffered| buffered.column(field).as_ref())
                    .collect();
                interleave(&values, &positions[start..end])
            }
        }
    }

    /// Output batch `batch` with all its columns.
    fn batch(&self, batch: usize) -> Result<RecordBatch, ArrowError> {
        if let ClusteredOrder::Unchanged = self.order {
            return Ok(self.buffer[batch].clone());
        }
        let schema = self.buffer[0].schema();
        let columns = (0..schema.fields().len())
            .into_par_iter()
            .map(|field| self.column(field, batch))
            .collect::<Result<Vec<_>, _>>()?;
        RecordBatch::try_new(schema, columns)
    }
}

/// The column chunks of one clustered row group, in Parquet column order:
/// one part, or several when the writer's limits split it.
struct EncodedClusteredRowGroup {
    /// Position of the row group among the clustered row groups of the file.
    index: usize,
    parts: Vec<Vec<ArrowColumnChunk>>,
    rows: usize,
    cluster_duration: Duration,
    /// Whether the row group was encoded twice, see
    /// [`LogClusterWriteStats::reencoded_row_groups`].
    reencoded: bool,
}

/// Clusters and encodes the row groups of one log Parquet file.
struct ClusteredRowGroupEncoder<'a> {
    factory: &'a ArrowRowGroupWriterFactory,
    schema: &'a Arc<Schema>,
    /// Parquet leaf columns under each Arrow field, in field order.
    leaves_per_field: &'a [usize],
    columns_per_task: usize,
    key: &'a LogClusterKey,
    /// The writer's limits, which `ArrowWriter` applies to every batch.
    max_rows: Option<usize>,
    max_bytes: Option<usize>,
    /// Set once the writer's limits split a row group: every later row group
    /// of the file is encoded batch by batch straight away, once, instead of
    /// column by column and then again.
    split_fallback: AtomicBool,
    #[cfg(test)]
    part_path: &'a std::path::Path,
}

impl ClusteredRowGroupEncoder<'_> {
    /// Encodes consecutive row groups at the same time and returns them in
    /// their order. `first_index` is the position of the first one.
    fn encode_row_groups(
        &self,
        row_groups: Vec<LogRowGroup>,
        first_index: usize,
    ) -> Result<Vec<EncodedClusteredRowGroup>, StagingError> {
        if row_groups.len() < 2 {
            return row_groups
                .into_iter()
                .map(|row_group| self.encode_row_group(row_group, first_index))
                .collect();
        }
        row_groups
            .into_par_iter()
            .enumerate()
            .map(|(offset, row_group)| self.encode_row_group(row_group, first_index + offset))
            .collect()
    }

    /// Clusters one row group and encodes it, its columns in parallel. The
    /// buffered rows are released when this returns.
    fn encode_row_group(
        &self,
        row_group: LogRowGroup,
        index: usize,
    ) -> Result<EncodedClusteredRowGroup, StagingError> {
        #[cfg(test)]
        record_log_pipeline_thread(self.part_path, LogPipelineStage::EncodeRowGroup);
        let started = Instant::now();
        let rows = row_group.rows;
        let plan = ClusteredRowGroupPlan::new(row_group.batches, rows, self.key)?;
        let cluster_duration = started.elapsed();

        // The row limit splits exactly the row groups with more rows; after
        // a split by the byte limit, later row groups likely split too.
        if self.max_rows.is_some_and(|max_rows| rows > max_rows)
            || self.split_fallback.load(Ordering::Relaxed)
        {
            return self.encode_split(&plan, index, rows, cluster_duration, false);
        }

        // The row-group ordinal only matters to Parquet modular encryption,
        // which conversion never enables; without splits it is the position
        // of the row group in the file.
        let writers = self.factory.create_column_writers(index)?;
        let leaves = self.leaves_per_field.iter().sum::<usize>();
        if writers.len() != leaves {
            return Err(ParquetError::General(format!(
                "Parquet column writer count {} does not match schema leaf count {leaves}",
                writers.len(),
            ))
            .into());
        }
        let mut writers = writers.into_iter();
        let fields = self
            .leaves_per_field
            .iter()
            .enumerate()
            .map(|(field_index, leaves)| (field_index, writers.by_ref().take(*leaves).collect()))
            .collect::<Vec<(usize, Vec<ArrowColumnWriter>)>>();

        let track_bytes = self.max_bytes.is_some();
        // Encodes one field from the output batches in order and returns its
        // chunks with its estimated encoded size after each batch.
        let encode_field = |(field_index, mut writers): (usize, Vec<ArrowColumnWriter>)| {
            #[cfg(test)]
            record_log_pipeline_thread(self.part_path, LogPipelineStage::EncodeColumn);
            let field = self.schema.field(field_index);
            let mut estimates = Vec::new();
            for batch in 0..plan.batch_rows.len() {
                let column = plan.column(field_index, batch)?;
                let leaves = compute_leaves(field, &column)?;
                if leaves.len() != writers.len() {
                    return Err(ParquetError::General(format!(
                        "Arrow field {} has {} leaves for {} Parquet column writers",
                        field.name(),
                        leaves.len(),
                        writers.len()
                    ))
                    .into());
                }
                for (writer, leaf) in writers.iter_mut().zip(&leaves) {
                    writer.write(leaf)?;
                }
                if track_bytes {
                    estimates.push(
                        writers
                            .iter()
                            .map(ArrowColumnWriter::get_estimated_total_bytes)
                            .sum::<usize>(),
                    );
                }
            }
            let chunks = writers
                .into_iter()
                .map(ArrowColumnWriter::close)
                .collect::<Result<Vec<_>, ParquetError>>()?;
            Ok::<_, StagingError>((chunks, estimates))
        };
        let encoded: Vec<(Vec<ArrowColumnChunk>, Vec<usize>)> =
            if rows < LOG_PARALLEL_ENCODE_MIN_ROWS || fields.len() < 2 {
                fields
                    .into_iter()
                    .map(encode_field)
                    .collect::<Result<_, _>>()?
            } else {
                fields
                    .into_par_iter()
                    .with_min_len(self.columns_per_task)
                    .map(encode_field)
                    .collect::<Result<_, _>>()?
            };

        // `ArrowWriter` sums the estimates of all column writers.
        let mut estimates = vec![
            0usize;
            if track_bytes {
                plan.batch_rows.len()
            } else {
                0
            }
        ];
        for (_, field_estimates) in &encoded {
            for (total, estimate) in estimates.iter_mut().zip(field_estimates) {
                *total = total.saturating_add(*estimate);
            }
        }
        if !arrow_writer_splits(&plan.batch_rows, &estimates, self.max_rows, self.max_bytes) {
            return Ok(EncodedClusteredRowGroup {
                index,
                parts: vec![encoded.into_iter().flat_map(|(chunks, _)| chunks).collect()],
                rows,
                cluster_duration,
                reencoded: false,
            });
        }
        drop(encoded);
        self.split_fallback.store(true, Ordering::Relaxed);
        self.encode_split(&plan, index, rows, cluster_duration, true)
    }

    /// Encodes the output batches of `plan` in order as `ArrowWriter` would,
    /// closing a Parquet row group wherever the writer's limits do. The
    /// bytes are those of [`Self::encode_row_group`]'s column-parallel
    /// encoding when no limit is reached.
    fn encode_split(
        &self,
        plan: &ClusteredRowGroupPlan,
        index: usize,
        rows: usize,
        cluster_duration: Duration,
        reencoded: bool,
    ) -> Result<EncodedClusteredRowGroup, StagingError> {
        let mut writer = SplitRowGroupWriter {
            factory: self.factory,
            schema: self.schema,
            next_index: index,
            max_rows: self.max_rows,
            max_bytes: self.max_bytes,
            writers: None,
            buffered_rows: 0,
            parts: Vec::new(),
        };
        for batch in 0..plan.batch_rows.len() {
            writer.write(&plan.batch(batch)?)?;
        }
        writer.flush()?;
        Ok(EncodedClusteredRowGroup {
            index,
            parts: writer.parts,
            rows,
            cluster_duration,
            reencoded,
        })
    }
}

/// Whether `ArrowWriter::write`, given batches of `batch_rows` rows that make
/// one row group, would close a row group before the last batch: by the row
/// limit, or by the byte limit with `estimates[b]` its estimated encoded size
/// after batch `b`. Mirrors the checks `ArrowWriter::write` makes.
fn arrow_writer_splits(
    batch_rows: &[usize],
    estimates: &[usize],
    max_rows: Option<usize>,
    max_bytes: Option<usize>,
) -> bool {
    let last = batch_rows.len().saturating_sub(1);
    let mut buffered = 0usize;
    for (batch, &rows) in batch_rows.iter().enumerate() {
        if max_rows.is_some_and(|max_rows| buffered + rows > max_rows) {
            return true;
        }
        if let Some(max_bytes) = max_bytes
            && buffered > 0
        {
            let current = estimates[batch - 1];
            if current >= max_bytes {
                return true;
            }
            if let Some(average) = current.checked_div(buffered).filter(|average| *average > 0)
                && rows > (max_bytes - current) / average
            {
                return true;
            }
        }
        buffered += rows;
        let flush = max_rows.is_some_and(|max_rows| buffered >= max_rows)
            || max_bytes.is_some_and(|max_bytes| estimates[batch] >= max_bytes);
        if flush && batch != last {
            return true;
        }
    }
    false
}

/// Encodes the batches of one row group as `ArrowWriter::write` and
/// `ArrowWriter::flush` would, closing a row group wherever its limits do.
struct SplitRowGroupWriter<'a> {
    factory: &'a ArrowRowGroupWriterFactory,
    schema: &'a Arc<Schema>,
    next_index: usize,
    max_rows: Option<usize>,
    max_bytes: Option<usize>,
    writers: Option<Vec<ArrowColumnWriter>>,
    buffered_rows: usize,
    parts: Vec<Vec<ArrowColumnChunk>>,
}

impl SplitRowGroupWriter<'_> {
    fn estimated_bytes(&self) -> usize {
        self.writers
            .iter()
            .flatten()
            .map(ArrowColumnWriter::get_estimated_total_bytes)
            .sum()
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<(), ParquetError> {
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(());
        }
        if self.writers.is_none() {
            self.writers = Some(self.factory.create_column_writers(self.next_index)?);
            self.buffered_rows = 0;
        }
        if let Some(max_rows) = self.max_rows
            && self.buffered_rows + rows > max_rows
        {
            let to_write = max_rows - self.buffered_rows;
            self.write(&batch.slice(0, to_write))?;
            return self.write(&batch.slice(to_write, rows - to_write));
        }
        if let Some(max_bytes) = self.max_bytes
            && self.buffered_rows > 0
        {
            let current = self.estimated_bytes();
            if current >= max_bytes {
                self.flush()?;
                return self.write(batch);
            }
            if let Some(average) = current
                .checked_div(self.buffered_rows)
                .filter(|average| *average > 0)
            {
                let fit = (max_bytes - current) / average;
                if rows > fit {
                    if fit > 0 {
                        self.write(&batch.slice(0, fit))?;
                        return self.write(&batch.slice(fit, rows - fit));
                    }
                    self.flush()?;
                    return self.write(batch);
                }
            }
        }

        self.buffered_rows += rows;
        let Some(writers) = self.writers.as_mut() else {
            return Err(ParquetError::General(
                "Clustered row group has no column writers".to_string(),
            ));
        };
        let mut writers = writers.iter_mut();
        for (field, column) in self.schema.fields().iter().zip(batch.columns()) {
            for leaf in compute_leaves(field.as_ref(), column)? {
                let Some(writer) = writers.next() else {
                    return Err(ParquetError::General(format!(
                        "Arrow field {} has more leaves than Parquet column writers",
                        field.name()
                    )));
                };
                writer.write(&leaf)?;
            }
        }
        let flush = self
            .max_rows
            .is_some_and(|max_rows| self.buffered_rows >= max_rows)
            || self
                .max_bytes
                .is_some_and(|max_bytes| self.estimated_bytes() >= max_bytes);
        if flush {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), ParquetError> {
        let Some(writers) = self.writers.take() else {
            return Ok(());
        };
        self.buffered_rows = 0;
        self.next_index += 1;
        self.parts.push(
            writers
                .into_iter()
                .map(ArrowColumnWriter::close)
                .collect::<Result<_, _>>()?,
        );
        Ok(())
    }
}

#[cfg(test)]
mod composite_tests {
    use super::*;
    use arrow_array::{
        BooleanArray, Int32Array, StringArray, TimestampMillisecondArray, UInt32Array,
    };
    use arrow_schema::{Field, TimeUnit};

    #[test]
    fn composite_order_is_stable_across_batches_and_preserves_every_row() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("level", DataType::Utf8, true),
            Field::new("app", DataType::Utf8, true),
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("id", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("info"),
                    Some("error"),
                    Some("error"),
                    Some("error"),
                    Some("error"),
                    Some("error"),
                    None,
                    Some("error"),
                    Some("info"),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("b"),
                    Some("a"),
                    Some("a"),
                    Some("a"),
                    None,
                    Some("a"),
                    Some("a"),
                    Some("a"),
                ])),
                Arc::new(TimestampMillisecondArray::from(vec![
                    Some(4),
                    Some(99),
                    Some(2),
                    Some(9),
                    Some(9),
                    Some(10),
                    Some(50),
                    None,
                    Some(7),
                ])),
                Arc::new(Int32Array::from_iter_values(0..9)),
            ],
        )
        .unwrap();
        let key = resolve_cluster_key(Some("level+app"), true, &schema, None).unwrap();
        let actual =
            cluster_row_group(&schema, vec![batch.slice(0, 4), batch.slice(4, 5)], &key).unwrap();
        // Includes null primary, secondary and time keys and an exact tie
        // spanning the two input batches (ids 3 and 4).
        let order = UInt32Array::from(vec![3, 4, 2, 7, 1, 5, 8, 0, 6]);
        let expected: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| arrow::compute::take(c, &order, None).unwrap())
            .collect();
        assert_eq!(
            actual,
            RecordBatch::try_new(schema.clone(), expected).unwrap()
        );

        assert_eq!(
            resolve_cluster_key(Some("level+absent,app"), true, &schema, None)
                .unwrap()
                .cluster_indices,
            vec![1]
        );
        assert_eq!(
            resolve_cluster_key(Some("level,app"), true, &schema, None)
                .unwrap()
                .cluster_indices,
            vec![0]
        );
        assert_eq!(
            resolve_cluster_key(Some("level+absent"), true, &schema, None),
            Err(LogClusterSkip::MissingColumn)
        );
    }

    #[test]
    fn boolean_and_integer_composite_keys_sort_nulls_last() {
        let batch = RecordBatch::try_from_iter(vec![
            (
                "flag",
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    None,
                    Some(false),
                    Some(false),
                ])) as ArrayRef,
            ),
            (
                "priority",
                Arc::new(Int32Array::from(vec![Some(1), Some(-1), None, Some(8)])) as ArrayRef,
            ),
        ])
        .unwrap();
        let key =
            resolve_cluster_key(Some("flag+priority"), true, batch.schema_ref(), None).unwrap();
        assert_eq!(
            cluster_indices(&[batch], 4, &key).unwrap(),
            Some(vec![3, 2, 0, 1])
        );
    }
}

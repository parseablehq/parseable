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
//! `(cluster column ASC NULLS LAST, time column DESC NULLS LAST)` and writes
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

use std::{io::Write, sync::Arc, time::Duration, time::Instant};

use arrow::{
    compute::{concat, interleave},
    row::{RowConverter, SortField},
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{ArrowError, DataType, Schema, SortOptions};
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

use super::{
    DecodedLogBatches, LOG_PARALLEL_ENCODE_MIN_ROWS, LOG_PARALLEL_ROW_GROUP_MAX_ADAPTED_BYTES,
    LOG_PARALLEL_WAVE_SOFT_BYTES, LogBatchFinisher, LogRowGroup, LogRowGroupSource,
    log_batch_data_bytes, log_columns_per_rayon_task, merged_schema_adapted_row_bytes,
};
#[cfg(test)]
use super::{LogPipelineStage, record_log_pipeline_thread};
use crate::{
    event::{DEFAULT_TIMESTAMP_KEY, format::LogSource},
    handlers::TelemetryType,
    parseable::staging::StagingError,
    storage::{StreamType, field_stats::FieldStatsAccumulator},
};

/// Column positions in the merged conversion schema used to cluster one file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct LogClusterKey {
    pub(super) cluster_idx: usize,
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
/// and integers such as OTel `severity_number`.
fn is_supported_cluster_type(data_type: &DataType) -> bool {
    match data_type {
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

/// Selects the first present, supported candidate in one output's merged schema.
/// Startup validation supplies a normalized comma-separated list.
pub(super) fn resolve_cluster_key(
    configured_column: Option<&str>,
    applicable: bool,
    merged_schema: &Schema,
    time_partition: Option<&str>,
) -> Result<LogClusterKey, LogClusterSkip> {
    let Some(column) = configured_column else {
        return Err(LogClusterSkip::Disabled);
    };
    if !applicable {
        return Err(LogClusterSkip::NotApplicable);
    }
    let mut skipped = LogClusterSkip::MissingColumn;
    let mut selected = None;
    for candidate in column.split(',') {
        let Ok(index) = merged_schema.index_of(candidate) else {
            continue;
        };
        let data_type = merged_schema.field(index).data_type();
        if !is_supported_cluster_type(data_type) {
            tracing::warn!(
                column = candidate,
                %data_type,
                "Log severity clustering candidate skipped: unsupported column type"
            );
            skipped = LogClusterSkip::UnsupportedType(data_type.clone());
            continue;
        }
        selected = Some(index);
        break;
    }
    let cluster_idx = selected.ok_or(skipped)?;
    let time_field = time_partition.unwrap_or(DEFAULT_TIMESTAMP_KEY);
    let time_idx = merged_schema
        .index_of(time_field)
        .ok()
        .filter(|idx| *idx != cluster_idx)
        .filter(|idx| {
            matches!(
                merged_schema.field(*idx).data_type(),
                DataType::Timestamp(_, _)
            )
        });
    Ok(LogClusterKey {
        cluster_idx,
        time_idx,
    })
}

/// Rows per reordered batch handed to the Parquet writer. A multiple of the
/// writer's default mini-batch (1,024 rows), so page boundaries match writing
/// the whole reordered row group at once.
pub(super) const CLUSTER_OUTPUT_BATCH_ROWS: usize = 8192;

/// Stable row permutation for `(cluster ASC NULLS LAST, time DESC NULLS LAST)`
/// over the concatenation of `buffer`. Only the (at most two) key columns are
/// concatenated. Returns `None` when the rows are already in that order.
fn cluster_indices(
    buffer: &[RecordBatch],
    rows_len: usize,
    key: LogClusterKey,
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
    let mut arrays: Vec<ArrayRef> = vec![key_column(key.cluster_idx)?];
    let mut fields = vec![SortField::new_with_options(
        arrays[0].data_type().clone(),
        SortOptions {
            descending: false,
            nulls_first: false,
        },
    )];
    if let Some(time_idx) = key.time_idx {
        let time = key_column(time_idx)?;
        fields.push(SortField::new_with_options(
            time.data_type().clone(),
            SortOptions {
                descending: true,
                nulls_first: false,
            },
        ));
        arrays.push(time);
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
    key: LogClusterKey,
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
    key: LogClusterKey,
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
    /// last one. The writer's own limits may split one into several Parquet
    /// row groups, as `ArrowWriter` would.
    pub(super) row_groups: usize,
    /// Time spent ordering rows, and in the sequential writer gathering them;
    /// the parallel writer gathers each column as it encodes it.
    pub(super) cluster_duration: Duration,
    /// Clustered row groups the parallel writer encoded again batch by batch
    /// because the writer's limits split them.
    pub(super) split_row_groups: usize,
    /// Whether the file was written by the sequential writer because one of
    /// its row groups was estimated too large to pipeline.
    pub(super) sequential: bool,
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
    key: LogClusterKey,
) -> Result<LogClusterWriteStats, StagingError> {
    write_clustered_log_parquet_sequential(file, records, schema, props, target_rows, key)
        .map(|(_, stats)| stats)
}

fn write_clustered_log_parquet_sequential<W: Write + Send>(
    file: &mut W,
    records: impl Iterator<Item = Result<RecordBatch, ArrowError>>,
    schema: &Arc<Schema>,
    props: &WriterProperties,
    target_rows: usize,
    key: LogClusterKey,
) -> Result<(ParquetMetaData, LogClusterWriteStats), StagingError> {
    if target_rows == 0 {
        return Err(zero_target_error());
    }
    let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props.clone()))?;
    let mut stats = LogClusterWriteStats::default();
    let mut buffer: Vec<RecordBatch> = Vec::new();
    let mut buffered_rows = 0;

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
        let record = record?;
        let record_rows = record.num_rows();
        let mut offset = 0;
        while offset < record_rows {
            let rows = (target_rows - buffered_rows).min(record_rows - offset);
            buffer.push(record.slice(offset, rows));
            buffered_rows += rows;
            offset += rows;
            if buffered_rows == target_rows {
                emit(std::mem::take(&mut buffer), &mut writer, &mut stats)?;
                buffered_rows = 0;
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
/// Memory: a row group estimated larger than the unclustered writer's
/// parallel ceiling under the merged schema is written by the sequential
/// writer, which holds one row group at a time (as are files written with
/// content-defined chunking); above the wave target, waves
/// hold one row group; and a wave whose decoded rows exceed the read-ahead
/// budget is encoded before the next one is read.
///
/// `stats`, when given, sees every finished batch whole and in source order.
#[allow(clippy::too_many_arguments)]
pub(super) fn write_clustered_log_parquet_on_pool<W: Write + Send>(
    pool: &rayon::ThreadPool,
    file: &mut W,
    batches: DecodedLogBatches,
    mut finisher: LogBatchFinisher,
    schema: &Arc<Schema>,
    props: &WriterProperties,
    target_rows: usize,
    key: LogClusterKey,
    in_flight: usize,
    stats: Option<FieldStatsAccumulator>,
    part_path: &std::path::Path,
) -> Result<ClusteredParquetOutput, StagingError> {
    #[cfg(not(test))]
    let _ = part_path;
    if target_rows == 0 {
        return Err(zero_target_error());
    }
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
            let mut stats = stats;
            let stats_ref = &mut stats;
            let records = batches.map(|(reader, batch)| {
                let mut finished = finisher.finish(vec![(reader, batch?)])?;
                let batch = finished.pop().ok_or_else(|| {
                    ArrowError::ComputeError("Finishing a log batch returned no batch".into())
                })?;
                if let Some(stats) = stats_ref.as_mut() {
                    stats.update(&batch);
                }
                Ok(batch)
            });
            let (metadata, mut write_stats) = write_clustered_log_parquet_sequential(
                file,
                records,
                schema,
                props,
                target_rows,
                key,
            )?;
            write_stats.sequential = true;
            return Ok(ClusteredParquetOutput {
                metadata,
                stats,
                write_stats,
            });
        }

        let in_flight = if estimated_rg_bytes > LOG_PARALLEL_WAVE_SOFT_BYTES {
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
            #[cfg(test)]
            part_path,
        };
        // Row groups are cut by row count only, at the sequential writer's
        // boundaries; the writer's byte limit applies after clustering.
        let mut source = LogRowGroupSource::new(batches, finisher, target_rows, None, stats)
            .with_merged_schema(schema.fields().len(), merged_row_bytes);
        let mut write_stats = LogClusterWriteStats {
            columns_per_task: encoder.columns_per_task,
            ..Default::default()
        };
        let prepare = |source: &mut LogRowGroupSource<DecodedLogBatches>,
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
        let mut row_groups = prepare(&mut source, &mut write_stats)?;
        let mut encoded = Vec::new();
        while !row_groups.is_empty() {
            let first_index = next_index;
            next_index += row_groups.len();
            let read_ahead = wave_data_bytes(&row_groups) <= CLUSTER_READ_AHEAD_MAX_BYTES;
            let overlap = !encoded.is_empty() || (read_ahead && !source.is_exhausted());
            let file_side = || {
                let appended = append(&mut writer, std::mem::take(&mut encoded), &mut write_stats);
                // Nothing more is read for a file that cannot be written.
                let prepared = if read_ahead && appended.is_ok() && !source.is_exhausted() {
                    prepare(&mut source, &mut write_stats)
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
                row_groups = prepare(&mut source, &mut write_stats)?;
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

/// Bytes of Arrow data in the decoded rows of a wave.
fn wave_data_bytes(row_groups: &[LogRowGroup]) -> usize {
    row_groups
        .iter()
        .flat_map(|row_group| &row_group.batches)
        .map(log_batch_data_bytes)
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
        key: LogClusterKey,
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
}

/// Clusters and encodes the row groups of one log Parquet file.
struct ClusteredRowGroupEncoder<'a> {
    factory: &'a ArrowRowGroupWriterFactory,
    schema: &'a Arc<Schema>,
    /// Parquet leaf columns under each Arrow field, in field order.
    leaves_per_field: &'a [usize],
    columns_per_task: usize,
    key: LogClusterKey,
    /// The writer's limits, which `ArrowWriter` applies to every batch.
    max_rows: Option<usize>,
    max_bytes: Option<usize>,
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
            });
        }
        drop(encoded);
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

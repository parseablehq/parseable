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
 *
 */

use std::{
    collections::{HashMap, VecDeque},
    fmt,
    fs::File,
    io::{self, BufReader, Read, Seek, SeekFrom},
    path::PathBuf,
    sync::Arc,
    vec::IntoIter,
};

#[cfg(test)]
use std::io::Take;

use arrow::buffer::{Buffer, MutableBuffer};
use arrow_array::{
    ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions, TimestampMillisecondArray,
};
use arrow_ipc::{
    MessageHeader, MetadataVersion,
    convert::fb_to_schema,
    reader::{StreamReader, read_record_batch},
    root_as_message,
};
use arrow_schema::{ArrowError, DataType, Field, Schema, UnionMode};
use arrow_select::filter::filter_record_batch;
use byteorder::{LittleEndian, ReadBytesExt};
use itertools::kmerge_by;
use tracing::{error, info_span};

use crate::{
    event::DEFAULT_TIMESTAMP_KEY,
    utils::arrow::{batch_adapter::BatchAdapter, reverse},
};

/// Buffer for scanning the IPC message headers of a staged file. Each message
/// costs two length reads, a metadata read and a skip over its body; 16 KiB
/// coalesces neighbouring small headers while bounding read-ahead discarded
/// when skipping large (~200–600 KiB) compressed record-batch bodies.
const MESSAGE_SCAN_BUFFER_BYTES: usize = 16 * 1024;

/// Buffer between the Arrow stream decoder and a staged file. The decoder
/// reads a message in several small pieces before its body; the default
/// 8 KiB buffer turns those into extra system calls for every message.
const MESSAGE_READ_BUFFER_BYTES: usize = 256 * 1024;

/// Total `BufReader` budget shared across all eagerly opened reverse readers in
/// a single `MergedReverseRecordReader` so wide multi-file schema-churn merges
/// do not allocate hundreds of megabytes of read buffers at once.
const MERGED_REVERSE_READ_BUFFER_BUDGET_BYTES: usize = 4 * 1024 * 1024;
const MIN_MESSAGE_READ_BUFFER_BYTES: usize = 8 * 1024;

fn reverse_reader_buffer_bytes(file_count: usize) -> usize {
    if file_count <= 1 {
        MESSAGE_READ_BUFFER_BYTES
    } else {
        (MERGED_REVERSE_READ_BUFFER_BUDGET_BYTES / file_count)
            .clamp(MIN_MESSAGE_READ_BUFFER_BYTES, MESSAGE_READ_BUFFER_BYTES)
    }
}

#[derive(Debug)]
/// Merges reverse readers while retaining the source-file validation result.
pub struct MergedReverseRecordReader {
    pub readers: Vec<StreamReader<BufReader<MessageRangeReader<File>>>>,
    pub readable_files: Vec<PathBuf>,
    pub invalid_files: Vec<PathBuf>,
}

#[derive(Debug)]
/// Reads Arrow files in their original write order. Used by metric conversion,
/// which explicitly sorts every Parquet row group and does not need row reversal.
pub struct MergedForwardRecordReader {
    file_plans: Vec<ForwardFilePlan>,
    pub readable_files: Vec<PathBuf>,
    pub invalid_files: Vec<PathBuf>,
}

#[derive(Debug)]
pub(crate) struct ForwardFilePlan {
    path: PathBuf,
    schema: Arc<Schema>,
    messages: Vec<(MessageHeader, usize, usize)>,
    record_batches: usize,
}

pub(crate) type ForwardStreamReader = StreamReader<BufReader<MessageRangeReader<File>>>;

pub(crate) struct ForwardReaderLane {
    pub reader: ForwardStreamReader,
    pub record_batches: usize,
}

impl ForwardFilePlan {
    /// Opens independent virtual Arrow streams over striped record batches.
    /// Every stream begins with the original schema and receives every
    /// dictionary update, preserving Arrow IPC decoder state.
    pub(crate) fn reader_lane_count(&self, readers_per_file: usize) -> usize {
        readers_per_file.clamp(1, self.record_batches)
    }

    pub(crate) fn open_lanes(
        self,
        readers_per_file: usize,
    ) -> Result<Vec<ForwardReaderLane>, io::Error> {
        let lane_count = readers_per_file.clamp(1, self.record_batches);
        let (_, schema_offset, schema_size) = self.messages[0];
        let schema_range = (schema_offset as u64, schema_size);
        let mut lane_ranges = vec![vec![schema_range]; lane_count];
        let mut lane_record_batches = vec![0; lane_count];
        let mut record_batch_index = 0;

        for (header, offset, size) in self.messages.into_iter().skip(1) {
            let range = (offset as u64, size);
            match header {
                MessageHeader::DictionaryBatch => {
                    for ranges in &mut lane_ranges {
                        ranges.push(range);
                    }
                }
                MessageHeader::RecordBatch => {
                    let lane = record_batch_index % lane_count;
                    lane_ranges[lane].push(range);
                    lane_record_batches[lane] += 1;
                    record_batch_index += 1;
                }
                unsupported => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Unsupported Arrow IPC message: {unsupported:?}"),
                    ));
                }
            }
        }

        lane_ranges
            .into_iter()
            .zip(lane_record_batches)
            .map(|(ranges, record_batches)| {
                let file = File::open(&self.path)?;
                let reader = StreamReader::try_new(
                    BufReader::with_capacity(
                        MESSAGE_READ_BUFFER_BYTES,
                        MessageRangeReader::new(file, ranges),
                    ),
                    None,
                )
                .map_err(|err| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Invalid arrow stream: {err}"),
                    )
                })?;
                Ok(ForwardReaderLane {
                    reader,
                    record_batches,
                })
            })
            .collect()
    }
}

impl MergedForwardRecordReader {
    /// Opens valid Arrow files and excludes any crash-truncated tail message.
    pub fn try_new(file_paths: &[PathBuf]) -> Self {
        let _span = info_span!("open_forward_arrow_files", file_count = file_paths.len()).entered();
        let mut file_plans = Vec::with_capacity(file_paths.len());
        let mut readable_files = Vec::with_capacity(file_paths.len());
        let mut invalid_files = Vec::new();
        for path in file_paths {
            match File::open(path) {
                Err(err) => {
                    error!("Error when trying to read file: {path:?}; error = {err}");
                    continue;
                }
                Ok(mut file) => {
                    let messages = match complete_messages(&mut file) {
                        Ok(messages) => messages,
                        Err(err) => {
                            error!("Invalid file detected, ignoring it: {path:?}; error = {err}");
                            invalid_files.push(path.clone());
                            continue;
                        }
                    };
                    let (_, schema_offset, schema_size) = messages[0];
                    let schema_reader = match StreamReader::try_new(
                        BufReader::new(MessageRangeReader::new(
                            file,
                            vec![(schema_offset as u64, schema_size)],
                        )),
                        None,
                    ) {
                        Ok(reader) => reader,
                        Err(err) => {
                            error!("Invalid file detected, ignoring it: {path:?}; error = {err}");
                            invalid_files.push(path.clone());
                            continue;
                        }
                    };
                    let record_batches = messages
                        .iter()
                        .filter(|(header, _, _)| *header == MessageHeader::RecordBatch)
                        .count();
                    file_plans.push(ForwardFilePlan {
                        path: path.clone(),
                        schema: schema_reader.schema(),
                        messages,
                        record_batches,
                    });
                    readable_files.push(path.clone());
                }
            }
        }

        Self {
            file_plans,
            readable_files,
            invalid_files,
        }
    }

    pub(crate) fn file_count(&self) -> usize {
        self.file_plans.len()
    }

    pub(crate) fn into_file_plans(self) -> IntoIter<ForwardFilePlan> {
        self.file_plans.into_iter()
    }

    /// Returns the union of schemas exposed by all readable Arrow streams, or
    /// the merge error when two files give one field incompatible types.
    pub fn merged_schema(&self) -> Result<Schema, ArrowError> {
        Schema::try_merge(
            self.file_plans
                .iter()
                .map(|plan| plan.schema.as_ref().clone()),
        )
    }

    /// The schema each readable file declares, in file order.
    pub(crate) fn file_schemas(&self) -> Vec<Arc<Schema>> {
        self.file_plans
            .iter()
            .map(|plan| Arc::clone(&plan.schema))
            .collect()
    }
}

impl MergedReverseRecordReader {
    /// Opens valid Arrow files and separates files that fail structural validation.
    pub fn try_new(file_paths: &[PathBuf]) -> Self {
        let _span = info_span!("open_arrow_files", file_count = file_paths.len()).entered();
        let mut readers = Vec::with_capacity(file_paths.len());
        let mut readable_files = Vec::with_capacity(file_paths.len());
        let mut invalid_files = Vec::new();
        let read_buffer_bytes = reverse_reader_buffer_bytes(file_paths.len());
        for path in file_paths {
            match File::open(path) {
                Err(err) => {
                    error!("Error when trying to read file: {path:?}; error = {err}");
                    continue;
                }
                Ok(file) => {
                    let reader =
                        match get_reverse_reader_with_buffer_capacity(file, read_buffer_bytes) {
                            Ok(r) => r,
                            Err(err) => {
                                error!(
                                    "Invalid file detected, ignoring it: {path:?}; error = {err}"
                                );
                                invalid_files.push(path.clone());
                                continue;
                            }
                        };
                    readers.push(reader);
                    readable_files.push(path.clone());
                }
            }
        }

        Self {
            readers,
            readable_files,
            invalid_files,
        }
    }

    /// Merges all readers in reverse timestamp order and adapts each batch to `schema`.
    pub fn merged_iter(
        self,
        schema: Arc<Schema>,
        time_partition: Option<String>,
    ) -> impl Iterator<Item = Result<RecordBatch, ArrowError>> {
        // Keep one `BatchAdapter` per source stream so interleaved multi-file
        // schemas never invalidate each other's cached column mapping.
        let mut adapters: Vec<BatchAdapter> = (0..self.readers.len())
            .map(|_| BatchAdapter::new(Arc::clone(&schema)))
            .collect();
        // A batch that cannot be presented under `schema` is an error for the
        // conversion to handle, like a batch that cannot be decoded.
        self.merged_decoded_iter(time_partition)
            .map(move |(reader_idx, batch)| {
                batch.and_then(|batch| {
                    let reversed = reverse(&batch);
                    adapters[reader_idx].adapt(&reversed)
                })
            })
    }

    /// Merges all readers in reverse timestamp order, leaving each batch as
    /// decoded: its rows oldest first, under the schema of its file. Each
    /// batch comes with the index of its reader. A caller that reverses and
    /// adapts the batches itself, as `merged_iter` does one at a time, can do
    /// so for several batches at once.
    pub(crate) fn merged_decoded_iter(
        self,
        time_partition: Option<String>,
    ) -> impl Iterator<Item = (usize, Result<RecordBatch, ArrowError>)> {
        let indexed_readers = self
            .readers
            .into_iter()
            .enumerate()
            .map(|(reader_idx, reader)| reader.map(move |batch| (reader_idx, batch)));
        kmerge_by(
            indexed_readers,
            move |(_, a): &(usize, Result<RecordBatch, ArrowError>),
                  (_, b): &(usize, Result<RecordBatch, ArrowError>)| {
                match (a, b) {
                    (Ok(a), Ok(b)) => {
                        let a_time = get_timestamp_millis(a, time_partition.as_deref());
                        let b_time = get_timestamp_millis(b, time_partition.as_deref());
                        a_time > b_time
                    }
                    // Surface decoding errors through the iterator instead of silently
                    // dropping them with Iterator::flatten.
                    (Err(_), _) => true,
                    (_, Err(_)) => false,
                }
            },
        )
    }

    /// Returns the union of schemas exposed by all readable Arrow streams, or
    /// the merge error when two files give one field incompatible types.
    pub fn merged_schema(&self) -> Result<Schema, ArrowError> {
        Schema::try_merge(
            self.readers
                .iter()
                .map(|reader| reader.schema().as_ref().clone()),
        )
    }

    /// The schema each readable file declares, in file order.
    pub(crate) fn file_schemas(&self) -> Vec<Arc<Schema>> {
        self.readers.iter().map(|reader| reader.schema()).collect()
    }
}

fn get_timestamp_millis(batch: &RecordBatch, time_partition: Option<&str>) -> i64 {
    match time_partition {
        Some(time_partition) => match batch.column_by_name(time_partition) {
            Some(column) => column
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap()
                .value(0),
            None => get_default_timestamp_millis(batch),
        },
        None => get_default_timestamp_millis(batch),
    }
}
fn get_default_timestamp_millis(batch: &RecordBatch) -> i64 {
    match batch
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
    {
        // Ideally we expect the first column to be a timestamp (because we add the timestamp column first in the writer)
        Some(array) => array.value(0),
        // In case the first column is not a timestamp, we fallback to look for default timestamp column across all columns
        None => batch
            .column_by_name(DEFAULT_TIMESTAMP_KEY)
            .unwrap()
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap()
            .value(0),
    }
}

/// Presents disjoint IPC message ranges as one continuous Arrow stream.
/// Bytes are read directly into the caller's buffer without retaining an
/// intermediate high-water-mark message buffer.
#[derive(Debug)]
pub struct MessageRangeReader<R: Read + Seek> {
    reader: R,
    ranges: Arc<[(u64, usize)]>,
    next_index: usize,
    current_offset: u64,
    remaining: usize,
    positioned: bool,
    finished: bool,
}

impl<R: Read + Seek> MessageRangeReader<R> {
    fn new(reader: R, ranges: Vec<(u64, usize)>) -> Self {
        Self::from_shared(reader, Arc::from(ranges))
    }

    fn from_shared(reader: R, ranges: Arc<[(u64, usize)]>) -> Self {
        let first = ranges.first().copied();
        let (current_offset, remaining) = first.unwrap_or_default();
        Self {
            reader,
            ranges,
            next_index: usize::from(first.is_some()),
            current_offset,
            remaining,
            positioned: false,
            finished: first.is_none(),
        }
    }

    fn advance(&mut self) {
        match self.ranges.get(self.next_index).copied() {
            Some((offset, size)) => {
                self.next_index += 1;
                self.current_offset = offset;
                self.remaining = size;
                self.positioned = false;
            }
            None => self.finished = true,
        }
    }
}

impl<R: Read + Seek> Read for MessageRangeReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() || self.finished {
            return Ok(0);
        }

        while self.remaining == 0 {
            self.advance();
            if self.finished {
                return Ok(0);
            }
        }

        if !self.positioned {
            self.reader.seek(SeekFrom::Start(self.current_offset))?;
            self.positioned = true;
        }

        let max_read = self.remaining.min(buf.len());
        let read = self.reader.read(&mut buf[..max_read])?;
        if read == 0 {
            // Use `InvalidData` (not `UnexpectedEof`): `arrow-ipc`'s StreamReader
            // interprets `UnexpectedEof` at a message header boundary as normal
            // end-of-stream, which would turn a post-plan file truncation into a
            // silent short scan.
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Arrow IPC message ended before its declared boundary",
            ));
        }

        self.current_offset += read as u64;
        self.remaining -= read;
        Ok(read)
    }
}

/// A single validated IPC message inside a staging file prefix.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ValidatedIpcMessage {
    pub(crate) offset: u64,
    pub(crate) size: usize,
    /// Row count declared in the FlatBuffer header for `RecordBatch` messages;
    /// `None` for `DictionaryBatch` messages.
    pub(crate) rows: Option<usize>,
}

/// Validated message index and parsed schema for `[start, expected_len)` of a
/// staging IPC stream, enabling projected reads, parallel intra-file range
/// partitioning, and zero-body-read row counting.
#[derive(Debug, Clone)]
pub(crate) struct ValidatedPrefixPlan {
    pub(crate) schema_range: (u64, usize),
    pub(crate) schema: Arc<Schema>,
    pub(crate) messages: Vec<ValidatedIpcMessage>,
    pub(crate) has_dictionaries: bool,
}

/// Raw scanned message metadata produced by `complete_messages_with_rows`.
struct ScannedIpcMessage {
    header: MessageHeader,
    offset: usize,
    size: usize,
    rows: Option<usize>,
}

/// Finds all complete IPC messages and their declared row counts (for
/// `RecordBatch` messages), excluding a crash-truncated tail. When
/// `retain_from > 0`, non-dictionary record batches starting strictly before
/// `retain_from` are validated for boundary/EOF integrity and then discarded
/// on the fly instead of retained in memory.
fn scan_complete_messages<T: Read + Seek>(
    reader: &mut T,
    retain_from: u64,
) -> Result<(Vec<ScannedIpcMessage>, u64, bool), io::Error> {
    let file_len = reader.seek(SeekFrom::End(0))?;
    reader.rewind()?;
    // The scan leaves `reader` at an arbitrary position: every caller seeks
    // before it reads again.
    let mut reader = BufReader::with_capacity(MESSAGE_SCAN_BUFFER_BYTES, reader);

    let mut offset: usize = 0;
    let mut messages = Vec::new();
    let mut saw_record_batch = false;
    let mut saw_retain_boundary = retain_from == 0;
    let mut message_count = 0usize;

    loop {
        let remaining = file_len.saturating_sub(offset as u64);
        // A relative seek keeps the buffered bytes when the next header is
        // already among them.
        match scan_message_with_rows(&mut reader, remaining, BufReader::seek_relative) {
            Ok(Some((header, size, rows))) => {
                let next_offset = offset.checked_add(size).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "Arrow message size overflow")
                })?;

                // Seeking beyond EOF succeeds for regular files. Check the declared
                // message boundary explicitly so a crash-truncated record batch is
                // never handed to StreamReader as if it were complete.
                if next_offset as u64 > file_len {
                    break;
                }
                if message_count > 0 && offset as u64 == retain_from {
                    saw_retain_boundary = true;
                }
                if header == MessageHeader::RecordBatch {
                    saw_record_batch = true;
                }
                // Always retain the schema message, any dictionary batch (which
                // later batches may reference), and every message at or after
                // `retain_from`.
                if message_count == 0
                    || header == MessageHeader::DictionaryBatch
                    || offset as u64 >= retain_from
                {
                    messages.push(ScannedIpcMessage {
                        header,
                        offset,
                        size,
                        rows,
                    });
                }
                message_count += 1;
                offset = next_offset;
            }
            Ok(None) => break,
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof && message_count > 0 => {
                break;
            }
            Err(err) => return Err(err),
        }
    }

    if messages
        .first()
        .is_none_or(|msg| msg.header != MessageHeader::Schema)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Arrow stream has no complete schema message",
        ));
    }

    if !saw_record_batch {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Arrow stream has no complete record batch",
        ));
    }

    Ok((messages, offset as u64, saw_retain_boundary))
}

/// Finds all complete IPC messages, excluding a crash-truncated tail.
fn complete_messages<T: Read + Seek>(
    reader: &mut T,
) -> Result<Vec<(MessageHeader, usize, usize)>, io::Error> {
    let (messages, _, _) = scan_complete_messages(reader, 0)?;
    Ok(messages
        .into_iter()
        .map(|msg| (msg.header, msg.offset, msg.size))
        .collect())
}

/// Validates `[0, expected_len)` of `reader` and returns the parsed file schema
/// plus the exact list of IPC message ranges covering `[start, expected_len)`.
pub(crate) fn plan_exact_prefix<R: Read + Seek>(
    mut reader: R,
    start: u64,
    expected_len: u64,
) -> Result<ValidatedPrefixPlan, io::Error> {
    let (messages, end, saw_start_boundary) = scan_complete_messages(&mut reader, start)?;
    if end != expected_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "Arrow stream has {end} bytes of complete messages, expected exactly {expected_len}"
            ),
        ));
    }
    if start > 0 && (!saw_start_boundary || start >= expected_len) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Arrow stream has no message boundary at {start} below {expected_len}"),
        ));
    }

    let schema_range = (messages[0].offset as u64, messages[0].size);
    let schema_size = messages[0].size;
    let mut has_dictionaries = false;
    let mut planned = Vec::with_capacity(messages.len().saturating_sub(1));
    for msg in messages.into_iter().skip(1) {
        match msg.header {
            MessageHeader::RecordBatch => {
                planned.push(ValidatedIpcMessage {
                    offset: msg.offset as u64,
                    size: msg.size,
                    rows: msg.rows,
                });
            }
            MessageHeader::DictionaryBatch => {
                has_dictionaries = true;
                planned.push(ValidatedIpcMessage {
                    offset: msg.offset as u64,
                    size: msg.size,
                    rows: None,
                });
            }
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Unsupported Arrow IPC message header in staging file: {other:?}"),
                ));
            }
        }
    }

    reader.rewind()?;
    let schema = StreamReader::try_new(
        BufReader::with_capacity(
            schema_size.clamp(4096, MESSAGE_SCAN_BUFFER_BYTES),
            MessageRangeReader::new(reader, vec![schema_range]),
        ),
        None,
    )
    .map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Invalid arrow stream: {e}"),
        )
    })?
    .schema();

    Ok(ValidatedPrefixPlan {
        schema_range,
        schema,
        messages: planned,
        has_dictionaries,
    })
}

/// Builds an Arrow `StreamReader` over a pre-validated sequence of IPC message
/// ranges (starting with the schema message), applying an optional column
/// projection so unprojected buffers are skipped without decompression.
pub(crate) fn stream_reader_for_ranges<R: Read + Seek>(
    mut reader: R,
    ranges: Arc<[(u64, usize)]>,
    projection: Option<Vec<usize>>,
    buffer_bytes: usize,
) -> Result<StreamReader<BufReader<MessageRangeReader<R>>>, io::Error> {
    reader.rewind()?;
    StreamReader::try_new(
        BufReader::with_capacity(
            buffer_bytes,
            MessageRangeReader::from_shared(reader, ranges),
        ),
        projection,
    )
    .map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Invalid arrow stream: {e}"),
        )
    })
}

/// Arrow IPC streaming continuation marker (`0xFFFFFFFF`).
const IPC_CONTINUATION_MARKER: [u8; 4] = [0xFF; 4];

/// Maximum byte length of a single IPC schema message (8-byte prefix + bounded
/// metadata + up to 7 bytes of alignment padding).
const MAX_IPC_SCHEMA_MESSAGE_BYTES: usize = 8 + MAX_IPC_METADATA_BYTES + 7;

/// Error returned while iterating a [`TwoPhaseFilteredReader`].
#[derive(Debug)]
#[allow(dead_code)] // Wired into StagingDiskPartition during Q4 integration.
pub(crate) enum TwoPhaseReadError<E> {
    /// Physical I/O, short-read truncation, or IPC message framing error.
    Io(io::Error),
    /// Arrow IPC decode, schema/layout validation, or row-filtering error.
    Arrow(ArrowError),
    /// Error returned by the caller's predicate callback.
    Filter(E),
}

impl<E: fmt::Display> fmt::Display for TwoPhaseReadError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "{err}"),
            Self::Arrow(err) => write!(f, "{err}"),
            Self::Filter(err) => write!(f, "{err}"),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for TwoPhaseReadError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::Arrow(err) => Some(err),
            Self::Filter(err) => Some(err),
        }
    }
}

/// Per-reader execution statistics for [`TwoPhaseFilteredReader`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)] // Wired into StagingDiskPartition during Q4 integration.
pub(crate) struct TwoPhaseReadStats {
    pub(crate) messages_scanned: usize,
    pub(crate) batches_skipped_empty: usize,
    pub(crate) batches_skipped_zero_matches: usize,
    pub(crate) batches_all_matched: usize,
    pub(crate) batches_partially_matched: usize,
    pub(crate) phase2_decodes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColumnSource {
    Filter(usize),
    Extra(usize),
}

/// Two-phase filter-first Arrow IPC batch reader over pre-validated
/// non-dictionary `RecordBatch` message ranges.
///
/// `ranges[0]` must be the IPC `Schema` message and `ranges[1..]` must be
/// `RecordBatch` messages (in any order — forward, reversed, or partitioned).
/// For each message, the raw bytes are read once into a single bounded buffer:
/// 1. Phase 1 decodes only `filter_indices` and calls `eval_filter`.
/// 2. If zero rows match, the buffer is dropped immediately with zero
///    decompression of the remaining output columns.
/// 3. If all rows match, only `extra_indices = output_indices \ filter_indices`
///    are decoded and stitched in `output_indices` order without copying rows.
/// 4. If a strict subset of rows match, only `extra_indices` are decoded,
///    columns are stitched in `output_indices` order, and
///    `arrow_select::filter::filter_record_batch` is applied.
#[allow(dead_code)] // Wired into StagingDiskPartition during Q4 integration.
pub(crate) struct TwoPhaseFilteredReader<R, F> {
    reader: R,
    ranges: Arc<[(u64, usize)]>,
    next_range_idx: usize,
    file_schema: Arc<Schema>,
    filter_schema: Arc<Schema>,
    output_schema: Arc<Schema>,
    filter_indices: Vec<usize>,
    extra_indices: Vec<usize>,
    stitch_plan: Vec<ColumnSource>,
    empty_dictionaries: HashMap<i64, ArrayRef>,
    eval_filter: F,
    failed: bool,
    stats: TwoPhaseReadStats,
}

impl<R: fmt::Debug, F> fmt::Debug for TwoPhaseFilteredReader<R, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TwoPhaseFilteredReader")
            .field("reader", &self.reader)
            .field("range_count", &self.ranges.len())
            .field("next_range_idx", &self.next_range_idx)
            .field("file_schema", &self.file_schema)
            .field("output_schema", &self.output_schema)
            .field("filter_indices", &self.filter_indices)
            .field("extra_indices", &self.extra_indices)
            .field("failed", &self.failed)
            .field("stats", &self.stats)
            .finish()
    }
}

#[allow(dead_code)] // Wired into StagingDiskPartition during Q4 integration.
impl<R, F> TwoPhaseFilteredReader<R, F> {
    /// Returns the full file schema parsed once from `ranges[0]`.
    pub(crate) fn file_schema(&self) -> Arc<Schema> {
        Arc::clone(&self.file_schema)
    }

    /// Returns the projected schema passed to `eval_filter`.
    pub(crate) fn filter_schema(&self) -> Arc<Schema> {
        Arc::clone(&self.filter_schema)
    }

    /// Returns the projected schema of yielded output batches.
    pub(crate) fn output_schema(&self) -> Arc<Schema> {
        Arc::clone(&self.output_schema)
    }

    /// Returns per-reader execution statistics.
    pub(crate) fn stats(&self) -> TwoPhaseReadStats {
        self.stats
    }
}

#[allow(dead_code)] // Wired into StagingDiskPartition during Q4 integration.
impl<R, F, E> TwoPhaseFilteredReader<R, F>
where
    R: Read + Seek,
    F: FnMut(&RecordBatch) -> Result<BooleanArray, E>,
{
    /// Opens a two-phase filter-first IPC reader, parsing the schema message
    /// once from `ranges[0]` and validating `filter_indices` and
    /// `output_indices`.
    pub(crate) fn try_new(
        mut reader: R,
        ranges: Arc<[(u64, usize)]>,
        filter_indices: Vec<usize>,
        output_indices: Vec<usize>,
        eval_filter: F,
    ) -> Result<Self, io::Error> {
        let Some(&(schema_offset, schema_size)) = ranges.first() else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Arrow IPC ranges missing schema message",
            ));
        };
        if schema_size > MAX_IPC_SCHEMA_MESSAGE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Arrow IPC schema message length {schema_size} exceeds maximum"),
            ));
        }

        let schema_buf = read_exact_range(&mut reader, schema_offset, schema_size)?;
        let file_schema = parse_schema_message(schema_buf.as_slice())?;
        let num_fields = file_schema.fields().len();

        if filter_indices.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Two-phase IPC reader requires at least one filter column index",
            ));
        }
        validate_sorted_unique_indices(&filter_indices, num_fields, "filter_indices")?;
        validate_sorted_unique_indices(&output_indices, num_fields, "output_indices")?;

        let filter_schema = Arc::new(file_schema.project(&filter_indices).map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("Invalid filter_indices projection: {err}"),
            )
        })?);
        let output_schema = Arc::new(file_schema.project(&output_indices).map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("Invalid output_indices projection: {err}"),
            )
        })?);
        let (extra_indices, stitch_plan) = build_stitch_plan(&filter_indices, &output_indices);

        Ok(Self {
            reader,
            ranges,
            next_range_idx: 1,
            file_schema,
            filter_schema,
            output_schema,
            filter_indices,
            extra_indices,
            stitch_plan,
            empty_dictionaries: HashMap::new(),
            eval_filter,
            failed: false,
            stats: TwoPhaseReadStats::default(),
        })
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>, TwoPhaseReadError<E>> {
        while let Some(&(offset, size)) = self.ranges.get(self.next_range_idx) {
            self.next_range_idx += 1;
            self.stats.messages_scanned += 1;

            let (combined, mask, true_count, num_rows) = {
                let raw_buf = read_exact_range(&mut self.reader, offset, size)
                    .map_err(TwoPhaseReadError::Io)?;
                let (meta_start, meta_len) =
                    parse_ipc_message_prefix(raw_buf.as_slice()).map_err(TwoPhaseReadError::Io)?;
                let meta_end = meta_start + meta_len;
                let message =
                    root_as_message(&raw_buf.as_slice()[meta_start..meta_end]).map_err(|err| {
                        TwoPhaseReadError::Arrow(ArrowError::ParseError(format!(
                            "Unable to get root as message: {err:?}"
                        )))
                    })?;
                if message.header_type() != MessageHeader::RecordBatch {
                    return Err(TwoPhaseReadError::Arrow(ArrowError::IpcError(format!(
                        "Expected RecordBatch IPC message in two-phase reader, got {:?}",
                        message.header_type()
                    ))));
                }
                let rb_msg = message.header_as_record_batch().ok_or_else(|| {
                    TwoPhaseReadError::Arrow(ArrowError::IpcError(
                        "Unable to read IPC message as record batch".to_string(),
                    ))
                })?;
                let body_len = usize::try_from(message.bodyLength()).map_err(|_| {
                    TwoPhaseReadError::Io(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "Invalid Arrow IPC body length",
                    ))
                })?;
                let body_end = meta_end.checked_add(body_len).ok_or_else(|| {
                    TwoPhaseReadError::Io(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "Arrow IPC message body length overflow",
                    ))
                })?;
                if body_end > raw_buf.len() || raw_buf.len() - body_end > 7 {
                    return Err(TwoPhaseReadError::Io(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "Arrow IPC message body boundary {body_end} does not match declared range length {}",
                            raw_buf.len()
                        ),
                    )));
                }
                let version = message.version();
                validate_record_batch_layout(&self.file_schema, rb_msg, version)
                    .map_err(TwoPhaseReadError::Arrow)?;

                let body_buf = raw_buf.slice_with_length(meta_end, body_len);

                // Phase 1: decompress and decode ONLY the narrow filter columns.
                let filter_batch = read_record_batch(
                    &body_buf,
                    rb_msg,
                    Arc::clone(&self.file_schema),
                    &self.empty_dictionaries,
                    Some(&self.filter_indices),
                    &version,
                )
                .map_err(TwoPhaseReadError::Arrow)?;

                let num_rows = filter_batch.num_rows();
                if num_rows == 0 {
                    self.stats.batches_skipped_empty += 1;
                    continue;
                }

                let mask = (self.eval_filter)(&filter_batch).map_err(TwoPhaseReadError::Filter)?;
                if mask.len() != num_rows {
                    return Err(TwoPhaseReadError::Arrow(ArrowError::InvalidArgumentError(
                        format!(
                            "Filter mask length {} does not match batch row count {num_rows}",
                            mask.len()
                        ),
                    )));
                }

                let true_count = mask.true_count();
                if true_count == 0 {
                    self.stats.batches_skipped_zero_matches += 1;
                    // `body_buf` and `raw_buf` drop here with zero decompression
                    // of the remaining payload columns.
                    continue;
                }

                if self.stitch_plan.is_empty() {
                    if true_count == num_rows {
                        self.stats.batches_all_matched += 1;
                    } else {
                        self.stats.batches_partially_matched += 1;
                    }
                    let options = RecordBatchOptions::new().with_row_count(Some(true_count));
                    let batch = RecordBatch::try_new_with_options(
                        Arc::clone(&self.output_schema),
                        Vec::new(),
                        &options,
                    )
                    .map_err(TwoPhaseReadError::Arrow)?;
                    return Ok(Some(batch));
                }

                // Phase 2: decompress and decode ONLY `extra_indices`.
                let extra_batch = if self.extra_indices.is_empty() {
                    None
                } else {
                    self.stats.phase2_decodes += 1;
                    Some(
                        read_record_batch(
                            &body_buf,
                            rb_msg,
                            Arc::clone(&self.file_schema),
                            &self.empty_dictionaries,
                            Some(&self.extra_indices),
                            &version,
                        )
                        .map_err(TwoPhaseReadError::Arrow)?,
                    )
                };

                let mut columns = Vec::with_capacity(self.stitch_plan.len());
                for source in &self.stitch_plan {
                    match *source {
                        ColumnSource::Filter(idx) => {
                            columns.push(Arc::clone(filter_batch.column(idx)));
                        }
                        ColumnSource::Extra(idx) => {
                            columns.push(Arc::clone(
                                extra_batch
                                    .as_ref()
                                    .expect(
                                        "extra_batch decoded whenever stitch_plan references Extra",
                                    )
                                    .column(idx),
                            ));
                        }
                    }
                }

                let combined = RecordBatch::try_new_with_options(
                    Arc::clone(&self.output_schema),
                    columns,
                    &RecordBatchOptions::new().with_row_count(Some(num_rows)),
                )
                .map_err(TwoPhaseReadError::Arrow)?;

                (combined, mask, true_count, num_rows)
            };

            if true_count == num_rows {
                self.stats.batches_all_matched += 1;
                return Ok(Some(combined));
            }

            self.stats.batches_partially_matched += 1;
            let filtered =
                filter_record_batch(&combined, &mask).map_err(TwoPhaseReadError::Arrow)?;
            return Ok(Some(filtered));
        }

        Ok(None)
    }
}

impl<R, F, E> Iterator for TwoPhaseFilteredReader<R, F>
where
    R: Read + Seek,
    F: FnMut(&RecordBatch) -> Result<BooleanArray, E>,
{
    type Item = Result<RecordBatch, TwoPhaseReadError<E>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        match self.next_batch() {
            Ok(Some(batch)) => Some(Ok(batch)),
            Ok(None) => None,
            Err(err) => {
                self.failed = true;
                Some(Err(err))
            }
        }
    }
}

/// Builds a two-phase filter-first Arrow IPC reader over pre-validated
/// non-dictionary message ranges (`ranges[0]` = schema, `ranges[1..]` = record
/// batches).
#[allow(dead_code)] // Wired into StagingDiskPartition during Q4 integration.
pub(crate) fn two_phase_filtered_reader<R, F, E>(
    reader: R,
    ranges: Arc<[(u64, usize)]>,
    filter_indices: Vec<usize>,
    output_indices: Vec<usize>,
    eval_filter: F,
) -> Result<TwoPhaseFilteredReader<R, F>, io::Error>
where
    R: Read + Seek,
    F: FnMut(&RecordBatch) -> Result<BooleanArray, E>,
{
    TwoPhaseFilteredReader::try_new(reader, ranges, filter_indices, output_indices, eval_filter)
}

/// Reads an exact `[offset, offset + size)` byte range into a single aligned
/// Arrow `Buffer`. Any physical short read fails closed with
/// `io::ErrorKind::InvalidData` (never silent EOF).
fn read_exact_range<R: Read + Seek>(
    reader: &mut R,
    offset: u64,
    size: usize,
) -> io::Result<Buffer> {
    reader.seek(SeekFrom::Start(offset))?;
    let mut buf = MutableBuffer::from_len_zeroed(size);
    let slice = buf.as_slice_mut();
    let mut read_total = 0;
    while read_total < size {
        match reader.read(&mut slice[read_total..]) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC message ended before its declared boundary",
                ));
            }
            Ok(n) => read_total += n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(Buffer::from(buf))
}

/// Parses the length prefix of one framed Arrow IPC message, handling both the
/// standard `0xFFFFFFFF` continuation marker and the legacy 4-byte prefix
/// identically to `arrow_ipc::reader::StreamReader`.
fn parse_ipc_message_prefix(bytes: &[u8]) -> io::Result<(usize, usize)> {
    if bytes.len() < 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Arrow IPC message shorter than 4-byte length prefix",
        ));
    }

    let (meta_start, raw_len) = if bytes[..4] == IPC_CONTINUATION_MARKER {
        if bytes.len() < 8 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Arrow IPC message truncated after continuation marker",
            ));
        }
        (8usize, i32::from_le_bytes(bytes[4..8].try_into().unwrap()))
    } else {
        (4usize, i32::from_le_bytes(bytes[..4].try_into().unwrap()))
    };

    if raw_len <= 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Invalid Arrow IPC metadata length: {raw_len}"),
        ));
    }
    let meta_len = raw_len as usize;
    if meta_len > MAX_IPC_METADATA_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Arrow IPC metadata length {meta_len} exceeds maximum"),
        ));
    }
    let meta_end = meta_start.checked_add(meta_len).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "Arrow IPC metadata length overflow",
        )
    })?;
    if meta_end > bytes.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "Arrow IPC metadata boundary {meta_end} exceeds declared message range length {}",
                bytes.len()
            ),
        ));
    }

    Ok((meta_start, meta_len))
}

/// Parses a single framed IPC `Schema` message from raw bytes.
fn parse_schema_message(raw: &[u8]) -> io::Result<Arc<Schema>> {
    let (meta_start, meta_len) = parse_ipc_message_prefix(raw)?;
    let meta_end = meta_start + meta_len;
    let message = root_as_message(&raw[meta_start..meta_end]).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Invalid Arrow IPC schema message: {err}"),
        )
    })?;
    if message.header_type() != MessageHeader::Schema {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "Expected Arrow IPC Schema message at ranges[0], got {:?}",
                message.header_type()
            ),
        ));
    }
    let body_len = usize::try_from(message.bodyLength()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid Arrow IPC schema body length",
        )
    })?;
    let body_end = meta_end.checked_add(body_len).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "Arrow IPC schema message length overflow",
        )
    })?;
    if body_end > raw.len() || raw.len() - body_end > 7 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "Arrow IPC schema boundary {body_end} does not match declared range length {}",
                raw.len()
            ),
        ));
    }
    let ipc_schema = message.header_as_schema().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "Failed to parse Arrow IPC schema header",
        )
    })?;
    if ipc_schema.fields().is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Arrow IPC schema header missing fields vector",
        ));
    }
    if !ipc_schema.endianness().equals_to_target_endianness() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Arrow IPC schema endianness does not match target platform",
        ));
    }
    Ok(Arc::new(fb_to_schema(ipc_schema)))
}

fn validate_sorted_unique_indices(
    indices: &[usize],
    num_fields: usize,
    label: &str,
) -> io::Result<()> {
    for (pos, &idx) in indices.iter().enumerate() {
        if idx >= num_fields {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{label}[{pos}] = {idx} out of bounds for schema with {num_fields} fields"),
            ));
        }
        if pos > 0 && indices[pos - 1] >= idx {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{label} must be strictly sorted and unique"),
            ));
        }
    }
    Ok(())
}

/// Computes `extra_indices = output_indices \ filter_indices` and the ordered
/// stitch plan mapping each output column to either Phase 1 (`Filter`) or
/// Phase 2 (`Extra`). Both input slices must be strictly sorted.
fn build_stitch_plan(
    filter_indices: &[usize],
    output_indices: &[usize],
) -> (Vec<usize>, Vec<ColumnSource>) {
    let mut extra_indices = Vec::with_capacity(output_indices.len());
    let mut stitch_plan = Vec::with_capacity(output_indices.len());
    let mut filter_pos = 0usize;

    for &out_col in output_indices {
        while filter_pos < filter_indices.len() && filter_indices[filter_pos] < out_col {
            filter_pos += 1;
        }
        if filter_pos < filter_indices.len() && filter_indices[filter_pos] == out_col {
            stitch_plan.push(ColumnSource::Filter(filter_pos));
        } else {
            let extra_pos = extra_indices.len();
            extra_indices.push(out_col);
            stitch_plan.push(ColumnSource::Extra(extra_pos));
        }
    }

    (extra_indices, stitch_plan)
}

/// Pre-validates a FlatBuffer `RecordBatch` header's field-node, buffer, and
/// variadic buffer counts against `schema` so corrupt IPC headers fail closed
/// with `ArrowError::IpcError` rather than panicking inside `arrow_ipc`'s
/// `skip_field` path.
fn validate_record_batch_layout(
    schema: &Schema,
    rb: arrow_ipc::RecordBatch<'_>,
    version: MetadataVersion,
) -> Result<(), ArrowError> {
    if usize::try_from(rb.length()).is_err() {
        return Err(ArrowError::IpcError(
            "Invalid negative Arrow IPC record batch row count".to_string(),
        ));
    }
    let nodes = rb.nodes().ok_or_else(|| {
        ArrowError::IpcError("Unable to get field nodes from IPC RecordBatch".to_string())
    })?;
    let buffers = rb.buffers().ok_or_else(|| {
        ArrowError::IpcError("Unable to get buffers from IPC RecordBatch".to_string())
    })?;
    let mut variadic_counts: VecDeque<i64> =
        rb.variadicBufferCounts().into_iter().flatten().collect();

    let mut required_nodes = 0usize;
    let mut required_buffers = 0usize;
    for field in schema.fields() {
        count_field_layout(
            field,
            version,
            &mut variadic_counts,
            &mut required_nodes,
            &mut required_buffers,
        )?;
    }
    if !variadic_counts.is_empty() {
        return Err(ArrowError::IpcError(
            "Unexpected extra variadicBufferCounts entries in IPC RecordBatch".to_string(),
        ));
    }
    if nodes.len() < required_nodes {
        return Err(ArrowError::IpcError(format!(
            "IPC RecordBatch has {} field nodes, expected at least {required_nodes}",
            nodes.len()
        )));
    }
    if buffers.len() < required_buffers {
        return Err(ArrowError::IpcError(format!(
            "IPC RecordBatch has {} buffers, expected at least {required_buffers}",
            buffers.len()
        )));
    }
    Ok(())
}

fn count_field_layout(
    field: &Field,
    version: MetadataVersion,
    variadic_counts: &mut VecDeque<i64>,
    nodes: &mut usize,
    buffers: &mut usize,
) -> Result<(), ArrowError> {
    let add = |dst: &mut usize, delta: usize| -> Result<(), ArrowError> {
        *dst = dst
            .checked_add(delta)
            .ok_or_else(|| ArrowError::IpcError("IPC RecordBatch layout count overflow".into()))?;
        Ok(())
    };

    add(nodes, 1)?;
    match field.data_type() {
        DataType::Utf8 | DataType::Binary | DataType::LargeBinary | DataType::LargeUtf8 => {
            add(buffers, 3)?;
        }
        DataType::Utf8View | DataType::BinaryView => {
            let count = variadic_counts.pop_front().ok_or_else(|| {
                ArrowError::IpcError(format!(
                    "Missing variadic count for {} column",
                    field.data_type()
                ))
            })?;
            let count = usize::try_from(count).map_err(|_| {
                ArrowError::IpcError(format!(
                    "Invalid negative variadic count {count} for {} column",
                    field.data_type()
                ))
            })?;
            add(buffers, 2)?;
            add(buffers, count)?;
        }
        DataType::FixedSizeBinary(_) | DataType::Dictionary(_, _) => {
            add(buffers, 2)?;
        }
        DataType::List(list_field)
        | DataType::LargeList(list_field)
        | DataType::Map(list_field, _) => {
            add(buffers, 2)?;
            count_field_layout(list_field, version, variadic_counts, nodes, buffers)?;
        }
        DataType::ListView(list_field) | DataType::LargeListView(list_field) => {
            add(buffers, 3)?;
            count_field_layout(list_field, version, variadic_counts, nodes, buffers)?;
        }
        DataType::FixedSizeList(list_field, _) => {
            add(buffers, 1)?;
            count_field_layout(list_field, version, variadic_counts, nodes, buffers)?;
        }
        DataType::Struct(struct_fields) => {
            add(buffers, 1)?;
            for struct_field in struct_fields {
                count_field_layout(struct_field, version, variadic_counts, nodes, buffers)?;
            }
        }
        DataType::RunEndEncoded(run_ends_field, values_field) => {
            count_field_layout(run_ends_field, version, variadic_counts, nodes, buffers)?;
            count_field_layout(values_field, version, variadic_counts, nodes, buffers)?;
        }
        DataType::Union(fields, mode) => {
            if version < MetadataVersion::V5 {
                add(buffers, 1)?;
            }
            add(buffers, 1)?;
            if matches!(mode, UnionMode::Dense) {
                add(buffers, 1)?;
            }
            for (_, child_field) in fields.iter() {
                count_field_layout(child_field, version, variadic_counts, nodes, buffers)?;
            }
        }
        DataType::Null => {}
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Timestamp(_, _)
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => {
            add(buffers, 2)?;
        }
    }
    Ok(())
}

/// Builds an Arrow stream reader over exactly the IPC messages of
/// `[0, expected_len)` of `reader`, which must present no more than that
/// prefix (see `disk_source::BoundedFile`). With `start > 0`, only the
/// schema message and the messages from `start` on are read; `start` must be
/// a message boundary.
///
/// The complete messages must end exactly at `expected_len`: the prefix is an
/// acknowledged length recorded on a message boundary, so anything shorter is
/// lost data, and the reader fails instead of silently returning fewer rows.
/// With `reverse`, record batches are returned newest first, unless the
/// stream has dictionary messages, whose order a reverse read would break.
pub(crate) fn exact_prefix_reader<R: Read + Seek>(
    mut reader: R,
    start: u64,
    expected_len: u64,
    reverse: bool,
) -> Result<StreamReader<BufReader<MessageRangeReader<R>>>, io::Error> {
    let mut plan = plan_exact_prefix(&mut reader, start, expected_len)?;
    if reverse && !plan.has_dictionaries {
        plan.messages.reverse();
    }
    let mut ranges = Vec::with_capacity(plan.messages.len() + 1);
    ranges.push(plan.schema_range);
    ranges.extend(plan.messages.into_iter().map(|m| (m.offset, m.size)));
    stream_reader_for_ranges(reader, Arc::from(ranges), None, MESSAGE_READ_BUFFER_BYTES)
}

/// Builds a forward Arrow stream reader over only complete IPC messages.
#[cfg(test)]
pub fn get_forward_reader<T: Read + Seek>(
    mut reader: T,
) -> Result<StreamReader<BufReader<Take<T>>>, io::Error> {
    let messages = complete_messages(&mut reader)?;
    let complete_len = messages
        .last()
        .map(|(_, offset, size)| offset + size)
        .expect("complete_messages requires a schema and record batch");
    reader.rewind()?;

    StreamReader::try_new(BufReader::new(reader.take(complete_len as u64)), None).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Invalid arrow stream: {e}"),
        )
    })
}

/// Builds a reverse Arrow stream reader from complete IPC messages.
/// Preserves forward order when dictionary messages are present so batches do
/// not arrive before the dictionaries they reference.
pub fn get_reverse_reader<T: Read + Seek>(
    reader: T,
) -> Result<StreamReader<BufReader<MessageRangeReader<T>>>, io::Error> {
    get_reverse_reader_with_buffer_capacity(reader, MESSAGE_READ_BUFFER_BYTES)
}

fn get_reverse_reader_with_buffer_capacity<T: Read + Seek>(
    mut reader: T,
    buffer_bytes: usize,
) -> Result<StreamReader<BufReader<MessageRangeReader<T>>>, io::Error> {
    let mut messages = complete_messages(&mut reader)?;

    // Reverse everything leaving the first because it has schema message,
    // unless dictionary messages require original IPC order.
    if !messages
        .iter()
        .any(|(header, _, _)| *header == MessageHeader::DictionaryBatch)
    {
        messages[1..].reverse();
    }
    let messages = messages
        .into_iter()
        .map(|(_, offset, size)| (offset as u64, size))
        .collect();

    // reset reader
    reader.rewind()?;

    StreamReader::try_new(
        BufReader::with_capacity(buffer_bytes, MessageRangeReader::new(reader, messages)),
        None,
    )
    .map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Invalid arrow stream: {e}"),
        )
    })
}

/// Hard upper bound on a single IPC FlatBuffer metadata payload to prevent
/// corrupt length fields from triggering multi-GiB allocations.
const MAX_IPC_METADATA_BYTES: usize = 64 * 1024 * 1024;

/// Returns the IPC message type and its padded byte length.
#[cfg(test)]
fn find_limit_and_type(
    reader: &mut (impl Read + Seek),
    remaining_bytes: u64,
) -> Result<Option<(MessageHeader, usize)>, io::Error> {
    scan_message_with_rows(reader, remaining_bytes, |reader, by| {
        reader.seek(SeekFrom::Current(by)).map(drop)
    })
    .map(|opt| opt.map(|(header, size, _)| (header, size)))
}

/// Reads one IPC message header and skips its body with `skip`. Returns the
/// message type, its padded byte length, and (for `RecordBatch`) its declared
/// row count.
fn scan_message_with_rows<R: Read>(
    reader: &mut R,
    remaining_bytes: u64,
    skip: impl FnOnce(&mut R, i64) -> io::Result<()>,
) -> Result<Option<(MessageHeader, usize, Option<usize>)>, io::Error> {
    let mut size = 0;
    let marker = reader.read_u32::<LittleEndian>()?;
    size += 4;

    if marker != 0xFFFFFFFF {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid Continuation Marker",
        ));
    }

    let metadata_size = reader.read_u32::<LittleEndian>()? as usize;
    size += 4;

    if metadata_size == 0x00000000 {
        return Ok(None);
    }

    if metadata_size > MAX_IPC_METADATA_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Arrow IPC metadata length {metadata_size} exceeds maximum"),
        ));
    }
    if (metadata_size as u64) > remaining_bytes.saturating_sub(size as u64) {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "Arrow IPC metadata truncated before end of file",
        ));
    }

    let mut message = vec![0u8; metadata_size];
    reader.read_exact(&mut message)?;
    size += metadata_size;

    let message = root_as_message(&message).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Invalid Arrow IPC message: {err}"),
        )
    })?;
    let header = message.header_type();
    let rows = if header == MessageHeader::RecordBatch {
        let rb = message.header_as_record_batch().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid Arrow IPC record batch header",
            )
        })?;
        let count = usize::try_from(rb.length()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid Arrow IPC record batch row count",
            )
        })?;
        Some(count)
    } else {
        None
    };
    let message_size = usize::try_from(message.bodyLength())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Invalid Arrow IPC body length"))?;
    size = size
        .checked_add(message_size)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Arrow message size overflow"))?;

    let padding = (8 - (size % 8)) % 8;
    let seek_by = message_size
        .checked_add(padding)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Arrow message size overflow"))?;
    skip(reader, seek_by as i64)?;
    size = size
        .checked_add(padding)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Arrow message size overflow"))?;

    Ok(Some((header, size, rows)))
}

#[cfg(test)]
mod tests {
    mod track_e {
        include!("reader/track_e.rs");
    }

    use std::{
        collections::VecDeque,
        io::{self, Cursor, Read},
        path::Path,
        sync::Arc,
    };

    use arrow_array::{
        Array, DictionaryArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
        cast::AsArray,
        types::{Int32Type, Int64Type},
    };
    use arrow_ipc::{
        MessageHeader,
        writer::{
            DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions, StreamWriter,
            write_message,
        },
    };
    use arrow_schema::{DataType, Field, Schema};
    use chrono::Utc;
    use temp_dir::TempDir;

    use crate::{
        OBJECT_STORE_DATA_GRANULARITY,
        parseable::staging::{
            reader::{MergedForwardRecordReader, MergedReverseRecordReader, MessageRangeReader},
            writer::DiskWriter,
        },
        utils::time::TimeRange,
    };

    use super::{find_limit_and_type, get_forward_reader, get_reverse_reader};

    fn rb(rows: usize) -> RecordBatch {
        let array1: Arc<dyn Array> = Arc::new(Int64Array::from_iter(0..(rows as i64)));
        let array2: Arc<dyn Array> = Arc::new(Float64Array::from_iter((0..rows).map(|x| x as f64)));
        let array3: Arc<dyn Array> = Arc::new(StringArray::from_iter(
            (0..rows).map(|x| Some(format!("str {}", x))),
        ));

        RecordBatch::try_from_iter_with_nullable([
            ("a", array1, true),
            ("b", array2, true),
            ("c", array3, true),
        ])
        .unwrap()
    }

    fn write_mem(rbs: &[RecordBatch]) -> Vec<u8> {
        let buf = Vec::new();
        let mut writer = StreamWriter::try_new(buf, &rbs[0].schema()).unwrap();

        for rb in rbs {
            writer.write(rb).unwrap()
        }

        writer.into_inner().unwrap()
    }

    fn truncate_last_record_batch(bytes: &mut Vec<u8>) {
        let mut cursor = Cursor::new(bytes.as_slice());
        let mut offset = 0usize;
        let mut last_record_batch = None;
        let total = bytes.len() as u64;
        while let Some((header, size)) =
            find_limit_and_type(&mut cursor, total.saturating_sub(offset as u64)).unwrap()
        {
            if header == MessageHeader::RecordBatch {
                last_record_batch = Some((offset, size));
            }
            offset += size;
        }

        let (offset, size) = last_record_batch.expect("record batch message");
        bytes.truncate(offset + size / 2);
    }

    #[test]
    fn mixed_compression_includes_dictionary_message_metadata() {
        use arrow_ipc::{CompressionType, reader::StreamReader};
        let raw = IpcWriteOptions::default();
        let compressed = IpcWriteOptions::default()
            .try_with_compression(Some(CompressionType::LZ4_FRAME))
            .unwrap();
        let batches = [1, 1000, 10]
            .into_iter()
            .enumerate()
            .map(|(i, n)| {
                let value = if i % 2 == 0 { "alpha" } else { "beta" };
                RecordBatch::try_from_iter([(
                    "dict",
                    Arc::new(DictionaryArray::<Int32Type>::from_iter(
                        (0..n).map(|_| value),
                    )) as Arc<dyn Array>,
                )])
                .unwrap()
            })
            .collect::<Vec<_>>();
        let mut tracker = DictionaryTracker::new(false);
        let generator = IpcDataGenerator::default();
        let mut context = IpcWriteContext::default();
        let mut bytes = Vec::new();
        let schema = generator.schema_to_bytes_with_dictionary_tracker(
            &batches[0].schema(),
            &mut tracker,
            &compressed,
        );
        write_message(&mut bytes, schema, &compressed).unwrap();
        for (i, batch) in batches.iter().enumerate() {
            let options = if i % 2 == 0 { &raw } else { &compressed };
            let (dicts, message) = generator
                .encode(batch, &mut tracker, options, &mut context)
                .unwrap();
            assert_eq!(dicts.len(), 1);
            for dict in dicts {
                write_message(&mut bytes, dict, options).unwrap();
            }
            write_message(&mut bytes, message, options).unwrap();
        }
        bytes.extend_from_slice(&[255, 255, 255, 255, 0, 0, 0, 0]);
        assert_eq!(
            StreamReader::try_new(Cursor::new(&bytes), None)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            batches
        );
        assert_eq!(
            get_forward_reader(Cursor::new(&bytes))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            batches
        );
        // Reverse staging readers preserve forward order when dictionary
        // messages are present so valid dictionary-encoded files decode cleanly.
        assert_eq!(
            get_reverse_reader(Cursor::new(&bytes))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            batches
        );
    }

    /// Counts the calls that reach the underlying file.
    struct CountingReader<R> {
        inner: R,
        reads: usize,
        seeks: usize,
    }

    impl<R: Read> Read for CountingReader<R> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.reads += 1;
            self.inner.read(buf)
        }
    }

    impl<R: io::Seek> io::Seek for CountingReader<R> {
        fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
            self.seeks += 1;
            self.inner.seek(pos)
        }
    }

    /// The message boundaries found by reading every header unbuffered.
    fn scan_unbuffered(bytes: &[u8]) -> Vec<(MessageHeader, usize, usize)> {
        let mut cursor = Cursor::new(bytes);
        let mut offset = 0usize;
        let mut messages = Vec::new();
        let total = bytes.len() as u64;
        while let Ok(Some((header, size))) =
            find_limit_and_type(&mut cursor, total.saturating_sub(offset as u64))
        {
            if (offset + size) as u64 > total {
                break;
            }
            messages.push((header, offset, size));
            offset += size;
        }
        messages
    }

    #[test]
    fn message_scan_reads_neighbouring_headers_from_one_buffer() {
        // Many small messages: their headers come out of a few buffer fills
        // instead of three reads and a seek each.
        let small = write_mem(&(0..500).map(|_| rb(2)).collect::<Vec<_>>());
        let mut reader = CountingReader {
            inner: Cursor::new(small.as_slice()),
            reads: 0,
            seeks: 0,
        };
        let messages = super::complete_messages(&mut reader).unwrap();
        assert_eq!(messages.len(), 501);
        assert_eq!(messages, scan_unbuffered(&small));
        // A buffer is refilled, after one seek, only when a message body runs
        // past its end: a few times for the file, not for each message.
        let fills = small.len().div_ceil(super::MESSAGE_SCAN_BUFFER_BYTES);
        assert!(fills < 20, "{fills} fills");
        assert!(reader.reads <= 2 * fills + 1, "{} reads", reader.reads);
        // Two more for the length probe and the rewind.
        assert!(reader.seeks <= 2 * fills + 2, "{} seeks", reader.seeks);

        // Messages larger than the buffer: one seek and one fill per message,
        // and the same boundaries.
        let large = write_mem(&(0..6).map(|_| rb(20_000)).collect::<Vec<_>>());
        assert!(large.len() / 6 > 2 * super::MESSAGE_SCAN_BUFFER_BYTES);
        let mut reader = CountingReader {
            inner: Cursor::new(large.as_slice()),
            reads: 0,
            seeks: 0,
        };
        let messages = super::complete_messages(&mut reader).unwrap();
        assert_eq!(messages.len(), 7);
        assert_eq!(messages, scan_unbuffered(&large));
        assert!(reader.reads <= 9, "{} reads", reader.reads);
        assert!(reader.seeks <= 9, "{} seeks", reader.seeks);

        // The scan leaves the reader wherever its buffer ended; the readers
        // built on it still decode every batch, newest first.
        let batches = get_reverse_reader(Cursor::new(large))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(batches.len(), 6);
        assert!(batches.iter().all(|batch| *batch == rb(20_000)));
    }

    #[test]
    fn buffered_message_scan_stops_at_truncated_tail_like_unbuffered() {
        let complete = write_mem(&[rb(3), rb(700), rb(5)]);
        let boundaries = scan_unbuffered(&complete);
        assert_eq!(boundaries.len(), 4);
        // Cut the stream at every length inside the last two messages.
        let (_, second_offset, _) = boundaries[2];
        for len in (second_offset..complete.len()).step_by(37) {
            let truncated = &complete[..len];
            let expected = scan_unbuffered(truncated);
            let messages = super::complete_messages(&mut Cursor::new(truncated)).unwrap();
            assert_eq!(messages, expected, "length {len}");
        }
    }

    #[test]
    fn reverse_reader_recovers_complete_batches_before_truncated_tail() {
        let mut bytes = write_mem(&[rb(2), rb(3)]);
        truncate_last_record_batch(&mut bytes);

        let reader = get_reverse_reader(Cursor::new(bytes)).unwrap();
        let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 2);
    }

    #[test]
    fn forward_reader_recovers_complete_batches_before_truncated_tail() {
        let mut bytes = write_mem(&[rb(2), rb(3)]);
        truncate_last_record_batch(&mut bytes);

        let reader = get_forward_reader(Cursor::new(bytes)).unwrap();
        let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 2);
    }

    #[test]
    fn forward_reader_preserves_batch_order() {
        let bytes = write_mem(&[rb(1), rb(2), rb(3)]);

        let reader = get_forward_reader(Cursor::new(bytes)).unwrap();
        let rows = reader
            .map(|batch| batch.unwrap().num_rows())
            .collect::<Vec<_>>();

        assert_eq!(rows, vec![1, 2, 3]);
    }

    #[test]
    fn reverse_reader_rejects_stream_without_complete_batch() {
        let mut bytes = write_mem(&[rb(2)]);
        truncate_last_record_batch(&mut bytes);

        let err = get_reverse_reader(Cursor::new(bytes)).unwrap_err();
        assert!(err.to_string().contains("no complete record batch"));
    }

    #[test]
    fn reverse_reader_accepts_complete_batches_without_eos() {
        let mut bytes = write_mem(&[rb(2)]);
        bytes.truncate(bytes.len() - 8);

        let reader = get_reverse_reader(Cursor::new(bytes)).unwrap();
        let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 2);
    }

    #[test]
    fn test_empty_row() {
        let rb = rb(0);
        let buf = write_mem(&[rb]);
        let reader = Cursor::new(buf);
        let mut reader = get_reverse_reader(reader).unwrap();
        let rb = reader.next().unwrap().unwrap();
        assert_eq!(rb.num_rows(), 0);
    }

    #[test]
    fn test_one_row() {
        let rb = rb(1);
        let buf = write_mem(&[rb]);
        let reader = Cursor::new(buf);
        let mut reader = get_reverse_reader(reader).unwrap();
        let rb = reader.next().unwrap().unwrap();
        assert_eq!(rb.num_rows(), 1);
    }

    #[test]
    fn test_multiple_row_multiple_rbs() {
        let buf = write_mem(&[rb(1), rb(2), rb(3)]);
        let reader = Cursor::new(buf);
        let mut reader = get_reverse_reader(reader).unwrap();
        let rb = reader.next().unwrap().unwrap();
        assert_eq!(rb.num_rows(), 3);
        let col1_val: Vec<i64> = rb
            .column(0)
            .as_primitive::<Int64Type>()
            .iter()
            .flatten()
            .collect();
        assert_eq!(col1_val, vec![0, 1, 2]);

        let rb = reader.next().unwrap().unwrap();
        assert_eq!(rb.num_rows(), 2);

        let rb = reader.next().unwrap().unwrap();
        assert_eq!(rb.num_rows(), 1);
    }

    #[test]
    fn manual_write() {
        let error_on_replacement = true;
        let options = IpcWriteOptions::default();
        let mut dictionary_tracker = DictionaryTracker::new(error_on_replacement);
        let data_gen = IpcDataGenerator {};
        let mut compression_context = IpcWriteContext::default();

        let mut buf = Vec::new();
        let rb1 = rb(1);

        let schema = data_gen.schema_to_bytes_with_dictionary_tracker(
            &rb1.schema(),
            &mut dictionary_tracker,
            &options,
        );
        write_message(&mut buf, schema, &options).unwrap();

        for i in (1..=3).cycle().skip(1).take(10000) {
            let (_, encoded_message) = data_gen
                .encode(
                    &rb(i),
                    &mut dictionary_tracker,
                    &options,
                    &mut compression_context,
                )
                .unwrap();
            write_message(&mut buf, encoded_message, &options).unwrap();
        }

        let schema = data_gen.schema_to_bytes_with_dictionary_tracker(
            &rb1.schema(),
            &mut dictionary_tracker,
            &options,
        );
        write_message(&mut buf, schema, &options).unwrap();

        let buf = Cursor::new(buf);
        let reader = get_reverse_reader(buf).unwrap().flatten();

        let mut sum = 0;
        for rb in reader {
            sum += 1;
            assert!(rb.num_rows() > 0);
        }

        assert_eq!(sum, 10000);
    }

    // Helper function to create test record batches
    fn create_test_batches(schema: &Arc<Schema>, count: usize) -> Vec<RecordBatch> {
        let mut batches = Vec::with_capacity(count);

        for batch_num in 1..=count as i32 {
            let id_array = Int32Array::from_iter(batch_num * 10..=batch_num * 10 + 1);
            let name_array = StringArray::from(vec![
                format!("Name {batch_num}-1"),
                format!("Name {batch_num}-2"),
            ]);

            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(id_array), Arc::new(name_array)],
            )
            .expect("Failed to create test batch");

            batches.push(batch);
        }

        batches
    }

    // Helper function to write batches to a file
    fn write_test_batches(
        path: &Path,
        schema: &Arc<Schema>,
        batches: &[RecordBatch],
    ) -> io::Result<()> {
        let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
        let mut writer =
            DiskWriter::try_new(path, schema, range).expect("Failed to create StreamWriter");

        for batch in batches {
            writer.write(batch).expect("Failed to write batch");
        }

        Ok(())
    }

    /// Two sealed files giving one field incompatible types must be reported,
    /// not panic the conversion that merges them.
    #[test]
    fn merged_schema_reports_incompatible_files() -> io::Result<()> {
        let dir = TempDir::new().unwrap();
        let schema_of = |value: DataType| {
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("value", value, false),
            ]))
        };
        let numbers = schema_of(DataType::Int64);
        let text = schema_of(DataType::Utf8);
        let numbers_path = dir.path().join("numbers.data.arrows");
        let text_path = dir.path().join("text.data.arrows");
        write_test_batches(
            &numbers_path,
            &numbers,
            &[RecordBatch::try_new(
                numbers.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![1])),
                    Arc::new(Int64Array::from(vec![10])),
                ],
            )
            .unwrap()],
        )?;
        write_test_batches(
            &text_path,
            &text,
            &[RecordBatch::try_new(
                text.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![2])),
                    Arc::new(StringArray::from(vec!["ten"])),
                ],
            )
            .unwrap()],
        )?;
        let files = [numbers_path, text_path];
        let reverse = MergedReverseRecordReader::try_new(&files);
        assert_eq!(reverse.readable_files.len(), 2);
        assert!(reverse.merged_schema().is_err());
        let forward = MergedForwardRecordReader::try_new(&files);
        assert_eq!(forward.readable_files.len(), 2);
        assert!(forward.merged_schema().is_err());

        // Each file alone still merges.
        let alone = MergedReverseRecordReader::try_new(&files[..1]);
        assert_eq!(alone.merged_schema().unwrap(), *numbers);
        Ok(())
    }

    #[test]
    fn test_message_range_reader() {
        // Create a simple binary file in memory
        let data = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let cursor = Cursor::new(data);

        // Define offset list: (offset, size)
        let offsets = vec![(2, 3), (7, 2)]; // Read bytes 2-4 (3, 4, 5) and then 7-8 (8, 9)

        let mut reader = MessageRangeReader::new(cursor, offsets);
        let mut buffer = [0u8; 10];

        // First read should get bytes 3, 4, 5
        let read_bytes = reader.read(&mut buffer).unwrap();
        assert_eq!(read_bytes, 3);
        assert_eq!(&buffer[..read_bytes], &[3, 4, 5]);

        // Second read should get bytes 8, 9
        let read_bytes = reader.read(&mut buffer).unwrap();
        assert_eq!(read_bytes, 2);
        assert_eq!(&buffer[..read_bytes], &[8, 9]);

        // No more data
        let read_bytes = reader.read(&mut buffer).unwrap();
        assert_eq!(read_bytes, 0);
    }

    #[test]
    fn test_merged_reverse_record_reader() -> io::Result<()> {
        let dir = TempDir::new().unwrap();
        let file_path = dir.path().join("test.data.arrows");

        // Create a schema
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        // Create test batches (3 batches)
        let batches = create_test_batches(&schema, 3);

        // Write batches to file
        write_test_batches(&file_path, &schema, &batches)?;

        // Now read them back in reverse order
        let mut reader =
            MergedReverseRecordReader::try_new(&[file_path.into()]).merged_iter(schema, None);

        // We should get batches in reverse order: 3, 2, 1
        // But first message should be schema, so we'll still read them in order

        // Read batch 3
        let batch = reader
            .next()
            .expect("Failed to read batch")
            .expect("Invalid batch");
        assert_eq!(batch.num_rows(), 2);
        let id_array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id_array.value(0), 31); // affect of reverse on each recordbatch
        assert_eq!(id_array.value(1), 30);

        // Read batch 2
        let batch = reader
            .next()
            .expect("Failed to read batch")
            .expect("Invalid batch");
        assert_eq!(batch.num_rows(), 2);
        let id_array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id_array.value(0), 21);
        assert_eq!(id_array.value(1), 20);

        // Read batch 1
        let batch = reader
            .next()
            .expect("Failed to read batch")
            .expect("Invalid batch");
        assert_eq!(batch.num_rows(), 2);
        let id_array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id_array.value(0), 11);
        assert_eq!(id_array.value(1), 10);

        // No more batches
        assert!(reader.next().is_none());

        Ok(())
    }

    #[test]
    fn forward_reader_lanes_preserve_original_batch_order() -> io::Result<()> {
        let dir = TempDir::new().unwrap();
        let file_path = dir.path().join("striped.data.arrows");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        write_test_batches(&file_path, &schema, &create_test_batches(&schema, 10))?;

        let plan = MergedForwardRecordReader::try_new(&[file_path])
            .into_file_plans()
            .next()
            .unwrap();
        let lanes = plan.open_lanes(4)?;
        assert_eq!(
            lanes
                .iter()
                .map(|lane| lane.record_batches)
                .collect::<Vec<_>>(),
            vec![3, 3, 2, 2]
        );

        let mut batches_by_lane = lanes
            .into_iter()
            .map(|lane| lane.reader.collect::<Result<VecDeque<_>, _>>().unwrap())
            .collect::<Vec<_>>();
        let first_ids = (0..10)
            .map(|batch_index| {
                let batch = batches_by_lane[batch_index % 4].pop_front().unwrap();
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0)
            })
            .collect::<Vec<_>>();
        assert_eq!(first_ids, vec![10, 20, 30, 40, 50, 60, 70, 80, 90, 100]);

        Ok(())
    }

    #[test]
    fn forward_reader_lanes_receive_dictionary_messages() -> io::Result<()> {
        let dir = TempDir::new().unwrap();
        let file_path = dir.path().join("dictionary.data.arrows");
        let dictionary = DictionaryArray::<Int32Type>::from_iter(["alpha", "beta"]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", dictionary.data_type().clone(), false),
        ]));
        let batches = (0..8)
            .map(|batch| {
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(Int32Array::from(vec![batch * 2, batch * 2 + 1])),
                        Arc::new(DictionaryArray::<Int32Type>::from_iter(["alpha", "beta"])),
                    ],
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        write_test_batches(&file_path, &schema, &batches)?;

        let plan = MergedForwardRecordReader::try_new(&[file_path])
            .into_file_plans()
            .next()
            .unwrap();
        let decoded_batches = plan
            .open_lanes(4)?
            .into_iter()
            .map(|lane| lane.reader.collect::<Result<Vec<_>, _>>().unwrap().len())
            .sum::<usize>();
        assert_eq!(decoded_batches, 8);

        Ok(())
    }

    #[test]
    fn test_empty_range_list() {
        // Test with empty range list
        let data = vec![1, 2, 3, 4, 5];
        let cursor = Cursor::new(data);

        let mut reader = MessageRangeReader::new(cursor, vec![]);
        let mut buffer = [0u8; 10];

        // Should return 0 bytes read
        let read_bytes = reader.read(&mut buffer).unwrap();
        assert_eq!(read_bytes, 0);
    }

    #[test]
    fn test_partial_reads() {
        // Test reading with a buffer smaller than the section size
        let data = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let cursor = Cursor::new(data);

        // One offset of 5 bytes
        let offsets = vec![(2, 5)]; // Read bytes 2-6 (3, 4, 5, 6, 7)

        let mut reader = MessageRangeReader::new(cursor, offsets);
        let mut buffer = [0u8; 3]; // Buffer smaller than the 5 bytes we want to read

        // First read should get first 3 bytes: 3, 4, 5
        let read_bytes = reader.read(&mut buffer).unwrap();
        assert_eq!(read_bytes, 3);
        assert_eq!(&buffer[..read_bytes], &[3, 4, 5]);

        // Second read should get remaining 2 bytes: 6, 7
        let read_bytes = reader.read(&mut buffer).unwrap();
        assert_eq!(read_bytes, 2);
        assert_eq!(&buffer[..read_bytes], &[6, 7]);

        // No more data
        let read_bytes = reader.read(&mut buffer).unwrap();
        assert_eq!(read_bytes, 0);
    }

    #[test]
    fn testget_reverse_reader_single_message() -> io::Result<()> {
        let dir = TempDir::new().unwrap();
        let file_path = dir.path().join("test_single.data.arrows");

        // Create a schema
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        // Create a single batch
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![42]))])
                .expect("Failed to create batch");

        // Write batch to file
        write_test_batches(&file_path, &schema, &[batch])?;

        let mut reader =
            MergedReverseRecordReader::try_new(&[file_path.into()]).merged_iter(schema, None);

        // Should get the batch
        let result_batch = reader
            .next()
            .expect("Failed to read batch")
            .expect("Invalid batch");
        let id_array = result_batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id_array.value(0), 42);

        // No more batches
        assert!(reader.next().is_none());

        Ok(())
    }

    #[test]
    fn test_large_range_direct_read() {
        // Test reading a large section directly into caller's buffer without an
        // intermediate MessageRangeReader buffer.
        let data = vec![1; 10000]; // 10KB of data
        let cursor = Cursor::new(data);

        // One large offset (8KB)
        let offsets = vec![(1000, 8000)];

        let mut reader = MessageRangeReader::new(cursor, offsets);
        let mut buffer = [0u8; 10000];

        // Should read 8KB
        let read_bytes = reader.read(&mut buffer).unwrap();
        assert_eq!(read_bytes, 8000);

        // All bytes should be 1
        for &byte in &buffer[..read_bytes] {
            assert_eq!(byte, 1);
        }
    }

    #[test]
    fn merged_reverse_reader_orders_multifile_timestamps_and_evolves_schema() -> io::Result<()> {
        use arrow_array::TimestampMillisecondArray;
        use arrow_schema::TimeUnit;

        let dir = TempDir::new().unwrap();
        let file_a = dir.path().join("a.data.arrows");
        let file_b = dir.path().join("b.data.arrows");

        // File A has (p_timestamp, msg); File B evolves schema with extra nullable column `extra`
        // and widens `code` from Int32 (missing in A) to Int64 (in target merged schema).
        let schema_a = Arc::new(Schema::new(vec![
            Field::new(
                crate::event::DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("msg", DataType::Utf8, true),
        ]));
        let schema_b = Arc::new(Schema::new(vec![
            Field::new(
                crate::event::DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("msg", DataType::Utf8, true),
            Field::new("extra", DataType::Int64, true),
        ]));

        // Interleaved batch timestamps:
        // File A batches: [100, 101], [300, 301]
        // File B batches: [200, 201], [400, 401]
        let batches_a = vec![
            RecordBatch::try_new(
                schema_a.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(vec![100, 101])),
                    Arc::new(StringArray::from(vec![Some("a1"), Some("a2")])),
                ],
            )
            .unwrap(),
            RecordBatch::try_new(
                schema_a.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(vec![300, 301])),
                    Arc::new(StringArray::from(vec![Some("a3"), Some("a4")])),
                ],
            )
            .unwrap(),
        ];
        let batches_b = vec![
            RecordBatch::try_new(
                schema_b.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(vec![200, 201])),
                    Arc::new(StringArray::from(vec![Some("b1"), Some("b2")])),
                    Arc::new(Int64Array::from(vec![Some(20), Some(21)])),
                ],
            )
            .unwrap(),
            RecordBatch::try_new(
                schema_b.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(vec![400, 401])),
                    Arc::new(StringArray::from(vec![Some("b3"), Some("b4")])),
                    Arc::new(Int64Array::from(vec![Some(40), Some(41)])),
                ],
            )
            .unwrap(),
        ];

        write_test_batches(&file_a, &schema_a, &batches_a)?;
        write_test_batches(&file_b, &schema_b, &batches_b)?;

        let merged = MergedReverseRecordReader::try_new(&[file_a.clone(), file_b.clone()]);
        assert_eq!(merged.readable_files, vec![file_a, file_b]);
        assert!(merged.invalid_files.is_empty());

        let target_schema = Arc::new(merged.merged_schema().unwrap());
        let results = merged
            .merged_iter(target_schema.clone(), None)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(results.len(), 4);

        let all_timestamps: Vec<i64> = results
            .iter()
            .flat_map(|batch| {
                assert_eq!(batch.schema(), target_schema);
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        // Reverse batch order (400s, 300s, 200s, 100s) and reversed rows inside each batch
        assert_eq!(all_timestamps, vec![401, 400, 301, 300, 201, 200, 101, 100]);

        // Verify schema evolution filled `extra` with nulls for File A batches and preserved values for File B
        let extras: Vec<Option<i64>> = results
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("extra")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
            })
            .collect();
        assert_eq!(
            extras,
            vec![
                Some(41),
                Some(40),
                None,
                None,
                Some(21),
                Some(20),
                None,
                None
            ]
        );
        Ok(())
    }

    #[test]
    fn merged_reverse_reader_attributes_invalid_and_truncated_files() -> io::Result<()> {
        use arrow_array::TimestampMillisecondArray;
        use arrow_schema::TimeUnit;

        let dir = TempDir::new().unwrap();
        let valid_path = dir.path().join("valid.data.arrows");
        let truncated_tail_path = dir.path().join("truncated_tail.data.arrows");
        let corrupt_path = dir.path().join("corrupt.data.arrows");

        let schema = Arc::new(Schema::new(vec![
            Field::new(
                crate::event::DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("id", DataType::Int32, false),
        ]));
        let make_batch = |ts: i64, id: i32| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(vec![ts])),
                    Arc::new(Int32Array::from(vec![id])),
                ],
            )
            .unwrap()
        };

        write_test_batches(&valid_path, &schema, &[make_batch(10, 1)])?;

        // A file with 2 batches whose second batch is crash-truncated recovers the first batch
        let mut truncated_bytes = write_mem(&[make_batch(20, 2), make_batch(30, 3)]);
        truncate_last_record_batch(&mut truncated_bytes);
        std::fs::write(&truncated_tail_path, &truncated_bytes)?;

        // A file with garbage bytes is attributed to invalid_files
        std::fs::write(&corrupt_path, b"not an arrow ipc stream")?;

        let merged = MergedReverseRecordReader::try_new(&[
            valid_path.clone(),
            truncated_tail_path.clone(),
            corrupt_path.clone(),
        ]);
        assert_eq!(merged.readable_files, vec![valid_path, truncated_tail_path]);
        assert_eq!(merged.invalid_files, vec![corrupt_path]);

        let ids: Vec<i32> = merged
            .merged_iter(schema, None)
            .map(|batch| {
                batch
                    .unwrap()
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0)
            })
            .collect();
        assert_eq!(ids, vec![2, 1]);
        Ok(())
    }

    mod two_phase_tests {
        use std::collections::HashMap;
        use std::io::{self, Cursor};
        use std::sync::Arc;

        use arrow_array::{
            ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, LargeStringArray,
            ListArray, RecordBatch, StringArray, StructArray, TimestampMillisecondArray,
            builder::{Int32Builder, ListBuilder},
            cast::AsArray,
            types::Int64Type,
        };
        use arrow_ipc::{
            CompressionType, MetadataVersion, root_as_message,
            writer::{IpcWriteOptions, StreamWriter},
        };
        use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
        use arrow_select::filter::filter_record_batch;

        use super::super::{
            MESSAGE_READ_BUFFER_BYTES, TwoPhaseReadError, plan_exact_prefix,
            stream_reader_for_ranges, two_phase_filtered_reader,
        };

        fn wide_schema_with_metadata() -> Arc<Schema> {
            let mut schema_meta = HashMap::new();
            schema_meta.insert("stream".to_string(), "wide_test".to_string());

            let mut level_meta = HashMap::new();
            level_meta.insert("indexed".to_string(), "true".to_string());

            let struct_fields = Fields::from(vec![
                Field::new("k", DataType::Utf8, true),
                Field::new("v", DataType::Int64, true),
            ]);

            Arc::new(Schema::new_with_metadata(
                vec![
                    Field::new(
                        "ts",
                        DataType::Timestamp(TimeUnit::Millisecond, None),
                        false,
                    ),
                    Field::new("id", DataType::Int64, false),
                    Field::new("level", DataType::Utf8, true).with_metadata(level_meta),
                    Field::new("score", DataType::Float64, true),
                    Field::new("flag", DataType::Boolean, true),
                    Field::new("payload_bin", DataType::Binary, true),
                    Field::new("payload_large", DataType::LargeUtf8, true),
                    Field::new(
                        "tags",
                        DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                        true,
                    ),
                    Field::new("meta", DataType::Struct(struct_fields), true),
                ],
                schema_meta,
            ))
        }

        fn make_wide_batch(schema: &Arc<Schema>, start_id: i64, rows: usize) -> RecordBatch {
            let ts = TimestampMillisecondArray::from_iter_values(
                (0..rows).map(|i| 1_700_000_000_000 + start_id + i as i64),
            );
            let id = Int64Array::from_iter_values((0..rows).map(|i| start_id + i as i64));
            let level =
                StringArray::from_iter((0..rows).map(|i| match (start_id as usize + i) % 5 {
                    0 => Some("error"),
                    1 => Some("warn"),
                    2 => Some("info"),
                    3 => Some("debug"),
                    _ => None,
                }));
            let score = Float64Array::from_iter(
                (0..rows).map(|i| (i % 7 != 0).then_some((start_id as f64) + (i as f64) * 0.25)),
            );
            let flag = BooleanArray::from_iter((0..rows).map(|i| match i % 3 {
                0 => Some(true),
                1 => Some(false),
                _ => None,
            }));
            let payload_bin = BinaryArray::from_iter((0..rows).map(|i| {
                Some(format!("binary-payload-{start_id}-{i}-{}", "x".repeat(64)).into_bytes())
            }));
            let payload_large = LargeStringArray::from_iter((0..rows).map(|i| {
                (i % 11 != 0).then(|| format!("large-payload-{start_id}-{i}-{}", "y".repeat(80)))
            }));

            let mut list_builder = ListBuilder::new(Int32Builder::new());
            for i in 0..rows {
                if i % 4 == 0 {
                    list_builder.append_null();
                } else {
                    list_builder
                        .values()
                        .append_value((start_id + i as i64) as i32);
                    list_builder.values().append_value(i as i32);
                    list_builder.append(true);
                }
            }
            let tags: ListArray = list_builder.finish();

            let struct_fields = match schema.field(8).data_type() {
                DataType::Struct(fields) => fields.clone(),
                other => panic!("expected struct, got {other:?}"),
            };
            let meta_k: ArrayRef = Arc::new(StringArray::from_iter(
                (0..rows).map(|i| Some(format!("key-{}", i % 9))),
            ));
            let meta_v: ArrayRef = Arc::new(Int64Array::from_iter(
                (0..rows).map(|i| (i % 5 != 0).then_some(start_id + i as i64)),
            ));
            let meta = StructArray::try_new(struct_fields, vec![meta_k, meta_v], None).unwrap();

            RecordBatch::try_new(
                Arc::clone(schema),
                vec![
                    Arc::new(ts),
                    Arc::new(id),
                    Arc::new(level),
                    Arc::new(score),
                    Arc::new(flag),
                    Arc::new(payload_bin),
                    Arc::new(payload_large),
                    Arc::new(tags),
                    Arc::new(meta),
                ],
            )
            .unwrap()
        }

        fn write_ipc_with_options(
            schema: &Arc<Schema>,
            batches: &[RecordBatch],
            options: IpcWriteOptions,
        ) -> Vec<u8> {
            let mut writer =
                StreamWriter::try_new_with_options(Vec::new(), schema, options).unwrap();
            for batch in batches {
                writer.write(batch).unwrap();
            }
            // Match Parseable staging files (no EOS required, exact complete prefix).
            writer.get_ref().clone()
        }

        fn single_phase_reference(
            bytes: &[u8],
            ranges: Arc<[(u64, usize)]>,
            output_indices: &[usize],
            filter_positions_in_output: &[usize],
            mut eval: impl FnMut(&RecordBatch) -> BooleanArray,
        ) -> Vec<RecordBatch> {
            let reader = stream_reader_for_ranges(
                Cursor::new(bytes),
                ranges,
                Some(output_indices.to_vec()),
                MESSAGE_READ_BUFFER_BYTES,
            )
            .unwrap();
            let mut out = Vec::new();
            for batch in reader {
                let batch = batch.unwrap();
                if batch.num_rows() == 0 {
                    continue;
                }
                let filter_batch = batch.project(filter_positions_in_output).unwrap();
                let mask = eval(&filter_batch);
                if mask.true_count() == 0 {
                    continue;
                }
                let filtered = filter_record_batch(&batch, &mask).unwrap();
                out.push(filtered);
            }
            out
        }

        fn build_ranges(bytes: &[u8], reverse: bool) -> Arc<[(u64, usize)]> {
            let mut plan = plan_exact_prefix(Cursor::new(bytes), 0, bytes.len() as u64).unwrap();
            assert!(!plan.has_dictionaries);
            if reverse {
                plan.messages.reverse();
            }
            let mut ranges = Vec::with_capacity(plan.messages.len() + 1);
            ranges.push(plan.schema_range);
            ranges.extend(plan.messages.into_iter().map(|m| (m.offset, m.size)));
            Arc::from(ranges)
        }

        #[test]
        fn two_phase_matches_single_phase_across_selectivities_and_compressions() {
            let schema = wide_schema_with_metadata();
            let batches = vec![
                make_wide_batch(&schema, 0, 100),
                make_wide_batch(&schema, 100, 0), // zero-row batch in the middle
                make_wide_batch(&schema, 100, 100),
                make_wide_batch(&schema, 200, 100),
            ];

            let filter_indices = vec![1usize, 2usize]; // id, level
            let output_indices: Vec<usize> = (0..schema.fields().len()).collect();
            let filter_positions_in_output = vec![1usize, 2usize];

            let options_list = [
                IpcWriteOptions::default(),
                IpcWriteOptions::default()
                    .try_with_compression(Some(CompressionType::LZ4_FRAME))
                    .unwrap(),
                IpcWriteOptions::default()
                    .try_with_compression(Some(CompressionType::ZSTD))
                    .unwrap(),
            ];

            for options in options_list {
                let bytes = write_ipc_with_options(&schema, &batches, options);
                for reverse in [false, true] {
                    let ranges = build_ranges(&bytes, reverse);

                    // 1. 0% match (all-false)
                    {
                        let eval =
                            |fb: &RecordBatch| BooleanArray::from(vec![false; fb.num_rows()]);
                        let expected = single_phase_reference(
                            &bytes,
                            Arc::clone(&ranges),
                            &output_indices,
                            &filter_positions_in_output,
                            eval,
                        );
                        let mut reader = two_phase_filtered_reader(
                            Cursor::new(bytes.as_slice()),
                            Arc::clone(&ranges),
                            filter_indices.clone(),
                            output_indices.clone(),
                            |fb| Ok::<_, io::Error>(eval(fb)),
                        )
                        .unwrap();
                        let actual: Vec<_> = (&mut reader).collect::<Result<Vec<_>, _>>().unwrap();
                        assert!(actual.is_empty());
                        assert_eq!(actual, expected);
                        assert_eq!(reader.stats().phase2_decodes, 0);
                        assert_eq!(reader.stats().batches_skipped_empty, 1);
                        assert_eq!(reader.stats().batches_skipped_zero_matches, 3);
                    }

                    // 2. 1% match (1 row per 100-row batch)
                    {
                        let eval = |fb: &RecordBatch| {
                            let ids = fb.column(0).as_primitive::<Int64Type>();
                            BooleanArray::from_iter(
                                ids.values().iter().map(|&v| Some(v % 100 == 42)),
                            )
                        };
                        let expected = single_phase_reference(
                            &bytes,
                            Arc::clone(&ranges),
                            &output_indices,
                            &filter_positions_in_output,
                            eval,
                        );
                        let mut reader = two_phase_filtered_reader(
                            Cursor::new(bytes.as_slice()),
                            Arc::clone(&ranges),
                            filter_indices.clone(),
                            output_indices.clone(),
                            |fb| Ok::<_, io::Error>(eval(fb)),
                        )
                        .unwrap();
                        let actual: Vec<_> = (&mut reader).collect::<Result<Vec<_>, _>>().unwrap();
                        assert_eq!(actual.len(), 3);
                        assert_eq!(actual.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
                        assert_eq!(actual, expected);
                        assert_eq!(reader.stats().phase2_decodes, 3);
                        assert_eq!(reader.stats().batches_partially_matched, 3);
                    }

                    // 3. 50% match
                    {
                        let eval = |fb: &RecordBatch| {
                            let ids = fb.column(0).as_primitive::<Int64Type>();
                            BooleanArray::from_iter(ids.values().iter().map(|&v| Some(v % 2 == 0)))
                        };
                        let expected = single_phase_reference(
                            &bytes,
                            Arc::clone(&ranges),
                            &output_indices,
                            &filter_positions_in_output,
                            eval,
                        );
                        let actual: Vec<_> = two_phase_filtered_reader(
                            Cursor::new(bytes.as_slice()),
                            Arc::clone(&ranges),
                            filter_indices.clone(),
                            output_indices.clone(),
                            |fb| Ok::<_, io::Error>(eval(fb)),
                        )
                        .unwrap()
                        .collect::<Result<Vec<_>, _>>()
                        .unwrap();
                        assert_eq!(actual.iter().map(RecordBatch::num_rows).sum::<usize>(), 150);
                        assert_eq!(actual, expected);
                    }

                    // 4. 100% match (all-true fast path without filter_record_batch copy)
                    {
                        let eval = |fb: &RecordBatch| BooleanArray::from(vec![true; fb.num_rows()]);
                        let expected = single_phase_reference(
                            &bytes,
                            Arc::clone(&ranges),
                            &output_indices,
                            &filter_positions_in_output,
                            eval,
                        );
                        let mut reader = two_phase_filtered_reader(
                            Cursor::new(bytes.as_slice()),
                            Arc::clone(&ranges),
                            filter_indices.clone(),
                            output_indices.clone(),
                            |fb| Ok::<_, io::Error>(eval(fb)),
                        )
                        .unwrap();
                        let actual: Vec<_> = (&mut reader).collect::<Result<Vec<_>, _>>().unwrap();
                        assert_eq!(actual, expected);
                        assert_eq!(reader.stats().batches_all_matched, 3);
                        assert_eq!(reader.stats().batches_partially_matched, 0);
                        assert_eq!(reader.stats().phase2_decodes, 3);
                        assert_eq!(reader.output_schema(), schema);
                    }

                    // 5. All-null predicate mask
                    {
                        let eval = |fb: &RecordBatch| BooleanArray::from(vec![None; fb.num_rows()]);
                        let expected = single_phase_reference(
                            &bytes,
                            Arc::clone(&ranges),
                            &output_indices,
                            &filter_positions_in_output,
                            eval,
                        );
                        let mut reader = two_phase_filtered_reader(
                            Cursor::new(bytes.as_slice()),
                            Arc::clone(&ranges),
                            filter_indices.clone(),
                            output_indices.clone(),
                            |fb| Ok::<_, io::Error>(eval(fb)),
                        )
                        .unwrap();
                        let actual: Vec<_> = (&mut reader).collect::<Result<Vec<_>, _>>().unwrap();
                        assert!(actual.is_empty());
                        assert_eq!(actual, expected);
                        assert_eq!(reader.stats().phase2_decodes, 0);
                        assert_eq!(reader.stats().batches_skipped_zero_matches, 3);
                    }

                    // 6. Mixed null + true + false predicate (including null level values)
                    {
                        let eval = |fb: &RecordBatch| {
                            let levels = fb.column(1).as_string::<i32>();
                            BooleanArray::from_iter(
                                levels.iter().map(|opt| opt.map(|v| v == "error")),
                            )
                        };
                        let expected = single_phase_reference(
                            &bytes,
                            Arc::clone(&ranges),
                            &output_indices,
                            &filter_positions_in_output,
                            eval,
                        );
                        let actual: Vec<_> = two_phase_filtered_reader(
                            Cursor::new(bytes.as_slice()),
                            Arc::clone(&ranges),
                            filter_indices.clone(),
                            output_indices.clone(),
                            |fb| Ok::<_, io::Error>(eval(fb)),
                        )
                        .unwrap()
                        .collect::<Result<Vec<_>, _>>()
                        .unwrap();
                        assert_eq!(actual, expected);
                    }

                    // 7. Mixed per-batch selectivity: batch 0 = 0%, batch 1 = 100%, batch 2 = 10%
                    {
                        let eval = |fb: &RecordBatch| {
                            let ids = fb.column(0).as_primitive::<Int64Type>();
                            BooleanArray::from_iter(ids.values().iter().map(|&v| {
                                if v < 100 {
                                    Some(false)
                                } else if v < 200 {
                                    Some(true)
                                } else {
                                    (v % 10 == 0).then_some(true)
                                }
                            }))
                        };
                        let expected = single_phase_reference(
                            &bytes,
                            Arc::clone(&ranges),
                            &output_indices,
                            &filter_positions_in_output,
                            eval,
                        );
                        let mut reader = two_phase_filtered_reader(
                            Cursor::new(bytes.as_slice()),
                            Arc::clone(&ranges),
                            filter_indices.clone(),
                            output_indices.clone(),
                            |fb| Ok::<_, io::Error>(eval(fb)),
                        )
                        .unwrap();
                        let actual: Vec<_> = (&mut reader).collect::<Result<Vec<_>, _>>().unwrap();
                        assert_eq!(actual, expected);
                        assert_eq!(reader.stats().batches_skipped_empty, 1);
                        assert_eq!(reader.stats().batches_skipped_zero_matches, 1);
                        assert_eq!(reader.stats().batches_all_matched, 1);
                        assert_eq!(reader.stats().batches_partially_matched, 1);
                        assert_eq!(reader.stats().phase2_decodes, 2);
                    }
                }
            }
        }

        #[test]
        fn two_phase_skips_non_filter_column_decompression_on_zero_matches() {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("payload_a", DataType::Utf8, false),
                Field::new("payload_b", DataType::Binary, false),
            ]));
            let rows = 64usize;
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from_iter_values(0..rows as i64)),
                    Arc::new(StringArray::from_iter_values(
                        (0..rows).map(|i| format!("payload-a-{i}-{}", "A".repeat(128))),
                    )),
                    Arc::new(BinaryArray::from_iter_values((0..rows).map(|i| {
                        format!("payload-b-{i}-{}", "B".repeat(128)).into_bytes()
                    }))),
                ],
            )
            .unwrap();

            let options = IpcWriteOptions::default()
                .try_with_compression(Some(CompressionType::LZ4_FRAME))
                .unwrap();
            let mut bytes = write_ipc_with_options(&schema, &[batch], options);
            let ranges = build_ranges(&bytes, false);

            // Locate the compressed values buffer of `payload_a` (buffer index 4:
            // col 0 has buffers [0, 1]; col 1 Utf8 has buffers [2 (nulls), 3 (offsets), 4 (values)])
            // and corrupt its LZ4 frame bytes in place.
            let (rb_offset, rb_size) = ranges[1];
            let rb_slice = &bytes[rb_offset as usize..(rb_offset as usize + rb_size)];
            let meta_len = i32::from_le_bytes(rb_slice[4..8].try_into().unwrap()) as usize;
            let message = root_as_message(&rb_slice[8..8 + meta_len]).unwrap();
            let rb_msg = message.header_as_record_batch().unwrap();
            let payload_buf = rb_msg.buffers().unwrap().get(4);
            assert!(payload_buf.length() > 16);
            let corrupt_start = rb_offset as usize + 8 + meta_len + payload_buf.offset() as usize;
            let corrupt_end = corrupt_start + payload_buf.length() as usize;
            for byte in &mut bytes[corrupt_start + 8..corrupt_end] {
                *byte ^= 0xFF;
            }

            // 0 matching rows: Phase 1 decodes only column 0 (`id`), drops the
            // buffer, and never touches or LZ4-decompresses corrupted column 1.
            let mut zero_match_reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                Arc::clone(&ranges),
                vec![0],
                vec![0, 1, 2],
                |fb| Ok::<_, io::Error>(BooleanArray::from(vec![false; fb.num_rows()])),
            )
            .unwrap();
            let zero_results: Vec<_> = (&mut zero_match_reader)
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert!(zero_results.is_empty());
            assert_eq!(zero_match_reader.stats().messages_scanned, 1);
            assert_eq!(zero_match_reader.stats().batches_skipped_zero_matches, 1);
            assert_eq!(zero_match_reader.stats().phase2_decodes, 0);

            // 1 matching row on the exact same corrupted bytes: Phase 2 must
            // attempt to LZ4-decompress column 1 and fail closed!
            let mut match_reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                ranges,
                vec![0],
                vec![0, 1, 2],
                |fb| {
                    let mut mask = vec![false; fb.num_rows()];
                    mask[0] = true;
                    Ok::<_, io::Error>(BooleanArray::from(mask))
                },
            )
            .unwrap();
            let err = match_reader.next().unwrap().unwrap_err();
            assert!(
                matches!(err, TwoPhaseReadError::Arrow(_)),
                "expected Arrow decompression error, got {err:?}"
            );
            assert!(match_reader.next().is_none());
        }

        #[test]
        fn two_phase_interleaved_equal_disjoint_and_empty_output_projections() {
            let schema = wide_schema_with_metadata();
            let batches = vec![make_wide_batch(&schema, 10, 40)];
            let options = IpcWriteOptions::default()
                .try_with_compression(Some(CompressionType::LZ4_FRAME))
                .unwrap();
            let bytes = write_ipc_with_options(&schema, &batches, options);
            let ranges = build_ranges(&bytes, false);

            // Interleaved non-contiguous filter and output indices
            let filter_indices = vec![1, 4]; // id, flag
            let output_indices = vec![0, 1, 3, 4, 7];
            let eval = |fb: &RecordBatch| {
                let ids = fb.column(0).as_primitive::<Int64Type>();
                let flags = fb.column(1).as_boolean();
                BooleanArray::from_iter(
                    ids.values()
                        .iter()
                        .zip(flags.iter())
                        .map(|(&id, flag)| Some(id % 2 == 0 && flag == Some(true))),
                )
            };
            let expected = single_phase_reference(
                &bytes,
                Arc::clone(&ranges),
                &output_indices,
                &[1, 3], // positions of cols 1 and 4 within output_indices
                eval,
            );
            let actual: Vec<_> = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                Arc::clone(&ranges),
                filter_indices.clone(),
                output_indices,
                |fb| Ok::<_, io::Error>(eval(fb)),
            )
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
            assert_eq!(actual, expected);

            // output_indices == filter_indices -> Phase 2 is skipped completely
            let mut equal_reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                Arc::clone(&ranges),
                filter_indices.clone(),
                filter_indices.clone(),
                |fb| Ok::<_, io::Error>(eval(fb)),
            )
            .unwrap();
            let equal_actual: Vec<_> = (&mut equal_reader).collect::<Result<Vec<_>, _>>().unwrap();
            let equal_expected =
                single_phase_reference(&bytes, Arc::clone(&ranges), &filter_indices, &[0, 1], eval);
            assert_eq!(equal_actual, equal_expected);
            assert_eq!(equal_reader.stats().phase2_decodes, 0);

            // Disjoint output_indices (filter column omitted from output)
            let disjoint_actual: Vec<_> = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                Arc::clone(&ranges),
                vec![1],
                vec![0, 3],
                |fb| {
                    let ids = fb.column(0).as_primitive::<Int64Type>();
                    Ok::<_, io::Error>(BooleanArray::from_iter(
                        ids.values().iter().map(|&id| Some(id >= 30)),
                    ))
                },
            )
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
            assert_eq!(disjoint_actual.len(), 1);
            assert_eq!(disjoint_actual[0].num_columns(), 2);
            assert_eq!(disjoint_actual[0].num_rows(), 20);
            assert_eq!(
                disjoint_actual[0].schema(),
                Arc::new(schema.project(&[0, 3]).unwrap())
            );

            // Empty output_indices (e.g., filtered COUNT(*)): 0 columns, exact row count
            let mut empty_out_reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                ranges,
                vec![1],
                vec![],
                |fb| {
                    let ids = fb.column(0).as_primitive::<Int64Type>();
                    Ok::<_, io::Error>(BooleanArray::from_iter(
                        ids.values().iter().map(|&id| Some(id < 25)),
                    ))
                },
            )
            .unwrap();
            let empty_out_batches: Vec<_> = (&mut empty_out_reader)
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(empty_out_batches.len(), 1);
            assert_eq!(empty_out_batches[0].num_columns(), 0);
            assert_eq!(empty_out_batches[0].num_rows(), 15);
            assert_eq!(empty_out_reader.stats().phase2_decodes, 0);
        }

        #[test]
        fn two_phase_supports_legacy_ipc_format() {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8, true),
                Field::new("val", DataType::Float64, true),
            ]));
            let batch1 = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                    Arc::new(StringArray::from(vec![
                        Some("a"),
                        None,
                        Some("c"),
                        Some("d"),
                    ])),
                    Arc::new(Float64Array::from(vec![
                        Some(1.0),
                        Some(2.0),
                        None,
                        Some(4.0),
                    ])),
                ],
            )
            .unwrap();
            let batch2 = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(vec![5, 6, 7])),
                    Arc::new(StringArray::from(vec![Some("e"), Some("f"), Some("g")])),
                    Arc::new(Float64Array::from(vec![Some(5.0), Some(6.0), Some(7.0)])),
                ],
            )
            .unwrap();

            let legacy_options = IpcWriteOptions::try_new(8, true, MetadataVersion::V4).unwrap();
            let bytes = write_ipc_with_options(&schema, &[batch1, batch2], legacy_options);
            assert_ne!(&bytes[..4], &[0xFF, 0xFF, 0xFF, 0xFF]);

            // Walk legacy 4-byte length-prefixed messages to build ranges.
            let mut offset = 0usize;
            let mut ranges = Vec::new();
            while offset < bytes.len() {
                let meta_len =
                    i32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
                let msg = root_as_message(&bytes[offset + 4..offset + 4 + meta_len]).unwrap();
                let body_len = msg.bodyLength() as usize;
                let size = 4 + meta_len + body_len;
                ranges.push((offset as u64, size));
                offset += size;
            }
            assert_eq!(ranges.len(), 3);
            let ranges: Arc<[(u64, usize)]> = Arc::from(ranges);

            let eval = |fb: &RecordBatch| {
                let ids = fb.column(0).as_primitive::<Int64Type>();
                BooleanArray::from_iter(ids.values().iter().map(|&id| Some(id % 2 == 1)))
            };
            let expected =
                single_phase_reference(&bytes, Arc::clone(&ranges), &[0, 1, 2], &[0], eval);
            let actual: Vec<_> = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                ranges,
                vec![0],
                vec![0, 1, 2],
                |fb| Ok::<_, io::Error>(eval(fb)),
            )
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
            assert_eq!(actual, expected);
        }

        #[test]
        fn two_phase_handles_zero_row_batches_and_schema_only_ranges() {
            let schema = wide_schema_with_metadata();
            let batches = vec![
                make_wide_batch(&schema, 0, 0),
                make_wide_batch(&schema, 0, 0),
            ];
            let bytes = write_ipc_with_options(&schema, &batches, IpcWriteOptions::default());
            let ranges = build_ranges(&bytes, false);

            // Schema-only ranges (no record batches)
            let schema_only: Arc<[(u64, usize)]> = Arc::from(vec![ranges[0]]);
            let mut empty_reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                schema_only,
                vec![0],
                vec![0, 1],
                |_| -> Result<BooleanArray, io::Error> {
                    panic!("eval_filter must not be called with zero record batches")
                },
            )
            .unwrap();
            assert!(empty_reader.next().is_none());
            assert_eq!(empty_reader.stats().messages_scanned, 0);

            // Stream containing only 0-row batches
            let mut zero_rows_reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                ranges,
                vec![1],
                vec![0, 1, 2],
                |_| -> Result<BooleanArray, io::Error> {
                    panic!("eval_filter must not be called on 0-row batches")
                },
            )
            .unwrap();
            assert!(zero_rows_reader.next().is_none());
            assert_eq!(zero_rows_reader.stats().messages_scanned, 2);
            assert_eq!(zero_rows_reader.stats().batches_skipped_empty, 2);
            assert_eq!(zero_rows_reader.stats().phase2_decodes, 0);
        }

        #[test]
        fn two_phase_fails_closed_on_short_reads_corrupt_bytes_and_bad_args() {
            let schema = wide_schema_with_metadata();
            let batches = vec![
                make_wide_batch(&schema, 0, 10),
                make_wide_batch(&schema, 10, 10),
            ];
            let bytes = write_ipc_with_options(&schema, &batches, IpcWriteOptions::default());
            let ranges = build_ranges(&bytes, false);

            // 1. Short read inside promised record batch range -> Io(InvalidData), never silent EOF
            let truncated = &bytes[..bytes.len() - 5];
            let mut reader = two_phase_filtered_reader(
                Cursor::new(truncated),
                Arc::clone(&ranges),
                vec![1],
                vec![0, 1, 2],
                |fb| Ok::<_, io::Error>(BooleanArray::from(vec![true; fb.num_rows()])),
            )
            .unwrap();
            assert!(reader.next().unwrap().is_ok()); // batch 0 intact
            let err = reader.next().unwrap().unwrap_err(); // batch 1 truncated
            match err {
                TwoPhaseReadError::Io(io_err) => {
                    assert_eq!(io_err.kind(), io::ErrorKind::InvalidData);
                }
                other => panic!("expected Io(InvalidData), got {other:?}"),
            }
            // Fused after error
            assert!(reader.next().is_none());

            // 2. Short read inside schema range -> InvalidData at try_new
            let truncated_schema = &bytes[..ranges[0].1 / 2];
            let err = two_phase_filtered_reader(
                Cursor::new(truncated_schema),
                Arc::clone(&ranges),
                vec![1],
                vec![0, 1],
                |fb| Ok::<_, io::Error>(BooleanArray::from(vec![true; fb.num_rows()])),
            )
            .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);

            // 3. Corrupt record batch message bytes -> fails closed
            let mut corrupt_rb = bytes.clone();
            let (rb_off, rb_size) = ranges[1];
            for b in &mut corrupt_rb[rb_off as usize + 8..rb_off as usize + 32.min(rb_size)] {
                *b ^= 0xAA;
            }
            let mut corrupt_reader = two_phase_filtered_reader(
                Cursor::new(corrupt_rb.as_slice()),
                Arc::clone(&ranges),
                vec![1],
                vec![0, 1, 2],
                |fb| Ok::<_, io::Error>(BooleanArray::from(vec![true; fb.num_rows()])),
            )
            .unwrap();
            assert!(corrupt_reader.next().unwrap().is_err());
            assert!(corrupt_reader.next().is_none());

            // 4. Schema message placed where RecordBatch is expected -> fails closed
            let wrong_header_ranges: Arc<[(u64, usize)]> = Arc::from(vec![ranges[0], ranges[0]]);
            let mut wrong_header_reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                wrong_header_ranges,
                vec![1],
                vec![0, 1],
                |fb| Ok::<_, io::Error>(BooleanArray::from(vec![true; fb.num_rows()])),
            )
            .unwrap();
            assert!(matches!(
                wrong_header_reader.next().unwrap().unwrap_err(),
                TwoPhaseReadError::Arrow(_)
            ));

            // 5. Merged range with >7 trailing bytes -> fails closed with Io(InvalidData)
            let merged_ranges: Arc<[(u64, usize)]> =
                Arc::from(vec![ranges[0], (ranges[1].0, ranges[1].1 + ranges[2].1)]);
            let mut merged_reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                merged_ranges,
                vec![1],
                vec![0, 1],
                |fb| Ok::<_, io::Error>(BooleanArray::from(vec![true; fb.num_rows()])),
            )
            .unwrap();
            assert!(matches!(
                merged_reader.next().unwrap().unwrap_err(),
                TwoPhaseReadError::Io(ref e) if e.kind() == io::ErrorKind::InvalidData
            ));

            // 6. Mismatched mask length -> Arrow error
            let mut bad_mask_reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                Arc::clone(&ranges),
                vec![1],
                vec![0, 1, 2],
                |_| Ok::<_, io::Error>(BooleanArray::from(vec![true, false])),
            )
            .unwrap();
            assert!(matches!(
                bad_mask_reader.next().unwrap().unwrap_err(),
                TwoPhaseReadError::Arrow(_)
            ));
            assert_eq!(bad_mask_reader.stats().phase2_decodes, 0);

            // 7. Predicate error propagates as Filter(E) without Phase 2 decode
            let mut filter_err_reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                Arc::clone(&ranges),
                vec![1],
                vec![0, 1, 2],
                |_| Err::<BooleanArray, _>("predicate boom"),
            )
            .unwrap();
            match filter_err_reader.next().unwrap().unwrap_err() {
                TwoPhaseReadError::Filter(msg) => assert_eq!(msg, "predicate boom"),
                other => panic!("expected Filter error, got {other:?}"),
            }
            assert_eq!(filter_err_reader.stats().phase2_decodes, 0);
            assert!(filter_err_reader.next().is_none());

            // 8. Invalid arguments rejected at open time
            let dummy = |fb: &RecordBatch| {
                Ok::<_, io::Error>(BooleanArray::from(vec![true; fb.num_rows()]))
            };
            assert_eq!(
                two_phase_filtered_reader(
                    Cursor::new(bytes.as_slice()),
                    Arc::from(vec![]),
                    vec![0],
                    vec![0],
                    dummy
                )
                .unwrap_err()
                .kind(),
                io::ErrorKind::InvalidData
            );
            assert_eq!(
                two_phase_filtered_reader(
                    Cursor::new(bytes.as_slice()),
                    Arc::clone(&ranges),
                    vec![],
                    vec![0],
                    dummy
                )
                .unwrap_err()
                .kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(
                two_phase_filtered_reader(
                    Cursor::new(bytes.as_slice()),
                    Arc::clone(&ranges),
                    vec![2, 1],
                    vec![0, 1, 2],
                    dummy
                )
                .unwrap_err()
                .kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(
                two_phase_filtered_reader(
                    Cursor::new(bytes.as_slice()),
                    Arc::clone(&ranges),
                    vec![1, 1],
                    vec![0, 1, 2],
                    dummy
                )
                .unwrap_err()
                .kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(
                two_phase_filtered_reader(
                    Cursor::new(bytes.as_slice()),
                    Arc::clone(&ranges),
                    vec![99],
                    vec![0, 1],
                    dummy
                )
                .unwrap_err()
                .kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(
                two_phase_filtered_reader(
                    Cursor::new(bytes.as_slice()),
                    Arc::clone(&ranges),
                    vec![0],
                    vec![2, 0],
                    dummy
                )
                .unwrap_err()
                .kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(
                two_phase_filtered_reader(
                    Cursor::new(bytes.as_slice()),
                    ranges,
                    vec![0],
                    vec![0, 99],
                    dummy
                )
                .unwrap_err()
                .kind(),
                io::ErrorKind::InvalidInput
            );
        }
    }
}

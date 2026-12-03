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
    ops::Range,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    vec::IntoIter,
};

#[cfg(test)]
use std::io::Take;

use arrow::{
    array::ArrayData,
    buffer::{BooleanBuffer, Buffer, MutableBuffer, NullBuffer},
};
use arrow_array::{
    Array, BooleanArray, RecordBatch, RecordBatchOptions, TimestampMillisecondArray, make_array,
};
use arrow_ipc::{
    MessageHeader, MetadataVersion,
    convert::{MessageBuffer, fb_to_schema},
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
/// when skipping large (~200–600 KiB) compressed record-batch bodies. Once a
/// streak of small messages proves the stream is dense with small batches,
/// `scan_complete_messages` adapts up to `MESSAGE_READ_BUFFER_BYTES`.
const MESSAGE_SCAN_BUFFER_BYTES: usize = 16 * 1024;
const SMALL_MESSAGE_SCAN_THRESHOLD_BYTES: usize = 64 * 1024;
const SMALL_MESSAGE_SCAN_UPGRADE_STREAK: usize = 4;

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
    has_dictionaries: bool,
}

pub(crate) type ForwardStreamReader = StreamReader<BufReader<MessageRangeReader<File>>>;

pub(crate) struct ForwardReaderLane {
    pub reader: ForwardStreamReader,
    pub record_batches: usize,
}

impl ForwardFilePlan {
    /// Returns the number of parallel reader lanes to open for this file.
    ///
    /// Streams with `DictionaryBatch` messages fall back to a single lane so
    /// dictionary replacements and delta updates are applied in exact IPC
    /// stream order relative to the record batches that reference them.
    pub(crate) fn reader_lane_count(&self, readers_per_file: usize) -> usize {
        if self.has_dictionaries {
            1
        } else {
            readers_per_file.clamp(1, self.record_batches)
        }
    }

    /// Opens independent virtual Arrow streams over striped record batches.
    /// Streams containing dictionary messages use a single sequential lane to
    /// preserve dictionary replacement and delta ordering semantics.
    pub(crate) fn open_lanes(
        self,
        readers_per_file: usize,
    ) -> Result<Vec<ForwardReaderLane>, io::Error> {
        let lane_count = self.reader_lane_count(readers_per_file);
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
                        BufReader::with_capacity(
                            schema_size.clamp(4096, MESSAGE_READ_BUFFER_BYTES),
                            MessageRangeReader::new(
                                file,
                                vec![(schema_offset as u64, schema_size)],
                            ),
                        ),
                        None,
                    ) {
                        Ok(reader) => reader,
                        Err(err) => {
                            error!("Invalid file detected, ignoring it: {path:?}; error = {err}");
                            invalid_files.push(path.clone());
                            continue;
                        }
                    };
                    let mut record_batches = 0usize;
                    let mut has_dictionaries = false;
                    for (header, _, _) in &messages {
                        match *header {
                            MessageHeader::RecordBatch => record_batches += 1,
                            MessageHeader::DictionaryBatch => has_dictionaries = true,
                            _ => {}
                        }
                    }
                    file_plans.push(ForwardFilePlan {
                        path: path.clone(),
                        schema: schema_reader.schema(),
                        messages,
                        record_batches,
                        has_dictionaries,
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
                        match (a_time, b_time) {
                            (Some(a_ts), Some(b_ts)) => a_ts > b_ts,
                            // Drain empty (0-row) or timestamp-less batches ahead of
                            // timestamped batches without accessing row 0 so schema
                            // validation and downstream error propagation are preserved.
                            (None, Some(_)) => true,
                            (Some(_), None) | (None, None) => false,
                        }
                    }
                    // Surface decoding errors through the iterator instead of silently
                    // dropping them with Iterator::flatten.
                    (Err(_), Ok(_)) => true,
                    (Ok(_), Err(_)) | (Err(_), Err(_)) => false,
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

fn get_timestamp_millis(batch: &RecordBatch, time_partition: Option<&str>) -> Option<i64> {
    if batch.num_rows() == 0 {
        return None;
    }
    match time_partition {
        Some(time_partition) => match batch.column_by_name(time_partition) {
            Some(column) => column
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .filter(|array| !array.is_empty())
                .map(|array| array.value(0))
                .or_else(|| get_default_timestamp_millis(batch)),
            None => get_default_timestamp_millis(batch),
        },
        None => get_default_timestamp_millis(batch),
    }
}

fn get_default_timestamp_millis(batch: &RecordBatch) -> Option<i64> {
    if batch.num_rows() == 0 || batch.num_columns() == 0 {
        return None;
    }
    match batch
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
    {
        // Ideally we expect the first column to be a timestamp (because we add the timestamp column first in the writer)
        Some(array) if !array.is_empty() => Some(array.value(0)),
        // In case the first column is not a timestamp, we fallback to look for default timestamp column across all columns
        _ => batch
            .column_by_name(DEFAULT_TIMESTAMP_KEY)
            .and_then(|column| column.as_any().downcast_ref::<TimestampMillisecondArray>())
            .filter(|array| !array.is_empty())
            .map(|array| array.value(0)),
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
        let mut this = Self {
            reader,
            ranges,
            next_index: usize::from(first.is_some()),
            current_offset,
            remaining,
            positioned: false,
            finished: first.is_none(),
        };
        if !this.finished {
            this.coalesce_forward();
        }
        this
    }

    /// Merges adjacent forward-contiguous ranges (`offset_i + size_i == offset_{i+1}`)
    /// into one continuous read span so an outer `BufReader` fills its full
    /// buffer in a single `read(2)` syscall instead of stopping at every IPC
    /// message boundary.
    fn coalesce_forward(&mut self) {
        while let Some(&(offset, size)) = self.ranges.get(self.next_index) {
            if size == 0 {
                self.next_index += 1;
                continue;
            }
            if let Some(end) = self.current_offset.checked_add(self.remaining as u64)
                && end == offset
                && let Some(combined) = self.remaining.checked_add(size)
            {
                self.remaining = combined;
                self.next_index += 1;
            } else {
                break;
            }
        }
    }

    fn advance(&mut self) {
        match self.ranges.get(self.next_index).copied() {
            Some((offset, size)) => {
                self.next_index += 1;
                self.current_offset = offset;
                self.remaining = size;
                self.positioned = false;
                self.coalesce_forward();
            }
            None => self.finished = true,
        }
    }

    /// When consecutive upcoming ranges lie immediately before the current
    /// range on disk (reverse-order staging reads) and multiple ranges fit in
    /// `buf`, reads the contiguous span in one `seek` + `read` directly into
    /// `buf` and reorders the message blocks in-place with zero extra memory.
    fn try_read_reverse_contiguous(&mut self, buf: &mut [u8]) -> io::Result<Option<usize>> {
        if self.remaining >= buf.len() {
            return Ok(None);
        }

        let mut lowest_offset = self.current_offset;
        let mut total = self.remaining;
        let mut end_index = self.next_index;
        let mut count = 1usize;

        while let Some(&(offset, size)) = self.ranges.get(end_index) {
            if size == 0 {
                end_index += 1;
                continue;
            }
            let Some(range_end) = offset.checked_add(size as u64) else {
                break;
            };
            if range_end != lowest_offset {
                break;
            }
            let Some(next_total) = total.checked_add(size) else {
                break;
            };
            if next_total > buf.len() {
                break;
            }
            lowest_offset = offset;
            total = next_total;
            end_index += 1;
            count += 1;
        }

        if count < 2 {
            return Ok(None);
        }

        self.positioned = false;
        self.reader.seek(SeekFrom::Start(lowest_offset))?;
        read_ipc_exact(&mut self.reader, &mut buf[..total])?;

        // `buf[..total]` now holds the ranges in ascending file-offset order:
        // `[range_{end-1}, ..., range_{next_index}, current_range]`.
        // Reversing each individual block and then reversing the whole slice
        // puts the blocks into `[current_range, range_{next_index}, ..., range_{end-1}]`
        // order while keeping every block's internal bytes intact.
        let mut pos = 0usize;
        for &(_, size) in self.ranges[self.next_index..end_index].iter().rev() {
            if size > 0 {
                buf[pos..pos + size].reverse();
                pos += size;
            }
        }
        buf[pos..pos + self.remaining].reverse();
        debug_assert_eq!(pos + self.remaining, total);
        buf[..total].reverse();

        self.next_index = end_index;
        self.remaining = 0;
        Ok(Some(total))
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

        if let Some(read) = self.try_read_reverse_contiguous(buf)? {
            return Ok(read);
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
    // before it reads again. Start at 16 KiB to bound discarded read-ahead on
    // large-message files, and grow to 256 KiB once consecutive small messages
    // show the file is dense with small batches.
    let mut scan_buf_bytes = MESSAGE_SCAN_BUFFER_BYTES;
    let mut reader = BufReader::with_capacity(scan_buf_bytes, reader);

    let mut offset: usize = 0;
    let mut messages = Vec::new();
    let mut saw_record_batch = false;
    let mut saw_retain_boundary = retain_from == 0;
    let mut message_count = 0usize;
    let mut small_streak = 0usize;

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
                    if size <= SMALL_MESSAGE_SCAN_THRESHOLD_BYTES {
                        small_streak += 1;
                    } else {
                        small_streak = 0;
                    }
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

                // Resize only when the buffer is already empty so zero buffered
                // bytes are discarded and no extra seek is needed.
                if reader.buffer().is_empty() {
                    let tail_remaining = file_len.saturating_sub(offset as u64);
                    if scan_buf_bytes < MESSAGE_READ_BUFFER_BYTES
                        && small_streak >= SMALL_MESSAGE_SCAN_UPGRADE_STREAK
                        && tail_remaining > MESSAGE_SCAN_BUFFER_BYTES as u64
                    {
                        scan_buf_bytes = MESSAGE_READ_BUFFER_BYTES;
                        reader = BufReader::with_capacity(scan_buf_bytes, reader.into_inner());
                    } else if scan_buf_bytes > MESSAGE_SCAN_BUFFER_BYTES
                        && small_streak == 0
                        && header == MessageHeader::RecordBatch
                    {
                        scan_buf_bytes = MESSAGE_SCAN_BUFFER_BYTES;
                        reader = BufReader::with_capacity(scan_buf_bytes, reader.into_inner());
                    }
                }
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
            schema_size.clamp(4096, MESSAGE_READ_BUFFER_BYTES),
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

/// For flat fields the IPC buffer ordinals are fixed by the file schema.
fn flat_buffer_layout(schema: &Schema) -> Option<Vec<Range<usize>>> {
    let mut next = 0;
    schema
        .fields()
        .iter()
        .map(|field| {
            let count = match field.data_type() {
                DataType::Null => 0,
                DataType::Boolean | DataType::FixedSizeBinary(_) => 2,
                ty if ty.is_primitive() => 2,
                DataType::Binary | DataType::LargeBinary | DataType::Utf8 | DataType::LargeUtf8 => {
                    3
                }
                _ => return None,
            };
            let start = next;
            next += count;
            Some(start..next)
        })
        .collect()
}

fn invalid_ipc(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

// Codec failures can surface as io::Error inside Arrow. All input to this
// decoder is in memory, so distinguish them from a short filesystem read.
fn ipc_decode_error(err: ArrowError) -> ArrowError {
    match err {
        ArrowError::IoError(_, _) => {
            ArrowError::IpcError(format!("IPC decompression failed: {err}"))
        }
        other => other,
    }
}

/// Narrow single-phase projections (`<= 50%` of columns) benefit from sparse
/// buffer reads above 64 KiB, whereas wide two-phase scans (`SELECT *`) use a
/// higher 256 KiB threshold to avoid per-column syscall overhead when batches match.
const NARROW_SPARSE_MIN_MESSAGE_BYTES: usize = 64 * 1024;
const WIDE_SPARSE_MIN_MESSAGE_BYTES: usize = 256 * 1024;

/// Framing and layout are validated against the original message before
/// reading body buffers. Nested schemas keep the full body for both phases.
struct BatchMessage {
    metadata: MessageBuffer,
    body_start: u64,
    full_body: Option<Buffer>,
}

impl BatchMessage {
    fn read<R: Read + Seek>(
        reader: &mut R,
        offset: u64,
        size: usize,
        schema: &Schema,
        sparse: bool,
        known_file_len: Option<u64>,
    ) -> Result<Self, ArrowError> {
        let raw = if sparse {
            let end = offset
                .checked_add(size as u64)
                .ok_or_else(|| invalid_ipc("IPC range overflow"))?;
            let file_len = match known_file_len {
                Some(len) => len,
                None => reader.seek(SeekFrom::End(0))?,
            };
            if file_len < end {
                return Err(invalid_ipc("Truncated IPC record batch range").into());
            }
            read_exact_range(reader, offset, size.min(8))?
        } else {
            read_exact_range(reader, offset, size)?
        };
        let (start, len) = ipc_metadata_range(&raw, size)?;
        let header_end = start + len;
        let body_start = offset
            .checked_add(header_end as u64)
            .ok_or_else(|| invalid_ipc("IPC offset overflow"))?;
        let metadata = MessageBuffer::try_new(if sparse {
            read_exact_range(reader, body_start - len as u64, len)?
        } else {
            raw.slice_with_length(start, len)
        })?;
        let message = metadata.as_ref();
        let rb = message.header_as_record_batch().ok_or_else(|| {
            ArrowError::IpcError(format!(
                "Expected IPC RecordBatch, got {:?}",
                message.header_type()
            ))
        })?;
        let body_len = usize::try_from(message.bodyLength())
            .map_err(|_| invalid_ipc("Invalid IPC body length"))?;
        let available = size - header_end;
        if body_len > available || available - body_len > 7 {
            return Err(invalid_ipc("IPC body length does not match its message range").into());
        }
        pre_validate_record_batch(schema, rb, message.version(), body_len)?;
        let full_body = (!sparse).then(|| raw.slice_with_length(header_end, body_len));
        Ok(Self {
            metadata,
            body_start,
            full_body,
        })
    }

    fn decode<R: Read + Seek>(
        &self,
        reader: &mut R,
        schema: &Arc<Schema>,
        layout: Option<&[Range<usize>]>,
        projection: &[usize],
    ) -> Result<(RecordBatch, Option<Buffer>), ArrowError> {
        let message = self.metadata.as_ref();
        let rb = message
            .header_as_record_batch()
            .expect("validated record batch");
        let version = message.version();
        if let Some(body) = &self.full_body {
            let batch = read_record_batch(
                body,
                rb,
                schema.clone(),
                &HashMap::new(),
                Some(projection),
                &version,
            )
            .map_err(ipc_decode_error)?;
            return Ok((batch, None));
        }

        // Rebuild the selected flat fields' nodes and buffer descriptors.
        // Arrow decodes this compact body with the original compression
        // metadata, including individually stored, uncompressed (-1) frames.
        let layout = layout.expect("sparse reads require a flat schema");
        let buffers = rb.buffers().expect("validated buffer vector");
        let nodes = rb.nodes().expect("validated field nodes");
        let mut selected_nodes = Vec::with_capacity(projection.len());
        let mut selected_buffers = Vec::new();
        let mut body = MutableBuffer::new(0);
        for &column in projection {
            selected_nodes.push(*nodes.get(column));
            for ordinal in layout[column].clone() {
                let buffer = buffers.get(ordinal);
                let len = buffer.length() as usize;
                let dest = body.len().next_multiple_of(8);
                let end = dest
                    .checked_add(len)
                    .ok_or_else(|| invalid_ipc("Projected IPC body overflow"))?;
                // Overlapping malformed descriptors must not amplify allocations.
                if end > message.bodyLength() as usize {
                    return Err(invalid_ipc("Projected buffers exceed original IPC body").into());
                }
                body.resize(end, 0);
                if len > 0 {
                    reader.seek(SeekFrom::Start(self.body_start + buffer.offset() as u64))?;
                    read_ipc_exact(reader, &mut body.as_slice_mut()[dest..])?;
                }
                selected_buffers.push(arrow_ipc::Buffer::new(dest as i64, len as i64));
            }
        }

        let mut fb = Default::default();
        let compression = rb.compression().map(|c| {
            arrow_ipc::BodyCompression::create(
                &mut fb,
                &arrow_ipc::BodyCompressionArgs {
                    codec: c.codec(),
                    method: c.method(),
                },
            )
        });
        let nodes = fb.create_vector(&selected_nodes);
        let buffers = fb.create_vector(&selected_buffers);
        let record = arrow_ipc::RecordBatch::create(
            &mut fb,
            &arrow_ipc::RecordBatchArgs {
                length: rb.length(),
                nodes: Some(nodes),
                buffers: Some(buffers),
                compression,
                ..Default::default()
            },
        );
        let header = arrow_ipc::Message::create(
            &mut fb,
            &arrow_ipc::MessageArgs {
                version,
                header_type: MessageHeader::RecordBatch,
                header: Some(record.as_union_value()),
                bodyLength: body.len() as i64,
                ..Default::default()
            },
        );
        arrow_ipc::finish_message_buffer(&mut fb, header);
        let header = root_as_message(fb.finished_data())
            .map_err(|e| ArrowError::ParseError(e.to_string()))?;
        let body = Buffer::from(body);
        let batch = read_record_batch(
            &body,
            header.header_as_record_batch().expect("built record batch"),
            Arc::new(schema.project(projection)?),
            &HashMap::new(),
            None,
            &version,
        )
        .map_err(ipc_decode_error)?;
        Ok((batch, Some(body)))
    }
}

#[derive(Debug)]
pub(crate) enum RangeBatchReader<R: Read + Seek> {
    Stream(Box<StreamReader<BufReader<MessageRangeReader<R>>>>),
    Projected {
        reader: R,
        schema: Arc<Schema>,
        ranges: Arc<[(u64, usize)]>,
        next: usize,
        layout: Vec<Range<usize>>,
        projection: Vec<usize>,
        file_len: u64,
        min_sparse_bytes: usize,
    },
}

impl<R: Read + Seek> RangeBatchReader<R> {
    pub(crate) fn try_new(
        mut reader: R,
        ranges: Arc<[(u64, usize)]>,
        projection: Option<Vec<usize>>,
        buffer_bytes: usize,
        known_schema: Option<Arc<Schema>>,
    ) -> io::Result<Self> {
        if let Some(columns) = &projection {
            let schema = match known_schema {
                Some(schema) => schema,
                None => {
                    let &(offset, size) = ranges
                        .first()
                        .ok_or_else(|| invalid_ipc("Missing IPC schema"))?;
                    if size > MAX_IPC_SCHEMA_MESSAGE_BYTES {
                        return Err(invalid_ipc("Oversize IPC schema"));
                    }
                    parse_schema_message(&read_exact_range(&mut reader, offset, size)?)?
                }
            };
            if columns.len().saturating_mul(2) <= schema.fields().len()
                && columns.len() < schema.fields().len()
                && columns.windows(2).all(|pair| pair[0] < pair[1])
                && columns.last().is_none_or(|&i| i < schema.fields().len())
                && let Some(layout) = flat_buffer_layout(&schema)
            {
                let file_len = reader.seek(SeekFrom::End(0))?;
                return Ok(Self::Projected {
                    reader,
                    schema,
                    ranges,
                    next: 1,
                    layout,
                    projection: columns.clone(),
                    file_len,
                    min_sparse_bytes: NARROW_SPARSE_MIN_MESSAGE_BYTES,
                });
            }
        }
        stream_reader_for_ranges(reader, ranges, projection, buffer_bytes)
            .map(|reader| Self::Stream(Box::new(reader)))
    }

    #[cfg(test)]
    fn with_min_sparse_bytes(mut self, threshold: usize) -> Self {
        if let Self::Projected {
            min_sparse_bytes, ..
        } = &mut self
        {
            *min_sparse_bytes = threshold;
        }
        self
    }
}

impl<R: Read + Seek> Iterator for RangeBatchReader<R> {
    type Item = Result<RecordBatch, ArrowError>;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Stream(reader) => reader.next(),
            Self::Projected {
                reader,
                schema,
                ranges,
                next,
                layout,
                projection,
                file_len,
                min_sparse_bytes,
            } => {
                let &(offset, size) = ranges.get(*next)?;
                let sparse = size >= *min_sparse_bytes;
                let batch =
                    BatchMessage::read(reader, offset, size, schema, sparse, Some(*file_len))
                        .and_then(|message| {
                            let (decoded, _) =
                                message.decode(reader, schema, Some(layout), projection)?;
                            if let Some(body) = &message.full_body {
                                detach_batch_from_raw(decoded, body)
                            } else {
                                Ok(decoded)
                            }
                        });
                *next = if batch.is_ok() {
                    *next + 1
                } else {
                    ranges.len()
                };
                Some(batch)
            }
        }
    }
}

/// Arrow IPC streaming continuation marker (`0xFFFFFFFF`).
const IPC_CONTINUATION_MARKER: [u8; 4] = [0xFF; 4];

/// Maximum byte length of a single IPC schema message (8-byte prefix + bounded
/// metadata + up to 7 bytes of alignment padding).
const MAX_IPC_SCHEMA_MESSAGE_BYTES: usize = 8 + MAX_IPC_METADATA_BYTES + 7;

/// Maximum recursion depth accepted when pre-validating nested Arrow IPC schema
/// FlatBuffers before invoking `arrow_ipc::convert::fb_to_schema`.
const MAX_IPC_SCHEMA_DEPTH: usize = 64;

/// Maximum byte size of a single IPC `RecordBatch` message buffered in memory
/// by [`TwoPhaseFilteredReader`]. Larger messages fall back to streaming
/// single-phase [`StreamReader`] without allocating a whole-message buffer.
pub(crate) const STAGING_TWO_PHASE_MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

/// Process-wide shared byte budget across all concurrent two-phase IPC readers
/// (all queries and all partitions). When acquiring `msg_size` bytes would
/// exceed this cap, the reader falls back to streaming single-phase
/// [`StreamReader`] instead of over-allocating.
#[allow(dead_code)] // Exposed for StagingDiskPartition diagnostics and tests.
pub(crate) const STAGING_TWO_PHASE_SHARED_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Default consecutive matching batch threshold before [`TwoPhaseFilteredReader`]
/// adaptively switches remaining ranges to single-phase [`StreamReader`].
pub(crate) const DEFAULT_ADAPTIVE_FALLBACK_CONSECUTIVE_MATCHES: usize = 4;

/// Lightweight non-blocking shared byte budget with RAII permits.
#[derive(Debug)]
pub(crate) struct SharedByteBudget {
    in_use: AtomicUsize,
    limit: usize,
}

impl SharedByteBudget {
    pub(crate) const fn new(limit: usize) -> Self {
        Self {
            in_use: AtomicUsize::new(0),
            limit,
        }
    }

    #[cfg(test)]
    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    pub(crate) fn in_use(&self) -> usize {
        self.in_use.load(Ordering::Acquire)
    }

    /// Attempts to reserve `bytes` from the shared budget without blocking.
    /// Returns `None` if `in_use + bytes > limit`.
    pub(crate) fn try_acquire(&self, bytes: usize) -> Option<SharedBytePermit<'_>> {
        let mut current = self.in_use.load(Ordering::Acquire);
        loop {
            let next = current.checked_add(bytes)?;
            if next > self.limit {
                return None;
            }
            match self.in_use.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(SharedBytePermit {
                        budget: self,
                        bytes,
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }
}

/// RAII permit releasing reserved bytes back to a [`SharedByteBudget`] on drop.
#[derive(Debug)]
pub(crate) struct SharedBytePermit<'a> {
    budget: &'a SharedByteBudget,
    bytes: usize,
}

impl Drop for SharedBytePermit<'_> {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.budget.in_use.fetch_sub(self.bytes, Ordering::Release);
        }
    }
}

static STAGING_TWO_PHASE_SHARED_BUDGET: SharedByteBudget =
    SharedByteBudget::new(STAGING_TWO_PHASE_SHARED_BUDGET_BYTES);

/// Returns bytes currently reserved in the process-wide two-phase IPC buffer
/// budget.
#[allow(dead_code)] // Exposed for diagnostics and tests.
pub(crate) fn staging_two_phase_shared_budget_in_use() -> usize {
    STAGING_TWO_PHASE_SHARED_BUDGET.in_use()
}

#[derive(Debug, Clone)]
enum BudgetHandle {
    Static(&'static SharedByteBudget),
    #[cfg(test)]
    Shared(Arc<SharedByteBudget>),
}

impl BudgetHandle {
    fn try_acquire(&self, bytes: usize) -> Option<SharedBytePermit<'_>> {
        match self {
            Self::Static(budget) => budget.try_acquire(bytes),
            #[cfg(test)]
            Self::Shared(budget) => budget.try_acquire(bytes),
        }
    }
}

/// Reason [`TwoPhaseFilteredReader`] switched (or requested switching) to
/// single-phase streaming [`StreamReader`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TwoPhaseFallbackReason {
    /// A single IPC message exceeded the per-message buffer cap.
    MessageTooLarge {
        message_bytes: usize,
        limit_bytes: usize,
    },
    /// The process-wide shared two-phase message buffer budget was exhausted.
    SharedBudgetExhausted { message_bytes: usize },
    /// Too many consecutive batches matched with zero skipped batches
    /// (non-selective / scattered-match query).
    AdaptiveConsecutiveMatches { consecutive_matches: usize },
}

/// Explicit step outcome from [`TwoPhaseFilteredReader::next_step`].
#[derive(Debug)]
#[allow(dead_code)] // Wired into StagingDiskPartition explicit fallback path and tests.
pub(crate) enum TwoPhaseStep {
    /// A filtered output batch ready to emit.
    Batch(RecordBatch),
    /// Two-phase reading stopped before `ranges[resume_range_index]`. The caller
    /// can hand [`TwoPhaseFilteredReader::remaining_ranges_with_schema`] directly
    /// to streaming [`StreamReader`] with zero dropped or duplicated rows.
    FallbackToSinglePhase {
        resume_range_index: usize,
        reason: TwoPhaseFallbackReason,
    },
    /// Stream exhausted or cancelled.
    Finished,
}

/// Error returned while iterating a [`TwoPhaseFilteredReader`].
#[derive(Debug)]
pub(crate) enum TwoPhaseReadError<E> {
    /// Physical I/O, short-read truncation, or IPC message framing/validation error.
    Io(io::Error),
    /// Arrow IPC decode, schema/layout validation, or row-filtering error.
    Arrow(ArrowError),
    /// Error returned by the caller's predicate callback.
    Filter(E),
}

impl<E> TwoPhaseReadError<E> {
    fn from_decode(error: ArrowError) -> Self {
        match error {
            ArrowError::IoError(_, err) => Self::Io(err),
            other => Self::Arrow(other),
        }
    }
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
pub(crate) struct TwoPhaseReadStats {
    pub(crate) messages_scanned: usize,
    pub(crate) batches_skipped_empty: usize,
    pub(crate) batches_skipped_zero_matches: usize,
    pub(crate) batches_all_matched: usize,
    pub(crate) batches_partially_matched: usize,
    pub(crate) phase2_decodes: usize,
    pub(crate) fell_back_to_single_phase: bool,
    pub(crate) fallback_reason: Option<TwoPhaseFallbackReason>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColumnSource {
    Filter(usize),
    Extra(usize),
}

enum TwoPhaseReaderSource<R: Read + Seek> {
    TwoPhase(R),
    SinglePhase(Box<RangeBatchReader<R>>),
    Exhausted,
}

impl<R: Read + Seek + fmt::Debug> fmt::Debug for TwoPhaseReaderSource<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TwoPhase(reader) => f.debug_tuple("TwoPhase").field(reader).finish(),
            Self::SinglePhase(reader) => f.debug_tuple("SinglePhase").field(reader).finish(),
            Self::Exhausted => f.write_str("Exhausted"),
        }
    }
}

type CancelCheck = Arc<dyn Fn() -> bool + Send + Sync>;

/// Two-phase filter-first Arrow IPC batch reader over pre-validated
/// non-dictionary `RecordBatch` message ranges.
///
/// `ranges[0]` must be the IPC `Schema` message and `ranges[1..]` must be
/// `RecordBatch` messages (in any order — forward, reversed, or partitioned).
/// For each message admitted under the per-message and shared byte budgets,
/// flat schemas read only the body buffers needed by each phase:
/// 1. Phase 1 decodes only `filter_indices` and calls `eval_filter`.
/// 2. If zero rows match, the buffer and budget permit are dropped immediately
///    with zero decompression of the remaining output columns.
/// 3. If all rows match, only `extra_indices = output_indices \ filter_indices`
///    are decoded and stitched in `output_indices` order, detaching any
///    uncompressed slices so the raw IPC message buffer is freed immediately.
/// 4. If a strict subset of rows match, only `extra_indices` are decoded,
///    columns are stitched in `output_indices` order, and
///    `arrow_select::filter::filter_record_batch` is applied.
///
/// If a message exceeds `max_message_bytes`, the process-wide shared budget is
/// exhausted, or `max_consecutive_matches_before_fallback` consecutive batches
/// match with zero skipped batches:
/// - [`Self::next_step`] yields [`TwoPhaseStep::FallbackToSinglePhase`] with the
///   exact `resume_range_index` so the caller can resume via `StreamReader`.
/// - [`Iterator::next`] seamlessly switches internally to streaming
///   [`StreamReader`] over `[schema_range, ranges[resume_range_index..]]` with
///   zero dropped or duplicated rows.
pub(crate) struct TwoPhaseFilteredReader<R: Read + Seek, F> {
    source: TwoPhaseReaderSource<R>,
    ranges: Arc<[(u64, usize)]>,
    next_range_idx: usize,
    file_schema: Arc<Schema>,
    filter_schema: Arc<Schema>,
    output_schema: Arc<Schema>,
    filter_indices: Vec<usize>,
    output_indices: Vec<usize>,
    extra_indices: Vec<usize>,
    stitch_plan: Vec<ColumnSource>,
    single_phase_indices: Vec<usize>,
    single_phase_filter_positions: Vec<usize>,
    single_phase_output_positions: Vec<usize>,
    flat_layout: Option<Vec<Range<usize>>>,
    eval_filter: F,
    max_message_bytes: usize,
    shared_budget: BudgetHandle,
    max_consecutive_matches_before_fallback: Option<usize>,
    consecutive_matching_batches: usize,
    pending_fallback: Option<(usize, TwoPhaseFallbackReason)>,
    is_cancelled: Option<CancelCheck>,
    failed: bool,
    handed_off: bool,
    cancelled: bool,
    stats: TwoPhaseReadStats,
}

impl<R: Read + Seek + fmt::Debug, F> fmt::Debug for TwoPhaseFilteredReader<R, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TwoPhaseFilteredReader")
            .field("source", &self.source)
            .field("range_count", &self.ranges.len())
            .field("next_range_idx", &self.next_range_idx)
            .field("file_schema", &self.file_schema)
            .field("output_schema", &self.output_schema)
            .field("filter_indices", &self.filter_indices)
            .field("output_indices", &self.output_indices)
            .field("extra_indices", &self.extra_indices)
            .field("max_message_bytes", &self.max_message_bytes)
            .field(
                "max_consecutive_matches_before_fallback",
                &self.max_consecutive_matches_before_fallback,
            )
            .field(
                "consecutive_matching_batches",
                &self.consecutive_matching_batches,
            )
            .field("has_cancel_check", &self.is_cancelled.is_some())
            .field("failed", &self.failed)
            .field("handed_off", &self.handed_off)
            .field("cancelled", &self.cancelled)
            .field("stats", &self.stats)
            .finish()
    }
}

#[allow(dead_code)] // Accessors and builders used by StagingDiskPartition and tests.
impl<R: Read + Seek, F> TwoPhaseFilteredReader<R, F> {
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

    /// Configures adaptive fallback after `max_consecutive_matches` consecutive
    /// matching batches (with zero skipped zero-match batches). Pass `None` or
    /// `0` to disable adaptive fallback.
    pub(crate) fn with_adaptive_fallback(
        mut self,
        max_consecutive_matches: impl Into<Option<usize>>,
    ) -> Self {
        self.max_consecutive_matches_before_fallback =
            max_consecutive_matches.into().filter(|&n| n > 0);
        self
    }

    /// Overrides the per-message buffer byte limit before falling back to
    /// streaming single-phase [`StreamReader`].
    pub(crate) fn with_max_message_bytes(mut self, max_message_bytes: usize) -> Self {
        self.max_message_bytes = max_message_bytes;
        self
    }

    /// Configures a cancellation predicate checked before reading each IPC
    /// message so zero-match runs stop immediately when cancelled.
    pub(crate) fn with_cancel_check<C>(mut self, is_cancelled: C) -> Self
    where
        C: Fn() -> bool + Send + Sync + 'static,
    {
        self.is_cancelled = Some(Arc::new(is_cancelled));
        self
    }

    /// Convenience wrapper around [`Self::with_cancel_check`] backed by an
    /// [`AtomicBool`].
    pub(crate) fn with_cancel_flag(self, cancelled: Arc<AtomicBool>) -> Self {
        self.with_cancel_check(move || cancelled.load(Ordering::Relaxed))
    }

    #[cfg(test)]
    pub(crate) fn with_shared_budget(mut self, budget: Arc<SharedByteBudget>) -> Self {
        self.shared_budget = BudgetHandle::Shared(budget);
        self
    }

    /// Builds `[schema_range, ranges[resume_range_index..]]` so a caller
    /// handling [`TwoPhaseStep::FallbackToSinglePhase`] can hand the unread
    /// messages directly to streaming [`StreamReader`].
    pub(crate) fn remaining_ranges_with_schema(
        &self,
        resume_range_index: usize,
    ) -> Arc<[(u64, usize)]> {
        let start = resume_range_index.max(1).min(self.ranges.len());
        let tail = &self.ranges[start..];
        let mut remaining = Vec::with_capacity(1 + tail.len());
        remaining.push(self.ranges[0]);
        remaining.extend_from_slice(tail);
        Arc::from(remaining)
    }

    fn check_cancelled(&mut self) -> bool {
        if self.cancelled {
            return true;
        }
        if let Some(check) = &self.is_cancelled
            && check()
        {
            self.cancelled = true;
            return true;
        }
        false
    }

    fn record_matching_batch(&mut self) {
        self.consecutive_matching_batches += 1;
        if let Some(threshold) = self.max_consecutive_matches_before_fallback
            && threshold > 0
            && self.stats.batches_skipped_zero_matches == 0
            && self.consecutive_matching_batches >= threshold
            && self.next_range_idx < self.ranges.len()
        {
            self.pending_fallback = Some((
                self.next_range_idx,
                TwoPhaseFallbackReason::AdaptiveConsecutiveMatches {
                    consecutive_matches: self.consecutive_matching_batches,
                },
            ));
        }
    }
}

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
        let (single_phase_indices, single_phase_filter_positions, single_phase_output_positions) =
            build_single_phase_plan(&filter_indices, &output_indices);

        Ok(Self {
            source: TwoPhaseReaderSource::TwoPhase(reader),
            ranges,
            next_range_idx: 1,
            flat_layout: flat_buffer_layout(&file_schema),
            file_schema,
            filter_schema,
            output_schema,
            filter_indices,
            output_indices,
            extra_indices,
            stitch_plan,
            single_phase_indices,
            single_phase_filter_positions,
            single_phase_output_positions,
            eval_filter,
            max_message_bytes: STAGING_TWO_PHASE_MAX_MESSAGE_BYTES,
            shared_budget: BudgetHandle::Static(&STAGING_TWO_PHASE_SHARED_BUDGET),
            max_consecutive_matches_before_fallback: None,
            consecutive_matching_batches: 0,
            pending_fallback: None,
            is_cancelled: None,
            failed: false,
            handed_off: false,
            cancelled: false,
            stats: TwoPhaseReadStats::default(),
        })
    }

    /// Advances the reader by one step, returning
    /// [`TwoPhaseStep::FallbackToSinglePhase`] if a message exceeds the buffer
    /// budget or adaptive fallback triggers so the caller can explicitly switch
    /// remaining ranges to [`StreamReader`].
    #[allow(dead_code)] // Explicit fallback API for StagingDiskPartition and tests.
    pub(crate) fn next_step(&mut self) -> Result<TwoPhaseStep, TwoPhaseReadError<E>> {
        if self.failed || self.handed_off || self.cancelled {
            return Ok(TwoPhaseStep::Finished);
        }
        match self.next_step_internal() {
            Ok(step @ TwoPhaseStep::FallbackToSinglePhase { .. }) => {
                self.handed_off = true;
                Ok(step)
            }
            Ok(step) => Ok(step),
            Err(err) => {
                self.failed = true;
                Err(err)
            }
        }
    }

    fn next_step_internal(&mut self) -> Result<TwoPhaseStep, TwoPhaseReadError<E>> {
        if matches!(self.source, TwoPhaseReaderSource::SinglePhase(_)) {
            return match self.next_single_phase_batch()? {
                Some(batch) => Ok(TwoPhaseStep::Batch(batch)),
                None => Ok(TwoPhaseStep::Finished),
            };
        }

        if self.check_cancelled() {
            return Ok(TwoPhaseStep::Finished);
        }

        if let Some((resume_range_index, reason)) = self.pending_fallback.take() {
            self.stats.fell_back_to_single_phase = true;
            self.stats.fallback_reason = Some(reason);
            return Ok(TwoPhaseStep::FallbackToSinglePhase {
                resume_range_index,
                reason,
            });
        }

        while let Some(&(offset, size)) = self.ranges.get(self.next_range_idx) {
            if self.check_cancelled() {
                return Ok(TwoPhaseStep::Finished);
            }

            let current_range_idx = self.next_range_idx;

            if size > self.max_message_bytes {
                let reason = TwoPhaseFallbackReason::MessageTooLarge {
                    message_bytes: size,
                    limit_bytes: self.max_message_bytes,
                };
                self.stats.fell_back_to_single_phase = true;
                self.stats.fallback_reason = Some(reason);
                return Ok(TwoPhaseStep::FallbackToSinglePhase {
                    resume_range_index: current_range_idx,
                    reason,
                });
            }

            // Admit the message before allocating its metadata or body buffers.
            // The permit covers both phases, including the whole-body fallback.
            let Some(_budget_permit) = self.shared_budget.try_acquire(size) else {
                let reason = TwoPhaseFallbackReason::SharedBudgetExhausted {
                    message_bytes: size,
                };
                self.stats.fell_back_to_single_phase = true;
                self.stats.fallback_reason = Some(reason);
                return Ok(TwoPhaseStep::FallbackToSinglePhase {
                    resume_range_index: current_range_idx,
                    reason,
                });
            };

            self.next_range_idx += 1;
            self.stats.messages_scanned += 1;

            let (output_batch, true_count, num_rows) = {
                let TwoPhaseReaderSource::TwoPhase(reader) = &mut self.source else {
                    return Ok(TwoPhaseStep::Finished);
                };
                let message = BatchMessage::read(
                    reader,
                    offset,
                    size,
                    &self.file_schema,
                    size >= WIDE_SPARSE_MIN_MESSAGE_BYTES
                        && self.flat_layout.is_some()
                        && self.filter_indices.len() < self.file_schema.fields().len()
                        && (self.output_indices.len().saturating_mul(2)
                            <= self.file_schema.fields().len()
                            || self.stats.batches_skipped_zero_matches > 0),
                    None,
                )
                .map_err(TwoPhaseReadError::from_decode)?;
                let (filter_batch, filter_sparse_body) = message
                    .decode(
                        reader,
                        &self.file_schema,
                        self.flat_layout.as_deref(),
                        &self.filter_indices,
                    )
                    .map_err(TwoPhaseReadError::from_decode)?;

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
                    self.consecutive_matching_batches = 0;
                    // No output buffers are decoded for a rejected batch.
                    continue;
                }

                let batch = if self.stitch_plan.is_empty() {
                    let options = RecordBatchOptions::new().with_row_count(Some(true_count));
                    RecordBatch::try_new_with_options(
                        Arc::clone(&self.output_schema),
                        Vec::new(),
                        &options,
                    )
                    .map_err(TwoPhaseReadError::Arrow)?
                } else {
                    // Phase 2: decompress and decode ONLY `extra_indices`.
                    let extra_batch = if self.extra_indices.is_empty() {
                        None
                    } else {
                        self.stats.phase2_decodes += 1;
                        Some(
                            message
                                .decode(
                                    reader,
                                    &self.file_schema,
                                    self.flat_layout.as_deref(),
                                    &self.extra_indices,
                                )
                                .map_err(TwoPhaseReadError::from_decode)?
                                .0,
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

                    // Ensure emitted arrays never retain a reference to the whole
                    // raw IPC message `Buffer` (or a sparse filter body holding
                    // dropped filter-only columns) after `_budget_permit` is released.
                    let result = if true_count == num_rows {
                        combined
                    } else {
                        filter_record_batch(&combined, &mask).map_err(TwoPhaseReadError::Arrow)?
                    };
                    if let Some(body) = &message.full_body {
                        detach_batch_from_raw(result, body).map_err(TwoPhaseReadError::Arrow)?
                    } else if let Some(body) = &filter_sparse_body
                        && self.filter_indices.len()
                            > self
                                .output_indices
                                .len()
                                .saturating_sub(self.extra_indices.len())
                    {
                        detach_batch_from_raw(result, body).map_err(TwoPhaseReadError::Arrow)?
                    } else {
                        result
                    }
                };

                (batch, true_count, num_rows)
            };
            drop(_budget_permit);

            if true_count == num_rows {
                self.stats.batches_all_matched += 1;
            } else {
                self.stats.batches_partially_matched += 1;
            }
            self.record_matching_batch();
            return Ok(TwoPhaseStep::Batch(output_batch));
        }

        Ok(TwoPhaseStep::Finished)
    }

    fn switch_to_single_phase(
        &mut self,
        resume_range_index: usize,
    ) -> Result<(), TwoPhaseReadError<E>> {
        let remaining_ranges = self.remaining_ranges_with_schema(resume_range_index);
        let projection = if self.single_phase_indices.len() == self.file_schema.fields().len() {
            // Full schema needed (e.g., SELECT *): pass `projection = None` to
            // avoid projection overhead in Arrow's streaming reader.
            None
        } else {
            Some(self.single_phase_indices.clone())
        };

        let raw_reader = match std::mem::replace(&mut self.source, TwoPhaseReaderSource::Exhausted)
        {
            TwoPhaseReaderSource::TwoPhase(reader) => reader,
            other => {
                self.source = other;
                return Ok(());
            }
        };

        let stream_reader = RangeBatchReader::try_new(
            raw_reader,
            remaining_ranges,
            projection,
            MESSAGE_READ_BUFFER_BYTES,
            Some(self.file_schema.clone()),
        )
        .map_err(TwoPhaseReadError::Io)?;
        self.source = TwoPhaseReaderSource::SinglePhase(Box::new(stream_reader));
        Ok(())
    }

    fn next_single_phase_batch(&mut self) -> Result<Option<RecordBatch>, TwoPhaseReadError<E>> {
        loop {
            if self.check_cancelled() {
                return Ok(None);
            }
            let next = match &mut self.source {
                TwoPhaseReaderSource::SinglePhase(reader) => reader.next(),
                _ => return Ok(None),
            };
            let Some(batch_res) = next else {
                self.source = TwoPhaseReaderSource::Exhausted;
                return Ok(None);
            };
            self.stats.messages_scanned += 1;
            let batch = batch_res.map_err(TwoPhaseReadError::from_decode)?;

            let num_rows = batch.num_rows();
            if num_rows == 0 {
                self.stats.batches_skipped_empty += 1;
                continue;
            }

            let mask = if self.single_phase_filter_positions.len() == batch.num_columns()
                && self
                    .single_phase_filter_positions
                    .iter()
                    .enumerate()
                    .all(|(i, &pos)| i == pos)
            {
                (self.eval_filter)(&batch).map_err(TwoPhaseReadError::Filter)?
            } else {
                let filter_batch = batch
                    .project(&self.single_phase_filter_positions)
                    .map_err(TwoPhaseReadError::Arrow)?;
                (self.eval_filter)(&filter_batch).map_err(TwoPhaseReadError::Filter)?
            };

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
                continue;
            }

            if self.output_indices.is_empty() {
                if true_count == num_rows {
                    self.stats.batches_all_matched += 1;
                } else {
                    self.stats.batches_partially_matched += 1;
                }
                let options = RecordBatchOptions::new().with_row_count(Some(true_count));
                let empty_out = RecordBatch::try_new_with_options(
                    Arc::clone(&self.output_schema),
                    Vec::new(),
                    &options,
                )
                .map_err(TwoPhaseReadError::Arrow)?;
                return Ok(Some(empty_out));
            }

            let out_batch = if self.single_phase_output_positions.len() == batch.num_columns()
                && self
                    .single_phase_output_positions
                    .iter()
                    .enumerate()
                    .all(|(i, &pos)| i == pos)
            {
                batch
            } else {
                batch
                    .project(&self.single_phase_output_positions)
                    .map_err(TwoPhaseReadError::Arrow)?
            };

            if true_count == num_rows {
                self.stats.batches_all_matched += 1;
                return Ok(Some(out_batch));
            }

            self.stats.batches_partially_matched += 1;
            let filtered =
                filter_record_batch(&out_batch, &mask).map_err(TwoPhaseReadError::Arrow)?;
            return Ok(Some(filtered));
        }
    }
}

impl<R, F, E> Iterator for TwoPhaseFilteredReader<R, F>
where
    R: Read + Seek,
    F: FnMut(&RecordBatch) -> Result<BooleanArray, E>,
{
    type Item = Result<RecordBatch, TwoPhaseReadError<E>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed || self.handed_off || self.cancelled {
            return None;
        }
        loop {
            match self.next_step_internal() {
                Ok(TwoPhaseStep::Batch(batch)) => return Some(Ok(batch)),
                Ok(TwoPhaseStep::Finished) => return None,
                Ok(TwoPhaseStep::FallbackToSinglePhase {
                    resume_range_index, ..
                }) => {
                    if let Err(err) = self.switch_to_single_phase(resume_range_index) {
                        self.failed = true;
                        return Some(Err(err));
                    }
                }
                Err(err) => {
                    self.failed = true;
                    return Some(Err(err));
                }
            }
        }
    }
}

/// Builds a two-phase filter-first Arrow IPC reader over pre-validated
/// non-dictionary message ranges (`ranges[0]` = schema, `ranges[1..]` = record
/// batches).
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

/// Copies any buffer in `batch` whose underlying allocation or slice points
/// into `raw` (including sliced buffers with `ptr_offset() > 0`, sliced
/// `NullBuffer` / `BooleanArray` bitmaps with bit `offset > 0`, and empty
/// slices pinning the raw message allocation) so the parent raw IPC buffer is
/// released immediately.
fn detach_batch_from_raw(batch: RecordBatch, raw: &Buffer) -> Result<RecordBatch, ArrowError> {
    if batch.num_columns() == 0 || (raw.capacity() == 0 && raw.is_empty()) {
        return Ok(batch);
    }
    let raw_base = raw.data_ptr().as_ptr() as usize;
    let raw_span = raw
        .capacity()
        .max(raw.ptr_offset().saturating_add(raw.len()));
    let raw_end = raw_base.saturating_add(raw_span);

    let needs_detach = batch
        .columns()
        .iter()
        .any(|col| array_data_references_raw(&col.to_data(), raw_base, raw_end));
    if !needs_detach {
        return Ok(batch);
    }

    let schema = batch.schema();
    let num_rows = batch.num_rows();
    let mut columns = Vec::with_capacity(batch.num_columns());
    for col in batch.columns() {
        let data = col.to_data();
        if array_data_references_raw(&data, raw_base, raw_end) {
            columns.push(make_array(detach_array_data(data, raw_base, raw_end)?));
        } else {
            columns.push(Arc::clone(col));
        }
    }
    RecordBatch::try_new_with_options(
        schema,
        columns,
        &RecordBatchOptions::new().with_row_count(Some(num_rows)),
    )
}

fn buffer_references_raw(buf: &Buffer, raw_base: usize, raw_end: usize) -> bool {
    let data_addr = buf.data_ptr().as_ptr() as usize;
    if data_addr == raw_base {
        return true;
    }
    let ptr_addr = buf.as_ptr() as usize;
    raw_base < raw_end
        && ((data_addr >= raw_base && data_addr < raw_end)
            || (ptr_addr >= raw_base && ptr_addr < raw_end))
}

fn array_data_references_raw(data: &ArrayData, raw_base: usize, raw_end: usize) -> bool {
    if data
        .buffers()
        .iter()
        .any(|buf| buffer_references_raw(buf, raw_base, raw_end))
    {
        return true;
    }
    if let Some(nulls) = data.nulls()
        && buffer_references_raw(nulls.buffer(), raw_base, raw_end)
    {
        return true;
    }
    data.child_data()
        .iter()
        .any(|child| array_data_references_raw(child, raw_base, raw_end))
}

fn copy_detached(slice: &[u8]) -> Buffer {
    if slice.is_empty() {
        Buffer::from(&[] as &[u8])
    } else {
        Buffer::from_slice_ref(slice)
    }
}

fn detach_buffer(buf: &Buffer, raw_base: usize, raw_end: usize) -> Buffer {
    if !buffer_references_raw(buf, raw_base, raw_end) {
        buf.clone()
    } else {
        copy_detached(buf.as_slice())
    }
}

fn detach_array_data(
    data: ArrayData,
    raw_base: usize,
    raw_end: usize,
) -> Result<ArrayData, ArrowError> {
    let nulls = data.nulls().map(|nulls| {
        if buffer_references_raw(nulls.buffer(), raw_base, raw_end) {
            let sliced = nulls.inner().sliced();
            let detached = copy_detached(sliced.as_slice());
            NullBuffer::new(BooleanBuffer::new(detached, 0, nulls.len()))
        } else {
            nulls.clone()
        }
    });
    let children = data
        .child_data()
        .iter()
        .map(|child| {
            if array_data_references_raw(child, raw_base, raw_end) {
                detach_array_data(child.clone(), raw_base, raw_end)
            } else {
                Ok(child.clone())
            }
        })
        .collect::<Result<Vec<_>, _>>()?;

    if matches!(data.data_type(), DataType::Boolean)
        && data.offset() > 0
        && data
            .buffers()
            .first()
            .is_some_and(|buf| buffer_references_raw(buf, raw_base, raw_end))
    {
        let sliced =
            BooleanBuffer::new(data.buffers()[0].clone(), data.offset(), data.len()).sliced();
        let detached = copy_detached(sliced.as_slice());
        return data
            .into_builder()
            .offset(0)
            .buffers(vec![detached])
            .nulls(nulls)
            .child_data(children)
            .build();
    }

    let buffers: Vec<Buffer> = data
        .buffers()
        .iter()
        .map(|buf| detach_buffer(buf, raw_base, raw_end))
        .collect();

    data.into_builder()
        .buffers(buffers)
        .nulls(nulls)
        .child_data(children)
        .build()
}

/// Computes the sorted union `filter_indices U output_indices` along with the
/// positions of `filter_indices` and `output_indices` inside that union for
/// single-phase streaming fallback.
fn build_single_phase_plan(
    filter_indices: &[usize],
    output_indices: &[usize],
) -> (Vec<usize>, Vec<usize>, Vec<usize>) {
    let mut union = Vec::with_capacity(filter_indices.len() + output_indices.len());
    let mut filter_pos = Vec::with_capacity(filter_indices.len());
    let mut output_pos = Vec::with_capacity(output_indices.len());
    let (mut fi, mut oi) = (0usize, 0usize);

    while fi < filter_indices.len() || oi < output_indices.len() {
        let next_pos = union.len();
        match (filter_indices.get(fi), output_indices.get(oi)) {
            (Some(&f), Some(&o)) if f == o => {
                union.push(f);
                filter_pos.push(next_pos);
                output_pos.push(next_pos);
                fi += 1;
                oi += 1;
            }
            (Some(&f), Some(&o)) if f < o => {
                union.push(f);
                filter_pos.push(next_pos);
                fi += 1;
            }
            (Some(_), Some(&o)) => {
                union.push(o);
                output_pos.push(next_pos);
                oi += 1;
            }
            (Some(&f), None) => {
                union.push(f);
                filter_pos.push(next_pos);
                fi += 1;
            }
            (None, Some(&o)) => {
                union.push(o);
                output_pos.push(next_pos);
                oi += 1;
            }
            (None, None) => break,
        }
    }

    (union, filter_pos, output_pos)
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
    read_ipc_exact(reader, buf.as_slice_mut())?;
    Ok(Buffer::from(buf))
}

fn read_ipc_exact(reader: &mut impl Read, slice: &mut [u8]) -> io::Result<()> {
    let mut read_total = 0;
    while read_total < slice.len() {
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
    Ok(())
}

/// Parses the length prefix of one framed Arrow IPC message, handling both the
/// standard `0xFFFFFFFF` continuation marker and the legacy 4-byte prefix
/// identically to `arrow_ipc::reader::StreamReader`.
fn parse_ipc_message_prefix(bytes: &[u8]) -> io::Result<(usize, usize)> {
    ipc_metadata_range(bytes, bytes.len())
}

fn ipc_metadata_range(bytes: &[u8], message_size: usize) -> io::Result<(usize, usize)> {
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
    if meta_end > message_size {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "Arrow IPC metadata boundary {meta_end} exceeds declared message range length {message_size}"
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
    validate_ipc_schema(ipc_schema)?;
    Ok(Arc::new(fb_to_schema(ipc_schema)))
}

/// Validates an Arrow IPC FlatBuffer `Schema` header (endianness, field types,
/// metadata ranges, and child cardinalities) before passing it to
/// `arrow_ipc::convert::fb_to_schema`, preventing panics on corrupt schemas.
fn validate_ipc_schema(ipc_schema: arrow_ipc::Schema<'_>) -> io::Result<()> {
    let fields = ipc_schema.fields().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "Arrow IPC schema header missing fields vector",
        )
    })?;
    if !ipc_schema.endianness().equals_to_target_endianness() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Arrow IPC schema endianness does not match target platform",
        ));
    }
    let is_big_endian = ipc_schema.endianness() == arrow_ipc::Endianness::Big;
    for i in 0..fields.len() {
        validate_ipc_field(fields.get(i), is_big_endian, 0)?;
    }
    Ok(())
}

fn validate_ipc_int(int: arrow_ipc::Int<'_>, context: &str) -> io::Result<()> {
    match (int.bitWidth(), int.is_signed()) {
        (8 | 16 | 32 | 64, true | false) => Ok(()),
        (width, signed) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Unsupported Arrow IPC {context} int width={width} signed={signed}"),
        )),
    }
}

fn validate_ipc_field(
    field: arrow_ipc::Field<'_>,
    is_big_endian: bool,
    depth: usize,
) -> io::Result<()> {
    if depth > MAX_IPC_SCHEMA_DEPTH {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Arrow IPC schema nesting depth exceeds maximum {MAX_IPC_SCHEMA_DEPTH}"),
        ));
    }

    if let Some(dict) = field.dictionary() {
        let index_type = dict.indexType().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "Arrow IPC dictionary field missing indexType",
            )
        })?;
        validate_ipc_int(index_type, "dictionary index")?;
    }

    match field.type_type() {
        arrow_ipc::Type::Null
        | arrow_ipc::Type::Bool
        | arrow_ipc::Type::Binary
        | arrow_ipc::Type::BinaryView
        | arrow_ipc::Type::LargeBinary
        | arrow_ipc::Type::Utf8
        | arrow_ipc::Type::Utf8View
        | arrow_ipc::Type::LargeUtf8 => Ok(()),
        arrow_ipc::Type::Int => {
            let int = field.type_as_int().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC Int field missing Int metadata",
                )
            })?;
            validate_ipc_int(int, "field")
        }
        arrow_ipc::Type::FixedSizeBinary => {
            let fsb = field.type_as_fixed_size_binary().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC FixedSizeBinary field missing metadata",
                )
            })?;
            if fsb.byteWidth() < 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "Arrow IPC FixedSizeBinary has negative byteWidth {}",
                        fsb.byteWidth()
                    ),
                ));
            }
            Ok(())
        }
        arrow_ipc::Type::FloatingPoint => {
            let fp = field.type_as_floating_point().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC FloatingPoint field missing metadata",
                )
            })?;
            match fp.precision() {
                arrow_ipc::Precision::HALF
                | arrow_ipc::Precision::SINGLE
                | arrow_ipc::Precision::DOUBLE => Ok(()),
                other => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Unsupported Arrow IPC FloatingPoint precision {other:?}"),
                )),
            }
        }
        arrow_ipc::Type::Date => {
            let date = field.type_as_date().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC Date field missing metadata",
                )
            })?;
            match date.unit() {
                arrow_ipc::DateUnit::DAY | arrow_ipc::DateUnit::MILLISECOND => Ok(()),
                other => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Unsupported Arrow IPC Date unit {other:?}"),
                )),
            }
        }
        arrow_ipc::Type::Time => {
            let time = field.type_as_time().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC Time field missing metadata",
                )
            })?;
            match (time.bitWidth(), time.unit()) {
                (32, arrow_ipc::TimeUnit::SECOND | arrow_ipc::TimeUnit::MILLISECOND)
                | (64, arrow_ipc::TimeUnit::MICROSECOND | arrow_ipc::TimeUnit::NANOSECOND) => {
                    Ok(())
                }
                (width, unit) => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Unsupported Arrow IPC Time bitWidth={width} unit={unit:?}"),
                )),
            }
        }
        arrow_ipc::Type::Timestamp => {
            let ts = field.type_as_timestamp().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC Timestamp field missing metadata",
                )
            })?;
            match ts.unit() {
                arrow_ipc::TimeUnit::SECOND
                | arrow_ipc::TimeUnit::MILLISECOND
                | arrow_ipc::TimeUnit::MICROSECOND
                | arrow_ipc::TimeUnit::NANOSECOND => Ok(()),
                other => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Unsupported Arrow IPC Timestamp unit {other:?}"),
                )),
            }
        }
        arrow_ipc::Type::Interval => {
            let interval = field.type_as_interval().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC Interval field missing metadata",
                )
            })?;
            match interval.unit() {
                arrow_ipc::IntervalUnit::YEAR_MONTH
                | arrow_ipc::IntervalUnit::DAY_TIME
                | arrow_ipc::IntervalUnit::MONTH_DAY_NANO => Ok(()),
                other => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Unsupported Arrow IPC Interval unit {other:?}"),
                )),
            }
        }
        arrow_ipc::Type::Duration => {
            let duration = field.type_as_duration().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC Duration field missing metadata",
                )
            })?;
            match duration.unit() {
                arrow_ipc::TimeUnit::SECOND
                | arrow_ipc::TimeUnit::MILLISECOND
                | arrow_ipc::TimeUnit::MICROSECOND
                | arrow_ipc::TimeUnit::NANOSECOND => Ok(()),
                other => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Unsupported Arrow IPC Duration unit {other:?}"),
                )),
            }
        }
        arrow_ipc::Type::Decimal => {
            if is_big_endian {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Big-endian Arrow IPC Decimal fields are unsupported",
                ));
            }
            let dec = field.type_as_decimal().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC Decimal field missing metadata",
                )
            })?;
            if !matches!(dec.bitWidth(), 32 | 64 | 128 | 256) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Unsupported Arrow IPC Decimal bitWidth {}", dec.bitWidth()),
                ));
            }
            if u8::try_from(dec.precision()).is_err() || i8::try_from(dec.scale()).is_err() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "Arrow IPC Decimal precision={} scale={} out of range",
                        dec.precision(),
                        dec.scale()
                    ),
                ));
            }
            Ok(())
        }
        arrow_ipc::Type::List
        | arrow_ipc::Type::LargeList
        | arrow_ipc::Type::ListView
        | arrow_ipc::Type::LargeListView => {
            let children = field.children().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Arrow IPC {:?} field missing children", field.type_type()),
                )
            })?;
            if children.len() != 1 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "Arrow IPC {:?} field must have exactly 1 child, found {}",
                        field.type_type(),
                        children.len()
                    ),
                ));
            }
            validate_ipc_field(children.get(0), is_big_endian, depth + 1)
        }
        arrow_ipc::Type::FixedSizeList => {
            let fsl = field.type_as_fixed_size_list().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC FixedSizeList field missing metadata",
                )
            })?;
            if fsl.listSize() < 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "Arrow IPC FixedSizeList has negative listSize {}",
                        fsl.listSize()
                    ),
                ));
            }
            let children = field.children().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC FixedSizeList field missing children",
                )
            })?;
            if children.len() != 1 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "Arrow IPC FixedSizeList must have exactly 1 child, found {}",
                        children.len()
                    ),
                ));
            }
            validate_ipc_field(children.get(0), is_big_endian, depth + 1)
        }
        arrow_ipc::Type::Struct_ => {
            if let Some(children) = field.children() {
                for i in 0..children.len() {
                    validate_ipc_field(children.get(i), is_big_endian, depth + 1)?;
                }
            }
            Ok(())
        }
        arrow_ipc::Type::RunEndEncoded => {
            let children = field.children().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC RunEndEncoded field missing children",
                )
            })?;
            if children.len() != 2 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "Arrow IPC RunEndEncoded must have exactly 2 children, found {}",
                        children.len()
                    ),
                ));
            }
            validate_ipc_field(children.get(0), is_big_endian, depth + 1)?;
            validate_ipc_field(children.get(1), is_big_endian, depth + 1)
        }
        arrow_ipc::Type::Map => {
            if field.type_as_map().is_none() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC Map field missing metadata",
                ));
            }
            let children = field.children().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC Map field missing children",
                )
            })?;
            if children.len() != 1 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "Arrow IPC Map must have exactly 1 child, found {}",
                        children.len()
                    ),
                ));
            }
            validate_ipc_field(children.get(0), is_big_endian, depth + 1)
        }
        arrow_ipc::Type::Union => {
            let union = field.type_as_union().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Arrow IPC Union field missing metadata",
                )
            })?;
            if !matches!(
                union.mode(),
                arrow_ipc::UnionMode::Dense | arrow_ipc::UnionMode::Sparse
            ) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Unsupported Arrow IPC Union mode {:?}", union.mode()),
                ));
            }
            let child_count = field.children().map_or(0, |children| children.len());
            if let Some(children) = field.children() {
                for i in 0..children.len() {
                    validate_ipc_field(children.get(i), is_big_endian, depth + 1)?;
                }
            }
            match union.typeIds() {
                None => {
                    if child_count > 128 {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "Arrow IPC Union has {child_count} children, exceeding max 128"
                            ),
                        ));
                    }
                }
                Some(ids) => {
                    if ids.len() != child_count {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "Arrow IPC Union typeIds length {} != children length {child_count}",
                                ids.len()
                            ),
                        ));
                    }
                    let mut seen = 0u128;
                    for raw_id in ids.iter() {
                        let Ok(type_id) = i8::try_from(raw_id) else {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!("Arrow IPC Union typeId {raw_id} out of i8 range"),
                            ));
                        };
                        if type_id < 0 {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!("Arrow IPC Union typeId {type_id} must be non-negative"),
                            ));
                        }
                        let mask = 1u128 << (type_id as u32);
                        if seen & mask != 0 {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!("Duplicate Arrow IPC Union typeId {type_id}"),
                            ));
                        }
                        seen |= mask;
                    }
                }
            }
            Ok(())
        }
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Unsupported Arrow IPC field type {other:?}"),
        )),
    }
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

/// Pre-validates a FlatBuffer `RecordBatch` header's field-node descriptors,
/// buffer bounds against `body_len`, and variadic/layout counts against
/// `schema` BEFORE calling `arrow_ipc::reader::read_record_batch`.
///
/// Any descriptor or layout violation fails closed with
/// `io::ErrorKind::InvalidData` instead of panicking inside Arrow IPC decoding.
pub(crate) fn pre_validate_record_batch(
    schema: &Schema,
    rb: arrow_ipc::RecordBatch<'_>,
    version: MetadataVersion,
    body_len: usize,
) -> io::Result<()> {
    if usize::try_from(rb.length()).is_err() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Invalid Arrow IPC record batch row count {}", rb.length()),
        ));
    }
    let nodes = rb.nodes().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "Unable to get field nodes from IPC RecordBatch",
        )
    })?;
    let buffers = rb.buffers().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "Unable to get buffers from IPC RecordBatch",
        )
    })?;

    for (idx, node) in nodes.iter().enumerate() {
        let length = node.length();
        let null_count = node.null_count();
        if length < 0 || usize::try_from(length).is_err() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("IPC RecordBatch FieldNode[{idx}] has invalid length {length}"),
            ));
        }
        if null_count < 0 || usize::try_from(null_count).is_err() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("IPC RecordBatch FieldNode[{idx}] has invalid null_count {null_count}"),
            ));
        }
        if null_count > length {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "IPC RecordBatch FieldNode[{idx}] has null_count {null_count} > length {length}"
                ),
            ));
        }
    }

    let body_len_u64 = body_len as u64;
    for (idx, buf) in buffers.iter().enumerate() {
        let offset = buf.offset();
        let length = buf.length();
        if offset < 0 || usize::try_from(offset).is_err() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("IPC RecordBatch Buffer[{idx}] has invalid offset {offset}"),
            ));
        }
        if length < 0 || usize::try_from(length).is_err() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("IPC RecordBatch Buffer[{idx}] has invalid length {length}"),
            ));
        }
        let end = (offset as u64).checked_add(length as u64).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("IPC RecordBatch Buffer[{idx}] offset + length overflow"),
            )
        })?;
        if end > body_len_u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "IPC RecordBatch Buffer[{idx}] range {offset}..{end} exceeds body length {body_len}"
                ),
            ));
        }
    }

    let mut validator = RecordBatchLayoutValidator {
        rb,
        version,
        uncompressed: rb.compression().is_none(),
        variadic_counts: rb.variadicBufferCounts().into_iter().flatten().collect(),
        node_idx: 0,
        buffer_idx: 0,
    };
    for field in schema.fields() {
        validator.validate_field(field)?;
    }
    if !validator.variadic_counts.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Unexpected extra variadicBufferCounts entries in IPC RecordBatch",
        ));
    }
    Ok(())
}

struct RecordBatchLayoutValidator<'a> {
    rb: arrow_ipc::RecordBatch<'a>,
    version: MetadataVersion,
    uncompressed: bool,
    variadic_counts: VecDeque<i64>,
    node_idx: usize,
    buffer_idx: usize,
}

impl<'a> RecordBatchLayoutValidator<'a> {
    fn take_node(&mut self) -> io::Result<(usize, usize)> {
        let nodes = self.rb.nodes().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "Unable to get field nodes from IPC RecordBatch",
            )
        })?;
        let pos = self.node_idx;
        if pos >= nodes.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "IPC RecordBatch has {} field nodes, expected at least {}",
                    nodes.len(),
                    pos + 1
                ),
            ));
        }
        self.node_idx = pos
            .checked_add(1)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "IPC node count overflow"))?;
        let node = nodes.get(pos);
        Ok((node.length() as usize, node.null_count() as usize))
    }

    fn take_buffers(&mut self, count: usize) -> io::Result<usize> {
        let buffers = self.rb.buffers().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "Unable to get buffers from IPC RecordBatch",
            )
        })?;
        let start = self.buffer_idx;
        let end = start.checked_add(count).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "IPC buffer count overflow")
        })?;
        if end > buffers.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "IPC RecordBatch has {} buffers, expected at least {end}",
                    buffers.len()
                ),
            ));
        }
        self.buffer_idx = end;
        Ok(start)
    }

    fn buffer_len(&self, idx: usize) -> usize {
        self.rb
            .buffers()
            .expect("buffers validated in pre_validate_record_batch")
            .get(idx)
            .length() as usize
    }

    fn validate_field(&mut self, field: &Field) -> io::Result<()> {
        let (node_len, node_nulls) = self.take_node()?;

        match field.data_type() {
            DataType::Utf8 | DataType::Binary | DataType::LargeBinary | DataType::LargeUtf8 => {
                self.take_buffers(3)?;
            }
            DataType::Utf8View | DataType::BinaryView => {
                let count = self.variadic_counts.pop_front().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Missing variadic count for {} column", field.data_type()),
                    )
                })?;
                let count = usize::try_from(count).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "Invalid negative variadic count {count} for {} column",
                            field.data_type()
                        ),
                    )
                })?;
                let total = count.checked_add(2).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "IPC variadic count overflow")
                })?;
                self.take_buffers(total)?;
            }
            DataType::FixedSizeBinary(_) | DataType::Dictionary(_, _) => {
                self.take_buffers(2)?;
            }
            DataType::List(list_field)
            | DataType::LargeList(list_field)
            | DataType::Map(list_field, _) => {
                self.take_buffers(2)?;
                self.validate_field(list_field)?;
            }
            DataType::ListView(list_field) | DataType::LargeListView(list_field) => {
                self.take_buffers(3)?;
                self.validate_field(list_field)?;
            }
            DataType::FixedSizeList(list_field, _) => {
                self.take_buffers(1)?;
                self.validate_field(list_field)?;
            }
            DataType::Struct(struct_fields) => {
                let null_buf_idx = self.take_buffers(1)?;
                if self.uncompressed && node_nulls > 0 {
                    let needed_bytes = node_len.div_ceil(8);
                    let actual_bytes = self.buffer_len(null_buf_idx);
                    if actual_bytes < needed_bytes {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "IPC Struct validity buffer length {actual_bytes} < required {needed_bytes} bytes"
                            ),
                        ));
                    }
                }
                for struct_field in struct_fields {
                    self.validate_field(struct_field)?;
                }
            }
            DataType::RunEndEncoded(run_ends_field, values_field) => {
                self.validate_field(run_ends_field)?;
                self.validate_field(values_field)?;
            }
            DataType::Union(fields, mode) => {
                if self.version < MetadataVersion::V5 {
                    self.take_buffers(1)?;
                }
                let type_ids_buf_idx = self.take_buffers(1)?;
                if self.uncompressed && self.buffer_len(type_ids_buf_idx) < node_len {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "IPC Union type_ids buffer length {} < required {node_len}",
                            self.buffer_len(type_ids_buf_idx)
                        ),
                    ));
                }
                if matches!(mode, UnionMode::Dense) {
                    let offsets_buf_idx = self.take_buffers(1)?;
                    let needed = node_len.checked_mul(4).ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "IPC Union offsets overflow")
                    })?;
                    if self.uncompressed && self.buffer_len(offsets_buf_idx) < needed {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "IPC Dense Union offsets buffer length {} < required {needed}",
                                self.buffer_len(offsets_buf_idx)
                            ),
                        ));
                    }
                }
                for (_, child_field) in fields.iter() {
                    self.validate_field(child_field)?;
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
                self.take_buffers(2)?;
            }
        }
        Ok(())
    }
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
    let plan = plan_exact_prefix(&mut reader, start, expected_len)?;
    reader_for_plan(reader, plan, reverse)
}

pub(super) fn reader_for_plan<R: Read + Seek>(
    reader: R,
    mut plan: ValidatedPrefixPlan,
    reverse: bool,
) -> io::Result<StreamReader<BufReader<MessageRangeReader<R>>>> {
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

    StreamReader::try_new(
        BufReader::with_capacity(MESSAGE_READ_BUFFER_BYTES, reader.take(complete_len as u64)),
        None,
    )
    .map_err(|e| {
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

/// Validates an Arrow IPC stream without decoding record batch bodies: scans
/// all message boundaries, excludes a crash-truncated tail, verifies the
/// schema message parses and at least one complete record batch exists, and
/// returns the exact byte length of the complete IPC prefix (excluding any EOS
/// marker or truncated tail) expected by `plan_exact_prefix`.
pub(crate) fn validated_complete_prefix_len<T: Read + Seek>(mut reader: T) -> io::Result<u64> {
    let (messages, complete_len, _) = scan_complete_messages(&mut reader, 0)?;
    for msg in messages.iter().skip(1) {
        if !matches!(
            msg.header,
            MessageHeader::RecordBatch | MessageHeader::DictionaryBatch
        ) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "Unsupported Arrow IPC message header in staging file: {:?}",
                    msg.header
                ),
            ));
        }
    }
    let schema_range = (messages[0].offset as u64, messages[0].size);
    let schema_size = messages[0].size;
    reader.rewind()?;
    StreamReader::try_new(
        BufReader::with_capacity(
            schema_size.clamp(4096, MESSAGE_READ_BUFFER_BYTES),
            MessageRangeReader::new(reader, vec![schema_range]),
        ),
        None,
    )
    .map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Invalid arrow stream: {e}"),
        )
    })?;
    Ok(complete_len)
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
    if header == MessageHeader::Schema {
        let ipc_schema = message.header_as_schema().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid Arrow IPC schema header",
            )
        })?;
        validate_ipc_schema(ipc_schema)?;
    }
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
    fn forward_reader_lanes_preserve_dictionary_replacement_ordering() -> io::Result<()> {
        let dir = TempDir::new().unwrap();
        let file_path = dir.path().join("dictionary_replacement.data.arrows");
        let sample = DictionaryArray::<Int32Type>::from_iter(["dict-0-a", "dict-0-b"]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", sample.data_type().clone(), false),
        ]));

        // Each batch replaces the dictionary with distinct values for keys 0 and 1.
        let batches: Vec<RecordBatch> = (0..8)
            .map(|batch_idx| {
                let first = format!("dict-{batch_idx}-a");
                let second = format!("dict-{batch_idx}-b");
                let dict = DictionaryArray::<Int32Type>::from_iter([
                    first.as_str(),
                    second.as_str(),
                    first.as_str(),
                ]);
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(Int32Array::from(vec![
                            batch_idx * 10,
                            batch_idx * 10 + 1,
                            batch_idx * 10 + 2,
                        ])),
                        Arc::new(dict),
                    ],
                )
                .unwrap()
            })
            .collect();
        write_test_batches(&file_path, &schema, &batches)?;

        let plan = MergedForwardRecordReader::try_new(std::slice::from_ref(&file_path))
            .into_file_plans()
            .next()
            .unwrap();
        assert_eq!(plan.reader_lane_count(4), 1);

        let mut lanes = plan.open_lanes(4)?;
        assert_eq!(lanes.len(), 1);
        assert_eq!(lanes[0].record_batches, batches.len());

        let decoded: Vec<RecordBatch> = lanes
            .pop()
            .unwrap()
            .reader
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(decoded, batches);

        Ok(())
    }

    #[test]
    fn buffered_reverse_and_forward_reads_coalesce_small_messages() {
        // Build ~200 small (~7-8 KiB) IPC messages (~1.5 MiB total) mirroring
        // high-frequency staging ingestion and verify both scan + decode stay
        // close to 256 KiB per underlying read rather than 1 read per message.
        let batches: Vec<RecordBatch> = (0..200).map(|i| rb(180 + (i % 13))).collect();
        let bytes = write_mem(&batches);
        assert!(bytes.len() > 1024 * 1024, "stream len = {}", bytes.len());
        let expected_chunks = bytes.len().div_ceil(super::MESSAGE_READ_BUFFER_BYTES);

        // Reverse conversion path (`get_reverse_reader`): scan + reverse decode.
        let counting = CountingReader {
            inner: Cursor::new(bytes.as_slice()),
            reads: 0,
            seeks: 0,
        };
        let mut reader = get_reverse_reader(counting).unwrap();
        let decoded_rev: Vec<RecordBatch> = (&mut reader).collect::<Result<Vec<_>, _>>().unwrap();
        let mut expected_rev = batches.clone();
        expected_rev.reverse();
        assert_eq!(decoded_rev, expected_rev);

        // Inspect underlying CountingReader counters after full scan + decode.
        let inner = &reader.get_ref().get_ref().reader;
        assert!(
            inner.reads <= 4 * expected_chunks + 10,
            "reverse path issued {} reads for {} bytes ({expected_chunks} 256 KiB chunks)",
            inner.reads,
            bytes.len()
        );

        // Forward path (`stream_reader_for_ranges` with 256 KiB buffer):
        // adjacent ranges coalesce into a single continuous 256 KiB-buffered stream.
        let mut scan_cursor = Cursor::new(bytes.as_slice());
        let msgs = super::complete_messages(&mut scan_cursor).unwrap();
        let ranges: Arc<[(u64, usize)]> = msgs
            .into_iter()
            .map(|(_, off, size)| (off as u64, size))
            .collect();
        let counting_fwd = CountingReader {
            inner: Cursor::new(bytes.as_slice()),
            reads: 0,
            seeks: 0,
        };
        let mut fwd_reader = super::stream_reader_for_ranges(
            counting_fwd,
            ranges,
            None,
            super::MESSAGE_READ_BUFFER_BYTES,
        )
        .unwrap();
        let decoded_fwd: Vec<RecordBatch> =
            (&mut fwd_reader).collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(decoded_fwd, batches);
        let inner_fwd = &fwd_reader.get_ref().get_ref().reader;
        assert!(
            inner_fwd.reads <= expected_chunks + 3,
            "forward path issued {} reads for {} bytes ({expected_chunks} 256 KiB chunks)",
            inner_fwd.reads,
            bytes.len()
        );
        assert!(
            inner_fwd.seeks <= 3,
            "forward path issued {} seeks",
            inner_fwd.seeks
        );
    }

    #[test]
    fn message_range_reader_batches_reverse_contiguous_and_fails_closed_on_truncation() {
        let data: Vec<u8> = (0u8..=255).collect();
        // Reverse-contiguous ranges with an intervening empty range:
        // [200..250], [120..200], [120..120], [50..120], [0..50]
        let ranges = vec![(200, 50), (120, 80), (120, 0), (50, 70), (0, 50)];
        let mut expected = Vec::new();
        expected.extend_from_slice(&data[200..250]);
        expected.extend_from_slice(&data[120..200]);
        expected.extend_from_slice(&data[50..120]);
        expected.extend_from_slice(&data[0..50]);

        let counting = CountingReader {
            inner: Cursor::new(data.as_slice()),
            reads: 0,
            seeks: 0,
        };
        let mut reader = MessageRangeReader::new(counting, ranges.clone());
        let mut out = vec![0u8; 300];
        let n = reader.read(&mut out).unwrap();
        assert_eq!(n, expected.len());
        assert_eq!(&out[..n], expected.as_slice());
        assert_eq!(reader.read(&mut out).unwrap(), 0);
        // All 4 non-empty reverse-contiguous ranges served in 1 seek + 1 read.
        assert_eq!(reader.reader.reads, 1);
        assert_eq!(reader.reader.seeks, 1);

        // Truncated backing file must fail closed with InvalidData (never EOF).
        let truncated = &data[..220];
        let mut trunc_reader = MessageRangeReader::new(Cursor::new(truncated), ranges);
        let err = trunc_reader.read(&mut out).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn detach_batch_from_raw_releases_sliced_buffers_with_nonzero_offset() {
        use arrow::{
            array::{ArrayData, StructArray},
            buffer::{BooleanBuffer, Buffer, MutableBuffer, NullBuffer},
        };
        use arrow_array::{BinaryArray, BooleanArray, make_array};

        let raw_len = 256 * 1024usize;
        let mut raw_mut = MutableBuffer::from_len_zeroed(raw_len);
        let bytes = raw_mut.as_slice_mut();

        // Write 8 Int64 values at offset 4096.
        let int_off = 4096usize;
        for (i, val) in (100i64..108).enumerate() {
            bytes[int_off + i * 8..int_off + (i + 1) * 8].copy_from_slice(&val.to_le_bytes());
        }
        // Write Utf8 offsets [0, 2, 2, 5, 8, 8, 10, 13, 15] at offset 8192 and values at 12288.
        let str_offs_off = 8192usize;
        let str_offs: [i32; 9] = [0, 2, 2, 5, 8, 8, 10, 13, 15];
        for (i, off) in str_offs.iter().enumerate() {
            bytes[str_offs_off + i * 4..str_offs_off + (i + 1) * 4]
                .copy_from_slice(&off.to_le_bytes());
        }
        let str_vals_off = 12288usize;
        bytes[str_vals_off..str_vals_off + 15].copy_from_slice(b"aabbbcccddfffgg");
        // Write a validity bitmap starting at byte 16384 with non-zero bit offset (13).
        let null_off = 16384usize;
        // Set bits 13..21 to: valid, null, valid, valid, null, valid, valid, valid
        // bit 13 -> byte 1 bit 5; bit 14 (null=0); bit 15 -> byte 1 bit 7;
        // bit 16 -> byte 2 bit 0; bit 17 (null=0); bit 18..20 -> byte 2 bits 2..4.
        bytes[null_off + 1] = 0b1010_0000;
        bytes[null_off + 2] = 0b0001_1101;
        // Write a BooleanArray bitmap at offset 20480 with non-zero bit offset (11).
        let bool_off = 20480usize;
        bytes[bool_off + 1] = 0b1010_1000; // bits 11..15 = 1,0,1,0,1
        bytes[bool_off + 2] = 0b0000_0101; // bits 16..18 = 1,0,1
        // Write empty BinaryArray offsets (all 0) at 24576, and empty values slice at 25000.
        let bin_offs_off = 24576usize;
        // (Already zeroed: 9 i32 zeros = 36 bytes.)
        // Write Struct child Int32 values at offset 28672.
        let child_off = 28672usize;
        for (i, val) in (10i32..18).enumerate() {
            bytes[child_off + i * 4..child_off + (i + 1) * 4].copy_from_slice(&val.to_le_bytes());
        }

        let raw = Buffer::from(raw_mut);
        let body = raw.slice_with_length(128, raw_len - 128);

        let int_data = ArrayData::builder(DataType::Int64)
            .len(8)
            .add_buffer(raw.slice_with_length(int_off, 64))
            .build()
            .unwrap();
        let str_nulls = NullBuffer::new(BooleanBuffer::new(
            raw.slice_with_length(null_off, 64),
            13,
            8,
        ));
        let str_data = ArrayData::builder(DataType::Utf8)
            .len(8)
            .nulls(Some(str_nulls))
            .add_buffer(raw.slice_with_length(str_offs_off, 36))
            .add_buffer(raw.slice_with_length(str_vals_off, 15))
            .build()
            .unwrap();
        let bool_data = ArrayData::builder(DataType::Boolean)
            .len(8)
            .offset(11)
            .add_buffer(raw.slice_with_length(bool_off, 64))
            .build()
            .unwrap();
        let empty_bin_data = ArrayData::builder(DataType::Binary)
            .len(8)
            .add_buffer(raw.slice_with_length(bin_offs_off, 36))
            .add_buffer(raw.slice_with_length(25000, 0))
            .build()
            .unwrap();
        let child_field = Arc::new(Field::new("inner", DataType::Int32, false));
        let child_data = ArrayData::builder(DataType::Int32)
            .len(8)
            .add_buffer(raw.slice_with_length(child_off, 32))
            .build()
            .unwrap();
        let struct_array = StructArray::from(vec![(child_field.clone(), make_array(child_data))]);

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("text", DataType::Utf8, true),
            Field::new("flag", DataType::Boolean, false),
            Field::new("empty_bin", DataType::Binary, false),
            Field::new("nested", DataType::Struct(vec![child_field].into()), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                make_array(int_data),
                make_array(str_data),
                make_array(bool_data),
                make_array(empty_bin_data),
                Arc::new(struct_array),
            ],
        )
        .unwrap();

        // Snapshot logical values before detaching (by copying out values).
        let expected_ids: Vec<i64> = batch
            .column(0)
            .as_primitive::<Int64Type>()
            .values()
            .to_vec();
        let expected_strs: Vec<Option<String>> = batch
            .column(1)
            .as_string::<i32>()
            .iter()
            .map(|v| v.map(str::to_owned))
            .collect();
        let expected_bools: Vec<Option<bool>> = batch
            .column(2)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .iter()
            .collect();
        let expected_bins: Vec<Vec<u8>> = batch
            .column(3)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap()
            .iter()
            .map(|v| v.unwrap().to_vec())
            .collect();
        let expected_inner: Vec<i32> = batch
            .column(4)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();

        assert!(raw.strong_count() > 2, "batch must pin raw before detach");
        let detached = super::detach_batch_from_raw(batch, &body).unwrap();
        drop(body);

        // Every single slice (offset > 0, nulls, boolean bitmap, empty slice,
        // struct child) must have released its reference to `raw`.
        assert_eq!(
            raw.strong_count(),
            1,
            "detached batch still pins parent raw IPC allocation (strong_count={})",
            raw.strong_count()
        );

        fn assert_detached_data(data: &ArrayData, raw: &Buffer) {
            for buf in data.buffers() {
                assert_ne!(buf.data_ptr(), raw.data_ptr());
                assert!(buf.capacity() < raw.capacity() / 4);
            }
            if let Some(nulls) = data.nulls() {
                assert_ne!(nulls.buffer().data_ptr(), raw.data_ptr());
                assert!(nulls.buffer().capacity() < raw.capacity() / 4);
            }
            for child in data.child_data() {
                assert_detached_data(child, raw);
            }
        }
        for col in detached.columns() {
            assert_detached_data(&col.to_data(), &raw);
        }

        // Verify all logical data and nullability were preserved intact.
        assert_eq!(
            detached
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec(),
            expected_ids
        );
        assert_eq!(
            detached
                .column(1)
                .as_string::<i32>()
                .iter()
                .map(|v| v.map(str::to_owned))
                .collect::<Vec<_>>(),
            expected_strs
        );
        assert_eq!(
            detached
                .column(2)
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            expected_bools
        );
        assert_eq!(
            detached
                .column(3)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap()
                .iter()
                .map(|v| v.unwrap().to_vec())
                .collect::<Vec<_>>(),
            expected_bins
        );
        assert_eq!(
            detached
                .column(4)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap()
                .column(0)
                .as_primitive::<Int32Type>()
                .values()
                .to_vec(),
            expected_inner
        );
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

    #[test]
    fn merged_reverse_reader_handles_zero_row_batches_and_preserves_validation() -> io::Result<()> {
        use arrow_array::TimestampMillisecondArray;
        use arrow_schema::TimeUnit;

        let dir = TempDir::new().unwrap();
        let file_a = dir.path().join("a_empty.data.arrows");
        let file_b = dir.path().join("b_empty.data.arrows");

        let schema = Arc::new(Schema::new(vec![
            Field::new(
                crate::event::DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                "custom_ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("id", DataType::Int32, false),
        ]));
        let make_batch = |rows: &[(i64, i64, i32)]| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(TimestampMillisecondArray::from_iter_values(
                        rows.iter().map(|&(ts, _, _)| ts),
                    )),
                    Arc::new(TimestampMillisecondArray::from_iter_values(
                        rows.iter().map(|&(_, cts, _)| cts),
                    )),
                    Arc::new(Int32Array::from_iter_values(
                        rows.iter().map(|&(_, _, id)| id),
                    )),
                ],
            )
            .unwrap()
        };

        // Interleave 0-row batches at start, middle, and end across two files so
        // kmerge_by compares empty batches against both empty and non-empty batches.
        write_test_batches(
            &file_a,
            &schema,
            &[
                make_batch(&[(100, 1000, 1), (101, 1001, 2)]),
                make_batch(&[]),
                make_batch(&[(300, 3000, 5), (301, 3001, 6)]),
            ],
        )?;
        write_test_batches(
            &file_b,
            &schema,
            &[
                make_batch(&[]),
                make_batch(&[(200, 2000, 3), (201, 2001, 4)]),
                make_batch(&[]),
            ],
        )?;

        for time_partition in [None, Some("custom_ts".to_string())] {
            let merged = MergedReverseRecordReader::try_new(&[file_a.clone(), file_b.clone()]);
            let batches = merged
                .merged_iter(Arc::clone(&schema), time_partition)
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let timestamps: Vec<i64> = batches
                .iter()
                .flat_map(|batch| {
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
            assert_eq!(timestamps, vec![301, 300, 201, 200, 101, 100]);
        }

        // Schema validation is preserved even when a file starts with a 0-row batch.
        let incompatible_schema = Arc::new(Schema::new(vec![
            Field::new(
                crate::event::DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                "custom_ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("id", DataType::Utf8, false),
        ]));
        let merged = MergedReverseRecordReader::try_new(&[file_a, file_b]);
        let results: Vec<_> = merged.merged_iter(incompatible_schema, None).collect();
        assert!(
            results.iter().any(Result::is_err),
            "incompatible schema must still error on streams containing 0-row batches"
        );

        Ok(())
    }

    mod two_phase_tests {
        use std::collections::HashMap;
        use std::io::{self, Cursor};
        use std::sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        };

        use arrow_array::{
            Array, ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, LargeStringArray,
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
            DEFAULT_ADAPTIVE_FALLBACK_CONSECUTIVE_MATCHES, MESSAGE_READ_BUFFER_BYTES,
            STAGING_TWO_PHASE_MAX_MESSAGE_BYTES, STAGING_TWO_PHASE_SHARED_BUDGET_BYTES,
            SharedByteBudget, TwoPhaseFallbackReason, TwoPhaseReadError, TwoPhaseStep,
            plan_exact_prefix, staging_two_phase_shared_budget_in_use, stream_reader_for_ranges,
            two_phase_filtered_reader,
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
        fn projected_reader_reads_only_selected_buffers_across_codecs_and_alignments() {
            use super::super::RangeBatchReader;
            use arrow_ipc::reader::StreamReader;
            use std::io::{Read, Seek, SeekFrom};
            use std::ops::Range;

            // Fail the test if the reader touches any byte outside framing,
            // metadata, and the exact on-disk buffers of the projection.
            struct Guarded<'a> {
                cursor: Cursor<&'a [u8]>,
                allowed: Vec<Range<u64>>,
                returned: usize,
            }
            impl Read for Guarded<'_> {
                fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
                    let pos = self.cursor.position();
                    let n = self.cursor.read(out)?;
                    assert!(
                        self.allowed
                            .iter()
                            .any(|r| r.start <= pos && pos + n as u64 <= r.end),
                        "unexpected read of {n} bytes at {pos}"
                    );
                    self.returned += n;
                    Ok(n)
                }
            }
            impl Seek for Guarded<'_> {
                fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
                    self.cursor.seek(to)
                }
            }

            let wide = wide_schema_with_metadata();
            let batch = make_wide_batch(&wide, 0, 110)
                .slice(3, 101)
                .project(&[0, 1, 2, 3, 4, 5, 6])
                .unwrap();
            let columns = vec![2, 4, 6]; // nullable Utf8, Boolean, LargeUtf8
            let schema = batch.schema();
            for alignment in [8, 64] {
                for codec in [
                    None,
                    Some(CompressionType::LZ4_FRAME),
                    Some(CompressionType::ZSTD),
                ] {
                    let options = IpcWriteOptions::try_new(alignment, false, MetadataVersion::V5)
                        .unwrap()
                        .try_with_compression(codec)
                        .unwrap()
                        .try_with_compression_level(
                            (codec == Some(CompressionType::ZSTD)).then_some(1),
                        )
                        .unwrap();
                    let bytes =
                        write_ipc_with_options(&schema, std::slice::from_ref(&batch), options);
                    let ranges = build_ranges(&bytes, false);
                    let (offset, size) = ranges[1];
                    let raw = &bytes[offset as usize..offset as usize + size];
                    let metadata_len = i32::from_le_bytes(raw[4..8].try_into().unwrap()) as usize;
                    let header = root_as_message(&raw[8..8 + metadata_len]).unwrap();
                    let buffers = header.header_as_record_batch().unwrap().buffers().unwrap();
                    let body_start = offset + 8 + metadata_len as u64;
                    let mut allowed = vec![offset..body_start, 0..ranges[0].1 as u64];
                    for ordinal in (4..7).chain(9..11).chain(14..17) {
                        let b = buffers.get(ordinal);
                        let start = body_start + b.offset() as u64;
                        allowed.push(start..start + b.length() as u64);
                    }
                    let expected_bytes: usize =
                        allowed.iter().map(|r| (r.end - r.start) as usize).sum();
                    let mut guarded = Guarded {
                        cursor: Cursor::new(&bytes),
                        allowed,
                        returned: 0,
                    };
                    let actual = RangeBatchReader::try_new(
                        &mut guarded,
                        ranges,
                        Some(columns.clone()),
                        65536,
                        None,
                    )
                    .unwrap()
                    .with_min_sparse_bytes(0)
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                    let expected =
                        StreamReader::try_new(Cursor::new(&bytes), Some(columns.clone()))
                            .unwrap()
                            .collect::<Result<Vec<_>, _>>()
                            .unwrap();
                    assert_eq!(actual, expected);
                    for (actual, expected) in actual[0].columns().iter().zip(expected[0].columns())
                    {
                        assert_eq!(actual.to_data().buffers(), expected.to_data().buffers());
                        assert_eq!(actual.nulls(), expected.nulls());
                    }
                    assert_eq!(guarded.returned, expected_bytes);
                }
            }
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

        #[test]
        fn two_phase_oversized_message_falls_back_without_allocating_and_resumes_cleanly() {
            assert_eq!(STAGING_TWO_PHASE_MAX_MESSAGE_BYTES, 16 * 1024 * 1024);
            assert_eq!(STAGING_TWO_PHASE_SHARED_BUDGET_BYTES, 64 * 1024 * 1024);

            let schema = wide_schema_with_metadata();
            let batches = vec![
                make_wide_batch(&schema, 0, 12),
                make_wide_batch(&schema, 12, 12),
                make_wide_batch(&schema, 24, 240), // oversized relative to cap
                make_wide_batch(&schema, 264, 12),
            ];
            let options = IpcWriteOptions::default()
                .try_with_compression(Some(CompressionType::LZ4_FRAME))
                .unwrap();
            let bytes = write_ipc_with_options(&schema, &batches, options);
            let ranges = build_ranges(&bytes, false);

            // Set cap between small messages (ranges[1], ranges[2]) and large message (ranges[3]).
            let cap = ranges[1].1.max(ranges[2].1);
            assert!(ranges[3].1 > cap);

            let filter_indices = vec![1usize, 2usize];
            let output_indices: Vec<usize> = (0..schema.fields().len()).collect();
            let eval = |fb: &RecordBatch| {
                let ids = fb.column(0).as_primitive::<Int64Type>();
                BooleanArray::from_iter(ids.values().iter().map(|&id| Some(id % 3 == 0)))
            };
            let expected =
                single_phase_reference(&bytes, Arc::clone(&ranges), &output_indices, &[1, 2], eval);

            // 1. Explicit `next_step()` returns FallbackToSinglePhase at exact index 3
            // without reading/allocating ranges[3], and resuming via StreamReader yields
            // identical rows with zero drops or duplicates.
            let mut reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                Arc::clone(&ranges),
                filter_indices.clone(),
                output_indices.clone(),
                |fb| Ok::<_, io::Error>(eval(fb)),
            )
            .unwrap()
            .with_max_message_bytes(cap);

            let mut combined = Vec::new();
            let resume_idx = loop {
                match reader.next_step().unwrap() {
                    TwoPhaseStep::Batch(batch) => combined.push(batch),
                    TwoPhaseStep::FallbackToSinglePhase {
                        resume_range_index,
                        reason,
                    } => {
                        assert_eq!(resume_range_index, 3);
                        assert_eq!(
                            reason,
                            TwoPhaseFallbackReason::MessageTooLarge {
                                message_bytes: ranges[3].1,
                                limit_bytes: cap,
                            }
                        );
                        break resume_range_index;
                    }
                    TwoPhaseStep::Finished => panic!("expected FallbackToSinglePhase"),
                }
            };
            assert_eq!(reader.stats().messages_scanned, 2);
            assert!(matches!(
                reader.next_step().unwrap(),
                TwoPhaseStep::Finished
            ));

            let remaining = reader.remaining_ranges_with_schema(resume_idx);
            assert_eq!(remaining.len(), 3); // schema + ranges[3] + ranges[4]
            assert_eq!(remaining[0], ranges[0]);
            assert_eq!(remaining[1], ranges[3]);
            assert_eq!(remaining[2], ranges[4]);
            combined.extend(single_phase_reference(
                &bytes,
                remaining,
                &output_indices,
                &[1, 2],
                eval,
            ));
            assert_eq!(combined, expected);

            // 2. Seamless `Iterator` fallback completes the whole stream with exact parity.
            let large_msg_bytes = ranges[3].1;
            let mut iter_reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                ranges,
                filter_indices,
                output_indices,
                |fb| Ok::<_, io::Error>(eval(fb)),
            )
            .unwrap()
            .with_max_message_bytes(cap);
            let iter_actual: Vec<_> = (&mut iter_reader).collect::<Result<Vec<_>, _>>().unwrap();
            assert_eq!(iter_actual, expected);
            assert!(iter_reader.stats().fell_back_to_single_phase);
            assert_eq!(
                iter_reader.stats().fallback_reason,
                Some(TwoPhaseFallbackReason::MessageTooLarge {
                    message_bytes: large_msg_bytes,
                    limit_bytes: cap,
                })
            );
        }

        #[test]
        fn two_phase_shared_budget_exhaustion_falls_back_and_releases_permits() {
            let schema = wide_schema_with_metadata();
            let batches = vec![
                make_wide_batch(&schema, 0, 20),
                make_wide_batch(&schema, 20, 80),
                make_wide_batch(&schema, 100, 20),
            ];
            let options = IpcWriteOptions::default()
                .try_with_compression(Some(CompressionType::LZ4_FRAME))
                .unwrap();
            let bytes = write_ipc_with_options(&schema, &batches, options);
            let ranges = build_ranges(&bytes, false);
            assert!(ranges[2].1 > ranges[1].1);

            let filter_indices = vec![1usize];
            let output_indices = vec![0usize, 1, 2, 5];
            let eval = |fb: &RecordBatch| {
                let ids = fb.column(0).as_primitive::<Int64Type>();
                BooleanArray::from_iter(ids.values().iter().map(|&id| Some(id % 2 == 0)))
            };
            let expected =
                single_phase_reference(&bytes, Arc::clone(&ranges), &output_indices, &[1], eval);

            // Budget holds ranges[1] plus a concurrent reservation, leaving too little
            // headroom for ranges[2].
            let reserved = 1024usize;
            let budget_limit = reserved + ranges[1].1;
            assert!(budget_limit < reserved + ranges[2].1);
            let budget = Arc::new(SharedByteBudget::new(budget_limit));
            assert_eq!(budget.limit(), budget_limit);
            let concurrent_permit = budget.try_acquire(reserved).unwrap();

            let mut reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                Arc::clone(&ranges),
                filter_indices.clone(),
                output_indices.clone(),
                |fb| Ok::<_, io::Error>(eval(fb)),
            )
            .unwrap()
            .with_shared_budget(Arc::clone(&budget));

            // First batch fits; its permit must be released immediately after emission.
            let first_batch = match reader.next_step().unwrap() {
                TwoPhaseStep::Batch(batch) => batch,
                other => panic!("expected first batch, got {other:?}"),
            };
            assert_eq!(budget.in_use(), reserved);

            // Second batch exceeds remaining shared budget -> FallbackToSinglePhase at index 2.
            let resume_idx = match reader.next_step().unwrap() {
                TwoPhaseStep::FallbackToSinglePhase {
                    resume_range_index,
                    reason,
                } => {
                    assert_eq!(resume_range_index, 2);
                    assert_eq!(
                        reason,
                        TwoPhaseFallbackReason::SharedBudgetExhausted {
                            message_bytes: ranges[2].1,
                        }
                    );
                    resume_range_index
                }
                other => panic!("expected SharedBudgetExhausted fallback, got {other:?}"),
            };
            assert_eq!(reader.stats().messages_scanned, 1);
            assert_eq!(budget.in_use(), reserved);

            let mut combined = vec![first_batch];
            combined.extend(single_phase_reference(
                &bytes,
                reader.remaining_ranges_with_schema(resume_idx),
                &output_indices,
                &[1],
                eval,
            ));
            assert_eq!(combined, expected);

            // Seamless `Iterator` fallback while budget stays full produces identical rows.
            let mut iter_reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                ranges,
                filter_indices,
                output_indices,
                |fb| Ok::<_, io::Error>(eval(fb)),
            )
            .unwrap()
            .with_shared_budget(Arc::clone(&budget));
            let iter_actual: Vec<_> = (&mut iter_reader).collect::<Result<Vec<_>, _>>().unwrap();
            assert_eq!(iter_actual, expected);
            assert!(iter_reader.stats().fell_back_to_single_phase);
            assert_eq!(budget.in_use(), reserved);

            drop(concurrent_permit);
            assert_eq!(budget.in_use(), 0);
        }

        #[test]
        fn two_phase_uncompressed_output_detaches_from_raw_message_buffer() {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("big_payload", DataType::Binary, false),
            ]));
            let rows = 32usize;
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from_iter_values(0..rows as i64)),
                    Arc::new(BinaryArray::from_iter_values(
                        (0..rows).map(|_| vec![b'X'; 4096]),
                    )),
                ],
            )
            .unwrap();
            let bytes = write_ipc_with_options(&schema, &[batch], IpcWriteOptions::default());
            let ranges = build_ranges(&bytes, false);
            let raw_msg_len = ranges[1].1;
            assert!(raw_msg_len > 128 * 1024);

            let budget = Arc::new(SharedByteBudget::new(STAGING_TWO_PHASE_SHARED_BUDGET_BYTES));
            let mut reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                ranges,
                vec![0],
                vec![0],
                |fb| Ok::<_, io::Error>(BooleanArray::from(vec![true; fb.num_rows()])),
            )
            .unwrap()
            .with_shared_budget(Arc::clone(&budget));
            let out = reader.next().unwrap().unwrap();
            assert_eq!(out.num_rows(), rows);
            assert_eq!(reader.stats().batches_all_matched, 1);

            // The 32 * 8 = 256-byte `id` column must NOT pin the >128 KiB raw IPC buffer.
            let id_data = out.column(0).to_data();
            for buf in id_data.buffers() {
                assert!(
                    buf.capacity() < raw_msg_len / 4,
                    "uncompressed output buffer retained raw IPC message capacity {} (raw_msg_len={raw_msg_len})",
                    buf.capacity()
                );
            }
            assert_eq!(budget.in_use(), 0);
            let _ = staging_two_phase_shared_budget_in_use();

            // Also test projecting a trailing nullable column positioned AFTER
            // the >128 KiB payload (so every buffer has body offset > 128 KiB)
            // through both TwoPhaseFilteredReader (non-sparse and sparse with a
            // dropped filter-only column) and RangeBatchReader::Projected.
            let tail_schema = Arc::new(Schema::new(vec![
                Field::new("big_payload", DataType::Binary, false),
                Field::new("tail_id", DataType::Int64, true),
                Field::new("tail_label", DataType::Utf8, true),
            ]));
            let tail_batch = RecordBatch::try_new(
                Arc::clone(&tail_schema),
                vec![
                    Arc::new(BinaryArray::from_iter_values(
                        (0..rows).map(|_| vec![b'Y'; 9000]),
                    )),
                    Arc::new(Int64Array::from_iter(
                        (0..rows).map(|i| (i % 3 != 0).then_some(i as i64)),
                    )),
                    Arc::new(StringArray::from_iter(
                        (0..rows).map(|i| (i % 4 != 0).then(|| format!("lbl-{i}"))),
                    )),
                ],
            )
            .unwrap();
            let tail_bytes =
                write_ipc_with_options(&tail_schema, &[tail_batch], IpcWriteOptions::default());
            let tail_ranges = build_ranges(&tail_bytes, false);
            let tail_raw_len = tail_ranges[1].1;
            assert!(tail_raw_len > super::super::WIDE_SPARSE_MIN_MESSAGE_BYTES);

            // Sparse path with dropped filter-only column (`big_payload` filtered
            // in Phase 1, only `tail_id` emitted in output).
            let mut sparse_reader = two_phase_filtered_reader(
                Cursor::new(tail_bytes.as_slice()),
                Arc::clone(&tail_ranges),
                vec![0, 1],
                vec![1],
                |fb| Ok::<_, io::Error>(BooleanArray::from(vec![true; fb.num_rows()])),
            )
            .unwrap();
            let sparse_out = sparse_reader.next().unwrap().unwrap();
            let sparse_data = sparse_out.column(0).to_data();
            for buf in sparse_data.buffers() {
                assert!(buf.capacity() < tail_raw_len / 4);
            }
            if let Some(nulls) = sparse_data.nulls() {
                assert!(nulls.buffer().capacity() < tail_raw_len / 4);
            }

            // RangeBatchReader::Projected non-sparse path (`min_sparse_bytes` raised
            // above message size so `full_body` is used).
            let mut proj_reader = super::super::RangeBatchReader::try_new(
                Cursor::new(tail_bytes.as_slice()),
                tail_ranges,
                Some(vec![1]),
                MESSAGE_READ_BUFFER_BYTES,
                Some(tail_schema),
            )
            .unwrap()
            .with_min_sparse_bytes(tail_raw_len + 1);
            let proj_out = proj_reader.next().unwrap().unwrap();
            let proj_data = proj_out.column(0).to_data();
            for buf in proj_data.buffers() {
                assert!(buf.capacity() < tail_raw_len / 4);
            }
            if let Some(nulls) = proj_data.nulls() {
                assert!(nulls.buffer().capacity() < tail_raw_len / 4);
            }
        }

        #[test]
        fn two_phase_pre_validate_rejects_corrupt_buffer_and_field_node_descriptors() {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("msg", DataType::Utf8, true),
            ]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                    Arc::new(StringArray::from(vec![
                        Some("a"),
                        None,
                        Some("c"),
                        Some("d"),
                    ])),
                ],
            )
            .unwrap();
            let bytes = write_ipc_with_options(&schema, &[batch], IpcWriteOptions::default());
            let ranges = build_ranges(&bytes, false);
            let (rb_off, rb_size) = ranges[1];
            let rb_start = rb_off as usize;
            let meta_len =
                i32::from_le_bytes(bytes[rb_start + 4..rb_start + 8].try_into().unwrap()) as usize;
            let meta_start = rb_start + 8;
            let meta_slice = &bytes[meta_start..meta_start + meta_len];
            let msg = root_as_message(meta_slice).unwrap();
            let body_len = msg.bodyLength();
            let rb_msg = msg.header_as_record_batch().unwrap();

            // Compute exact byte offsets of FieldNode[0] and Buffer[1] inside `bytes`.
            let node0 = rb_msg.nodes().unwrap().get(0);
            let node0_off =
                meta_start + ((node0 as *const _ as usize) - (meta_slice.as_ptr() as usize));
            assert_eq!(
                i64::from_le_bytes(bytes[node0_off..node0_off + 8].try_into().unwrap()),
                node0.length()
            );
            assert_eq!(
                i64::from_le_bytes(bytes[node0_off + 8..node0_off + 16].try_into().unwrap()),
                node0.null_count()
            );

            let buf1 = rb_msg.buffers().unwrap().get(1);
            let buf1_off =
                meta_start + ((buf1 as *const _ as usize) - (meta_slice.as_ptr() as usize));
            assert_eq!(
                i64::from_le_bytes(bytes[buf1_off..buf1_off + 8].try_into().unwrap()),
                buf1.offset()
            );
            assert_eq!(
                i64::from_le_bytes(bytes[buf1_off + 8..buf1_off + 16].try_into().unwrap()),
                buf1.length()
            );

            let assert_invalid_data = |mutated: Vec<u8>, label: &str| {
                let mut reader = two_phase_filtered_reader(
                    Cursor::new(mutated.as_slice()),
                    Arc::clone(&ranges),
                    vec![0],
                    vec![0, 1],
                    |fb| Ok::<_, io::Error>(BooleanArray::from(vec![true; fb.num_rows()])),
                )
                .unwrap();
                match reader.next().unwrap() {
                    Err(TwoPhaseReadError::Io(err)) => {
                        assert_eq!(
                            err.kind(),
                            io::ErrorKind::InvalidData,
                            "{label}: expected InvalidData, got {err:?}"
                        );
                    }
                    other => panic!("{label}: expected Io(InvalidData), got {other:?}"),
                }
            };

            // 1. Buffer offset out of bounds (offset + length > body_len)
            {
                let mut mutated = bytes.clone();
                mutated[buf1_off..buf1_off + 8].copy_from_slice(&(body_len + 8).to_le_bytes());
                assert_invalid_data(mutated, "buffer offset past body_len");
            }

            // 2. Buffer length exceeds body_len
            {
                let mut mutated = bytes.clone();
                mutated[buf1_off + 8..buf1_off + 16]
                    .copy_from_slice(&(body_len + 64).to_le_bytes());
                assert_invalid_data(mutated, "buffer length past body_len");
            }

            // 3. Negative buffer offset
            {
                let mut mutated = bytes.clone();
                mutated[buf1_off..buf1_off + 8].copy_from_slice(&(-8i64).to_le_bytes());
                assert_invalid_data(mutated, "negative buffer offset");
            }

            // 4. Negative buffer length
            {
                let mut mutated = bytes.clone();
                mutated[buf1_off + 8..buf1_off + 16].copy_from_slice(&(-1i64).to_le_bytes());
                assert_invalid_data(mutated, "negative buffer length");
            }

            // 5. Buffer offset + length i64/u64 overflow
            {
                let mut mutated = bytes.clone();
                mutated[buf1_off..buf1_off + 8].copy_from_slice(&i64::MAX.to_le_bytes());
                mutated[buf1_off + 8..buf1_off + 16].copy_from_slice(&i64::MAX.to_le_bytes());
                assert_invalid_data(mutated, "buffer offset+length overflow");
            }

            // 6. FieldNode null_count > length
            {
                let mut mutated = bytes.clone();
                let bad_nulls = node0.length() + 1;
                mutated[node0_off + 8..node0_off + 16].copy_from_slice(&bad_nulls.to_le_bytes());
                assert_invalid_data(mutated, "FieldNode null_count > length");
            }

            // 7. Negative FieldNode length
            {
                let mut mutated = bytes.clone();
                mutated[node0_off..node0_off + 8].copy_from_slice(&(-4i64).to_le_bytes());
                assert_invalid_data(mutated, "negative FieldNode length");
            }

            // 8. Negative FieldNode null_count
            {
                let mut mutated = bytes.clone();
                mutated[node0_off + 8..node0_off + 16].copy_from_slice(&(-1i64).to_le_bytes());
                assert_invalid_data(mutated, "negative FieldNode null_count");
            }

            assert!(rb_size > meta_len);
        }

        #[test]
        fn two_phase_rejects_corrupt_ipc_schema_field_shapes_without_panicking() {
            // Case 1: List field with 0 children (would panic in arrow_ipc::convert::fb_to_schema).
            let list_schema = Arc::new(Schema::new(vec![Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                true,
            )]));
            let mut list_builder = ListBuilder::new(Int32Builder::new());
            list_builder.values().append_value(1);
            list_builder.append(true);
            let batch = RecordBatch::try_new(
                Arc::clone(&list_schema),
                vec![Arc::new(list_builder.finish())],
            )
            .unwrap();
            let mut bytes =
                write_ipc_with_options(&list_schema, &[batch], IpcWriteOptions::default());
            let ranges = build_ranges(&bytes, false);

            let meta_len = i32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
            let meta_start = 8usize;
            // Locate the `u32` length == 1 of the List field's `children` vector and set it to 0.
            let mut patched_children = false;
            for pos in (meta_start..meta_start + meta_len - 4).step_by(4) {
                if u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) != 1 {
                    continue;
                }
                let mut candidate = bytes.clone();
                candidate[pos..pos + 4].copy_from_slice(&0u32.to_le_bytes());
                if let Ok(msg) = root_as_message(&candidate[meta_start..meta_start + meta_len])
                    && let Some(ipc_schema) = msg.header_as_schema()
                    && let Some(fields) = ipc_schema.fields()
                    && fields.len() == 1
                    && let Some(children) = fields.get(0).children()
                    && children.is_empty()
                {
                    bytes = candidate;
                    patched_children = true;
                    break;
                }
            }
            assert!(patched_children, "failed to patch List children count to 0");

            let err = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                ranges,
                vec![0],
                vec![0],
                |fb| Ok::<_, io::Error>(BooleanArray::from(vec![true; fb.num_rows()])),
            )
            .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);

            let plan_err = plan_exact_prefix(Cursor::new(bytes.as_slice()), 0, bytes.len() as u64)
                .unwrap_err();
            assert_eq!(plan_err.kind(), io::ErrorKind::InvalidData);

            // Case 2: Int field with invalid bitWidth (24) fails with InvalidData instead of panicking.
            let int_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            let int_batch = RecordBatch::try_new(
                Arc::clone(&int_schema),
                vec![Arc::new(Int64Array::from(vec![1, 2]))],
            )
            .unwrap();
            let mut int_bytes =
                write_ipc_with_options(&int_schema, &[int_batch], IpcWriteOptions::default());
            let int_ranges = build_ranges(&int_bytes, false);
            let int_meta_len = i32::from_le_bytes(int_bytes[4..8].try_into().unwrap()) as usize;
            let mut patched_width = false;
            for pos in (8..8 + int_meta_len - 4).step_by(4) {
                if i32::from_le_bytes(int_bytes[pos..pos + 4].try_into().unwrap()) != 64 {
                    continue;
                }
                let mut candidate = int_bytes.clone();
                candidate[pos..pos + 4].copy_from_slice(&24i32.to_le_bytes());
                if let Ok(msg) = root_as_message(&candidate[8..8 + int_meta_len])
                    && let Some(ipc_schema) = msg.header_as_schema()
                    && let Some(fields) = ipc_schema.fields()
                    && fields.len() == 1
                    && let Some(int_ty) = fields.get(0).type_as_int()
                    && int_ty.bitWidth() == 24
                {
                    int_bytes = candidate;
                    patched_width = true;
                    break;
                }
            }
            assert!(patched_width, "failed to patch Int bitWidth to 24");

            let width_err = two_phase_filtered_reader(
                Cursor::new(int_bytes.as_slice()),
                int_ranges,
                vec![0],
                vec![0],
                |fb| Ok::<_, io::Error>(BooleanArray::from(vec![true; fb.num_rows()])),
            )
            .unwrap_err();
            assert_eq!(width_err.kind(), io::ErrorKind::InvalidData);
        }

        #[test]
        fn two_phase_adaptive_fallback_triggers_after_consecutive_matches_with_zero_row_loss() {
            assert_eq!(DEFAULT_ADAPTIVE_FALLBACK_CONSECUTIVE_MATCHES, 4);

            let schema = wide_schema_with_metadata();
            let batches: Vec<_> = (0..7)
                .map(|b| make_wide_batch(&schema, b * 20, 20))
                .collect();
            let options = IpcWriteOptions::default()
                .try_with_compression(Some(CompressionType::LZ4_FRAME))
                .unwrap();
            let bytes = write_ipc_with_options(&schema, &batches, options);
            let ranges = build_ranges(&bytes, false);

            let filter_indices = vec![1usize];
            let output_indices: Vec<usize> = (0..schema.fields().len()).collect();
            let eval = |fb: &RecordBatch| {
                let ids = fb.column(0).as_primitive::<Int64Type>();
                BooleanArray::from_iter(ids.values().iter().map(|&id| Some(id % 5 == 0)))
            };
            let expected =
                single_phase_reference(&bytes, Arc::clone(&ranges), &output_indices, &[1], eval);

            // 1. Explicit `next_step()`: emits 4 matching batches, then returns
            // FallbackToSinglePhase { resume_range_index: 5 } on the 5th step without reading range 5.
            let mut reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                Arc::clone(&ranges),
                filter_indices.clone(),
                output_indices.clone(),
                |fb| Ok::<_, io::Error>(eval(fb)),
            )
            .unwrap()
            .with_adaptive_fallback(4);

            let mut combined = Vec::new();
            for _ in 0..4 {
                match reader.next_step().unwrap() {
                    TwoPhaseStep::Batch(batch) => combined.push(batch),
                    other => panic!("expected batch during first 4 steps, got {other:?}"),
                }
            }
            let resume_idx = match reader.next_step().unwrap() {
                TwoPhaseStep::FallbackToSinglePhase {
                    resume_range_index,
                    reason,
                } => {
                    assert_eq!(resume_range_index, 5);
                    assert_eq!(
                        reason,
                        TwoPhaseFallbackReason::AdaptiveConsecutiveMatches {
                            consecutive_matches: 4,
                        }
                    );
                    resume_range_index
                }
                other => panic!("expected AdaptiveConsecutiveMatches fallback, got {other:?}"),
            };
            assert_eq!(reader.stats().messages_scanned, 4);
            assert_eq!(reader.stats().phase2_decodes, 4);

            let remaining = reader.remaining_ranges_with_schema(resume_idx);
            assert_eq!(remaining.len(), 4); // schema + 3 remaining batches
            // Resume with `projection = None` (SELECT *) to verify full-stream parity.
            let stream = stream_reader_for_ranges(
                Cursor::new(bytes.as_slice()),
                remaining,
                None,
                MESSAGE_READ_BUFFER_BYTES,
            )
            .unwrap();
            for batch in stream {
                let batch = batch.unwrap();
                let filter_batch = batch.project(&[1]).unwrap();
                let mask = eval(&filter_batch);
                if mask.true_count() > 0 {
                    combined.push(filter_record_batch(&batch, &mask).unwrap());
                }
            }
            assert_eq!(combined, expected);

            // 2. Seamless `Iterator`: switches internally after 4 consecutive matches and
            // yields all 7 batches with zero row loss.
            let mut iter_reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                Arc::clone(&ranges),
                filter_indices.clone(),
                output_indices.clone(),
                |fb| Ok::<_, io::Error>(eval(fb)),
            )
            .unwrap()
            .with_adaptive_fallback(4);
            let iter_actual: Vec<_> = (&mut iter_reader).collect::<Result<Vec<_>, _>>().unwrap();
            assert_eq!(iter_actual, expected);
            assert!(iter_reader.stats().fell_back_to_single_phase);
            assert_eq!(iter_reader.stats().phase2_decodes, 4);
            assert_eq!(
                iter_reader.stats().fallback_reason,
                Some(TwoPhaseFallbackReason::AdaptiveConsecutiveMatches {
                    consecutive_matches: 4,
                })
            );

            // 3. When a zero-match batch occurs before the threshold, two-phase proved
            // selective and must NOT trigger adaptive fallback.
            let mut selective_reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                Arc::clone(&ranges),
                filter_indices.clone(),
                output_indices.clone(),
                |fb| {
                    let ids = fb.column(0).as_primitive::<Int64Type>();
                    Ok::<_, io::Error>(BooleanArray::from_iter(
                        ids.values().iter().map(|&id| Some(id >= 20)),
                    ))
                },
            )
            .unwrap()
            .with_adaptive_fallback(4);
            let selective_batches: Vec<_> = (&mut selective_reader)
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(selective_batches.len(), 6);
            assert!(!selective_reader.stats().fell_back_to_single_phase);
            assert_eq!(selective_reader.stats().batches_skipped_zero_matches, 1);
            assert_eq!(selective_reader.stats().phase2_decodes, 6);

            // 4. Exactly 4 batches total: no remaining ranges after the 4th batch, so
            // adaptive fallback must NOT fire spuriously.
            let four_ranges: Arc<[(u64, usize)]> = Arc::from(&ranges[..5]);
            let mut exact_four = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                four_ranges,
                filter_indices,
                output_indices,
                |fb| Ok::<_, io::Error>(eval(fb)),
            )
            .unwrap()
            .with_adaptive_fallback(4);
            for _ in 0..4 {
                assert!(matches!(
                    exact_four.next_step().unwrap(),
                    TwoPhaseStep::Batch(_)
                ));
            }
            assert!(matches!(
                exact_four.next_step().unwrap(),
                TwoPhaseStep::Finished
            ));
            assert!(!exact_four.stats().fell_back_to_single_phase);
        }

        #[test]
        fn two_phase_cancellation_stops_zero_match_scan_early() {
            let schema = wide_schema_with_metadata();
            let batches: Vec<_> = (0..10)
                .map(|b| make_wide_batch(&schema, b * 16, 16))
                .collect();
            let options = IpcWriteOptions::default()
                .try_with_compression(Some(CompressionType::LZ4_FRAME))
                .unwrap();
            let bytes = write_ipc_with_options(&schema, &batches, options);
            let ranges = build_ranges(&bytes, false);

            // 1. Pre-cancelled before first message: 0 messages read, 0 predicate calls.
            let pre_cancelled = Arc::new(AtomicBool::new(true));
            let eval_calls = Arc::new(AtomicUsize::new(0));
            let eval_calls_clone = Arc::clone(&eval_calls);
            let mut pre_reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                Arc::clone(&ranges),
                vec![1],
                vec![0, 1, 2, 5],
                move |fb| {
                    eval_calls_clone.fetch_add(1, Ordering::Relaxed);
                    Ok::<_, io::Error>(BooleanArray::from(vec![false; fb.num_rows()]))
                },
            )
            .unwrap()
            .with_cancel_flag(pre_cancelled);
            assert!(pre_reader.next().is_none());
            assert_eq!(pre_reader.stats().messages_scanned, 0);
            assert_eq!(eval_calls.load(Ordering::Relaxed), 0);

            // 2. Cancelled during message 0 on an all-zero-match stream: stops after
            // 1 message instead of scanning all 10 messages.
            let cancelled = Arc::new(AtomicBool::new(false));
            let cancelled_in_filter = Arc::clone(&cancelled);
            let mut reader = two_phase_filtered_reader(
                Cursor::new(bytes.as_slice()),
                ranges,
                vec![1],
                vec![0, 1, 2, 5],
                move |fb| {
                    cancelled_in_filter.store(true, Ordering::Relaxed);
                    Ok::<_, io::Error>(BooleanArray::from(vec![false; fb.num_rows()]))
                },
            )
            .unwrap()
            .with_cancel_flag(cancelled);
            assert!(reader.next().is_none());
            assert_eq!(reader.stats().messages_scanned, 1);
            assert_eq!(reader.stats().batches_skipped_zero_matches, 1);
            assert_eq!(reader.stats().phase2_decodes, 0);
            // Fused after cancellation
            assert!(matches!(
                reader.next_step().unwrap(),
                TwoPhaseStep::Finished
            ));
        }
    }
}

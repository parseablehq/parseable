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

//! Staged rows served from their `.arrows` / `.arrows.part` files instead of
//! from Arrow batches pinned in memory.
//!
//! A source is an open file descriptor plus the exact acknowledged byte length
//! `L` of its IPC stream. Descriptors are opened while a capture holds the
//! stream's publication lock (shared) and writer lock, so the file cannot be
//! published, discarded or renamed past its recorded name at that moment.
//! A descriptor stays valid across later renames (`.arrows.part` ->
//! `.arrows` -> `processing_*`) and unlinks, so a running query never races
//! with conversion or retirement. Descriptors live only as long as a query's
//! capture: idle streams hold none.

use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::Arc,
};

use arrow_array::{BooleanArray, RecordBatch};
use arrow_ipc::reader::StreamReader;
use arrow_schema::{ArrowError, Schema};

use super::{
    StagingError,
    reader::{
        DEFAULT_ADAPTIVE_FALLBACK_CONSECUTIVE_MATCHES, MessageRangeReader, RangeBatchReader,
        TwoPhaseFilteredReader, ValidatedIpcMessage, ValidatedPrefixPlan, exact_prefix_reader,
        plan_exact_prefix, reader_for_plan, two_phase_filtered_reader,
    },
};
use crate::utils::arrow::batch_adapter::BatchAdapter;

/// Reads `[0, len)` of a shared file with positional reads, so clones of one
/// descriptor never share or move a file offset.
#[derive(Debug)]
pub(crate) struct BoundedFile {
    file: Arc<File>,
    position: u64,
    len: u64,
}

impl BoundedFile {
    fn new(file: Arc<File>, len: u64) -> Self {
        Self {
            file,
            position: 0,
            len,
        }
    }
}

#[cfg(unix)]
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    std::os::unix::fs::FileExt::read_at(file, buf, offset)
}

#[cfg(windows)]
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    std::os::windows::fs::FileExt::seek_read(file, buf, offset)
}

impl Read for BoundedFile {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let remaining = self.len.saturating_sub(self.position);
        if remaining == 0 || buf.is_empty() {
            return Ok(0);
        }
        let max = buf
            .len()
            .min(usize::try_from(remaining).unwrap_or(usize::MAX));
        let read = read_at(&self.file, &mut buf[..max], self.position)?;
        self.position += read as u64;
        Ok(read)
    }
}

impl Seek for BoundedFile {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let target = match pos {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::End(delta) => self
                .len
                .min(self.file.metadata()?.len())
                .checked_add_signed(delta),
            SeekFrom::Current(delta) => self.position.checked_add_signed(delta),
        };
        let target = target.ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "invalid seek in staging file")
        })?;
        self.position = target;
        Ok(target)
    }
}

/// Certified bounds of the millisecond p_timestamp column. Keeping both
/// extrema under one discriminant makes an index entry 40 bytes on 64-bit.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum TimestampBounds {
    Unknown,
    HasNulls,
    NonNull { min: i64, max: i64 },
}

#[derive(Debug, Clone, Copy)]
pub struct IndexedIpcBatch {
    pub offset: u64,
    pub length: u32,
    pub num_rows: u32,
    pub timestamp: TimestampBounds,
}

impl IndexedIpcBatch {
    fn end(&self) -> u64 {
        self.offset + u64::from(self.length)
    }
}

/// Only flush publishes entries. A snapshot owns its selected prefix across
/// further appends, cache clears, publication renames and retirement.
#[derive(Debug)]
pub(super) struct AcknowledgedIpcIndex {
    schema: Arc<Schema>,
    schema_len: u64,
    batches: parking_lot::Mutex<Vec<IndexedIpcBatch>>,
}

impl AcknowledgedIpcIndex {
    pub(super) fn new(schema: Arc<Schema>, schema_len: u64) -> Self {
        Self {
            schema,
            schema_len,
            batches: Default::default(),
        }
    }

    pub(super) fn commit(&self, provisional: &mut Vec<IndexedIpcBatch>) {
        let mut entries = self.batches.lock();
        let mut expected = entries.last().map_or(self.schema_len, IndexedIpcBatch::end);
        for entry in provisional.drain(..) {
            // A message too large for a compact entry leaves a gap. Keep the
            // earlier index valid and let later captures use the byte scanner.
            if entry.offset != expected {
                break;
            }
            expected = entry.end();
            entries.push(entry);
        }
    }

    pub(super) fn snapshot(self: &Arc<Self>, start: u64, end: u64) -> Option<IpcIndexSnapshot> {
        let start = if start == 0 { self.schema_len } else { start };
        let entries = self.batches.lock();
        let first = entries.partition_point(|entry| entry.offset < start);
        let past = entries.partition_point(|entry| entry.offset < end);
        let selected = entries.get(first..past)?;
        if selected.first()?.offset != start || selected.last()?.end() != end {
            return None;
        }
        Some(IpcIndexSnapshot {
            schema_len: usize::try_from(self.schema_len).ok()?,
            index: Arc::clone(self),
            first,
            past,
        })
    }
}

#[derive(Debug, Clone)]
pub(super) struct IpcIndexSnapshot {
    schema_len: usize,
    index: Arc<AcknowledgedIpcIndex>,
    first: usize,
    past: usize,
}

/// The exact acknowledged prefix of one staging file, opened for reading.
#[derive(Debug, Clone)]
pub struct StagingDiskSource {
    file: Arc<File>,
    // Rows are the messages in `[start, len)`, after the schema message.
    start: u64,
    len: u64,
    path: PathBuf,
    index: Option<IpcIndexSnapshot>,
}

/// Forward or reverse record batches of a [`StagingDiskSource`].
pub(crate) type StagingDiskReader = StreamReader<io::BufReader<MessageRangeReader<BoundedFile>>>;

/// Two-phase filter-first record batch reader over a [`StagingDiskSource`].
#[allow(dead_code)] // Wired into StagingDiskPartition during Q4 integration.
pub(crate) type StagingTwoPhaseDiskReader<F> = TwoPhaseFilteredReader<BoundedFile, F>;

impl StagingDiskSource {
    /// Opens the first of `candidates` that exists.
    ///
    /// Pending files are renamed outside the writer lock right after their
    /// memory entry is re-keyed, so at capture time the file is either at its
    /// entry's key or still at the previous name. Trying key, previous, key
    /// again covers a rename that completes between the attempts; nothing can
    /// re-key the entry meanwhile because the caller holds the writer lock.
    pub(crate) fn open_first(
        candidates: &[&Path],
        start: u64,
        len: u64,
    ) -> Result<Self, StagingError> {
        let mut last_err = None;
        for path in candidates {
            match File::open(path) {
                Ok(file) => {
                    return Ok(Self {
                        file: Arc::new(file),
                        start,
                        len,
                        index: None,
                        path: path.to_path_buf(),
                    });
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => last_err = Some(err),
                Err(err) => return Err(err.into()),
            }
        }
        Err(last_err
            .map(|err| {
                io::Error::new(
                    err.kind(),
                    format!("staging file {:?} is missing: {err}", candidates.first()),
                )
            })
            .unwrap_or_else(|| io::Error::other("no staging file candidates"))
            .into())
    }

    pub(super) fn with_index(mut self, index: Option<IpcIndexSnapshot>) -> Self {
        self.index = index;
        self
    }

    /// Immutable acknowledged record-batch locations and statistics for this range.
    pub fn indexed_batches(&self) -> Option<Vec<IndexedIpcBatch>> {
        let snap = self.index.as_ref()?;
        let entries = snap.index.batches.lock();
        Some(entries[snap.first..snap.past].to_vec())
    }

    #[cfg(test)]
    pub(super) fn shares_index_with(&self, other: &Self) -> bool {
        match (&self.index, &other.index) {
            (Some(a), Some(b)) => {
                Arc::ptr_eq(&a.index, &b.index) && a.first == b.first && a.past == b.past
            }
            _ => false,
        }
    }

    /// The path the file had when it was opened. It may have been renamed or
    /// unlinked since; the descriptor still reads the same inode.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Acknowledged length of the file up to the last row this source covers.
    pub fn len(&self) -> u64 {
        self.len
    }

    /// Offset of the first message this source covers; `0` for all of them.
    pub fn start(&self) -> u64 {
        self.start
    }

    pub fn is_empty(&self) -> bool {
        self.len <= self.start
    }

    pub(crate) fn validate_file_len(&self) -> Result<(), StagingError> {
        let actual_len = self
            .file
            .metadata()
            .map_err(|err| {
                StagingError::ObjectStorage(io::Error::new(
                    err.kind(),
                    format!("staging file {:?}: {err}", self.path),
                ))
            })?
            .len();
        if actual_len < self.len {
            return Err(StagingError::ObjectStorage(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "staging file {:?} truncated: actual length {actual_len} < acknowledged {}",
                    self.path, self.len
                ),
            )));
        }
        Ok(())
    }

    /// Validates the file prefix `[start, len)` and returns its parsed schema
    /// and complete IPC message index for parallel range reads, column
    /// projection pushdown, and zero-body-read row counting.
    pub(crate) fn plan_prefix(&self) -> Result<ValidatedPrefixPlan, StagingError> {
        self.plan_indexed_or_scan(None, false)
            .map(|(plan, _, _)| plan)
    }

    /// Prune against an exact `[start_ms, end_ms)` predicate on `p_timestamp`.
    /// Set `fold_counts` only for a row count with no other residual predicate.
    /// Folded rows are excluded from the returned messages. All remaining
    /// messages still need the caller's ordinary predicate evaluation.
    #[cfg(test)]
    pub(crate) fn plan_prefix_for_time_range(
        &self,
        start_ms: i64,
        end_ms: i64,
        fold_counts: bool,
    ) -> Result<(ValidatedPrefixPlan, u64), StagingError> {
        self.plan_indexed_or_scan(Some((Some(start_ms), Some(end_ms))), fold_counts)
            .map(|(plan, folded, _)| (plan, folded))
    }

    /// Plans the prefix with optional half-open `[start_ms, end_ms)` time-range
    /// pruning/count folding (`None` means unbounded on that side) and returns
    /// certified per-message `p_timestamp` bounds when the source carries an
    /// in-memory IPC index.
    pub(crate) fn plan_prefix_with_bounds(
        &self,
        time: Option<(Option<i64>, Option<i64>)>,
        fold_counts: bool,
    ) -> Result<(ValidatedPrefixPlan, u64, Option<Vec<TimestampBounds>>), StagingError> {
        self.plan_indexed_or_scan(time, fold_counts)
    }

    fn plan_indexed_or_scan(
        &self,
        time: Option<(Option<i64>, Option<i64>)>,
        fold_counts: bool,
    ) -> Result<(ValidatedPrefixPlan, u64, Option<Vec<TimestampBounds>>), StagingError> {
        if let Some(snap) = &self.index {
            let entries = snap.index.batches.lock();
            let batches = &entries[snap.first..snap.past];
            let mut messages = Vec::with_capacity(batches.len());
            let mut bounds = Vec::with_capacity(batches.len());
            let mut folded = 0u64;
            for batch in batches {
                if let (Some((start_ms, end_ms)), TimestampBounds::NonNull { min, max }) =
                    (time, batch.timestamp)
                {
                    let empty_range = matches!((start_ms, end_ms), (Some(s), Some(e)) if s >= e);
                    let outside = empty_range
                        || start_ms.is_some_and(|s| max < s)
                        || end_ms.is_some_and(|e| min >= e);
                    if outside {
                        continue;
                    }
                    let fully_inside =
                        start_ms.is_none_or(|s| min >= s) && end_ms.is_none_or(|e| max < e);
                    if fold_counts && fully_inside {
                        folded =
                            folded
                                .checked_add(u64::from(batch.num_rows))
                                .ok_or_else(|| {
                                    io::Error::new(
                                        io::ErrorKind::InvalidData,
                                        "indexed row count overflow",
                                    )
                                })?;
                        continue;
                    }
                }
                messages.push(ValidatedIpcMessage {
                    offset: batch.offset,
                    size: batch.length as usize,
                    rows: Some(batch.num_rows as usize),
                });
                bounds.push(batch.timestamp);
            }
            return Ok((
                ValidatedPrefixPlan {
                    schema: Arc::clone(&snap.index.schema),
                    schema_range: (0, snap.schema_len),
                    messages,
                    has_dictionaries: false,
                },
                folded,
                Some(bounds),
            ));
        }
        self.validate_file_len()?;
        plan_exact_prefix(
            BoundedFile::new(Arc::clone(&self.file), self.len),
            self.start,
            self.len,
        )
        .map(|plan| (plan, 0, None))
        .map_err(|err| {
            StagingError::ObjectStorage(io::Error::new(
                err.kind(),
                format!("staging file {:?}: {err}", self.path),
            ))
        })
    }

    /// Builds a `StreamReader` over pre-validated IPC message ranges of this
    /// file (starting with the schema message), re-checking file length at
    /// execution time and reading only `projection` columns when specified.
    pub(crate) fn reader_for_ranges(
        &self,
        ranges: Arc<[(u64, usize)]>,
        projection: Option<Vec<usize>>,
        buffer_bytes: usize,
    ) -> Result<RangeBatchReader<BoundedFile>, StagingError> {
        self.validate_file_len()?;
        RangeBatchReader::try_new(
            BoundedFile::new(Arc::clone(&self.file), self.len),
            ranges,
            projection,
            buffer_bytes,
            self.index.as_ref().map(|i| i.index.schema.clone()),
        )
        .map_err(|err| {
            StagingError::ObjectStorage(io::Error::new(
                err.kind(),
                format!("staging file {:?}: {err}", self.path),
            ))
        })
    }

    /// Builds a two-phase filter-first Arrow IPC reader over pre-validated
    /// non-dictionary message ranges of this file (`ranges[0]` = schema,
    /// `ranges[1..]` = record batches), re-checking file length at open time.
    ///
    /// For each message, decodes only `filter_indices`, evaluates `eval_filter`
    /// on that narrow batch, and decodes `output_indices \ filter_indices` only
    /// when at least one row matches. Defaults to adaptive fallback to
    /// single-phase streaming [`StreamReader`] after
    /// [`DEFAULT_ADAPTIVE_FALLBACK_CONSECUTIVE_MATCHES`] consecutive matching
    /// batches with zero skipped batches.
    pub(crate) fn two_phase_filtered_reader<F, E>(
        &self,
        ranges: Arc<[(u64, usize)]>,
        filter_indices: Vec<usize>,
        output_indices: Vec<usize>,
        eval_filter: F,
    ) -> Result<StagingTwoPhaseDiskReader<F>, StagingError>
    where
        F: FnMut(&RecordBatch) -> Result<BooleanArray, E>,
    {
        self.validate_file_len()?;
        two_phase_filtered_reader(
            BoundedFile::new(Arc::clone(&self.file), self.len),
            ranges,
            filter_indices,
            output_indices,
            eval_filter,
        )
        .map(|reader| reader.with_adaptive_fallback(DEFAULT_ADAPTIVE_FALLBACK_CONSECUTIVE_MATCHES))
        .map_err(|err| {
            StagingError::ObjectStorage(io::Error::new(
                err.kind(),
                format!("staging file {:?}: {err}", self.path),
            ))
        })
    }

    /// Record batches of the prefix, in file order or newest first. Fails
    /// unless the complete IPC messages end exactly at the recorded length.
    pub(crate) fn reader(&self, reverse: bool) -> Result<StagingDiskReader, StagingError> {
        self.validate_file_len()?;
        let reader = BoundedFile::new(Arc::clone(&self.file), self.len);
        if self.index.is_some() {
            reader_for_plan(reader, self.plan_prefix()?, reverse)
        } else {
            exact_prefix_reader(reader, self.start, self.len, reverse)
        }
        .map_err(|err| {
            StagingError::ObjectStorage(io::Error::new(
                err.kind(),
                format!("staging file {:?}: {err}", self.path),
            ))
        })
    }

    /// Reads every batch in file order, adapted to `schema`.
    pub(crate) fn read_adapted(
        &self,
        adapter: &mut BatchAdapter,
        batches: &mut Vec<RecordBatch>,
    ) -> Result<(), StagingError> {
        for batch in self.reader(false)? {
            let batch = batch.map_err(|err| self.decode_error(err))?;
            batches.push(adapter.adapt(&batch)?);
        }
        Ok(())
    }

    pub(crate) fn decode_error(&self, err: ArrowError) -> StagingError {
        StagingError::Arrow(ArrowError::IpcError(format!(
            "staging file {:?}: {err}",
            self.path
        )))
    }
}

/// Staged rows captured for one query: in-memory batches already adapted to
/// the query schema, plus disk-backed sources still to be read. Together they
/// hold every acknowledged unconverted row exactly once.
#[derive(Debug, Default)]
pub struct StagingCapture {
    pub memory: Vec<RecordBatch>,
    pub disk: Vec<StagingDiskSource>,
}

impl StagingCapture {
    /// Reads the disk sources into memory, after the memory batches.
    pub fn into_record_batches(
        self,
        schema: &Arc<Schema>,
    ) -> Result<Vec<RecordBatch>, StagingError> {
        let mut batches = self.memory;
        if !self.disk.is_empty() {
            let mut adapter = BatchAdapter::new(Arc::clone(schema));
            for source in &self.disk {
                source.read_adapted(&mut adapter, &mut batches)?;
            }
        }
        Ok(batches)
    }

    pub fn num_disk_bytes(&self) -> u64 {
        self.disk
            .iter()
            .map(|source| source.len.saturating_sub(source.start))
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs::OpenOptions,
        io,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    };

    use arrow_array::{
        BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
        cast::AsArray, types::Int64Type,
    };
    use arrow_ipc::{
        CompressionType, root_as_message,
        writer::{IpcWriteOptions, StreamWriter},
    };
    use arrow_schema::{DataType, Field, Schema};
    use arrow_select::filter::filter_record_batch;
    use temp_dir::TempDir;

    use super::StagingDiskSource;
    use crate::parseable::staging::{
        StagingError,
        reader::{TwoPhaseFallbackReason, TwoPhaseReadError, TwoPhaseStep},
    };

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
            Field::new("payload", DataType::Binary, false),
            Field::new("message", DataType::Utf8, true),
        ]))
    }

    fn make_batch(schema: &Arc<Schema>, start_id: i64, rows: usize) -> RecordBatch {
        let id = Int64Array::from_iter_values((0..rows).map(|i| start_id + i as i64));
        let level = StringArray::from_iter((0..rows).map(|i| match (start_id as usize + i) % 4 {
            0 => Some("error"),
            1 => Some("warn"),
            2 => Some("info"),
            _ => None,
        }));
        let score = Float64Array::from_iter(
            (0..rows).map(|i| (i % 5 != 0).then_some(start_id as f64 + i as f64 * 0.5)),
        );
        let payload = BinaryArray::from_iter_values(
            (0..rows)
                .map(|i| format!("disk-payload-{start_id}-{i}-{}", "Z".repeat(96)).into_bytes()),
        );
        let message =
            StringArray::from_iter((0..rows).map(|i| {
                (i % 6 != 0).then(|| format!("log-msg-{start_id}-{i}-{}", "M".repeat(64)))
            }));
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(id),
                Arc::new(level),
                Arc::new(score),
                Arc::new(payload),
                Arc::new(message),
            ],
        )
        .unwrap()
    }

    fn write_lz4_stream(schema: &Arc<Schema>, batches: &[RecordBatch]) -> (Vec<u8>, Vec<u64>) {
        let options = IpcWriteOptions::default()
            .try_with_compression(Some(CompressionType::LZ4_FRAME))
            .unwrap();
        let mut writer = StreamWriter::try_new_with_options(Vec::new(), schema, options).unwrap();
        let mut batch_offsets = Vec::with_capacity(batches.len());
        for batch in batches {
            batch_offsets.push(writer.get_ref().len() as u64);
            writer.write(batch).unwrap();
        }
        (writer.get_ref().clone(), batch_offsets)
    }

    fn single_phase_disk_reference(
        source: &StagingDiskSource,
        ranges: Arc<[(u64, usize)]>,
        output_indices: &[usize],
        filter_positions_in_output: &[usize],
        mut eval: impl FnMut(&RecordBatch) -> BooleanArray,
    ) -> Vec<RecordBatch> {
        let reader = source
            .reader_for_ranges(ranges, Some(output_indices.to_vec()), 64 * 1024)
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
            out.push(filter_record_batch(&batch, &mask).unwrap());
        }
        out
    }

    #[test]
    fn indexed_time_range_folds_only_certified_rows_and_reads_boundaries() {
        use super::TimestampBounds;
        use crate::parseable::staging::{
            memory_budget::StagingMemoryBudget,
            writer::{MemWriter, Writer},
        };
        use crate::utils::time::TimeRange;
        use arrow_array::{ArrayRef, TimestampMillisecondArray};
        use arrow_schema::TimeUnit;
        use chrono::Utc;

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("time.arrows");
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "p_timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("payload", DataType::Utf8, false),
        ]));
        let mut writer = Writer {
            mem: Some(MemWriter::with_budget(StagingMemoryBudget::new(0))),
            disk: Default::default(),
        };
        for times in [
            vec![Some(-2), Some(-1)],
            vec![Some(12), Some(15), Some(12)],
            vec![Some(10), Some(25), Some(10)],
            vec![Some(20)],
            vec![Some(14), None],
            vec![Some(9), Some(11)],
        ] {
            let payload = Arc::new(StringArray::from(vec!["unused"; times.len()])) as ArrayRef;
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(TimestampMillisecondArray::from(times)), payload],
            )
            .unwrap();
            writer
                .push_disk_and_memory(
                    "time.arrows",
                    "time",
                    &batch,
                    path.clone(),
                    TimeRange::granularity_range(Utc::now(), crate::OBJECT_STORE_DATA_GRANULARITY),
                )
                .unwrap();
        }
        let source = writer.capture(&schema).unwrap().disk.pop().unwrap();
        let index = source.indexed_batches().unwrap();
        assert_eq!(index.len(), 6);
        assert_eq!(
            index[2].timestamp,
            TimestampBounds::NonNull { min: 10, max: 25 }
        );
        assert_eq!(index[4].timestamp, TimestampBounds::HasNulls);
        assert_eq!(std::mem::size_of::<super::IndexedIpcBatch>(), 40);

        let (plan, folded) = source.plan_prefix_for_time_range(10, 20, true).unwrap();
        assert_eq!(folded, 3);
        assert_eq!(
            plan.messages.iter().map(|m| m.offset).collect::<Vec<_>>(),
            [index[2].offset, index[4].offset, index[5].offset]
        );
        let mut ranges = vec![plan.schema_range];
        ranges.extend(plan.messages.iter().map(|m| (m.offset, m.size)));
        let mut total = folded;
        for batch in source
            .reader_for_ranges(ranges.into(), Some(vec![0]), 8192)
            .unwrap()
        {
            let batch = batch.unwrap();
            let times = batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            total += times
                .iter()
                .flatten()
                .filter(|t| (10..20).contains(t))
                .count() as u64;
        }
        assert_eq!(total, 7);
        let (plan, folded) = source.plan_prefix_for_time_range(10, 20, false).unwrap();
        assert_eq!(plan.messages.len(), 4);
        assert_eq!(folded, 0);

        let unindexed = StagingDiskSource::open_first(&[source.path()], 0, source.len()).unwrap();
        let (plan, folded) = unindexed.plan_prefix_for_time_range(10, 20, true).unwrap();
        assert_eq!(plan.messages.len(), 6);
        assert_eq!(folded, 0);

        // An unreadable prefix still permits purely in-memory planning. The
        // executor's independent length check catches physical truncation.
        OpenOptions::new()
            .write(true)
            .open(source.path())
            .unwrap()
            .set_len(0)
            .unwrap();
        assert!(source.validate_file_len().is_err());
        assert!(unindexed.plan_prefix_for_time_range(10, 20, true).is_err());
        assert_eq!(
            source.plan_prefix_for_time_range(10, 20, true).unwrap().1,
            3
        );
    }

    #[test]
    fn disk_source_two_phase_matches_single_phase_forward_reverse_and_nonzero_start() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("wide_lz4.arrows");
        let schema = test_schema();
        let batches: Vec<_> = (0..5).map(|b| make_batch(&schema, b * 40, 40)).collect();
        let (bytes, batch_offsets) = write_lz4_stream(&schema, &batches);
        std::fs::write(&path, &bytes).unwrap();

        let filter_indices = vec![0usize, 1usize]; // id, level
        let output_indices = vec![0usize, 1, 2, 3, 4];

        // Test both start == 0 (full file) and start > 0 (slice from batch 2 onward)
        for &start in &[0u64, batch_offsets[2]] {
            let source =
                StagingDiskSource::open_first(&[&path], start, bytes.len() as u64).unwrap();
            let plan = source.plan_prefix().unwrap();
            assert!(!plan.has_dictionaries);
            if start == 0 {
                assert_eq!(plan.messages.len(), 5);
            } else {
                assert_eq!(plan.messages.len(), 3);
            }

            for reverse in [false, true] {
                let mut messages = plan.messages.clone();
                if reverse {
                    messages.reverse();
                }
                let mut ranges = Vec::with_capacity(messages.len() + 1);
                ranges.push(plan.schema_range);
                ranges.extend(messages.into_iter().map(|m| (m.offset, m.size)));
                let ranges: Arc<[(u64, usize)]> = Arc::from(ranges);

                // 0% match
                let eval_none = |fb: &RecordBatch| BooleanArray::from(vec![false; fb.num_rows()]);
                let expected_none = single_phase_disk_reference(
                    &source,
                    Arc::clone(&ranges),
                    &output_indices,
                    &[0, 1],
                    eval_none,
                );
                let mut reader_none = source
                    .two_phase_filtered_reader(
                        Arc::clone(&ranges),
                        filter_indices.clone(),
                        output_indices.clone(),
                        |fb| Ok::<_, io::Error>(eval_none(fb)),
                    )
                    .unwrap();
                let actual_none: Vec<_> =
                    (&mut reader_none).collect::<Result<Vec<_>, _>>().unwrap();
                assert_eq!(actual_none, expected_none);
                assert!(actual_none.is_empty());
                assert_eq!(reader_none.stats().phase2_decodes, 0);

                // Selective predicate with nulls (`level == "error" && id % 8 == 0`)
                let eval_selective = |fb: &RecordBatch| {
                    let ids = fb.column(0).as_primitive::<Int64Type>();
                    let levels = fb.column(1).as_string::<i32>();
                    BooleanArray::from_iter(
                        ids.values()
                            .iter()
                            .zip(levels.iter())
                            .map(|(&id, level)| level.map(|lvl| lvl == "error" && id % 8 == 0)),
                    )
                };
                let expected_selective = single_phase_disk_reference(
                    &source,
                    Arc::clone(&ranges),
                    &output_indices,
                    &[0, 1],
                    eval_selective,
                );
                let actual_selective: Vec<_> = source
                    .two_phase_filtered_reader(
                        Arc::clone(&ranges),
                        filter_indices.clone(),
                        output_indices.clone(),
                        |fb| Ok::<_, io::Error>(eval_selective(fb)),
                    )
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                assert_eq!(actual_selective, expected_selective);
                assert!(!actual_selective.is_empty());

                // 100% match
                let eval_all = |fb: &RecordBatch| BooleanArray::from(vec![true; fb.num_rows()]);
                let expected_all = single_phase_disk_reference(
                    &source,
                    Arc::clone(&ranges),
                    &output_indices,
                    &[0, 1],
                    eval_all,
                );
                let mut reader_all = source
                    .two_phase_filtered_reader(
                        ranges,
                        filter_indices.clone(),
                        output_indices.clone(),
                        |fb| Ok::<_, io::Error>(eval_all(fb)),
                    )
                    .unwrap();
                let actual_all: Vec<_> = (&mut reader_all).collect::<Result<Vec<_>, _>>().unwrap();
                assert_eq!(actual_all, expected_all);
                assert_eq!(reader_all.stats().batches_partially_matched, 0);
            }
        }
    }

    #[test]
    fn disk_source_two_phase_fails_closed_on_post_plan_truncation() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("trunc.arrows");
        let schema = test_schema();
        let batches = vec![make_batch(&schema, 0, 20), make_batch(&schema, 20, 20)];
        let (bytes, _) = write_lz4_stream(&schema, &batches);
        std::fs::write(&path, &bytes).unwrap();

        let source = StagingDiskSource::open_first(&[&path], 0, bytes.len() as u64).unwrap();
        let plan = source.plan_prefix().unwrap();
        let mut ranges = Vec::with_capacity(plan.messages.len() + 1);
        ranges.push(plan.schema_range);
        ranges.extend(plan.messages.iter().map(|m| (m.offset, m.size)));
        let ranges: Arc<[(u64, usize)]> = Arc::from(ranges);

        // Case B: Open reader while file is intact, read batch 0, then truncate
        // the file mid-batch-1 before reading batch 1 -> fails closed with Io(InvalidData).
        let mut live_reader = source
            .two_phase_filtered_reader(Arc::clone(&ranges), vec![0], vec![0, 1, 2, 3, 4], |fb| {
                Ok::<_, io::Error>(BooleanArray::from(vec![true; fb.num_rows()]))
            })
            .unwrap();
        assert_eq!(live_reader.next().unwrap().unwrap().num_rows(), 20);

        let trunc_len = (plan.messages[1].offset as usize + plan.messages[1].size / 2) as u64;
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(trunc_len)
            .unwrap();

        match live_reader.next().unwrap().unwrap_err() {
            TwoPhaseReadError::Io(io_err) => {
                assert_eq!(io_err.kind(), io::ErrorKind::InvalidData);
            }
            other => panic!("expected Io(InvalidData) on mid-scan truncation, got {other:?}"),
        }
        assert!(live_reader.next().is_none());

        // Case A: Opening a new reader after truncation fails immediately at
        // `validate_file_len()`.
        let open_err = source
            .two_phase_filtered_reader(ranges, vec![0], vec![0, 1, 2, 3, 4], |fb| {
                Ok::<_, io::Error>(BooleanArray::from(vec![true; fb.num_rows()]))
            })
            .unwrap_err();
        assert!(
            matches!(
                open_err,
                StagingError::ObjectStorage(ref e) if e.kind() == io::ErrorKind::UnexpectedEof
            ),
            "expected UnexpectedEof from validate_file_len, got {open_err:?}"
        );
    }

    #[test]
    fn disk_source_two_phase_skips_non_filter_columns_on_zero_match_batch() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("skip_non_filter.arrows");
        let schema = test_schema();
        let batches = vec![make_batch(&schema, 0, 32), make_batch(&schema, 100, 32)];
        let (mut bytes, _) = write_lz4_stream(&schema, &batches);
        std::fs::write(&path, &bytes).unwrap();

        let source = StagingDiskSource::open_first(&[&path], 0, bytes.len() as u64).unwrap();
        let plan = source.plan_prefix().unwrap();
        let mut ranges = Vec::with_capacity(plan.messages.len() + 1);
        ranges.push(plan.schema_range);
        ranges.extend(plan.messages.iter().map(|m| (m.offset, m.size)));
        let ranges: Arc<[(u64, usize)]> = Arc::from(ranges);

        // Corrupt the LZ4-compressed `payload` column (col 3 -> buffer index 9:
        // col 0 Int64 = 2 bufs [0,1], col 1 Utf8 = 3 bufs [2,3,4],
        // col 2 Float64 = 2 bufs [5,6], col 3 Binary = 3 bufs [7,8,9]) in batch 1.
        let (rb1_off, rb1_size) = ranges[2];
        let rb1_slice = &bytes[rb1_off as usize..(rb1_off as usize + rb1_size)];
        let meta_len = i32::from_le_bytes(rb1_slice[4..8].try_into().unwrap()) as usize;
        let msg = root_as_message(&rb1_slice[8..8 + meta_len]).unwrap();
        let rb_msg = msg.header_as_record_batch().unwrap();
        let payload_values_buf = rb_msg.buffers().unwrap().get(9);
        let corrupt_start = rb1_off as usize + 8 + meta_len + payload_values_buf.offset() as usize;
        let corrupt_end = corrupt_start + payload_values_buf.length() as usize;
        for byte in &mut bytes[corrupt_start + 8..corrupt_end] {
            *byte ^= 0xFF;
        }
        std::fs::write(&path, &bytes).unwrap();

        let source = StagingDiskSource::open_first(&[&path], 0, bytes.len() as u64).unwrap();

        // Predicate matches only rows in batch 0 (id < 10); batch 1 has 0 matches,
        // so its corrupted `payload` column must NEVER be decompressed.
        let mut reader = source
            .two_phase_filtered_reader(Arc::clone(&ranges), vec![0], vec![0, 1, 2, 3, 4], |fb| {
                let ids = fb.column(0).as_primitive::<Int64Type>();
                Ok::<_, io::Error>(BooleanArray::from_iter(
                    ids.values().iter().map(|&id| Some(id < 10)),
                ))
            })
            .unwrap();
        let out: Vec<_> = (&mut reader).collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].num_rows(), 10);
        assert_eq!(reader.stats().messages_scanned, 2);
        assert_eq!(reader.stats().batches_partially_matched, 1);
        assert_eq!(reader.stats().batches_skipped_zero_matches, 1);
        assert_eq!(reader.stats().phase2_decodes, 1);

        // Matching a row in batch 1 forces Phase 2 on batch 1 and fails closed.
        let mut failing_reader = source
            .two_phase_filtered_reader(ranges, vec![0], vec![0, 1, 2, 3, 4], |fb| {
                let ids = fb.column(0).as_primitive::<Int64Type>();
                Ok::<_, io::Error>(BooleanArray::from_iter(
                    ids.values().iter().map(|&id| Some(id == 105)),
                ))
            })
            .unwrap();
        assert!(matches!(
            failing_reader.next().unwrap().unwrap_err(),
            TwoPhaseReadError::Arrow(_)
        ));
    }

    #[test]
    fn disk_source_two_phase_defaults_to_adaptive_fallback_and_supports_cancellation() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("adaptive_cancel.arrows");
        let schema = test_schema();
        let batches: Vec<_> = (0..6).map(|b| make_batch(&schema, b * 25, 25)).collect();
        let (bytes, _) = write_lz4_stream(&schema, &batches);
        std::fs::write(&path, &bytes).unwrap();

        let source = StagingDiskSource::open_first(&[&path], 0, bytes.len() as u64).unwrap();
        let plan = source.plan_prefix().unwrap();
        let mut ranges = Vec::with_capacity(plan.messages.len() + 1);
        ranges.push(plan.schema_range);
        ranges.extend(plan.messages.iter().map(|m| (m.offset, m.size)));
        let ranges: Arc<[(u64, usize)]> = Arc::from(ranges);

        let eval_matching = |fb: &RecordBatch| {
            let ids = fb.column(0).as_primitive::<Int64Type>();
            BooleanArray::from_iter(ids.values().iter().map(|&id| Some(id % 2 == 0)))
        };
        let expected = single_phase_disk_reference(
            &source,
            Arc::clone(&ranges),
            &[0, 1, 2, 3, 4],
            &[0],
            eval_matching,
        );

        // Default adaptive fallback (4 consecutive matches) via explicit `next_step()`.
        let mut step_reader = source
            .two_phase_filtered_reader(Arc::clone(&ranges), vec![0], vec![0, 1, 2, 3, 4], |fb| {
                Ok::<_, io::Error>(eval_matching(fb))
            })
            .unwrap();
        let mut combined = Vec::new();
        for _ in 0..4 {
            match step_reader.next_step().unwrap() {
                TwoPhaseStep::Batch(batch) => combined.push(batch),
                other => panic!("expected batch, got {other:?}"),
            }
        }
        let resume_idx = match step_reader.next_step().unwrap() {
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
            other => panic!("expected adaptive fallback, got {other:?}"),
        };
        let remaining = step_reader.remaining_ranges_with_schema(resume_idx);
        let stream = source
            .reader_for_ranges(remaining, None, 64 * 1024)
            .unwrap();
        for batch in stream {
            let batch = batch.unwrap();
            let filter_batch = batch.project(&[0]).unwrap();
            let mask = eval_matching(&filter_batch);
            if mask.true_count() > 0 {
                combined.push(filter_record_batch(&batch, &mask).unwrap());
            }
        }
        assert_eq!(combined, expected);

        // Seamless `Iterator` fallback via StagingDiskSource defaults.
        let mut iter_reader = source
            .two_phase_filtered_reader(Arc::clone(&ranges), vec![0], vec![0, 1, 2, 3, 4], |fb| {
                Ok::<_, io::Error>(eval_matching(fb))
            })
            .unwrap();
        let iter_actual: Vec<_> = (&mut iter_reader).collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(iter_actual, expected);
        assert!(iter_reader.stats().fell_back_to_single_phase);
        assert_eq!(iter_reader.stats().phase2_decodes, 4);

        // Cancellation stops zero-match disk scan after 1 message instead of all 6.
        let cancelled = Arc::new(AtomicBool::new(false));
        let cancelled_in_cb = Arc::clone(&cancelled);
        let mut cancel_reader = source
            .two_phase_filtered_reader(ranges, vec![0], vec![0, 1, 2, 3, 4], move |fb| {
                cancelled_in_cb.store(true, Ordering::Relaxed);
                Ok::<_, io::Error>(BooleanArray::from(vec![false; fb.num_rows()]))
            })
            .unwrap()
            .with_cancel_flag(cancelled);
        assert!(cancel_reader.next().is_none());
        assert_eq!(cancel_reader.stats().messages_scanned, 1);
        assert_eq!(cancel_reader.stats().phase2_decodes, 0);
    }
}

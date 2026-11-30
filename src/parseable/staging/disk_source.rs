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

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_schema::{ArrowError, Schema};

use super::{
    StagingError,
    reader::{
        MessageRangeReader, ValidatedPrefixPlan, exact_prefix_reader, plan_exact_prefix,
        stream_reader_for_ranges,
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
            SeekFrom::End(delta) => self.len.checked_add_signed(delta),
            SeekFrom::Current(delta) => self.position.checked_add_signed(delta),
        };
        let target = target.ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "invalid seek in staging file")
        })?;
        self.position = target;
        Ok(target)
    }
}

/// The exact acknowledged prefix of one staging file, opened for reading.
#[derive(Debug, Clone)]
pub struct StagingDiskSource {
    file: Arc<File>,
    // Rows are the messages in `[start, len)`, after the schema message.
    start: u64,
    len: u64,
    path: PathBuf,
}

/// Forward or reverse record batches of a [`StagingDiskSource`].
pub(crate) type StagingDiskReader = StreamReader<io::BufReader<MessageRangeReader<BoundedFile>>>;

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
        self.validate_file_len()?;
        plan_exact_prefix(
            BoundedFile::new(Arc::clone(&self.file), self.len),
            self.start,
            self.len,
        )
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
    ) -> Result<StagingDiskReader, StagingError> {
        self.validate_file_len()?;
        stream_reader_for_ranges(
            BoundedFile::new(Arc::clone(&self.file), self.len),
            ranges,
            projection,
            buffer_bytes,
        )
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
        exact_prefix_reader(
            BoundedFile::new(Arc::clone(&self.file), self.len),
            self.start,
            self.len,
            reverse,
        )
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

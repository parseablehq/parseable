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
    borrow::Cow,
    cell::RefCell,
    collections::{HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    str::FromStr,
    sync::{
        Arc, Weak,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
};

use arrow_array::{Array, RecordBatch, TimestampMillisecondArray};
use arrow_ipc::{
    CompressionType, MetadataVersion,
    writer::{
        DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions, StreamWriter,
        write_message,
    },
};
use arrow_schema::{ArrowError, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use chrono::{DateTime, Utc};
use once_cell::sync::Lazy;
use rand::distributions::{Alphanumeric, DistString};
use tracing::error;
use ulid::Ulid;

use crate::{
    parseable::{ARROW_FILE_EXTENSION, PART_FILE_EXTENSION},
    utils::{arrow::batch_adapter::BatchAdapter, time::TimeRange},
};

use super::{
    StagingError,
    disk_source::{
        AcknowledgedIpcIndex, IndexedIpcBatch, IpcIndexSnapshot, StagingCapture, StagingDiskSource,
        TimestampBounds,
    },
    memory_budget::{StagingMemoryBudget, global_budget},
};

/// Buffered batches that trigger coalescing into one read batch even when
/// they hold fewer than `N` rows, so a stream of tiny requests does not pin
/// thousands of separately allocated batches.
const MAX_MUTABLE_BATCHES: usize = 64;

// The app-log sweep at 1/10/100/1000 rows shows substantial space savings
// starting at 100 rows. Below that, frame setup dominates encoding CPU while
// IPC metadata/alignment dominate bytes. Keep this row cutoff cheap to evaluate.
const MIN_COMPRESSED_BATCH_ROWS: usize = 100;

// A few rows can still carry a lot of data (stack traces, payload dumps).
// Above this in-memory size the frame setup cost no longer matters and LZ4
// pays for itself, so such batches keep the compressed path whatever their
// row count. Wide schemas stay under it: 120 eight-byte columns padded to 128
// rows are about 123 KiB.
const MAX_UNCOMPRESSED_BATCH_BYTES: usize = 256 * 1024;

// 32 KiB coalesces small metadata/headers cleanly while keeping cold open
// writers compact (1,000 idle writers = ~32 MiB instead of 250 MiB). Large
// pre-encoded IPC batches (>32 KiB) bypass `BufWriter`'s internal copy and
// issue a single direct `write(2)` syscall.
const DISK_WRITER_BUFFER_BYTES: usize = 32 * 1024;

// Cached batches below this size are freed by the thread that evicted them,
// after it released its locks. Larger sets go to the drop thread: freeing
// gigabytes of small buffers takes long enough to stall ingestion.
const BACKGROUND_DROP_MIN_BYTES: usize = 8 << 20;
const MAX_DEFERRED_DROP_BYTES: usize = 64 << 20;
static DEFERRED_DROP_BYTES: AtomicUsize = AtomicUsize::new(0);

// A full Utf8 chunk uses (4095 + 1) * 4 = 16384 bytes of offsets.
const MEMORY_BATCH_ROWS: usize = 4095;

fn staging_options() -> IpcWriteOptions {
    IpcWriteOptions::try_new(8, false, MetadataVersion::V5).expect("valid staging IPC alignment")
}

static ZSTD_OPTIONS: Lazy<IpcWriteOptions> = Lazy::new(|| {
    const VAR: &str = "P_STAGING_IPC_ZSTD_LEVEL";
    let options = staging_options()
        .try_with_compression(Some(CompressionType::ZSTD))
        .expect("V5 supports compression");
    if let Ok(value) = std::env::var(VAR) {
        if let Some(options) = value
            .trim()
            .parse::<i32>()
            .ok()
            .and_then(|level| options.clone().try_with_compression_level(Some(level)).ok())
        {
            return options;
        }
        tracing::warn!("Invalid {VAR}={value:?}; using level 1");
    }
    options
        .try_with_compression_level(Some(1))
        .expect("valid zstd level")
});

pub const STAGING_IPC_COMPRESSION_VAR: &str = "P_STAGING_IPC_COMPRESSION";

/// Codec of the record batch messages in staging files.
///
/// Every message names its own codec, so files written with any setting, and
/// files mixing `none`, `lz4`, and `zstd` with uncompressed small batches, are
/// read by the same readers. Changing the setting needs no migration.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum StagingIpcCompression {
    None,
    #[default]
    Lz4,
    Zstd,
}

impl StagingIpcCompression {
    pub const ALL: [Self; 3] = [Self::Lz4, Self::Zstd, Self::None];

    fn write_options(self) -> IpcWriteOptions {
        match self {
            Self::None => staging_options(),
            Self::Lz4 => staging_options()
                .try_with_compression(Some(CompressionType::LZ4_FRAME))
                .expect("V5 supports compression"),
            Self::Zstd => ZSTD_OPTIONS.clone(),
        }
    }
}

impl FromStr for StagingIpcCompression {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "" | "lz4" | "lz4_frame" => Ok(Self::Lz4),
            "zstd" => Ok(Self::Zstd),
            "none" | "uncompressed" => Ok(Self::None),
            other => Err(format!(
                "unknown staging IPC compression {other:?}: expected \"none\", \"lz4\", or \"zstd\""
            )),
        }
    }
}

/// `P_STAGING_IPC_COMPRESSION`: `lz4` (default), `zstd`, or `none` (`uncompressed`).
pub static STAGING_IPC_COMPRESSION: Lazy<StagingIpcCompression> =
    Lazy::new(|| match std::env::var(STAGING_IPC_COMPRESSION_VAR) {
        Ok(value) => value.parse().unwrap_or_else(|err| {
            tracing::warn!("{STAGING_IPC_COMPRESSION_VAR}: {err}; using lz4");
            StagingIpcCompression::default()
        }),
        Err(_) => StagingIpcCompression::default(),
    });

/// Whether `rb` is written as a compressed message; see the two cutoffs above.
pub(crate) fn is_compressed_batch(rb: &RecordBatch) -> bool {
    rb.num_rows() >= MIN_COMPRESSED_BATCH_ROWS
        || rb.get_array_memory_size() >= MAX_UNCOMPRESSED_BATCH_BYTES
}

fn has_dictionary(schema: &Schema) -> bool {
    schema
        .flattened_fields()
        .iter()
        .any(|field| matches!(field.data_type(), arrow_schema::DataType::Dictionary(_, _)))
}

thread_local! {
    // Reuses the flatbuffer builder and the zstd context between the batches
    // a thread encodes.
    static PREENCODE_CONTEXT: RefCell<IpcWriteContext> = RefCell::default();
}

/// The IPC stream message of one record batch, encoded and compressed ahead
/// of the staging writer: the bytes `DiskWriter::write` would append for it.
///
/// Encoding is most of the cost of an append, and a message without
/// dictionaries depends only on its batch. Callers encode on their own
/// threads and the writer, which serializes them, only copies the bytes.
#[derive(Debug, Clone)]
pub struct PreEncodedBatch {
    // The exact schema of the encoded batch; a writer takes the bytes only
    // into a stream opened with it.
    schema: SchemaRef,
    rows: usize,
    // Weak handles to the exact column `Arc<dyn Array>` instances encoded into
    // `bytes`. Weak refs do not pin Arrow data buffers after the batch drops,
    // keep each `ArcInner` address reserved against ABA allocator reuse, and
    // prevent `Arc::get_mut` while this `PreEncodedBatch` exists.
    columns: Vec<Weak<dyn Array>>,
    timestamp: TimestampBounds,
    bytes: Vec<u8>,
}

impl PreEncodedBatch {
    /// Encodes a batch that takes the compressed path, with the configured
    /// codec. `None` leaves the batch to its writer: small batches, which are
    /// cheap to encode and are combined with their queue neighbours, schemas
    /// with dictionaries, whose messages depend on what the stream already
    /// holds, and batches that fail to encode, so that the writer reports
    /// the error.
    pub fn for_push(rb: &RecordBatch) -> Option<Self> {
        if !is_compressed_batch(rb) {
            return None;
        }
        Self::encode_with(rb, *STAGING_IPC_COMPRESSION)
            .ok()
            .flatten()
    }

    /// Encodes `rb` as its writer would: compressed with `compression`, or
    /// uncompressed when it is a small batch. `None` for a schema with
    /// dictionaries.
    pub fn encode_with(
        rb: &RecordBatch,
        compression: StagingIpcCompression,
    ) -> Result<Option<Self>, ArrowError> {
        if has_dictionary(rb.schema_ref()) {
            return Ok(None);
        }
        let options = if is_compressed_batch(rb) {
            compression.write_options()
        } else {
            staging_options()
        };
        let bytes = PREENCODE_CONTEXT.with(|context| {
            let mut dictionaries = DictionaryTracker::new(false);
            let (dictionary_messages, message) = IpcDataGenerator::default().encode(
                rb,
                &mut dictionaries,
                &options,
                &mut context.borrow_mut(),
            )?;
            if !dictionary_messages.is_empty() {
                return Err(ArrowError::IpcError(
                    "unexpected dictionary in a pre-encoded staging batch".to_owned(),
                ));
            }
            let mut bytes =
                Vec::with_capacity(message.ipc_message.len() + message.arrow_data.len() + 128);
            write_message(&mut bytes, message, &options)?;
            Ok(bytes)
        })?;
        Ok(Some(Self {
            schema: rb.schema(),
            rows: rb.num_rows(),
            columns: rb.columns().iter().map(Arc::downgrade).collect(),
            timestamp: timestamp_bounds(rb),
            bytes,
        }))
    }

    /// Encoded length: the bytes this batch adds to its staging file.
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    fn is_for(&self, rb: &RecordBatch) -> bool {
        self.rows == rb.num_rows()
            && self.columns.len() == rb.num_columns()
            && (Arc::ptr_eq(&self.schema, rb.schema_ref()) || self.schema == *rb.schema_ref())
            && self.columns.iter().zip(rb.columns()).all(|(encoded, col)| {
                std::ptr::eq(encoded.as_ptr() as *const (), Arc::as_ptr(col) as *const ())
            })
    }
}

/// Batches leaving the memory cache, kept alive until their holder is dropped.
///
/// Freeing a large cache takes long, and the paths that empty one hold the
/// stream's writer lock: rollover, budget eviction, a failed write. They move
/// the batches here instead and the caller drops this after releasing its
/// locks. The bytes are subtracted from the staging budget when the batches
/// are moved, not when they are freed, so the budget never waits for the
/// allocator; batches of `BACKGROUND_DROP_MIN_BYTES` or more are freed by a
/// dedicated thread.
#[derive(Debug, Default)]
pub struct DeferredDrop {
    batches: Vec<RecordBatch>,
    // Budget bytes the batches were charged with.
    bytes: usize,
    // Free on the dropping thread whatever the size.
    inline: bool,
}

impl DeferredDrop {
    /// A holder that frees its batches where it is dropped: for callers that
    /// free under their own lock, as before deferral existed.
    fn inline() -> Self {
        Self {
            batches: Vec::new(),
            bytes: 0,
            inline: true,
        }
    }

    /// Budget bytes of the batches held.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn is_empty(&self) -> bool {
        self.batches.is_empty()
    }

    fn take(&mut self, batches: &mut Vec<RecordBatch>, bytes: usize) {
        self.batches.append(batches);
        self.bytes = self.bytes.saturating_add(bytes);
    }
}

impl Drop for DeferredDrop {
    fn drop(&mut self) {
        if self.inline || self.bytes < BACKGROUND_DROP_MIN_BYTES || self.batches.is_empty() {
            return;
        }
        if let Some(thread) = DROP_THREAD.as_ref()
            && DEFERRED_DROP_BYTES
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |queued| {
                    queued
                        .checked_add(self.bytes)
                        .filter(|&total| total <= MAX_DEFERRED_DROP_BYTES)
                })
                .is_ok()
        {
            // Bounded channel: if the drop thread is already backed up (or gone),
            // `try_send` returns the batches to be freed inline here on the caller
            // thread, which has already released its writer lock and queue turn.
            if thread
                .try_send((std::mem::take(&mut self.batches), self.bytes))
                .is_err()
            {
                DEFERRED_DROP_BYTES.fetch_sub(self.bytes, Ordering::Relaxed);
            }
        }
    }
}

// Bounded so concurrent multi-stream rollovers cannot accumulate unbounded
// evicted batches outside the staging memory budget; overflow frees inline
// off-lock on the caller. `None` when the thread could not be started.
const DROP_THREAD_QUEUE_CAPACITY: usize = 16;
type DropJob = (Vec<RecordBatch>, usize);
static DROP_THREAD: Lazy<Option<mpsc::SyncSender<DropJob>>> = Lazy::new(|| {
    let (sender, receiver) = mpsc::sync_channel::<DropJob>(DROP_THREAD_QUEUE_CAPACITY);
    std::thread::Builder::new()
        .name("staging-drop".to_owned())
        .spawn(move || {
            for (batches, bytes) in receiver {
                drop(batches);
                DEFERRED_DROP_BYTES.fetch_sub(bytes, Ordering::Relaxed);
            }
        })
        .map_err(|err| error!("Couldn't start the staging drop thread: {err}"))
        .ok()
        .map(|_| sender)
});

const ENABLE_MEMORY_STAGING_VAR: &str = "ENABLE_MEMORY_STAGING";
pub static ENABLE_MEMORY_STAGING: Lazy<bool> = Lazy::new(|| {
    if let Ok(var) = std::env::var(ENABLE_MEMORY_STAGING_VAR)
        && let Ok(var) = var.parse::<bool>()
    {
        var
    } else {
        true
    }
});

const ONE_PARQUET_PER_ARROW_VAR: &str = "ONE_PARQUET_PER_ARROW";
static ONE_PARQUET_PER_ARROW: Lazy<bool> = Lazy::new(|| {
    if let Ok(var) = std::env::var(ONE_PARQUET_PER_ARROW_VAR)
        && let Ok(var) = var.parse::<bool>()
    {
        var
    } else {
        false
    }
});

/// One batch of a group written under a single hold of the writer lock.
pub(crate) struct StagedPush<'a> {
    /// The staging file of the batch. `None` only caches it in memory, for
    /// streams that stage nothing on disk.
    pub(crate) file: Option<StagedFile<'a>>,
    pub(crate) schema_key: &'a str,
    pub(crate) batch: &'a RecordBatch,
    /// `batch` already encoded, when its caller did that ahead of the lock.
    pub(crate) preencoded: Option<&'a PreEncodedBatch>,
}

pub(crate) struct StagedFile<'a> {
    pub(crate) name: &'a str,
    pub(crate) path: PathBuf,
    pub(crate) range: TimeRange,
}

// #[derive(Default)]
pub struct Writer {
    pub mem: Option<MemWriter<MEMORY_BATCH_ROWS>>,
    pub disk: HashMap<String, DiskWriter>,
}

impl Default for Writer {
    fn default() -> Self {
        let mem = if *ENABLE_MEMORY_STAGING {
            Some(MemWriter::default())
        } else {
            None
        };
        Self {
            mem,
            disk: HashMap::default(),
        }
    }
}

impl Writer {
    /// Appends a batch to the writer for its schema/minute file.
    pub fn push_disk(
        &mut self,
        filename: String,
        rb: &RecordBatch,
        file_path: PathBuf,
        range: TimeRange,
    ) -> Result<(), StagingError> {
        self.push_disk_ref(&filename, rb, file_path, range)
            .map(|_| ())
    }

    /// Appends a batch to the writer of `filename`, opening it if needed, and
    /// returns the key of the writer that took the batch.
    ///
    /// An Arrow IPC stream declares one schema and its writer does not check
    /// the batches it is given, so an open writer is reused only for a batch of
    /// exactly its schema. The schema key in `filename` covers names and types;
    /// a batch that shares the key and still differs is handled here, off the
    /// common path:
    ///
    /// - the same fields in another order (a field sent in the body by one
    ///   request and as a header by the next) are written in the writer's
    ///   order, into the same file;
    /// - anything else (nullability, metadata, a hash collision) goes to a
    ///   sibling writer and file instead of being encoded under the wrong
    ///   header. The first writer of `filename` records its siblings by their
    ///   exact schema, so finding one is a single lookup however many there
    ///   are. The sibling's file is named by its key, next to `file_path`,
    ///   whose own name is `filename`.
    ///
    /// The returned key is the sibling's when one took the batch, and memory
    /// segments must be keyed by it as well: a segment follows the file of the
    /// writer with its key.
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub(crate) fn push_disk_ref<'a>(
        &mut self,
        filename: &'a str,
        rb: &RecordBatch,
        file_path: PathBuf,
        range: TimeRange,
    ) -> Result<Cow<'a, str>, StagingError> {
        self.append_disk(
            filename,
            rb,
            None,
            file_path,
            range,
            true,
            &mut DeferredDrop::inline(),
        )
    }

    /// Appends `rb` to the writer `key`. With `flush` the batch is flushed
    /// and acknowledged before this returns; without, it stays staged in the
    /// writer until `flush_or_retire`.
    fn write_or_retire(
        &mut self,
        key: &str,
        rb: &RecordBatch,
        preencoded: Option<&PreEncodedBatch>,
        flush: bool,
        deferred: &mut DeferredDrop,
    ) -> Result<(), StagingError> {
        let writer = self
            .disk
            .get_mut(key)
            .expect("caller verified writer presence");
        let mut res = writer.append(rb, preencoded);
        if res.is_ok() && flush {
            res = writer.flush_staged();
        }
        if res.is_err() {
            self.retire(key, deferred);
        }
        res
    }

    /// Flushes the batches staged in the writer `key`, acknowledging them.
    fn flush_or_retire(
        &mut self,
        key: &str,
        deferred: &mut DeferredDrop,
    ) -> Result<(), StagingError> {
        let Some(writer) = self.disk.get_mut(key) else {
            return Ok(());
        };
        let res = writer.flush_staged();
        if res.is_err() {
            self.retire(key, deferred);
        }
        res
    }

    /// Retires a writer on its first write/flush error so no later append
    /// can drain partial bytes from the failed call into an acknowledged
    /// prefix. Preserves any already-acknowledged prefix in `pending` so
    /// earlier rows stay queryable until recovery/conversion. Batches staged
    /// in the writer but not flushed are lost with it: their callers must be
    /// told the error.
    fn retire(&mut self, key: &str, deferred: &mut DeferredDrop) {
        if let Some(mut writer) = self.disk.remove(key) {
            let acknowledged = writer.acknowledged_len();
            let path = writer.path().to_path_buf();
            // Prevent DiskWriter::drop from renaming the `.part` file behind
            // `mem.pending`'s back and truncate any unflushed/partial tail back
            // to the last acknowledged message boundary.
            writer.retire_failed();
            if let Some(mem) = self.mem.as_mut()
                && let Some(mut segment) = mem.segments.remove(key)
            {
                let start = segment
                    .disk
                    .as_ref()
                    .filter(|d| d.path == path)
                    .map_or(0, |d| d.start);
                segment.take_cached(deferred);
                if acknowledged > start {
                    mem.pending.entry(path).or_default().push(PendingSource {
                        index: writer.index_snapshot(start, acknowledged),
                        start,
                        len: acknowledged,
                        previous: None,
                    });
                }
            }
        }
    }

    /// `push_disk_ref` with the batch optionally pre-encoded, and optionally
    /// left staged instead of flushed.
    #[allow(clippy::too_many_arguments)]
    fn append_disk<'a>(
        &mut self,
        filename: &'a str,
        rb: &RecordBatch,
        preencoded: Option<&PreEncodedBatch>,
        file_path: PathBuf,
        range: TimeRange,
        flush: bool,
        deferred: &mut DeferredDrop,
    ) -> Result<Cow<'a, str>, StagingError> {
        enum Action {
            WriteExisting,
            WriteReordered(RecordBatch),
            TrySibling(Option<String>),
            OpenNew,
        }
        let action = match self.disk.get(filename) {
            Some(writer) if writer.has_schema(rb.schema_ref()) => Action::WriteExisting,
            Some(writer) => {
                if let Some(reordered) = writer.in_writer_order(rb) {
                    Action::WriteReordered(reordered)
                } else {
                    Action::TrySibling(writer.siblings.get(rb.schema_ref()).cloned())
                }
            }
            None => Action::OpenNew,
        };
        let sibling = match action {
            Action::WriteExisting => {
                self.write_or_retire(filename, rb, preencoded, flush, deferred)?;
                return Ok(Cow::Borrowed(filename));
            }
            Action::WriteReordered(reordered) => {
                // Bytes encoded in the batch's own column order do not fit
                // this stream: encode the reordered batch here.
                self.write_or_retire(filename, &reordered, None, flush, deferred)?;
                return Ok(Cow::Borrowed(filename));
            }
            Action::OpenNew => {
                self.open_disk_writer(
                    filename.to_owned(),
                    rb,
                    preencoded,
                    file_path,
                    range,
                    flush,
                )?;
                return Ok(Cow::Borrowed(filename));
            }
            Action::TrySibling(sibling) => sibling,
        };
        // A recorded sibling is used only while its writer is still open with
        // this schema: `disk` is public and its entries can be removed.
        if let Some(key) = sibling
            && self
                .disk
                .get(&key)
                .is_some_and(|writer| writer.has_schema(rb.schema_ref()))
        {
            self.write_or_retire(&key, rb, preencoded, flush, deferred)?;
            return Ok(Cow::Owned(key));
        }
        // Open a new sibling under the first free key. This walks the keys in
        // use once per sibling opened, not once per batch.
        let mut number = 1;
        let mut key = sibling_staging_name(filename, number);
        while self.disk.contains_key(&key) {
            number += 1;
            key = sibling_staging_name(filename, number);
        }
        let mut path = file_path;
        path.set_file_name(&key);
        self.open_disk_writer(key.clone(), rb, preencoded, path, range, flush)?;
        if let Some(writer) = self.disk.get_mut(filename) {
            writer.siblings.insert(rb.schema(), key.clone());
        }
        Ok(Cow::Owned(key))
    }

    /// Writes `rb` to its staging file and then caches it for queries, as the
    /// tail of that file's rows, while the memory staging budget allows.
    /// The disk write comes first: a cached row is always already durable,
    /// so the cache can drop it at any time and serve the file instead.
    ///
    /// Ingestion writes through `push_group`; this is its one-batch form,
    /// flushing the batch and freeing evicted batches in place.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn push_disk_and_memory(
        &mut self,
        filename: &str,
        schema_key: &str,
        rb: &RecordBatch,
        file_path: PathBuf,
        range: TimeRange,
    ) -> Result<(), StagingError> {
        self.push_staged(
            filename,
            schema_key,
            rb,
            None,
            file_path,
            range,
            true,
            &mut DeferredDrop::inline(),
        )
        .map(|_| ())
    }

    /// Appends `rb` to its staging file and caches it, returning the key of
    /// the writer that took it. Without `flush` the batch is only staged:
    /// the cache then runs ahead of the file until the caller flushes the
    /// writer, which it must do, or retire it, before releasing the writer
    /// lock. Batches the cache gives up go to `deferred`.
    #[allow(clippy::too_many_arguments)]
    fn push_staged<'a>(
        &mut self,
        filename: &'a str,
        schema_key: &str,
        rb: &RecordBatch,
        preencoded: Option<&PreEncodedBatch>,
        file_path: PathBuf,
        range: TimeRange,
        flush: bool,
        deferred: &mut DeferredDrop,
    ) -> Result<Cow<'a, str>, StagingError> {
        let key = self.append_disk(filename, rb, preencoded, file_path, range, flush, deferred)?;
        if let Some(mem) = self.mem.as_mut() {
            match self.disk.get(key.as_ref()) {
                Some(writer) => mem
                    .segment(&key)
                    .push_disk_backed(schema_key, rb, writer, deferred)?,
                None => mem.push_for_file(&key, schema_key, rb)?,
            }
        }
        Ok(key)
    }

    /// Writes a group of batches and flushes each staging file it touched
    /// once, after the last batch, instead of once per batch. Returns one
    /// result per push, in order. A batch is acknowledged (`Ok`) only when
    /// the flush that covers it succeeded, so every acknowledged row has
    /// reached the file, exactly as with one flush per batch.
    ///
    /// A failed append or flush retires its writer. Every batch still staged
    /// in that writer then fails with the same error, while batches flushed
    /// by earlier groups stay acknowledged and queryable. Later batches of
    /// the group open a new file and are unaffected.
    ///
    /// Batches the memory cache gives up, by eviction or a retired writer,
    /// are moved to `deferred`: drop it after releasing the writer lock.
    pub(crate) fn push_group(
        &mut self,
        pushes: Vec<StagedPush<'_>>,
        deferred: &mut DeferredDrop,
    ) -> Vec<Result<(), StagingError>> {
        let mut results: Vec<Result<(), StagingError>> = Vec::with_capacity(pushes.len());
        // Pushes staged in a writer and not flushed yet, by writer key. A
        // group rarely touches more than one file.
        let mut staged: Vec<(String, Vec<usize>)> = Vec::new();
        for (index, push) in pushes.into_iter().enumerate() {
            let Some(file) = push.file else {
                results.push(match self.mem.as_mut() {
                    Some(mem) => mem.push(push.schema_key, push.batch),
                    None => Ok(()),
                });
                continue;
            };
            match self.push_staged(
                file.name,
                push.schema_key,
                push.batch,
                push.preencoded,
                file.path,
                file.range,
                false,
                deferred,
            ) {
                Ok(key) => {
                    match staged.iter_mut().find(|(staged_key, _)| *staged_key == key) {
                        Some((_, indexes)) => indexes.push(index),
                        None => staged.push((key.into_owned(), vec![index])),
                    }
                    results.push(Ok(()));
                }
                Err(err) => {
                    // The failed append retired its writer, if it had one:
                    // what was staged in it is gone too.
                    let mut lost = Vec::new();
                    staged.retain_mut(|(key, indexes)| {
                        let open = self.disk.contains_key(key);
                        if !open {
                            lost.append(indexes);
                        }
                        open
                    });
                    if lost.is_empty() {
                        results.push(Err(err));
                    } else {
                        let err = Arc::new(err);
                        for index in lost {
                            results[index] = Err(StagingError::CombinedPush(Arc::clone(&err)));
                        }
                        results.push(Err(StagingError::CombinedPush(err)));
                    }
                }
            }
        }
        for (key, indexes) in staged {
            if let Err(err) = self.flush_or_retire(&key, deferred) {
                let err = Arc::new(err);
                for index in indexes {
                    results[index] = Err(StagingError::CombinedPush(Arc::clone(&err)));
                }
            }
        }
        results
    }

    /// Drops every cached batch whose rows are on disk, keeping them
    /// queryable from their staging files. Returns the bytes released.
    pub fn evict_pending_or_segments(&mut self) -> usize {
        self.evict_pending_or_segments_deferred(&mut DeferredDrop::inline())
    }

    /// `evict_pending_or_segments`, moving the batches to `deferred` instead
    /// of freeing them: the bytes are released from the budget here, and the
    /// caller drops `deferred` after releasing the writer lock.
    pub fn evict_pending_or_segments_deferred(&mut self, deferred: &mut DeferredDrop) -> usize {
        self.mem
            .as_mut()
            .map_or(0, |mem| mem.evict_pending_or_segments_deferred(deferred))
    }

    /// Captures the staged rows for a query: cached batches and the staging
    /// files of rows that are not cached. See `MemWriter::capture`.
    pub fn capture(&self, schema: &Arc<Schema>) -> Result<StagingCapture, StagingError> {
        match self.mem.as_ref() {
            Some(mem) => mem.capture(schema),
            None => Ok(StagingCapture::default()),
        }
    }

    /// Opens the writer `key` on a new file for `rb`'s schema and writes `rb`.
    fn open_disk_writer(
        &mut self,
        key: String,
        rb: &RecordBatch,
        preencoded: Option<&PreEncodedBatch>,
        file_path: PathBuf,
        range: TimeRange,
        flush: bool,
    ) -> Result<(), StagingError> {
        if let Some(parent) = file_path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut writer = DiskWriter::try_new_shared(file_path, rb.schema(), range)?;
        let result = writer
            .append(rb, preencoded)
            .and_then(|()| if flush { writer.flush_staged() } else { Ok(()) });
        if let Err(err) = result {
            let orphan = (writer.acknowledged_len() == 0).then(|| writer.path().to_path_buf());
            writer.retire_failed();
            drop(writer);
            if let Some(path) = orphan {
                let _ = fs::remove_file(path);
            }
            return Err(err);
        }
        self.disk.insert(key, writer);
        Ok(())
    }

    /// Detaches completed disk writers and evicts their memory segments.
    /// Forced flushes also detach current writers; ownerless memory always expires.
    pub fn take_flushable_disk(&mut self, forced: bool) -> HashMap<String, DiskWriter> {
        self.take_flushable_disk_at(forced, Utc::now())
    }

    pub(crate) fn take_flushable_disk_at(
        &mut self,
        forced: bool,
        now: DateTime<Utc>,
    ) -> HashMap<String, DiskWriter> {
        let flushable_disk = self.split_flushable_disk(forced, now);
        self.compact_memory(&mut DeferredDrop::inline());
        flushable_disk
    }

    /// Detaches like `take_flushable_disk_at`, but keeps each detached writer's
    /// rows queryable as a pending disk source keyed by its part path: the
    /// writer's acknowledged prefix, read from the file by queries. The cached
    /// batches of its segment are dropped. The caller must seal the writers
    /// and follow their files with `MemWriter::rekey_pending` until their rows
    /// are published in Parquet or discarded.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn detach_flushable_disk_at(
        &mut self,
        forced: bool,
        now: DateTime<Utc>,
    ) -> Vec<DiskWriter> {
        self.detach_flushable_disk_deferred_at(forced, now, &mut DeferredDrop::inline())
    }

    /// `detach_flushable_disk_at`, moving the cached batches of the detached
    /// segments to `deferred` instead of freeing them. A minute's cache can
    /// hold gigabytes: its bytes are released from the budget here, and the
    /// caller drops `deferred` after releasing the writer lock, so pushes do
    /// not wait for the allocator at every rollover.
    pub(crate) fn detach_flushable_disk_deferred_at(
        &mut self,
        forced: bool,
        now: DateTime<Utc>,
        deferred: &mut DeferredDrop,
    ) -> Vec<DiskWriter> {
        let flushable_disk = self.split_flushable_disk(forced, now);
        if let Some(mem) = self.mem.as_mut() {
            for (filename, writer) in &flushable_disk {
                if let Some(mut segment) = mem.segments.remove(filename) {
                    // The file holds every row of the segment from its start,
                    // cached or not: serve the file from now on.
                    let start = segment
                        .disk
                        .as_ref()
                        .filter(|disk| disk.path == writer.path)
                        .map_or(0, |disk| disk.start);
                    segment.take_cached(deferred);
                    drop(segment);
                    let len = writer.acknowledged_len();
                    if len > start {
                        mem.pending
                            .entry(writer.path.clone())
                            .or_default()
                            .push(PendingSource {
                                index: writer.index_snapshot(start, len),
                                start,
                                len,
                                previous: None,
                            });
                    }
                }
            }
        }
        self.compact_memory(deferred);
        flushable_disk.into_values().collect()
    }

    /// Part files still owned by attached disk writers.
    pub(crate) fn active_part_paths(&self) -> HashSet<PathBuf> {
        self.disk
            .values()
            .map(|writer| writer.path().to_path_buf())
            .collect()
    }

    /// Whether `mem.pending` currently tracks any detached/retired `.part`
    /// files awaiting recovery (O(pending) in-memory check, zero disk I/O).
    pub(crate) fn has_pending_part_files(&self) -> bool {
        self.mem.as_ref().is_some_and(|mem| {
            mem.pending.keys().any(|path| {
                path.extension()
                    .is_some_and(|ext| ext == PART_FILE_EXTENSION)
            })
        })
    }

    #[cfg(test)]
    pub(crate) fn disk_keys_for_test(&self) -> Vec<String> {
        self.disk.keys().cloned().collect()
    }

    #[cfg(test)]
    pub(crate) fn retire_for_test(&mut self, key: &str, deferred: &mut DeferredDrop) {
        self.retire(key, deferred);
    }

    fn split_flushable_disk(
        &mut self,
        forced: bool,
        now: DateTime<Utc>,
    ) -> HashMap<String, DiskWriter> {
        let mut flushable_disk = HashMap::new();
        let old_disk = std::mem::take(&mut self.disk);
        for (filename, writer) in old_disk {
            if !forced && writer.range.contains(now) {
                self.disk.insert(filename, writer);
            } else {
                flushable_disk.insert(filename, writer);
            }
        }
        flushable_disk
    }

    fn compact_memory(&mut self, deferred: &mut DeferredDrop) {
        if let Some(mem) = self.mem.as_mut() {
            // Use the selected writer keys, not a second clock/range check.
            // Query-only segments have no disk owner and expire at each flush.
            mem.take_cached(deferred);
            let disk = &self.disk;
            mem.segments.retain(|filename, segment| {
                let owned = disk.contains_key(filename);
                if !owned {
                    segment.take_cached(deferred);
                }
                owned
            });
            if mem.segments.is_empty() {
                // clear/retain alone keep the burst's bucket allocation alive.
                mem.segments = HashMap::new();
            } else if mem.segments.capacity()
                > mem.segments.len().saturating_mul(2).saturating_add(16)
            {
                // Rehash only sparse maps; move segment owners without copying Arrow data.
                mem.segments.shrink_to_fit();
            }
        }
    }
}

/// The name of the `sibling`-th extra writer for the staging file `name`.
///
/// Only the schema key, the part before the first `.`, changes. The rest of
/// the name selects the Parquet group, so a sibling converts with the file it
/// stands beside.
fn sibling_staging_name(name: &str, sibling: usize) -> String {
    match name.split_once('.') {
        Some((schema_key, rest)) => format!("{schema_key}-{sibling}.{rest}"),
        None => format!("{name}-{sibling}"),
    }
}

/// A detached part whose IPC stream is finished but not yet renamed.
pub(crate) struct SealedPart {
    pub(crate) part: PathBuf,
    pub(crate) arrow: PathBuf,
}

/// Counts the bytes handed to the file, so the writer knows the exact length
/// of its flushed IPC stream without a `stat`.
#[derive(Debug)]
struct CountingFile {
    file: File,
    written: u64,
    // Set when the writer is retired after an append/flush failure so
    // `BufWriter::drop` cannot flush stale unacknowledged bytes back onto the
    // truncated file.
    retired: bool,
}

impl Write for CountingFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.retired {
            return Ok(buf.len());
        }
        let written = self.file.write(buf)?;
        self.written = self.written.saturating_add(written as u64);
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if self.retired {
            return Ok(());
        }
        self.file.flush()
    }
}

pub struct DiskWriter {
    inner: StreamWriter<BufWriter<CountingFile>>,
    // Dictionary identity belongs to the stream. Compression scratch belongs
    // to the encoding thread so an idle stream never retains a compressor.
    dictionaries: DictionaryTracker,
    compressed_options: IpcWriteOptions,
    index: Option<Arc<AcknowledgedIpcIndex>>,
    provisional: Vec<IndexedIpcBatch>,
    // The schema the IPC stream was opened with; every batch must have it.
    schema: SchemaRef,
    // For the first writer of a staging file name: the keys of the sibling
    // writers opened beside it, by their exact schema.
    siblings: HashMap<SchemaRef, String>,
    path: PathBuf,
    range: TimeRange,
    // Bytes of the file covering every acknowledged batch. Advanced only after
    // a batch is written and flushed, so it always ends on an IPC message
    // boundary, and a failed write leaves it at the last complete batch.
    acknowledged: u64,
    // End of the last batch appended, counting bytes still in the buffer.
    // Ahead of `acknowledged` only between an `append` and the flush that
    // acknowledges it, within one hold of the stream's writer lock.
    staged: u64,
    // `staged` before the last successful append: where that batch's
    // messages begin.
    last_batch_start: u64,
    // Codec of this stream's compressed messages.
    compression: StagingIpcCompression,
    #[cfg(test)]
    flushes: usize,
    // Set once `seal` has taken over finishing and renaming from Drop.
    sealed: bool,
}

fn timestamp_bounds(batch: &RecordBatch) -> TimestampBounds {
    let Some(times) = batch
        .column_by_name(crate::event::DEFAULT_TIMESTAMP_KEY)
        .and_then(|col| col.as_any().downcast_ref::<TimestampMillisecondArray>())
    else {
        return TimestampBounds::Unknown;
    };
    if times.null_count() != 0 {
        return TimestampBounds::HasNulls;
    }
    // Equal endpoints do not certify a constant or sorted batch.
    match times.values().split_first() {
        Some((&first, rest)) => {
            let (min, max) = rest
                .iter()
                .fold((first, first), |(min, max), &v| (min.min(v), max.max(v)));
            TimestampBounds::NonNull { min, max }
        }
        None => TimestampBounds::Unknown,
    }
}

impl DiskWriter {
    /// Try to create a file to stream arrows into
    pub fn try_new(
        path: impl Into<PathBuf>,
        schema: &Schema,
        range: TimeRange,
    ) -> Result<Self, StagingError> {
        Self::try_new_shared(path, Arc::new(schema.clone()), range)
    }

    /// `try_new` for a schema that is already shared, such as a batch's.
    pub(crate) fn try_new_shared(
        path: impl Into<PathBuf>,
        schema: SchemaRef,
        range: TimeRange,
    ) -> Result<Self, StagingError> {
        Self::try_new_with_compression(path, schema, range, *STAGING_IPC_COMPRESSION)
    }

    /// `try_new_shared` with an explicit codec instead of the configured one.
    pub(crate) fn try_new_with_compression(
        path: impl Into<PathBuf>,
        schema: SchemaRef,
        range: TimeRange,
        compression: StagingIpcCompression,
    ) -> Result<Self, StagingError> {
        let base = path.into();
        // ONE_PARQUET_PER_ARROW is a rudimentary way to ensure one parquet per arrow file
        let (file, path) = Self::create_part_file(&base, *ONE_PARQUET_PER_ARROW)?;
        let inner = StreamWriter::try_new_with_options(
            BufWriter::with_capacity(
                DISK_WRITER_BUFFER_BYTES,
                CountingFile {
                    file,
                    written: 0,
                    retired: false,
                },
            ),
            &schema,
            compression.write_options(),
        )?;

        let mut dictionaries = DictionaryTracker::new(false);
        let index = if has_dictionary(&schema) {
            // Assign the same dictionary IDs as the stream header.
            IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(
                &schema,
                &mut dictionaries,
                &staging_options(),
            );
            None
        } else {
            let sink = inner.get_ref();
            let schema_len = sink.get_ref().written + sink.buffer().len() as u64;
            Some(Arc::new(AcknowledgedIpcIndex::new(
                schema.clone(),
                schema_len,
            )))
        };
        Ok(Self {
            inner,
            dictionaries,
            compressed_options: compression.write_options(),
            index,
            provisional: Vec::new(),
            schema,
            siblings: HashMap::new(),
            path,
            range,
            acknowledged: 0,
            staged: 0,
            last_batch_start: 0,
            compression,
            #[cfg(test)]
            flushes: 0,
            sealed: false,
        })
    }

    /// Whether batches of `schema` can be appended to this writer's file: only
    /// when it is exactly the schema the file was opened with. Ingestion
    /// builds a schema per event, so this compares field by field on every
    /// batch: linear in the fields, with no per-row work, and cheap next to
    /// encoding the batch.
    fn has_schema(&self, schema: &SchemaRef) -> bool {
        self.schema == *schema
    }

    /// `rb` with its columns in this writer's order, when `rb` has exactly
    /// this writer's fields in another order. Only the column order changes;
    /// no data is copied.
    fn in_writer_order(&self, rb: &RecordBatch) -> Option<RecordBatch> {
        let batch_schema = rb.schema_ref();
        if batch_schema.fields().len() != self.schema.fields().len()
            || batch_schema.metadata() != self.schema.metadata()
        {
            return None;
        }
        let positions: HashMap<&str, usize> = batch_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| (field.name().as_str(), index))
            .collect();
        if positions.len() != batch_schema.fields().len() {
            // Repeated names cannot be matched up by name.
            return None;
        }
        let columns = self
            .schema
            .fields()
            .iter()
            .map(|field| {
                let index = *positions.get(field.name().as_str())?;
                (batch_schema.field(index) == field.as_ref()).then(|| Arc::clone(rb.column(index)))
            })
            .collect::<Option<Vec<_>>>()?;
        RecordBatch::try_new(Arc::clone(&self.schema), columns).ok()
    }

    /// Exclusively creates a new `.arrows.part` file for `base`.
    ///
    /// Each part is owned by exactly one writer, and pending memory is keyed
    /// by it. A detached writer still owns its part until sealed, a part whose
    /// seal failed awaits startup recovery, and a late event for that writer key
    /// may open a new writer meanwhile. Truncating or sharing such a part would
    /// destroy acknowledged rows and alias their memory, so an occupied name
    /// gets a per-file ULID after `.data`, which keeps the same Parquet group.
    fn create_part_file(base: &Path, unique: bool) -> Result<(File, PathBuf), StagingError> {
        const MAX_ATTEMPTS: usize = 8;
        let mut unique = unique;
        let mut attempt = 0;
        loop {
            let mut path = base.to_path_buf();
            if unique {
                path.set_extension(Ulid::new().to_string());
                path.add_extension(ARROW_FILE_EXTENSION);
            }
            path.add_extension(PART_FILE_EXTENSION);

            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(file) => return Ok((file, path)),
                Err(err)
                    if err.kind() == std::io::ErrorKind::AlreadyExists
                        && attempt < MAX_ATTEMPTS =>
                {
                    unique = true;
                    attempt += 1;
                }
                Err(err) => return Err(err.into()),
            }
        }
    }

    /// Retires a writer after an append/flush failure: suppresses `Drop`'s
    /// automatic finish/rename (which would move the `.part` file away from
    /// `mem.pending`'s recorded key), prevents `BufWriter::drop` from draining
    /// unflushed bytes, and truncates any partial tail back to
    /// `self.acknowledged` so neither queries nor recovery see unacknowledged
    /// bytes.
    pub(crate) fn retire_failed(&mut self) {
        if self.sealed {
            return;
        }
        self.sealed = true;
        self.provisional.clear();
        let counting = self.inner.get_mut().get_mut();
        counting.retired = true;
        if let Err(err) = counting.file.set_len(self.acknowledged) {
            error!(
                "Failed to truncate retired staging part {:?} back to {} acknowledged bytes: {err}",
                self.path, self.acknowledged
            );
        }
    }

    /// Finishes the IPC stream and chooses its `.arrows` name without renaming,
    /// so callers can move memory ownership to that name before conversion can
    /// see it. On error the part file is left for startup recovery.
    pub(crate) fn seal(mut self) -> Result<SealedPart, (PathBuf, StagingError)> {
        self.sealed = true;
        let part = std::mem::take(&mut self.path);
        if let Err(err) = self.inner.finish() {
            return Err((part, StagingError::Arrow(err)));
        }
        let arrow = sealed_arrow_path(&part);
        Ok(SealedPart { part, arrow })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Length of the file's IPC stream up to and including the last batch
    /// that was written and flushed: an exact message boundary covering
    /// every acknowledged row. Zero before the first batch.
    pub(crate) fn acknowledged_len(&self) -> u64 {
        self.acknowledged
    }

    /// Where the messages of the last appended batch begin; `0` for the
    /// first batch, whose bytes follow the schema message.
    pub(crate) fn last_batch_start(&self) -> u64 {
        self.last_batch_start
    }

    /// Length of the IPC stream up to and including the last appended batch.
    /// Equal to `acknowledged_len` except while a group of batches is staged
    /// and not flushed yet.
    pub(crate) fn staged_len(&self) -> u64 {
        self.staged
    }

    fn index_snapshot(&self, start: u64, end: u64) -> Option<IpcIndexSnapshot> {
        self.index.as_ref()?.snapshot(start, end)
    }

    /// The codec of this file's compressed messages.
    pub fn compression(&self) -> StagingIpcCompression {
        self.compression
    }

    /// Flushes of this file so far.
    #[cfg(test)]
    pub(crate) fn flush_count(&self) -> usize {
        self.flushes
    }

    /// Bytes handed to the stream so far, in the file or still buffered.
    fn position(&self) -> u64 {
        let sink = self.inner.get_ref();
        sink.get_ref()
            .written
            .saturating_add(sink.buffer().len() as u64)
    }

    /// Whether `preencoded` can be appended to this stream as the bytes of
    /// `rb`: only when it was encoded from `rb` itself and matches this
    /// stream's exact schema. Schemas with dictionaries are never pre-encoded.
    fn accepts(&self, preencoded: &PreEncodedBatch, rb: &RecordBatch) -> bool {
        self.index.is_some() && preencoded.is_for(rb) && self.has_schema(&preencoded.schema)
    }

    /// Returns whether this writer belongs to the current time range.
    pub fn is_current(&self) -> bool {
        self.range.contains(Utc::now())
    }

    /// Write a single recordbatch into file
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub fn write(&mut self, rb: &RecordBatch) -> Result<(), StagingError> {
        self.write_preencoded(rb, None)
    }

    /// `write`, taking the batch's message from `preencoded` when that was
    /// encoded from a batch of this file's exact schema: its bytes are then
    /// copied into the stream without encoding `rb` again. Otherwise (no
    /// bytes, another schema or column order, a schema with dictionaries)
    /// `rb` is encoded here, as by `write`.
    pub fn write_preencoded(
        &mut self,
        rb: &RecordBatch,
        preencoded: Option<&PreEncodedBatch>,
    ) -> Result<(), StagingError> {
        // A direct caller owns its DiskWriter without a Writer::retire hook.
        let result = self
            .append(rb, preencoded)
            .and_then(|()| self.flush_staged());
        if result.is_err() {
            self.retire_failed();
        }
        result
    }

    /// Appends `rb` to the stream without flushing or acknowledging it. The
    /// batch may sit in the userspace buffer: call `flush_staged` before
    /// acknowledging it to anyone. A writer whose append failed may hold
    /// partial bytes and must not be written to again.
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    fn append(
        &mut self,
        rb: &RecordBatch,
        preencoded: Option<&PreEncodedBatch>,
    ) -> Result<(), StagingError> {
        if self.sealed {
            return Err(
                ArrowError::IpcError("Cannot append to a retired staging writer".into()).into(),
            );
        }
        let offset = self.position(); // after the schema, including on the first append
        let preencoded = preencoded.filter(|preencoded| self.accepts(preencoded, rb));
        if let Some(preencoded) = preencoded {
            self.inner
                .get_mut()
                .write_all(&preencoded.bytes)
                .map_err(|err| StagingError::Arrow(err.into()))?;
        } else {
            let raw_options = staging_options();
            let options = if self.index.is_none() || is_compressed_batch(rb) {
                &self.compressed_options
            } else {
                &raw_options
            };
            PREENCODE_CONTEXT.with(|context| -> Result<(), ArrowError> {
                let (dictionaries, message) = IpcDataGenerator::default().encode(
                    rb,
                    &mut self.dictionaries,
                    options,
                    &mut context.borrow_mut(),
                )?;
                for dictionary in dictionaries {
                    write_message(self.inner.get_mut(), dictionary, options)?;
                }
                write_message(self.inner.get_mut(), message, options)?;
                Ok(())
            })?;
        }
        self.last_batch_start = self.staged;
        self.staged = self.position();
        if self.index.is_some()
            && let (Ok(length), Ok(num_rows)) = (
                u32::try_from(self.staged - offset),
                u32::try_from(rb.num_rows()),
            )
        {
            self.provisional.push(IndexedIpcBatch {
                offset,
                length,
                num_rows,
                timestamp: preencoded.map_or_else(|| timestamp_bounds(rb), |p| p.timestamp),
            });
        }
        Ok(())
    }

    /// Flushes every appended batch to the file and acknowledges them.
    fn flush_staged(&mut self) -> Result<(), StagingError> {
        // A process crash does not run Drop, so do not leave the tail of an
        // acknowledged record batch only in BufWriter's userspace buffer.
        // The EOS marker can be recovered, but missing batch bytes cannot.
        self.inner.flush().map_err(StagingError::Arrow)?;
        self.acknowledged = self.inner.get_ref().get_ref().written;
        self.staged = self.acknowledged;
        if let Some(index) = &self.index {
            index.commit(&mut self.provisional);
        }
        #[cfg(test)]
        {
            self.flushes += 1;
        }
        Ok(())
    }
}

impl Drop for DiskWriter {
    /// Write the continuation bytes and mark the file as done, rename to `.data.arrows`
    fn drop(&mut self) {
        if self.sealed {
            return;
        }
        if let Err(err) = self.inner.finish() {
            error!("Couldn't finish arrow file {:?}, error = {err}", self.path);
            return;
        }

        let arrow_path = sealed_arrow_path(&self.path);
        if let Err(err) = std::fs::rename(&self.path, &arrow_path) {
            error!("Couldn't rename file {:?}, error = {err}", self.path);
        }
        tracing::info!("flushing {:?} due to drop", self.path);
    }
}

/// `.arrows.part` becomes `.arrows` while preserving a per-file ULID.
fn sealed_arrow_path(part: &Path) -> PathBuf {
    let mut arrow_path = part.with_extension("");
    // If file exists (e.g. an earlier rotation-only tick left a sealed `.arrows`
    // file in the root), generate a unique prefix before `.date` until free so
    // `seal_detached`'s rename can never clobber existing rows.
    let base_name = arrow_path
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let date_pos = base_name.find(".date");
    while std::fs::symlink_metadata(&arrow_path).is_ok() {
        let random_suffix = Alphanumeric.sample_string(&mut rand::thread_rng(), 8);
        let new_name = match date_pos {
            Some(pos) => format!("{random_suffix}{}", &base_name[pos..]),
            None => format!("{random_suffix}.{base_name}"),
        };
        arrow_path.set_file_name(new_name);
    }
    arrow_path
}

/// Structure to keep recordbatches in memory.
///
/// Any new schema is updated in the schema map.
/// Small recordbatches are coalesced through the mutable buffer. Oversized
/// inputs become bounded single-source read batches, including their tails.
///
/// Memory staging is a bounded read cache over the staging files: every
/// batch is flushed to its file before it is cached here. The bytes cached
/// are charged to a process-wide `StagingMemoryBudget`; a batch that does not
/// fit is not cached, and the rows of that file up to its acknowledged length
/// are then read from disk by queries instead.
#[derive(Debug)]
pub struct MemWriter<const N: usize> {
    // Private file-owned buffers preserve the existing public MemWriter shape.
    // Stream query callers use recordbatch_cloned to read every segment.
    segments: HashMap<String, MemWriter<N>>,
    // Rows of detached writers, as disk sources keyed by the current path of
    // the staging file holding them: the part, then its `.arrows` name, then
    // its processing-directory name. No Arrow batches are kept: queries open
    // the file while holding the publication and writer locks. Released only
    // when that exact file is published in Parquet or discarded, so a reused
    // writer key or a colliding physical name never releases another file's
    // rows. A failed conversion leaves its sources in a processing directory,
    // retried on the next cycles and then at startup; their rows stay
    // queryable from disk until one succeeds, without holding memory, and so
    // do rows of parts that could not be sealed. Rows of sources discarded as
    // invalid are released, matching what is persisted.
    pending: HashMap<PathBuf, Vec<PendingSource>>,
    schema: Schema,
    // for checking uniqueness of schema
    schema_map: HashSet<String>,
    pub read_buffer: Vec<RecordBatch>,
    pub mutable_buffer: MutableBuffer<N>,
    // For a segment of an attached disk writer: its file and the rows of that
    // file served from disk instead of from `read_buffer`/`mutable_buffer`.
    disk: Option<SegmentDisk>,
    // Arrow bytes of `read_buffer`, as charged when its batches were added.
    read_bytes: usize,
    // Bytes this writer (not its segments) has charged to `budget`. Each
    // segment charges and releases its own, also when dropped.
    accounted: usize,
    budget: Arc<StagingMemoryBudget>,
}

/// The staging file behind a segment. Its rows are the file's messages in
/// `[start, evicted)` followed by the segment's cached batches. `start` is
/// where the segment's first batch begins, so rows written to the file
/// before the segment existed (for instance before `clear`) stay hidden.
#[derive(Debug)]
struct SegmentDisk {
    spilled: bool,
    index: Option<Arc<AcknowledgedIpcIndex>>,
    path: PathBuf,
    start: u64,
    // The writer's acknowledged length after the last batch cached or skipped.
    acknowledged: u64,
    // End of the range whose rows are no longer cached; `start` when
    // everything is cached.
    evicted: u64,
}

/// Acknowledged rows of a detached staging file, read from disk by queries.
#[derive(Debug, Clone)]
struct PendingSource {
    index: Option<IpcIndexSnapshot>,
    start: u64,
    len: u64,
    // The name before the last re-key: the file is renamed just after its
    // entry is re-keyed, outside the writer lock, so a capture may find it
    // still under this name.
    previous: Option<PathBuf>,
}

impl<const N: usize> Default for MemWriter<N> {
    fn default() -> Self {
        Self::with_budget(Arc::clone(global_budget()))
    }
}

impl<const N: usize> Drop for MemWriter<N> {
    fn drop(&mut self) {
        self.budget.sub(std::mem::take(&mut self.accounted));
    }
}

impl<const N: usize> MemWriter<N> {
    /// A writer charging its cached bytes to `budget` instead of the global one.
    pub fn with_budget(budget: Arc<StagingMemoryBudget>) -> Self {
        Self {
            segments: HashMap::new(),
            pending: HashMap::new(),
            schema: Schema::empty(),
            schema_map: HashSet::default(),
            read_buffer: Vec::default(),
            mutable_buffer: MutableBuffer::default(),
            disk: None,
            read_bytes: 0,
            accounted: 0,
            budget,
        }
    }

    /// The budget this writer charges.
    pub fn budget(&self) -> &Arc<StagingMemoryBudget> {
        &self.budget
    }

    /// Bytes currently charged by this writer and its segments.
    pub fn memory_bytes(&self) -> usize {
        self.accounted
            + self
                .segments
                .values()
                .map(MemWriter::memory_bytes)
                .sum::<usize>()
    }

    /// Charges the budget with the current size of this writer's own buffers.
    fn reaccount(&mut self) {
        let now = self.read_bytes.saturating_add(self.mutable_buffer.bytes);
        if now > self.accounted {
            self.budget.add(now - self.accounted);
        } else {
            self.budget.sub(self.accounted - now);
        }
        self.accounted = now;
    }

    /// Caches `rb` for the memory-only segment `filename`: rows with no disk
    /// writer, which are never evicted.
    pub(crate) fn push_for_file(
        &mut self,
        filename: &str,
        schema_key: &str,
        rb: &RecordBatch,
    ) -> Result<(), StagingError> {
        self.segment(filename).push(schema_key, rb)
    }

    fn segment(&mut self, filename: &str) -> &mut Self {
        if !self.segments.contains_key(filename) {
            let segment = Self::with_budget(Arc::clone(&self.budget));
            self.segments.insert(filename.to_owned(), segment);
        }
        self.segments
            .get_mut(filename)
            .expect("segment was just inserted")
    }

    /// Caches `rb`, just written to `path` whose staged length is now
    /// `acknowledged`, as the tail of this segment if the budget allows.
    /// Otherwise the segment gives its cached batches to `deferred` and
    /// serves the file from disk for the rest of its lifetime.
    fn push_disk_backed(
        &mut self,
        schema_key: &str,
        rb: &RecordBatch,
        writer: &DiskWriter,
        deferred: &mut DeferredDrop,
    ) -> Result<(), StagingError> {
        let path = writer.path();
        let acknowledged = writer.staged_len();
        match self.disk.as_mut() {
            Some(disk) if disk.path == path => {
                disk.acknowledged = acknowledged;
                if disk.spilled {
                    disk.evicted = acknowledged;
                    return Ok(());
                }
            }
            _ => {
                // A segment follows one file; a new file under the same key
                // starts over. Rows cached for another file must not be served
                // alongside this one.
                // The segment covers its file from this batch on: a segment
                // created after `clear` must not resurrect cleared rows.
                self.take_cached(deferred);
                let start = writer.last_batch_start();
                self.disk = Some(SegmentDisk {
                    spilled: false,
                    index: writer.index.clone(),
                    path: path.to_path_buf(),
                    start,
                    acknowledged,
                    evicted: start,
                });
            }
        }
        let incoming = rb.get_array_memory_size();
        let segment_limit = self.budget.segment_limit();
        if incoming <= segment_limit.saturating_sub(self.accounted)
            && self.budget.try_reserve(incoming)
        {
            self.accounted = self.accounted.saturating_add(incoming);
            if let Err(err) = self.push(schema_key, rb) {
                // Disk append already succeeded; fall back to serving this
                // segment from disk rather than failing an already-committed
                // write and causing client retries to duplicate rows.
                tracing::warn!(
                    path = %path.display(),
                    %err,
                    "In-memory staging cache update failed after disk append; falling back to disk reads"
                );
                self.evict_to_disk(deferred);
            } else if self.accounted > segment_limit || self.budget.is_over() {
                // Coalescing or slicing can change the final Arrow charge.
                self.evict_to_disk(deferred);
            }
            Ok(())
        } else {
            self.evict_to_disk(deferred);
            Ok(())
        }
    }

    /// Serves every acknowledged row of this segment's file from disk and
    /// moves its cached batches to `deferred`. Returns the bytes released.
    fn evict_to_disk(&mut self, deferred: &mut DeferredDrop) -> usize {
        let Some(disk) = self.disk.as_mut() else {
            return 0;
        };
        disk.spilled = true;
        disk.evicted = disk.acknowledged;
        self.take_cached(deferred)
    }

    /// Empties this writer's own buffers into `deferred` and releases their
    /// bytes from the budget at once. The batches are freed whenever
    /// `deferred` is dropped; nothing is left for this writer's own `Drop` to
    /// subtract, so the bytes are never released twice. Returns the bytes
    /// released.
    fn take_cached(&mut self, deferred: &mut DeferredDrop) -> usize {
        let released = self.accounted;
        deferred.take(&mut self.read_buffer, released);
        deferred.take(&mut self.mutable_buffer.inner, 0);
        self.clear_unsegmented();
        released
    }

    /// Drops every cached batch that is backed by a staging file. Pending
    /// rows hold no batches; memory-only rows (query mode) stay. Returns the
    /// bytes released.
    pub fn evict_pending_or_segments(&mut self) -> usize {
        self.evict_pending_or_segments_deferred(&mut DeferredDrop::inline())
    }

    /// `evict_pending_or_segments`, moving the batches to `deferred` instead
    /// of freeing them here.
    pub fn evict_pending_or_segments_deferred(&mut self, deferred: &mut DeferredDrop) -> usize {
        self.segments
            .values_mut()
            .map(|segment| segment.evict_to_disk(deferred))
            .sum()
    }

    pub fn push(&mut self, schema_key: &str, rb: &RecordBatch) -> Result<(), StagingError> {
        if !self.schema_map.contains(schema_key) {
            let merged = Schema::try_merge([self.schema.clone(), (*rb.schema()).clone()])?;
            self.schema = merged;
            self.schema_map.insert(schema_key.to_owned());
        }

        let had_buffered = !self.mutable_buffer.inner.is_empty();
        let oversized = rb.num_rows() > N;
        let chunks = self.mutable_buffer.push(rb);
        let result = self.append_chunks(chunks, had_buffered, oversized, rb);
        self.reaccount();
        result
    }

    fn append_chunks(
        &mut self,
        chunks: Vec<Vec<RecordBatch>>,
        had_buffered: bool,
        oversized: bool,
        rb: &RecordBatch,
    ) -> Result<(), StagingError> {
        if chunks.is_empty() {
            return Ok(());
        }
        // Each chunk holds at most N rows, so no concatenation under the
        // writer lock copies more than N rows. A chunk that is a single
        // slice of `rb` is concatenated without copying.
        let mut adapter = BatchAdapter::new(Arc::new(self.schema.clone()));
        // An oversized input is split into slices sharing its buffers:
        // charge those buffers once, not once per slice.
        let own_slices_from = if oversized {
            usize::from(had_buffered)
        } else {
            usize::MAX
        };
        let mut charged_oversized = false;
        for (index, chunk) in chunks.into_iter().enumerate() {
            let record = concat_records(&mut adapter, &chunk)?;
            if oversized && !charged_oversized && index >= own_slices_from {
                self.read_bytes = self.read_bytes.saturating_add(rb.get_array_memory_size());
                charged_oversized = true;
            } else if index < own_slices_from {
                self.read_bytes = self
                    .read_bytes
                    .saturating_add(record.get_array_memory_size());
            }
            self.read_buffer.push(record);
        }
        Ok(())
    }

    /// Moves pending rows to the new path of their staging file.
    /// Returns `true` if `from` had pending entries that were moved.
    pub(crate) fn rekey_pending(&mut self, from: &Path, to: &Path) -> bool {
        if let Some(mut sources) = self.pending.remove(from) {
            for source in &mut sources {
                source.previous = Some(from.to_path_buf());
            }
            self.pending
                .entry(to.to_path_buf())
                .or_default()
                .extend(sources);
            true
        } else {
            false
        }
    }

    /// Whether `path` is already tracked in `self.pending`.
    pub(crate) fn has_pending_path(&self, path: &Path) -> bool {
        self.pending.contains_key(path)
    }

    /// Registers a recovered or pre-existing root staging file as a pending
    /// disk source so queries immediately see its rows before Parquet
    /// conversion runs. No-op if `len == 0` or `path` is already tracked.
    pub(crate) fn register_recovered_pending(&mut self, path: PathBuf, len: u64) {
        if len == 0 || self.pending.contains_key(&path) {
            return;
        }
        self.pending.insert(
            path,
            vec![PendingSource {
                index: None,
                start: 0,
                len,
                previous: None,
            }],
        );
    }

    /// Drops pending rows whose staging files were published or discarded.
    pub(crate) fn release_pending(&mut self, paths: &[PathBuf]) {
        if self.pending.is_empty() {
            return;
        }
        for path in paths {
            self.pending.remove(path);
        }
        if self.pending.is_empty() {
            self.pending = HashMap::new();
        }
    }

    pub fn clear(&mut self) {
        self.segments = HashMap::new();
        self.pending = HashMap::new();
        self.clear_unsegmented();
    }

    fn clear_unsegmented(&mut self) {
        self.schema = Schema::empty();
        self.schema_map.clear();
        self.read_buffer.clear();
        self.mutable_buffer.clear();
        self.read_bytes = 0;
        self.reaccount();
    }

    /// Every staged row: cached batches adapted to `schema`, followed by the
    /// rows read from staging files. Reads files while the caller holds this
    /// writer; prefer `capture` and read after releasing locks.
    pub fn recordbatch_cloned(
        &self,
        schema: &Arc<Schema>,
    ) -> Result<Vec<RecordBatch>, StagingError> {
        self.capture(schema)?.into_record_batches(schema)
    }

    /// Captures every staged row exactly once: cached batches adapted to
    /// `schema`, and an open descriptor plus exact acknowledged length for
    /// each staging file whose rows are not cached (evicted prefixes of
    /// attached files and pending files of detached ones).
    ///
    /// The caller must hold the stream's writer lock (this `&self`) and, for
    /// pending files, its publication lock shared: publication and discard
    /// release a pending entry before the file can be unlinked, and every
    /// rename re-keys the entry first, so each entry's file exists under its
    /// key or its previous name. Read the sources after releasing the locks.
    pub fn capture(&self, schema: &Arc<Schema>) -> Result<StagingCapture, StagingError> {
        let mut adapter = BatchAdapter::new(Arc::clone(schema));
        let mut capture = StagingCapture::default();
        self.append_capture(&mut adapter, &mut capture)?;
        for (path, sources) in &self.pending {
            for source in sources {
                if source.len <= source.start {
                    continue;
                }
                let candidates = match source.previous.as_deref() {
                    Some(previous) => vec![path.as_path(), previous, path.as_path()],
                    None => vec![path.as_path()],
                };
                let disk = StagingDiskSource::open_first(&candidates, source.start, source.len)?
                    .with_index(source.index.clone());
                capture.disk.push(disk);
            }
        }
        Ok(capture)
    }

    // One bounded last-layout cache covers this capture's segments. Borrow
    // stored batches to avoid cloning every ArrayRef before adaptation
    // immediately clones the selected columns again.
    fn append_capture(
        &self,
        adapter: &mut BatchAdapter,
        capture: &mut StagingCapture,
    ) -> Result<(), StagingError> {
        if let Some(disk) = self.disk.as_ref().filter(|disk| disk.evicted > disk.start) {
            // An attached writer's file is never renamed while the writer
            // lock is held, so its own path is the file.
            capture.disk.push(
                StagingDiskSource::open_first(&[disk.path.as_path()], disk.start, disk.evicted)?
                    .with_index(
                        disk.index
                            .as_ref()
                            .and_then(|index| index.snapshot(disk.start, disk.evicted)),
                    ),
            );
        }
        let mutable = if self.mutable_buffer.inner.is_empty() {
            None
        } else {
            Some(concat_records(adapter, &self.mutable_buffer.inner)?)
        };
        for rb in self.read_buffer.iter().chain(mutable.iter()) {
            capture.memory.push(adapter.adapt(rb)?);
        }
        for segment in self.segments.values() {
            segment.append_capture(adapter, capture)?;
        }
        Ok(())
    }
}

fn concat_records(
    adapter: &mut BatchAdapter,
    record: &[RecordBatch],
) -> Result<RecordBatch, StagingError> {
    let records = record
        .iter()
        .map(|x| adapter.adapt(x))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(concat_batches(adapter.schema(), records.iter())?)
}

/// Batches not yet concatenated into the read buffer, holding fewer than `N`
/// rows and fewer than `min(N, MAX_MUTABLE_BATCHES)` batches between pushes.
#[derive(Debug, Default)]
pub struct MutableBuffer<const N: usize> {
    /// Mutate only through `MutableBuffer` methods, which keep the row count;
    /// a count left by direct mutation is reset once `inner` is empty.
    pub inner: Vec<RecordBatch>,
    rows: usize,
    // Arrow bytes of `inner`, as charged to the staging budget.
    bytes: usize,
}

impl<const N: usize> MutableBuffer<N> {
    /// Rows held in `inner`.
    pub fn num_rows(&self) -> usize {
        if self.inner.is_empty() { 0 } else { self.rows }
    }

    pub fn clear(&mut self) {
        self.inner.clear();
        self.rows = 0;
        self.bytes = 0;
    }

    fn take_inner(&mut self) -> Vec<RecordBatch> {
        let src = Vec::with_capacity(self.inner.len());
        self.rows = 0;
        self.bytes = 0;
        std::mem::replace(&mut self.inner, src)
    }

    /// Appends `rb` and returns chunks in row order, each holding at most `N`
    /// rows. Small inputs coalesce until `N` rows or `min(N, 64)` batches are
    /// buffered. An oversized input flushes earlier fragments separately and
    /// emits only single-source slices, including its tail. None of that
    /// parent's slices may be buffered and copied with a later input while
    /// sibling slices keep the parent allocation alive.
    fn push(&mut self, rb: &RecordBatch) -> Vec<Vec<RecordBatch>> {
        const { assert!(N > 0, "MutableBuffer capacity must be positive") };
        let max_batches = N.min(MAX_MUTABLE_BATCHES);
        if self.inner.is_empty() {
            self.rows = 0;
            self.bytes = 0;
        }
        let mut full = Vec::new();
        let total = rb.num_rows();
        if total > N {
            if !self.inner.is_empty() {
                full.push(self.take_inner());
            }
            for offset in (0..total).step_by(N) {
                full.push(vec![rb.slice(offset, N.min(total - offset))]);
            }
            return full;
        }
        let mut offset = 0;
        loop {
            let len = (N - self.rows).min(total - offset);
            // Keep the caller's arrays when the whole batch fits.
            let part = if len == total {
                rb.clone()
            } else {
                rb.slice(offset, len)
            };
            self.bytes = self.bytes.saturating_add(part.get_array_memory_size());
            self.inner.push(part);
            self.rows += len;
            offset += len;
            if self.rows >= N || self.inner.len() >= max_batches {
                full.push(self.take_inner());
            }
            if offset == total {
                return full;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, fs::File, sync::Arc};

    use arrow::array::ArrayData;
    use arrow_array::{
        Array, Int32Array, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray,
    };
    use arrow_ipc::reader::StreamReader;
    use arrow_schema::{DataType, Field, Schema};
    use chrono::Utc;
    use temp_dir::TempDir;

    use crate::{
        OBJECT_STORE_DATA_GRANULARITY,
        event::format::{EventFormat, json::Event},
        metadata::SchemaVersion,
        utils::time::TimeRange,
    };

    use super::{DiskWriter, MEMORY_BATCH_ROWS, MemWriter, MutableBuffer, Writer};

    fn legacy_bytes(schema: &Schema, batches: &[RecordBatch], compressed: bool) -> Vec<u8> {
        let options = arrow_ipc::writer::IpcWriteOptions::default()
            .try_with_compression(compressed.then_some(arrow_ipc::CompressionType::LZ4_FRAME))
            .unwrap();
        let mut writer =
            arrow_ipc::writer::StreamWriter::try_new_with_options(Vec::new(), schema, options)
                .unwrap();
        for batch in batches {
            writer.write(batch).unwrap();
            writer.flush().unwrap();
        }
        writer.into_inner().unwrap()
    }

    #[test]
    fn adaptive_staging_reader_compatibility() {
        use crate::parseable::staging::reader::{
            MergedForwardRecordReader, get_forward_reader, get_reverse_reader,
        };
        use std::io::Cursor;
        for sizes in [
            vec![],
            vec![0],
            vec![1],
            vec![1, 10],
            vec![100, 1000],
            vec![1, 1000, 10, 100, 1],
        ] {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("mixed.data.arrows");
            let schema = id_schema();
            let mut start = 0;
            let batches = sizes
                .iter()
                .map(|n| {
                    let rb = ids_batch(&schema, start..start + n);
                    start += n;
                    rb
                })
                .collect::<Vec<_>>();
            let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
            let mut writer = DiskWriter::try_new(&path, &schema, range).unwrap();
            for batch in &batches {
                writer.write(batch).unwrap();
                // Acknowledged bytes must already be visible without Drop or seal.
                let visible = StreamReader::try_new(File::open(writer.path()).unwrap(), None)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                assert_eq!(visible.last(), Some(batch));
            }
            let sealed = writer.seal().unwrap_or_else(|(_, e)| panic!("{e}"));
            std::fs::rename(sealed.part, &path).unwrap();
            let bytes = std::fs::read(&path).unwrap();
            assert_eq!(
                StreamReader::try_new(Cursor::new(&bytes), None)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap(),
                batches
            );
            let legacy = legacy_bytes(&schema, &batches, true);
            assert_eq!(
                StreamReader::try_new(Cursor::new(legacy), None)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap(),
                batches
            );
            if batches.is_empty() {
                assert!(get_forward_reader(Cursor::new(&bytes)).is_err());
                assert!(get_reverse_reader(Cursor::new(&bytes)).is_err());
                continue;
            }
            assert_eq!(
                get_forward_reader(Cursor::new(&bytes))
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap(),
                batches
            );
            let mut reversed = batches.clone();
            reversed.reverse();
            assert_eq!(
                get_reverse_reader(Cursor::new(&bytes))
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap(),
                reversed
            );
            let plan = MergedForwardRecordReader::try_new(std::slice::from_ref(&path))
                .into_file_plans()
                .next()
                .unwrap();
            assert_eq!(
                plan.open_lanes(1)
                    .unwrap()
                    .pop()
                    .unwrap()
                    .reader
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap(),
                batches
            );
            // Cuts at the message boundary, in metadata and in the body recover the same prefix.
            let before_last = if batches.len() > 1 {
                // Locate batch boundaries with a plain reader's underlying cursor.
                let mut cursor = Cursor::new(&bytes);
                {
                    let mut reader = StreamReader::try_new(&mut cursor, None).unwrap();
                    for _ in 0..batches.len() - 1 {
                        reader.next().unwrap().unwrap();
                    }
                }
                cursor.position() as usize
            } else {
                continue;
            };
            for cut in [before_last, before_last + 4, bytes.len() - 9] {
                let truncated = &bytes[..cut];
                assert_eq!(
                    get_forward_reader(Cursor::new(truncated))
                        .unwrap()
                        .collect::<Result<Vec<_>, _>>()
                        .unwrap(),
                    batches[..batches.len() - 1]
                );
                let mut expected = batches[..batches.len() - 1].to_vec();
                expected.reverse();
                assert_eq!(
                    get_reverse_reader(Cursor::new(truncated))
                        .unwrap()
                        .collect::<Result<Vec<_>, _>>()
                        .unwrap(),
                    expected
                );
            }
        }
    }

    #[test]
    fn dictionary_staging_round_trips() {
        use arrow_array::{DictionaryArray, types::Int32Type};
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("dictionary.data.arrows");
        let batches = [1, 1000, 10]
            .into_iter()
            .map(|n| {
                RecordBatch::try_from_iter([(
                    "dict",
                    Arc::new(DictionaryArray::<Int32Type>::from_iter(
                        (0..n).map(|_| "same"),
                    )) as Arc<dyn Array>,
                )])
                .unwrap()
            })
            .collect::<Vec<_>>();
        let schema = batches[0].schema();
        let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
        let mut writer = DiskWriter::try_new(&path, &schema, range).unwrap();
        assert!(writer.index.is_none());
        for batch in &batches {
            writer.write(batch).unwrap();
        }
        drop(writer);
        let bytes = std::fs::read(path).unwrap();
        assert_eq!(
            StreamReader::try_new(std::io::Cursor::new(bytes), None)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            batches
        );
    }

    #[test]
    fn adaptive_staging_varied_sliced_nullable_batches() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("nullable.data.arrows");
        let strings = (0..1100)
            .map(|i| (i % 3 != 0).then(|| format!("value {i}")))
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_from_iter([
            (
                "text",
                Arc::new(StringArray::from(strings)) as Arc<dyn Array>,
            ),
            (
                "id",
                Arc::new(Int32Array::from_iter(
                    (0..1100).map(|i| (i % 7 != 0).then_some(i)),
                )) as Arc<dyn Array>,
            ),
        ])
        .unwrap();
        let batches = [
            batch.slice(1, 1),
            batch.slice(3, 1000),
            batch.slice(7, 10),
            batch.slice(9, 100),
        ];
        let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
        let mut writer = DiskWriter::try_new(&path, &batch.schema(), range).unwrap();
        for rb in &batches {
            writer.write(rb).unwrap();
        }
        drop(writer);
        let actual = StreamReader::try_new(File::open(path).unwrap(), None)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let expected = StreamReader::try_new(
            std::io::Cursor::new(legacy_bytes(&batch.schema(), &batches, true)),
            None,
        )
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
        assert_eq!(actual, expected);
        assert_eq!(actual, batches);
    }

    #[test]
    fn adaptive_staging_flush_errors_match_legacy() {
        use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
        use std::io::BufWriter;
        for n in [1, 1000] {
            let dir = TempDir::new().unwrap();
            let schema = id_schema();
            let batch = ids_batch(&schema, 0..n);
            let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
            let mut writer =
                DiskWriter::try_new(dir.path().join("full.data.arrows"), &schema, range).unwrap();
            // Both paths must report a failed flush instead of acknowledging rows.
            writer.inner.get_mut().get_mut().file = std::fs::OpenOptions::new()
                .write(true)
                .open("/dev/full")
                .unwrap();
            let actual = writer.write(&batch).unwrap_err();
            let options = IpcWriteOptions::default()
                .try_with_compression(Some(arrow_ipc::CompressionType::LZ4_FRAME))
                .unwrap();
            let mut legacy = StreamWriter::try_new_with_options(
                BufWriter::new(
                    std::fs::OpenOptions::new()
                        .write(true)
                        .open("/dev/full")
                        .unwrap(),
                ),
                &schema,
                options,
            )
            .unwrap();
            let expected = legacy
                .write(&batch)
                .and_then(|_| legacy.flush())
                .unwrap_err();
            assert_eq!(
                actual.to_string(),
                super::StagingError::Arrow(expected).to_string()
            );
        }
    }

    #[test]
    fn small_batches_with_large_values_stay_compressed() {
        let schema = Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, false)]));
        // Five rows of 100 KiB each: far below the row cutoff, far above the size cutoff.
        let big = "stack frame line\n".repeat(100 * 1024 / 17);
        let batches = (0..3)
            .map(|_| {
                RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(StringArray::from(vec![big.as_str(); 5]))],
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        assert!(batches[0].num_rows() < super::MIN_COMPRESSED_BATCH_ROWS);
        assert!(batches[0].get_array_memory_size() >= super::MAX_UNCOMPRESSED_BATCH_BYTES);

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("large-values.data.arrows");
        let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
        let mut writer = DiskWriter::try_new(&path, &schema, range).unwrap();
        for batch in &batches {
            writer.write(batch).unwrap();
        }
        let sealed = writer.seal().unwrap_or_else(|(_, e)| panic!("{e}"));
        let bytes = std::fs::read(&sealed.part).unwrap();

        // The adaptive writer still compresses these short, large-value batches.
        assert!(bytes.len() < legacy_bytes(&schema, &batches, false).len() / 4);
    }

    fn id_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]))
    }

    fn ids_batch(schema: &Arc<Schema>, ids: std::ops::Range<i32>) -> RecordBatch {
        RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(ids))],
        )
        .unwrap()
    }

    fn ids_of(batches: &[RecordBatch]) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|rb| {
                rb.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    fn rows(batches: &[RecordBatch]) -> usize {
        batches.iter().map(RecordBatch::num_rows).sum()
    }

    #[test]
    fn capture_shares_last_layout_plan_across_attached_and_pending_segments() {
        let source = Arc::new(Schema::new(vec![
            Field::new("b", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
            Field::new("a", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            source.clone(),
            vec![
                Arc::new(Int32Array::from(vec![20, 21, 22])),
                Arc::new(Int32Array::from(vec![10, 11, 12])),
                Arc::new(Int64Array::from(vec![30, 31, 32])),
            ],
        )
        .unwrap();
        let query = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("missing", DataType::Utf8, true),
            Field::new("b", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
        ]));
        let mut mem = MemWriter::<MEMORY_BATCH_ROWS>::default();
        mem.read_buffer = vec![batch.slice(0, 0), batch.slice(0, 1)];
        let mut attached = MemWriter::default();
        // Schema clones share Fields even when their Schema Arcs differ.
        attached.read_buffer.push(
            RecordBatch::try_new(Arc::new(source.as_ref().clone()), batch.columns().to_vec())
                .unwrap(),
        );
        attached.read_buffer.push(batch.slice(1, 2));
        mem.segments.insert("attached".to_owned(), attached);

        let mut adapter = super::BatchAdapter::new(query.clone());
        let mut capture = super::StagingCapture::default();
        mem.append_capture(&mut adapter, &mut capture).unwrap();
        assert!(capture.disk.is_empty());
        let captured = capture.memory;
        assert_eq!(adapter.plan_builds(), 1);
        assert_eq!(captured, mem.recordbatch_cloned(&query).unwrap());
        assert_eq!(
            captured
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            [0, 1, 3, 2]
        );
        assert_eq!(ids_of(&captured), [10, 10, 11, 12, 11, 12]);
        for out in &captured {
            assert!(Arc::ptr_eq(&out.schema(), &query));
            assert!(Arc::ptr_eq(out.column(0), out.column(3)));
            assert_eq!(out.column(1).data_type(), &DataType::Utf8);
            assert_eq!(out.column(1).null_count(), out.num_rows());
        }
        // A later capture owns a new plan; changed query order must be honored.
        let reversed = Arc::new(Schema::new(vec![
            Field::new("b", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
        ]));
        assert_eq!(
            ids_of(&mem.recordbatch_cloned(&reversed).unwrap()),
            [20, 20, 21, 22, 21, 22]
        );
    }

    // Count owners, not logical slice lengths: multiple slices/columns can
    // refer to the same allocation. Include validity and nested child buffers.
    fn allocations<'a>(
        batches: impl IntoIterator<Item = &'a RecordBatch>,
    ) -> HashMap<usize, usize> {
        fn visit(data: &ArrayData, result: &mut HashMap<usize, usize>) {
            for buffer in data
                .buffers()
                .iter()
                .chain(data.nulls().map(|n| n.buffer()))
            {
                if buffer.capacity() != 0 {
                    let base = buffer.data_ptr().as_ptr() as usize;
                    if let Some(capacity) = result.insert(base, buffer.capacity()) {
                        assert_eq!(capacity, buffer.capacity());
                    }
                }
            }
            for child in data.child_data() {
                visit(child, result);
            }
        }
        let mut result = HashMap::new();
        for batch in batches {
            for column in batch.columns() {
                visit(&column.to_data(), &mut result);
            }
        }
        result
    }

    /// Pushes batches of `sizes` rows with consecutive ids and checks the
    /// buffer bounds, its row count and that all rows keep their order.
    fn check_row_accounting<const N: usize>(sizes: &[usize]) {
        let schema = id_schema();
        let mut mem = MemWriter::<N>::default();
        let mut next = 0;
        for &size in sizes {
            let end = next + size as i32;
            mem.push("id", &ids_batch(&schema, next..end)).unwrap();
            next = end;
            assert!(mem.mutable_buffer.num_rows() < N);
            assert!(mem.mutable_buffer.inner.len() < N);
            assert_eq!(
                mem.mutable_buffer.num_rows(),
                rows(&mem.mutable_buffer.inner)
            );
            // Oversized inputs may emit a short tail and flush earlier rows.
            assert!(mem.read_buffer.iter().all(|rb| rb.num_rows() <= N));
            assert_eq!(
                rows(&mem.read_buffer) + mem.mutable_buffer.num_rows(),
                next as usize
            );
        }
        let all = mem.recordbatch_cloned(&schema).unwrap();
        assert_eq!(ids_of(&all), (0..next).collect::<Vec<_>>());
    }

    #[test]
    fn mutable_buffer_counts_rows_not_batches() {
        // Prior source: 3,097 pushes of 1,000 rows concatenated 3,097,000 rows.
        let schema = id_schema();
        let mut mem = MemWriter::<MEMORY_BATCH_ROWS>::default();
        for i in 0..3097 {
            mem.push("id", &ids_batch(&schema, i * 1000..(i + 1) * 1000))
                .unwrap();
        }
        assert_eq!(mem.read_buffer.len(), 756);
        assert!(
            mem.read_buffer
                .iter()
                .all(|rb| rb.num_rows() == MEMORY_BATCH_ROWS)
        );
        assert_eq!(
            mem.mutable_buffer.num_rows(),
            3_097_000 - 756 * MEMORY_BATCH_ROWS
        );
        let all = mem.recordbatch_cloned(&schema).unwrap();
        assert!(all.iter().all(|rb| rb.num_rows() <= MEMORY_BATCH_ROWS));
        assert_eq!(ids_of(&all), (0..3_097_000).collect::<Vec<_>>());
    }

    #[test]
    fn full_utf8_chunk_fits_the_16_kib_offset_allocation() {
        let mut mem = MemWriter::<MEMORY_BATCH_ROWS>::default();
        for rows in [2000, MEMORY_BATCH_ROWS - 2000] {
            let batch = RecordBatch::try_from_iter([(
                "msg",
                Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                    "a", rows,
                ))) as arrow_array::ArrayRef,
            )])
            .unwrap();
            mem.push("msg", &batch).unwrap();
        }
        let strings = mem.read_buffer[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let offsets = strings.offsets().inner().inner();
        assert_eq!(offsets.len(), 16384);
        assert_eq!(offsets.capacity(), 16384);
    }

    #[test]
    fn mutable_buffer_mixed_sizes_preserve_order() {
        check_row_accounting::<16>(&[
            1, 0, 15, 16, 17, 3, 0, 0, 13, 100, 1, 31, 32, 33, 0, 5, 11, 64, 2,
        ]);
        check_row_accounting::<1>(&[0, 1, 3, 0, 2]);
        check_row_accounting::<7>(&(0..60).map(|i| (i * 5) % 11).collect::<Vec<_>>());
    }

    #[test]
    fn mutable_buffer_boundary_shapes_preserve_rows_and_order() {
        for prefix in [0, 1, 1000, 4095] {
            for size in [0, 1, 4095, 4096, 4097, 8191, 8192, 8204, 12286] {
                check_row_accounting::<MEMORY_BATCH_ROWS>(&[
                    prefix, size, 0, 1000, 1000, 4096, 8204, 1,
                ]);
            }
        }
    }

    #[test]
    fn oversized_batch_is_split_without_copying() {
        let schema = id_schema();
        let mut mem = MemWriter::<16>::default();
        mem.push("id", &ids_batch(&schema, 0..2)).unwrap();
        mem.push("id", &ids_batch(&schema, 2..5)).unwrap();
        let big = ids_batch(&schema, 5..5 + 16 * 10 + 3);
        mem.push("id", &big).unwrap();
        assert_eq!(mem.read_buffer.len(), 12);
        assert_eq!(mem.read_buffer[0].num_rows(), 5);
        assert!(mem.read_buffer[1..11].iter().all(|rb| rb.num_rows() == 16));
        assert_eq!(mem.read_buffer[11].num_rows(), 3);
        // Neither edge of the large input is copied with another input.
        let base = big
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .as_ptr();
        for (i, rb) in mem.read_buffer.iter().enumerate().skip(1) {
            let values = rb.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
            assert_eq!(values.values().as_ptr(), base.wrapping_add((i - 1) * 16));
        }
        assert_eq!(mem.mutable_buffer.num_rows(), 0);
        assert!(mem.mutable_buffer.inner.is_empty());
        // A later small request must not pull that large parent's tail back
        // into coalescing, and small requests must still coalesce together.
        mem.push("id", &ids_batch(&schema, 168..175)).unwrap();
        mem.push("id", &ids_batch(&schema, 175..184)).unwrap();
        assert_eq!(mem.read_buffer.len(), 13);
        assert_eq!(mem.read_buffer[12].num_rows(), 16);
        let all = mem.recordbatch_cloned(&schema).unwrap();
        assert_eq!(ids_of(&all), (0..184).collect::<Vec<_>>());
    }

    #[test]
    fn repeated_8204_primitive_inputs_retain_only_input_allocations() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let mut mem = MemWriter::<MEMORY_BATCH_ROWS>::default();
        let mut input_allocations = HashMap::new();
        for push in 0..8 {
            let start = push * 8204;
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from_iter_values(start..start + 8204))],
            )
            .unwrap();
            input_allocations.extend(allocations([&batch]));
            mem.push("n", &batch).unwrap();
            drop(batch);
            assert!(mem.mutable_buffer.inner.is_empty());
            assert_eq!(allocations(&mem.read_buffer), input_allocations);
        }
        let captured = mem.recordbatch_cloned(&schema).unwrap();
        assert_eq!(allocations(&captured), input_allocations);
        // The deliberate cost: one 14-row tail per input, alongside two full
        // chunks. The reviewed splitter returned 17 batches for this shape.
        assert_eq!(captured.len(), 24);
        for chunks in captured.chunks_exact(3) {
            assert_eq!(
                chunks.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(),
                [4095, 4095, 14]
            );
        }
        let mut next = 0;
        for batch in captured {
            assert!(Arc::ptr_eq(&batch.schema(), &schema));
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for value in column.values() {
                assert_eq!(*value, next);
                next += 1;
            }
        }
        assert_eq!(next, 8 * 8204);
    }

    #[test]
    fn repeated_8204_decoded_inputs_retain_only_input_allocations() {
        let stored = HashMap::from([
            (
                "message".to_owned(),
                Arc::new(Field::new("message", DataType::Utf8, true)),
            ),
            (
                "n".to_owned(),
                Arc::new(Field::new("n", DataType::Int64, true)),
            ),
        ]);
        let timestamp = chrono::DateTime::from_timestamp_millis(1_700_000_000_123).unwrap();
        let mut mem = MemWriter::<MEMORY_BATCH_ROWS>::default();
        let mut input_allocations = HashMap::new();
        let mut query_schema = None;
        for push in 0..8 {
            let start = push * 8204;
            let json = serde_json::Value::Array(
                (start..start + 8204)
                    .map(|n| serde_json::json!({
                        "message": if n % 19 == 0 { None } else { Some(format!("message {n:08}")) },
                        "n": n,
                    }))
                    .collect(),
            );
            let (batch, _) = Event::new(json, timestamp)
                .into_recordbatch(
                    &stored,
                    false,
                    None,
                    SchemaVersion::V1,
                    &HashMap::new(),
                    true,
                )
                .unwrap();
            assert_eq!(batch.schema().field(0).name(), "p_timestamp");
            if query_schema.is_none() {
                let mut fields = batch.schema().fields().to_vec();
                fields.sort_by(|a, b| a.name().cmp(b.name()));
                query_schema = Some(Arc::new(Schema::new(fields)));
            }
            input_allocations.extend(allocations([&batch]));
            mem.push("same", &batch).unwrap();
            drop(batch);
            assert!(mem.mutable_buffer.inner.is_empty());
            assert_eq!(allocations(&mem.read_buffer), input_allocations);
        }
        let query_schema = query_schema.unwrap();
        let captured = mem.recordbatch_cloned(&query_schema).unwrap();
        assert_eq!(captured.len(), 24);
        assert_eq!(allocations(&captured), input_allocations);
        let mut next = 0;
        for batch in captured {
            assert!(Arc::ptr_eq(&batch.schema(), &query_schema));
            assert!(batch.num_rows() <= MEMORY_BATCH_ROWS);
            let message = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let ids = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let time = batch
                .column(2)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                assert_eq!(ids.value(row), next);
                assert_eq!(message.is_null(row), next % 19 == 0);
                if message.is_valid(row) {
                    assert_eq!(message.value(row), format!("message {next:08}"));
                }
                assert!(time.is_valid(row));
                assert_eq!(time.value(row), timestamp.timestamp_millis());
                next += 1;
            }
        }
        assert_eq!(next, 8 * 8204);
    }

    #[test]
    fn oversized_pending_snapshot_owns_allocations_until_dropped() {
        let schema = id_schema();
        let mut mem = MemWriter::<MEMORY_BATCH_ROWS>::default();
        let batch = ids_batch(&schema, 0..8204);
        // This test guard deliberately keeps one buffer reference so its
        // strong count can prove that staging and snapshot owners are gone.
        let allocation = batch.column(0).to_data().buffers()[0].clone();
        mem.push_for_file("old", "id", &batch).unwrap();
        drop(batch);
        let snapshot = mem.recordbatch_cloned(&schema).unwrap();
        assert_eq!(rows(&snapshot), 8204);
        mem.clear();
        assert!(mem.recordbatch_cloned(&schema).unwrap().is_empty());
        assert!(allocation.strong_count() > 1);
        assert_eq!(ids_of(&snapshot), (0..8204).collect::<Vec<_>>());
        drop(snapshot);
        assert_eq!(allocation.strong_count(), 1);
    }

    #[test]
    fn mutable_buffer_zero_row_batches_are_bounded() {
        let schema = id_schema();
        let empty = ids_batch(&schema, 0..0);
        let mut buffer = MutableBuffer::<4>::default();
        for _ in 0..3 {
            assert!(buffer.push(&empty).is_empty());
        }
        assert_eq!(buffer.num_rows(), 0);
        let full = buffer.push(&empty);
        assert_eq!(full.len(), 1);
        assert_eq!(full[0].len(), 4);
        assert!(buffer.inner.is_empty());

        let mut mem = MemWriter::<4>::default();
        mem.push("id", &empty).unwrap();
        // An empty buffered batch still yields one empty query batch.
        let cloned = mem.recordbatch_cloned(&schema).unwrap();
        assert_eq!(cloned.len(), 1);
        assert_eq!(cloned[0].num_rows(), 0);
        mem.push("id", &ids_batch(&schema, 0..3)).unwrap();
        mem.push("id", &empty).unwrap();
        mem.push("id", &ids_batch(&schema, 3..5)).unwrap();
        assert_eq!(mem.read_buffer.len(), 1);
        assert_eq!(mem.read_buffer[0].num_rows(), 4);
        assert_eq!(mem.mutable_buffer.num_rows(), 1);
        let all = mem.recordbatch_cloned(&schema).unwrap();
        assert_eq!(ids_of(&all), (0..5).collect::<Vec<_>>());
    }

    #[test]
    fn mutable_buffer_split_across_schema_change() {
        let schema = id_schema();
        let extended = Arc::new(Schema::new(vec![
            Field::new("extra", DataType::Int32, true),
            Field::new("id", DataType::Int32, false),
        ]));
        let query_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("extra", DataType::Int32, true),
        ]));
        let mut mem = MemWriter::<4>::default();
        mem.push("id", &ids_batch(&schema, 0..3)).unwrap();
        let wide = RecordBatch::try_new(
            extended,
            vec![
                Arc::new(Int32Array::from_iter_values(103..112)),
                Arc::new(Int32Array::from_iter_values(3..12)),
            ],
        )
        .unwrap();
        mem.push("extended", &wide).unwrap();
        // The older narrow schema needs typed nulls in each bounded chunk.
        mem.push("id", &ids_batch(&schema, 12..21)).unwrap();
        mem.push("id", &ids_batch(&schema, 21..23)).unwrap();
        assert_eq!(mem.read_buffer.len(), 7);
        assert!(mem.read_buffer.iter().all(|rb| rb.num_rows() <= 4));
        assert_eq!(rows(&mem.read_buffer), 21);
        assert_eq!(mem.mutable_buffer.num_rows(), 2);

        let all = mem.recordbatch_cloned(&query_schema).unwrap();
        assert!(all.iter().all(|rb| rb.schema() == query_schema));
        assert_eq!(ids_of(&all), (0..23).collect::<Vec<_>>());
        let extras = all
            .iter()
            .flat_map(|rb| {
                let col = rb.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
                (0..col.len())
                    .map(|i| arrow_array::Array::is_valid(col, i).then(|| col.value(i)))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let expected = (0..23)
            .map(|id| (3..12).contains(&id).then_some(id + 100))
            .collect::<Vec<_>>();
        assert_eq!(extras, expected);
    }

    #[test]
    fn mutable_buffer_row_count_resets_on_clear() {
        let schema = id_schema();
        let mut mem = MemWriter::<MEMORY_BATCH_ROWS>::default();
        mem.push("id", &ids_batch(&schema, 0..4094)).unwrap();
        mem.clear();
        assert_eq!(mem.mutable_buffer.num_rows(), 0);
        mem.push("id", &ids_batch(&schema, 0..4094)).unwrap();
        assert!(mem.read_buffer.is_empty());

        // Flushing expires ownerless query rows and their count.
        let mut writer = Writer {
            mem: Some(mem),
            disk: Default::default(),
        };
        drop(writer.take_flushable_disk(false));
        let mem = writer.mem.as_mut().unwrap();
        assert!(mem.mutable_buffer.inner.is_empty());
        assert_eq!(mem.mutable_buffer.num_rows(), 0);
        mem.push("id", &ids_batch(&schema, 0..4094)).unwrap();
        assert!(mem.read_buffer.is_empty());
        mem.push("id", &ids_batch(&schema, 4094..4095)).unwrap();
        assert_eq!(mem.read_buffer.len(), 1);
        assert_eq!(mem.read_buffer[0].num_rows(), 4095);

        // A direct clear of the public field cannot leave a stale count.
        mem.push("id", &ids_batch(&schema, 4095..8189)).unwrap();
        mem.mutable_buffer.inner.clear();
        assert_eq!(mem.mutable_buffer.num_rows(), 0);
        mem.push("id", &ids_batch(&schema, 8189..12283)).unwrap();
        assert_eq!(mem.read_buffer.len(), 1);
        assert_eq!(mem.mutable_buffer.num_rows(), 4094);
    }

    #[test]
    fn segments_and_pending_keep_row_accounting() {
        let dir = TempDir::new().unwrap();
        let now = chrono::DateTime::parse_from_rfc3339("2020-01-02T12:34:30.500Z")
            .unwrap()
            .with_timezone(&Utc);
        let current = TimeRange::granularity_range(now, OBJECT_STORE_DATA_GRANULARITY);
        let expired = TimeRange {
            start: current.start - chrono::TimeDelta::minutes(2),
            end: current.start,
        };
        let schema = id_schema();
        let mut writer = Writer {
            mem: Some(MemWriter::default()),
            disk: Default::default(),
        };
        let old = "old.date=2020-01-02.data.arrows";
        let live = "live.date=2020-01-02.data.arrows";
        for (filename, range, ids) in [
            (old, &expired, 0..5000),
            (old, &expired, 5000..14000),
            (live, &current, 20000..20005),
        ] {
            let batch = ids_batch(&schema, ids);
            writer
                .push_disk_ref(filename, &batch, dir.path().join(filename), range.clone())
                .unwrap();
            writer
                .mem
                .as_mut()
                .unwrap()
                .push_for_file(filename, "id", &batch)
                .unwrap();
        }
        let segment = &writer.mem.as_ref().unwrap().segments[old];
        assert_eq!(segment.read_buffer.len(), 5);
        assert!(
            segment
                .read_buffer
                .iter()
                .all(|rb| rb.num_rows() <= MEMORY_BATCH_ROWS)
        );
        assert_eq!(rows(&segment.read_buffer), 14000);
        assert_eq!(segment.mutable_buffer.num_rows(), 0);

        let detached = writer.detach_flushable_disk_at(false, now);
        assert_eq!(detached.len(), 1);
        let part = detached[0].path().to_path_buf();
        let mem = writer.mem.as_mut().unwrap();
        assert!(!mem.segments.contains_key(old));
        // A late event for the detached key starts a fresh segment and count.
        mem.push_for_file(old, "id", &ids_batch(&schema, 14000..14002))
            .unwrap();
        assert_eq!(mem.segments[old].mutable_buffer.num_rows(), 2);
        assert!(mem.segments[old].read_buffer.is_empty());

        let mut ids = ids_of(&mem.recordbatch_cloned(&schema).unwrap());
        assert_eq!(ids.len(), 14000 + 2 + 5);
        ids.sort_unstable();
        let expected = (0..14002).chain(20000..20005).collect::<Vec<_>>();
        assert_eq!(ids, expected);
        // Rows of one pending file are served from disk, in order.
        let capture = mem.capture(&schema).unwrap();
        assert_eq!(capture.disk.len(), 1);
        assert_eq!(capture.disk[0].path(), part);
        let mut pending = Vec::new();
        capture.disk[0]
            .read_adapted(&mut super::BatchAdapter::new(schema.clone()), &mut pending)
            .unwrap();
        assert_eq!(ids_of(&pending), (0..14000).collect::<Vec<_>>());

        mem.release_pending(std::slice::from_ref(&part));
        assert_eq!(rows(&mem.recordbatch_cloned(&schema).unwrap()), 2 + 5);
        drop(detached);
    }

    #[test]
    fn current_minute_query_visibility_releases_burst_capacity() {
        let dir = TempDir::new().unwrap();
        let now = chrono::DateTime::parse_from_rfc3339("2020-01-02T12:34:30.500Z")
            .unwrap()
            .with_timezone(&Utc);
        let current = TimeRange::granularity_range(now, OBJECT_STORE_DATA_GRANULARITY);
        let expired = TimeRange {
            start: current.start - chrono::TimeDelta::minutes(2),
            end: current.start,
        };
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batches = (0..128)
            .map(|id| {
                RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![id]))])
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let mut writer = Writer {
            mem: Some(MemWriter::default()),
            disk: Default::default(),
        };
        for (id, batch) in batches.iter().enumerate() {
            let filename = format!("{id}.date=2020-01-02.data.arrows");
            let range = if id < 2 { &current } else { &expired };
            writer
                .push_disk_ref(&filename, batch, dir.path().join(&filename), range.clone())
                .unwrap();
            writer
                .mem
                .as_mut()
                .unwrap()
                .push_for_file(&filename, "id", batch)
                .unwrap();
        }
        let peak_capacity = writer.mem.as_ref().unwrap().segments.capacity();
        assert!(peak_capacity >= 128);
        drop(writer.take_flushable_disk_at(false, now));
        let mem = writer.mem.as_ref().unwrap();
        assert_eq!(mem.segments.len(), 2);
        assert!(mem.segments.capacity() <= 2 * mem.segments.len() + 16);
        assert!(mem.segments.capacity() < peak_capacity);
        for (id, batch) in batches.iter().take(2).enumerate() {
            let key = format!("{id}.date=2020-01-02.data.arrows");
            let retained = &mem.segments[&key].mutable_buffer.inner;
            assert_eq!(retained.len(), 1);
            assert_eq!(retained[0].num_rows(), 1);
            assert!(Arc::ptr_eq(retained[0].column(0), batch.column(0)));
        }
        assert_eq!(
            mem.recordbatch_cloned(&schema)
                .unwrap()
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            2
        );
        drop(writer.take_flushable_disk_at(false, current.end));
        assert!(writer.disk.is_empty());
        assert_eq!(writer.mem.as_ref().unwrap().segments.capacity(), 0);
        let mem = writer.mem.as_mut().unwrap();
        mem.push_for_file("clear-test", "id", &batches[0]).unwrap();
        assert!(mem.segments.capacity() > 0);
        mem.clear();
        assert_eq!(mem.segments.capacity(), 0);
    }

    #[test]
    fn current_minute_query_visibility_segments_follow_disk_ownership() {
        let dir = TempDir::new().unwrap();
        let now = chrono::DateTime::parse_from_rfc3339("2020-01-02T12:34:30.500Z")
            .unwrap()
            .with_timezone(&Utc);
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let extended = Arc::new(Schema::new(vec![
            Field::new("extra", DataType::Int32, true),
            Field::new("id", DataType::Int32, false),
        ]));
        let query_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("extra", DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![10, 11]))],
        )
        .unwrap();
        let extended_batch = RecordBatch::try_new(
            extended,
            vec![
                Arc::new(Int32Array::from(vec![99])),
                Arc::new(Int32Array::from(vec![12])),
            ],
        )
        .unwrap();
        let mut writer = Writer {
            mem: Some(MemWriter::default()),
            disk: Default::default(),
        };
        let current_range = TimeRange {
            start: now - chrono::TimeDelta::hours(1),
            end: now + chrono::TimeDelta::hours(1),
        };
        for (name, range, rb, key) in [
            (
                "past",
                TimeRange {
                    start: now - chrono::TimeDelta::hours(3),
                    end: now - chrono::TimeDelta::hours(2),
                },
                &batch,
                "id",
            ),
            ("current-a", current_range.clone(), &batch, "id"),
            ("current-b", current_range, &extended_batch, "extended"),
            (
                "future",
                TimeRange {
                    start: now + chrono::TimeDelta::hours(2),
                    end: now + chrono::TimeDelta::hours(3),
                },
                &batch,
                "id",
            ),
        ] {
            let filename = format!("{name}.date=2020-01-02.data.arrows");
            writer
                .push_disk(filename.clone(), rb, dir.path().join(&filename), range)
                .unwrap();
            writer
                .mem
                .as_mut()
                .unwrap()
                .push_for_file(&filename, key, rb)
                .unwrap();
        }
        // Query-mode user rows have no disk owner and use the public direct buffer.
        writer.mem.as_mut().unwrap().push("id", &batch).unwrap();
        let key = "current-a.date=2020-01-02.data.arrows";
        assert!(
            Arc::ptr_eq(
                writer.mem.as_ref().unwrap().segments[key]
                    .mutable_buffer
                    .inner[0]
                    .column(0),
                batch.column(0)
            ),
            "ingestion must keep the existing Arrow allocation"
        );
        let detached = writer.take_flushable_disk_at(false, now);
        assert_eq!(detached.len(), 2);
        assert_eq!(writer.disk.len(), 2);
        let mem = &writer.mem.as_ref().unwrap().segments;
        assert_eq!(mem.len(), 2);
        eprintln!(
            "memory segment fixed header: {} bytes; filename String header: {} bytes (heap buffers/hash buckets excluded)",
            std::mem::size_of::<super::MemWriter<MEMORY_BATCH_ROWS>>(),
            std::mem::size_of::<String>()
        );
        assert!(
            Arc::ptr_eq(mem[key].mutable_buffer.inner[0].column(0), batch.column(0)),
            "flushing must retain the same Arrow allocation"
        );
        let mut ids = Vec::new();
        for segment in mem.values() {
            for rb in segment.recordbatch_cloned(&query_schema).unwrap() {
                assert_eq!(rb.schema(), query_schema);
                ids.extend_from_slice(
                    rb.column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .values(),
                );
                let extras = rb.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
                if rb.num_rows() == 1 {
                    assert_eq!(extras.value(0), 99);
                } else {
                    assert_eq!(arrow_array::Array::null_count(extras), 2);
                }
            }
        }
        ids.sort_unstable();
        assert_eq!(ids, vec![10, 11, 12]);
        drop(detached);
        assert!(writer.take_flushable_disk_at(false, now).is_empty());
        assert_eq!(writer.mem.as_ref().unwrap().segments.len(), 2);
        drop(writer.take_flushable_disk_at(true, now));
        assert!(writer.disk.is_empty());
        assert!(writer.mem.as_ref().unwrap().segments.is_empty());
        assert_eq!(writer.mem.as_ref().unwrap().segments.capacity(), 0);
    }

    #[test]
    fn disk_writer_flushes_each_complete_batch_before_drop() {
        let dir = TempDir::new().unwrap();
        let path = dir
            .path()
            .join("schema.date=2026-09-08.hour=11.minute=27.test.data.arrows");
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
        let mut writer = DiskWriter::try_new(path, &schema, range).unwrap();
        assert!(writer.path.to_string_lossy().ends_with(".arrows.part"));

        writer.write(&batch).unwrap();

        // Simulate what another process sees before Drop writes the EOS marker.
        let file = File::open(&writer.path).unwrap();
        let mut reader = StreamReader::try_new(file, None).unwrap();
        let persisted = reader.next().unwrap().unwrap();
        assert_eq!(persisted.num_rows(), 3);
    }

    #[test]
    fn writer_appends_batches_directly_to_one_schema_minute_file() {
        let dir = TempDir::new().unwrap();
        let filename = "schema.date=2026-09-08.hour=11.minute=27.test.data.arrows";
        let path = dir.path().join(filename);
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2, 3]))]).unwrap();
        let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
        let mut writer = Writer::default();

        writer
            .push_disk(filename.to_owned(), &batch, path.clone(), range.clone())
            .unwrap();
        writer
            .push_disk(filename.to_owned(), &batch, path, range)
            .unwrap();
        assert_eq!(writer.disk.len(), 1);

        drop(writer.take_flushable_disk(true));
        let arrow_path = std::fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .map(|entry| entry.path())
            .find(|path| path.extension().is_some_and(|ext| ext == "arrows"))
            .unwrap();
        let reader = StreamReader::try_new(File::open(arrow_path).unwrap(), None).unwrap();
        let rows: usize = reader.map(|batch| batch.unwrap().num_rows()).sum();
        assert_eq!(rows, 6);
    }

    /// An IPC file declares one schema and its writer accepts any batch, so a
    /// batch that shares a writer key but not the writer's exact schema must
    /// get a file of its own. Nullability is not part of the schema key.
    #[test]
    fn writer_reuse_requires_the_exact_schema() {
        let dir = TempDir::new().unwrap();
        let filename = "key.date=2026-09-08.hour=11.minute=27.test.data.arrows";
        let path = dir.path().join(filename);
        let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
        let required = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let nullable = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
        let required_batch = |ids: Vec<i32>| {
            RecordBatch::try_new(required.clone(), vec![Arc::new(Int32Array::from(ids))]).unwrap()
        };
        let nullable_batch = |ids: Vec<Option<i32>>| {
            RecordBatch::try_new(nullable.clone(), vec![Arc::new(Int32Array::from(ids))]).unwrap()
        };
        let mut writer = Writer {
            mem: Some(MemWriter::default()),
            disk: Default::default(),
        };
        let push = |writer: &mut Writer, batch: &RecordBatch| {
            let key = writer
                .push_disk_ref(filename, batch, path.clone(), range.clone())
                .unwrap()
                .into_owned();
            writer
                .mem
                .as_mut()
                .unwrap()
                .push_for_file(&key, "key", batch)
                .unwrap();
            key
        };

        let first = push(&mut writer, &required_batch(vec![1, 2]));
        let sibling = push(&mut writer, &nullable_batch(vec![Some(3), None]));
        // An equal schema reuses its writer whether or not the `Arc` is shared.
        let equal = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let equal_batch =
            RecordBatch::try_new(equal, vec![Arc::new(Int32Array::from(vec![4]))]).unwrap();
        assert_eq!(push(&mut writer, &equal_batch), first);
        assert_eq!(
            push(&mut writer, &nullable_batch(vec![None, Some(5)])),
            sibling
        );

        assert_eq!(first, filename);
        assert_eq!(
            sibling,
            "key-1.date=2026-09-08.hour=11.minute=27.test.data.arrows"
        );
        assert_eq!(writer.disk.len(), 2);
        // Memory segments are keyed like the writers, so each follows its file.
        let mem = writer.mem.as_ref().unwrap();
        assert_eq!(mem.segments.len(), 2);
        assert!(mem.segments.contains_key(&first) && mem.segments.contains_key(&sibling));

        drop(writer.take_flushable_disk(true));
        // File name, the ids of each batch, and whether `id` is nullable.
        type StagedFile = (String, Vec<Vec<Option<i32>>>, bool);
        let mut files: Vec<StagedFile> = std::fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "arrows"))
            .map(|path| {
                let reader = StreamReader::try_new(File::open(&path).unwrap(), None).unwrap();
                let id_nullable = reader.schema().field(0).is_nullable();
                let batches = reader
                    .map(|batch| {
                        let batch = batch.unwrap();
                        let ids = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .unwrap();
                        ids.iter().collect::<Vec<_>>()
                    })
                    .collect();
                let name = path.file_name().unwrap().to_string_lossy().into_owned();
                (name, batches, id_nullable)
            })
            .collect();
        files.sort();
        assert_eq!(
            files,
            vec![
                (
                    sibling,
                    vec![vec![Some(3), None], vec![None, Some(5)]],
                    true
                ),
                (first, vec![vec![Some(1), Some(2)], vec![Some(4)]], false),
            ]
        );
    }

    /// Several schemas sharing one writer key each keep one writer however
    /// often they alternate, and a batch that only orders the writer's fields
    /// differently is written into that writer's file, in its order.
    #[test]
    fn sibling_writers_are_found_by_schema_and_reordered_batches_share_a_file() {
        let dir = TempDir::new().unwrap();
        let filename = "key.date=2026-09-08.hour=11.minute=27.test.data.arrows";
        let path = dir.path().join(filename);
        let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
        let schema_of = |a_nullable: bool, b_nullable: bool, reversed: bool| {
            let mut fields = vec![
                Field::new("a", DataType::Int32, a_nullable),
                Field::new("b", DataType::Int32, b_nullable),
            ];
            if reversed {
                fields.reverse();
            }
            Arc::new(Schema::new(fields))
        };
        let batch = |schema: &Arc<Schema>, first: i32, second: i32| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![first])),
                    Arc::new(Int32Array::from(vec![second])),
                ],
            )
            .unwrap()
        };
        let mut writer = Writer {
            mem: None,
            disk: Default::default(),
        };
        let mut push = |batch: &RecordBatch| {
            writer
                .push_disk_ref(filename, batch, path.clone(), range.clone())
                .unwrap()
                .into_owned()
        };

        let variants = [
            schema_of(false, false, false),
            schema_of(true, false, false),
            schema_of(false, true, false),
            schema_of(true, true, false),
        ];
        let mut keys = Vec::new();
        for round in 0..3 {
            for (index, schema) in variants.iter().enumerate() {
                let key = push(&batch(schema, round, index as i32));
                if round == 0 {
                    keys.push(key);
                } else {
                    assert_eq!(key, keys[index]);
                }
            }
        }
        assert_eq!(keys[0], filename);
        assert_eq!(
            keys.iter().collect::<std::collections::HashSet<_>>().len(),
            variants.len()
        );
        // `(b, a)` is the first schema in another order: same writer, and the
        // values end up under their own names.
        let reordered = schema_of(false, false, true);
        assert_eq!(push(&batch(&reordered, 70, 7)), filename);
        assert_eq!(writer.disk.len(), variants.len());

        drop(writer.take_flushable_disk(true));
        let first = StreamReader::try_new(File::open(&path).unwrap(), None).unwrap();
        assert_eq!(first.schema(), variants[0]);
        let rows: Vec<(i32, i32)> = first
            .map(|batch| {
                let batch = batch.unwrap();
                let value = |name: &str| {
                    batch
                        .column_by_name(name)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .value(0)
                };
                (value("a"), value("b"))
            })
            .collect();
        assert_eq!(rows, vec![(0, 0), (1, 0), (2, 0), (7, 70)]);
    }

    mod memory_budget {
        use std::sync::Arc;

        use chrono::Utc;
        use temp_dir::TempDir;

        use super::{MEMORY_BATCH_ROWS, id_schema, ids_batch, ids_of, rows};
        use crate::{
            OBJECT_STORE_DATA_GRANULARITY,
            parseable::staging::{
                memory_budget::StagingMemoryBudget,
                writer::{MemWriter, Writer},
            },
            utils::time::TimeRange,
        };

        const FILE: &str = "ids.date=2020-01-02.data.arrows";

        fn writer(budget: &Arc<StagingMemoryBudget>) -> Writer {
            Writer {
                mem: Some(MemWriter::with_budget(Arc::clone(budget))),
                disk: Default::default(),
            }
        }

        fn current() -> TimeRange {
            TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY)
        }

        fn push(writer: &mut Writer, dir: &TempDir, ids: std::ops::Range<i32>) {
            let batch = ids_batch(&id_schema(), ids);
            writer
                .push_disk_and_memory(FILE, "id", &batch, dir.path().join(FILE), current())
                .unwrap();
        }

        fn sorted_ids(writer: &Writer) -> Vec<i32> {
            let schema = id_schema();
            let mut ids = ids_of(
                &writer
                    .capture(&schema)
                    .unwrap()
                    .into_record_batches(&schema)
                    .unwrap(),
            );
            ids.sort_unstable();
            ids
        }

        fn mem(writer: &Writer) -> &MemWriter<MEMORY_BATCH_ROWS> {
            writer.mem.as_ref().unwrap()
        }

        #[test]
        fn large_budget_serves_active_rows_from_memory() {
            let dir = TempDir::new().unwrap();
            let budget = StagingMemoryBudget::new(usize::MAX);
            let mut writer = writer(&budget);
            for start in (0..1000).step_by(100) {
                push(&mut writer, &dir, start..start + 100);
            }
            let capture = writer.capture(&id_schema()).unwrap();
            assert!(capture.disk.is_empty());
            assert_eq!(rows(&capture.memory), 1000);
            assert_eq!(budget.used(), mem(&writer).memory_bytes());
            assert!(budget.used() > 0);
            assert_eq!(sorted_ids(&writer), (0..1000).collect::<Vec<_>>());
            drop(capture);
            drop(writer);
            assert_eq!(budget.used(), 0);
        }

        #[test]
        fn spilled_segment_stays_disk_only_until_rollover() {
            let dir = TempDir::new().unwrap();
            let one = ids_batch(&id_schema(), 0..100).get_array_memory_size();
            // Room for two batches; the third spills the segment.
            let budget = StagingMemoryBudget::new(2 * one + one / 2);
            let mut writer = writer(&budget);
            push(&mut writer, &dir, 0..100);
            push(&mut writer, &dir, 100..200);
            assert!(writer.capture(&id_schema()).unwrap().disk.is_empty());
            push(&mut writer, &dir, 200..300);
            assert_eq!(budget.used(), 0, "eviction releases the segment");
            let capture = writer.capture(&id_schema()).unwrap();
            assert_eq!(capture.disk.len(), 1);
            assert!(capture.memory.is_empty());
            let acknowledged = writer.disk[FILE].acknowledged_len();
            assert_eq!(capture.disk[0].len(), acknowledged);
            push(&mut writer, &dir, 300..400);
            assert_eq!(budget.used(), 0);
            let capture = writer.capture(&id_schema()).unwrap();
            assert!(capture.memory.is_empty());
            assert_eq!(capture.disk[0].len(), writer.disk[FILE].acknowledged_len());
            assert_eq!(sorted_ids(&writer), (0..400).collect::<Vec<_>>());
            let detached = writer.detach_flushable_disk_at(true, Utc::now());
            push(&mut writer, &dir, 400..500);
            assert!(budget.used() > 0);
            assert_eq!(sorted_ids(&writer), (0..500).collect::<Vec<_>>());
            drop(detached);
        }

        #[test]
        fn segment_limit_leaves_capacity_for_cold_and_memory_only_streams() {
            let dir = TempDir::new().unwrap();
            let budget = StagingMemoryBudget::new(4 << 20);
            let mut writer = writer(&budget);
            let batch = ids_batch(&id_schema(), 0..300_000);
            for _ in 0..2 {
                writer
                    .push_disk_and_memory(FILE, "id", &batch, dir.path().join(FILE), current())
                    .unwrap();
            }
            assert_eq!(budget.used(), 0);
            assert_eq!(
                writer.capture(&id_schema()).unwrap().disk[0]
                    .indexed_batches()
                    .unwrap()
                    .len(),
                2
            );
            writer
                .push_disk_and_memory("cold", "id", &batch, dir.path().join("cold"), current())
                .unwrap();
            assert_eq!(budget.used(), batch.get_array_memory_size());

            budget.set_limit(0);
            let mem = writer.mem.as_mut().unwrap();
            mem.push_for_file("memory-only", "id", &batch).unwrap();
            mem.evict_pending_or_segments();
            assert!(mem.segments["memory-only"].disk.is_none());
            assert_eq!(budget.used(), batch.get_array_memory_size());
        }

        #[test]
        fn zero_and_tiny_budgets_read_everything_from_disk() {
            for limit in [0, 1, 1024] {
                let dir = TempDir::new().unwrap();
                let budget = StagingMemoryBudget::new(limit);
                let mut writer = writer(&budget);
                for id in 0..200 {
                    push(&mut writer, &dir, id..id + 1);
                    assert!(budget.used() <= limit, "limit {limit}: {}", budget.used());
                }
                push(&mut writer, &dir, 200..9000);
                assert!(budget.used() <= limit);
                assert_eq!(sorted_ids(&writer), (0..9000).collect::<Vec<_>>());
                if limit < 1024 {
                    assert_eq!(budget.used(), 0);
                    assert!(writer.capture(&id_schema()).unwrap().memory.is_empty());
                }
                drop(writer);
                assert_eq!(budget.used(), 0);
            }
        }

        #[test]
        fn sealed_pending_rows_hold_no_memory_and_follow_renames() {
            let dir = TempDir::new().unwrap();
            let budget = StagingMemoryBudget::new(usize::MAX);
            let mut writer = writer(&budget);
            for start in (0..500).step_by(50) {
                push(&mut writer, &dir, start..start + 50);
            }
            assert!(budget.used() > 0);
            let mut detached = writer.detach_flushable_disk_at(true, Utc::now());
            assert_eq!(detached.len(), 1);
            assert_eq!(budget.used(), 0, "pending rows are not pinned in memory");
            let part = detached[0].path().to_path_buf();
            assert_eq!(sorted_ids(&writer), (0..500).collect::<Vec<_>>());

            let sealed = detached
                .pop()
                .unwrap()
                .seal()
                .unwrap_or_else(|(_, e)| panic!("{e}"));
            // Re-keyed but not yet renamed: the capture finds the old name.
            mem_mut(&mut writer).rekey_pending(&sealed.part, &sealed.arrow);
            assert!(part.exists() && !sealed.arrow.exists());
            assert_eq!(sorted_ids(&writer), (0..500).collect::<Vec<_>>());
            std::fs::rename(&sealed.part, &sealed.arrow).unwrap();
            assert_eq!(sorted_ids(&writer), (0..500).collect::<Vec<_>>());

            // A capture taken before the move and the unlink still reads.
            let schema = id_schema();
            let before = writer.capture(&schema).unwrap();
            let before_index = before.disk[0].indexed_batches().unwrap();
            assert_eq!(before_index.len(), 10);
            let processing = dir.path().join("processing_1");
            std::fs::create_dir(&processing).unwrap();
            let moved = processing.join(sealed.arrow.file_name().unwrap());
            mem_mut(&mut writer).rekey_pending(&sealed.arrow, &moved);
            std::fs::rename(&sealed.arrow, &moved).unwrap();
            let after = writer.capture(&schema).unwrap();
            assert!(before.disk[0].shares_index_with(&after.disk[0]));
            assert_eq!(sorted_ids(&writer), (0..500).collect::<Vec<_>>());
            mem_mut(&mut writer).release_pending(std::slice::from_ref(&moved));
            std::fs::remove_file(&moved).unwrap();
            assert!(sorted_ids(&writer).is_empty());
            let mut ids = ids_of(&before.into_record_batches(&schema).unwrap());
            ids.sort_unstable();
            assert_eq!(ids, (0..500).collect::<Vec<_>>());
            assert_eq!(budget.used(), 0);
        }

        #[test]
        fn a_missing_pending_file_fails_closed() {
            let dir = TempDir::new().unwrap();
            let budget = StagingMemoryBudget::new(usize::MAX);
            let mut writer = writer(&budget);
            push(&mut writer, &dir, 0..10);
            let detached = writer.detach_flushable_disk_at(true, Utc::now());
            let part = detached[0].path().to_path_buf();
            std::fs::remove_file(&part).unwrap();
            assert!(writer.capture(&id_schema()).is_err());
            drop(detached);
        }

        #[test]
        fn a_short_staging_file_fails_closed() {
            let dir = TempDir::new().unwrap();
            let budget = StagingMemoryBudget::new(0);
            let mut writer = writer(&budget);
            push(&mut writer, &dir, 0..10);
            push(&mut writer, &dir, 10..20);
            let path = writer.disk[FILE].path().to_path_buf();
            let len = writer.disk[FILE].acknowledged_len();
            let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.set_len(len - 4).unwrap();
            let schema = id_schema();
            let capture = writer.capture(&schema).unwrap();
            assert!(capture.into_record_batches(&schema).is_err());
        }

        #[test]
        fn tiny_batches_coalesce_and_accounting_is_exact() {
            let budget = StagingMemoryBudget::new(usize::MAX);
            let schema = id_schema();
            let mut mem = MemWriter::<MEMORY_BATCH_ROWS>::with_budget(Arc::clone(&budget));
            for id in 0..200 {
                mem.push_for_file("tiny", "id", &ids_batch(&schema, id..id + 1))
                    .unwrap();
                assert_eq!(budget.used(), mem.memory_bytes());
            }
            let segment = &mem.segments["tiny"];
            assert_eq!(segment.read_buffer.len(), 3);
            assert!(segment.read_buffer.iter().all(|rb| rb.num_rows() == 64));
            assert_eq!(segment.mutable_buffer.inner.len(), 8);
            let all = mem.recordbatch_cloned(&schema).unwrap();
            assert_eq!(all.len(), 4);
            assert_eq!(ids_of(&all), (0..200).collect::<Vec<_>>());
            // Coalescing replaced 192 batches with 3: fewer tracked bytes.
            let per_batch = ids_batch(&schema, 0..1).get_array_memory_size();
            assert!(budget.used() < 200 * per_batch);
            mem.clear();
            assert_eq!(budget.used(), 0);
            mem.push("id", &ids_batch(&schema, 0..9000)).unwrap();
            assert_eq!(budget.used(), mem.memory_bytes());
            drop(mem);
            assert_eq!(budget.used(), 0);
        }

        #[test]
        fn oversized_inputs_are_charged_once() {
            let budget = StagingMemoryBudget::new(usize::MAX);
            let schema = id_schema();
            let mut mem = MemWriter::<MEMORY_BATCH_ROWS>::with_budget(Arc::clone(&budget));
            let batch = ids_batch(&schema, 0..40950);
            mem.push("id", &batch).unwrap();
            assert_eq!(mem.read_buffer.len(), 10);
            assert_eq!(budget.used(), batch.get_array_memory_size());
            drop(mem);
            assert_eq!(budget.used(), 0);
        }

        #[test]
        fn accounting_returns_to_zero_across_many_writers() {
            let dir = TempDir::new().unwrap();
            let budget = StagingMemoryBudget::new(usize::MAX);
            let mut writers = (0..8).map(|_| writer(&budget)).collect::<Vec<_>>();
            for (index, writer) in writers.iter_mut().enumerate() {
                let dir = dir.path().join(index.to_string());
                std::fs::create_dir(&dir).unwrap();
                for start in (0..300).step_by(30) {
                    let batch = ids_batch(&id_schema(), start..start + 30);
                    writer
                        .push_disk_and_memory(FILE, "id", &batch, dir.join(FILE), current())
                        .unwrap();
                }
            }
            let held: usize = writers.iter().map(|w| mem(w).memory_bytes()).sum();
            assert_eq!(budget.used(), held);
            // Detach half: their segments are released into pending sources.
            let detached = writers[..4]
                .iter_mut()
                .flat_map(|w| w.detach_flushable_disk_at(true, Utc::now()))
                .collect::<Vec<_>>();
            let held: usize = writers.iter().map(|w| mem(w).memory_bytes()).sum();
            assert_eq!(budget.used(), held);
            for writer in &mut writers[4..6] {
                writer.evict_pending_or_segments();
            }
            for writer in &writers {
                assert_eq!(sorted_ids(writer), (0..300).collect::<Vec<_>>());
            }
            drop(detached);
            drop(writers);
            assert_eq!(budget.used(), 0);
        }

        fn mem_mut(writer: &mut Writer) -> &mut MemWriter<MEMORY_BATCH_ROWS> {
            writer.mem.as_mut().unwrap()
        }
    }
}

#[cfg(test)]
mod track_e {
    use super::*;
    use crate::OBJECT_STORE_DATA_GRANULARITY;
    use arrow_array::{DictionaryArray, Int8Array, StringArray, types::Int8Type};
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]
        #[test]
        fn cleared_dictionary_segment_reads_only_its_live_evicted_prefix(
            keys in proptest::collection::vec(0i8..3, 1..32),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("dict.arrows");
            let budget = StagingMemoryBudget::new(1 << 20);
            let mut writer = Writer {
                mem: Some(MemWriter::with_budget(budget.clone())),
                disk: Default::default(),
            };
            let values = Arc::new(StringArray::from(vec!["alpha", "beta", "雪"]));
            let batch = |keys| {
                let dict = DictionaryArray::<Int8Type>::try_new(Int8Array::from(keys), values.clone()).unwrap();
                RecordBatch::try_from_iter([("dict", Arc::new(dict) as arrow_array::ArrayRef)]).unwrap()
            };
            let old = batch(vec![2]);
            let current = batch(keys);
            let tail = batch(vec![1, 0]);
            let schema = current.schema();
            let time = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);

            writer.push_disk_and_memory("dict.arrows", "dict", &old, path.clone(), time.clone()).unwrap();
            prop_assert!(budget.used() > 0);
            writer.mem.as_mut().unwrap().clear();
            prop_assert_eq!(budget.used(), 0);
            let start = writer.disk["dict.arrows"].acknowledged_len();

            writer.push_disk_and_memory("dict.arrows", "dict", &current, path.clone(), time.clone()).unwrap();
            prop_assert!(budget.used() > 0);
            let end = writer.disk["dict.arrows"].acknowledged_len();
            prop_assert!(writer.evict_pending_or_segments() > 0);
            prop_assert_eq!(budget.used(), 0);
            let capture = writer.capture(&schema).unwrap();
            prop_assert!(capture.memory.is_empty());
            prop_assert_eq!(capture.disk.len(), 1);
            prop_assert!(start > 0);
            prop_assert_eq!((capture.disk[0].start(), capture.disk[0].len()), (start, end));

            writer.push_disk_and_memory("dict.arrows", "dict", &tail, path, time).unwrap();
            for reverse in [false, true] {
                let rows = capture.disk[0].reader(reverse).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
                prop_assert_eq!(rows, vec![current.clone()]);
            }
            let live = writer.capture(&schema).unwrap();
            prop_assert!(live.disk[0].indexed_batches().is_none());
            prop_assert_eq!(live.into_record_batches(&schema).unwrap(), vec![current, tail]);
            prop_assert_eq!(budget.used(), 0);
            drop(writer);
            prop_assert_eq!(budget.used(), 0);
        }
    }

    #[test]
    fn sealed_paths_preserve_existing_files() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("schema.date=2026-11-30.arrows");
        let part = base.with_extension("arrows.part");
        std::fs::write(&base, b"original").unwrap();
        for row in 0..32u8 {
            let path = sealed_arrow_path(&part);
            assert!(
                path.file_name()
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .ends_with(".date=2026-11-30.arrows")
            );
            use std::io::Write;
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)
                .unwrap()
                .write_all(&[row])
                .unwrap();
        }
        assert_eq!(std::fs::read(&base).unwrap(), b"original");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 33);
    }
}

#[cfg(test)]
mod staged_group_tests {
    use std::{
        fs::File,
        io::Cursor,
        sync::Arc,
        time::{Duration, Instant},
    };

    use arrow_array::{Array, ArrayRef, Int32Array, RecordBatch, StringArray};
    use arrow_ipc::reader::StreamReader;
    use arrow_schema::{DataType, Field, Schema};
    use chrono::Utc;
    use temp_dir::TempDir;

    use super::*;
    use crate::{
        OBJECT_STORE_DATA_GRANULARITY,
        parseable::staging::reader::{
            MergedForwardRecordReader, get_forward_reader, get_reverse_reader,
        },
    };

    const FILE: &str = "ids.date=2020-01-02.data.arrows";

    fn current() -> TimeRange {
        TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY)
    }

    fn id_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]))
    }

    fn ids_batch(ids: std::ops::Range<i32>) -> RecordBatch {
        RecordBatch::try_new(
            id_schema(),
            vec![Arc::new(Int32Array::from_iter_values(ids))],
        )
        .unwrap()
    }

    fn ids_of(batches: &[RecordBatch]) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|batch| {
                let index = batch.schema().index_of("id").unwrap();
                batch
                    .column(index)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    fn writer(budget: &Arc<StagingMemoryBudget>) -> Writer {
        Writer {
            mem: Some(MemWriter::with_budget(Arc::clone(budget))),
            disk: Default::default(),
        }
    }

    fn staged<'a>(
        dir: &TempDir,
        batch: &'a RecordBatch,
        preencoded: Option<&'a PreEncodedBatch>,
    ) -> StagedPush<'a> {
        StagedPush {
            file: Some(StagedFile {
                name: FILE,
                path: dir.path().join(FILE),
                range: current(),
            }),
            schema_key: "id",
            batch,
            preencoded,
        }
    }

    fn captured(writer: &Writer) -> Vec<i32> {
        let schema = id_schema();
        let mut ids = ids_of(
            &writer
                .capture(&schema)
                .unwrap()
                .into_record_batches(&schema)
                .unwrap(),
        );
        ids.sort_unstable();
        ids
    }

    fn read_all(bytes: &[u8]) -> Vec<RecordBatch> {
        StreamReader::try_new(Cursor::new(bytes), None)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    }

    /// Offsets at which each record batch message of `bytes` ends.
    fn batch_ends(bytes: &[u8], batches: usize) -> Vec<usize> {
        let mut cursor = Cursor::new(bytes);
        let mut ends = Vec::new();
        let mut reader = StreamReader::try_new(&mut cursor, None).unwrap();
        for _ in 0..batches {
            reader.next().unwrap().unwrap();
            ends.push(reader.get_ref().position() as usize);
        }
        ends
    }

    /// Batches on both sides of the compression cutoffs, with nulls and
    /// slices: uncompressed small ones between compressed large ones.
    fn mixed_batches() -> Vec<RecordBatch> {
        let strings = (0..6000)
            .map(|i| (i % 3 != 0).then(|| format!("value {i}")))
            .collect::<Vec<_>>();
        let wide = RecordBatch::try_from_iter([
            (
                "text",
                Arc::new(StringArray::from(strings)) as Arc<dyn Array>,
            ),
            (
                "id",
                Arc::new(Int32Array::from_iter(
                    (0..6000).map(|i| (i % 7 != 0).then_some(i)),
                )) as Arc<dyn Array>,
            ),
        ])
        .unwrap();
        vec![
            wide.slice(1, 1),
            wide.slice(3, 1000),
            wide.slice(7, 10),
            wide.slice(9, 100),
            wide.slice(0, 99),
            wide.slice(500, 5000),
            wide.slice(5999, 1),
        ]
    }

    #[test]
    fn staging_ipc_compression_parses_none_lz4_and_zstd() {
        for (value, expected) in [
            ("lz4", StagingIpcCompression::Lz4),
            (" LZ4 ", StagingIpcCompression::Lz4),
            ("lz4_frame", StagingIpcCompression::Lz4),
            ("", StagingIpcCompression::Lz4),
            ("zstd", StagingIpcCompression::Zstd),
            ("ZSTD", StagingIpcCompression::Zstd),
            ("none", StagingIpcCompression::None),
            (" NONE ", StagingIpcCompression::None),
            ("uncompressed", StagingIpcCompression::None),
            ("UNCOMPRESSED", StagingIpcCompression::None),
        ] {
            assert_eq!(value.parse::<StagingIpcCompression>().unwrap(), expected);
        }
        assert!("snappy".parse::<StagingIpcCompression>().is_err());
        assert_eq!(StagingIpcCompression::default(), StagingIpcCompression::Lz4);
        // Nothing in the test environment selects another codec, and the
        // default remains available independently of explicit-codec tests.
        if std::env::var_os(STAGING_IPC_COMPRESSION_VAR).is_none() {
            assert_eq!(*STAGING_IPC_COMPRESSION, StagingIpcCompression::Lz4);
        }
    }

    #[test]
    fn preencoded_messages_are_the_bytes_the_writer_encodes() {
        let batches = mixed_batches();
        let schema = batches[0].schema();
        let mut sizes = Vec::new();
        for compression in StagingIpcCompression::ALL {
            let dir = TempDir::new().unwrap();
            let mut encoded_here = DiskWriter::try_new_with_compression(
                dir.path().join("inline.data.arrows"),
                schema.clone(),
                current(),
                compression,
            )
            .unwrap();
            let mut encoded_ahead = DiskWriter::try_new_with_compression(
                dir.path().join("ahead.data.arrows"),
                schema.clone(),
                current(),
                compression,
            )
            .unwrap();
            assert_eq!(encoded_ahead.compression(), compression);
            let mut offsets = vec![];
            for batch in &batches {
                encoded_here.write(batch).unwrap();
                let preencoded = PreEncodedBatch::encode_with(batch, compression)
                    .unwrap()
                    .expect("no dictionaries");
                assert!(!preencoded.is_empty());
                let before = encoded_ahead.acknowledged_len();
                encoded_ahead
                    .write_preencoded(batch, Some(&preencoded))
                    .unwrap();
                // The message, and nothing else, was appended. (The first
                // batch's range also covers the schema message.)
                if before > 0 {
                    assert_eq!(encoded_ahead.last_batch_start(), before);
                    assert_eq!(
                        encoded_ahead.acknowledged_len() - before,
                        preencoded.len() as u64
                    );
                }
                offsets.push((
                    encoded_ahead.last_batch_start(),
                    encoded_ahead.acknowledged_len(),
                ));
                assert_eq!(
                    encoded_ahead.acknowledged_len(),
                    encoded_here.acknowledged_len()
                );
            }
            let part = encoded_ahead.path().to_path_buf();
            // Sources over acknowledged prefixes of the open file: all rows,
            // then the rows from every later batch on.
            for (index, (start, _)) in offsets.iter().enumerate() {
                let (_, len) = offsets[offsets.len() - 1];
                let source = StagingDiskSource::open_first(&[part.as_path()], *start, len).unwrap();
                for reverse in [false, true] {
                    let mut expected = batches[index..].to_vec();
                    if reverse {
                        expected.reverse();
                    }
                    assert_eq!(
                        source
                            .reader(reverse)
                            .unwrap()
                            .collect::<Result<Vec<_>, _>>()
                            .unwrap(),
                        expected,
                        "{compression:?} from batch {index}, reverse {reverse}"
                    );
                }
            }
            let inline_part = encoded_here.seal().unwrap_or_else(|(_, e)| panic!("{e}"));
            let ahead_part = encoded_ahead.seal().unwrap_or_else(|(_, e)| panic!("{e}"));
            let bytes = std::fs::read(&ahead_part.part).unwrap();
            assert_eq!(
                bytes,
                std::fs::read(&inline_part.part).unwrap(),
                "{compression:?}: pre-encoded bytes differ from the writer's"
            );
            assert_eq!(read_all(&bytes), batches);
            assert_eq!(
                get_forward_reader(Cursor::new(&bytes))
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap(),
                batches
            );
            // The reader Parquet conversion uses on the sealed file.
            std::fs::rename(&ahead_part.part, &ahead_part.arrow).unwrap();
            let plan = MergedForwardRecordReader::try_new(std::slice::from_ref(&ahead_part.arrow))
                .into_file_plans()
                .next()
                .unwrap();
            assert_eq!(
                plan.open_lanes(1)
                    .unwrap()
                    .pop()
                    .unwrap()
                    .reader
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap(),
                batches
            );
            let mut reversed = batches.clone();
            reversed.reverse();
            assert_eq!(
                get_reverse_reader(Cursor::new(&bytes))
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap(),
                reversed
            );
            // A crash anywhere inside the last messages recovers the batches
            // before them, in both directions: at a message boundary, inside
            // the metadata, inside a compressed body, and short of the end.
            let ends = batch_ends(&bytes, batches.len());
            for kept in [batches.len() - 1, batches.len() - 2] {
                let boundary = ends[kept - 1];
                let inside_body = (boundary + ends[kept]) / 2;
                for cut in [boundary, boundary + 4, inside_body, ends[kept] - 9] {
                    let truncated = &bytes[..cut];
                    assert_eq!(
                        get_forward_reader(Cursor::new(truncated))
                            .unwrap()
                            .collect::<Result<Vec<_>, _>>()
                            .unwrap(),
                        batches[..kept],
                        "{compression:?} cut at {cut}"
                    );
                    let mut expected = batches[..kept].to_vec();
                    expected.reverse();
                    assert_eq!(
                        get_reverse_reader(Cursor::new(truncated))
                            .unwrap()
                            .collect::<Result<Vec<_>, _>>()
                            .unwrap(),
                        expected,
                        "{compression:?} cut at {cut}"
                    );
                }
            }
            sizes.push((compression, bytes));
        }
        // The codecs really differ on disk, and each file names its own.
        let (_, lz4) = &sizes[0];
        let (_, zstd) = &sizes[1];
        let (_, none) = &sizes[2];
        assert_ne!(lz4, zstd);
        assert_ne!(none, lz4);
        assert_ne!(none, zstd);
        const LZ4_FRAME_MAGIC: [u8; 4] = [0x04, 0x22, 0x4D, 0x18];
        const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];
        let has = |bytes: &[u8], magic: [u8; 4]| bytes.windows(4).any(|window| window == magic);
        assert!(has(lz4, LZ4_FRAME_MAGIC) && !has(lz4, ZSTD_MAGIC));
        assert!(has(zstd, ZSTD_MAGIC) && !has(zstd, LZ4_FRAME_MAGIC));
        assert!(!has(none, LZ4_FRAME_MAGIC) && !has(none, ZSTD_MAGIC));
        assert!(none.len() > lz4.len());
    }

    #[test]
    fn one_file_may_mix_codecs_and_uncompressed_batches() {
        // A restart with another `P_STAGING_IPC_COMPRESSION` appends to no
        // old file, but one stream of messages may still carry every codec
        // (`none`, `lz4`, `zstd`): each message names its own.
        let batches = mixed_batches();
        let dir = TempDir::new().unwrap();
        let mut writer = DiskWriter::try_new_with_compression(
            dir.path().join("mixed.data.arrows"),
            batches[0].schema(),
            current(),
            StagingIpcCompression::Lz4,
        )
        .unwrap();
        for (index, batch) in batches.iter().enumerate() {
            let compression = StagingIpcCompression::ALL[index % StagingIpcCompression::ALL.len()];
            let preencoded = PreEncodedBatch::encode_with(batch, compression)
                .unwrap()
                .unwrap();
            if index == 3 {
                // Large 100-row batch via inline Lz4 writer path.
                writer.write(batch).unwrap();
            } else {
                // Includes large 1000-row Zstd (index 1) and large 5000-row None (index 5).
                writer.write_preencoded(batch, Some(&preencoded)).unwrap();
            }
        }
        let len = writer.acknowledged_len();
        let source = StagingDiskSource::open_first(&[writer.path()], 0, len).unwrap();
        assert_eq!(
            source
                .reader(false)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            batches
        );
        let mut reversed = batches.clone();
        reversed.reverse();
        assert_eq!(
            source
                .reader(true)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            reversed
        );
        let sealed = writer.seal().unwrap_or_else(|(_, e)| panic!("{e}"));
        let bytes = std::fs::read(&sealed.part).unwrap();
        const LZ4_FRAME_MAGIC: [u8; 4] = [0x04, 0x22, 0x4D, 0x18];
        const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];
        assert!(bytes.windows(4).any(|w| w == LZ4_FRAME_MAGIC));
        assert!(bytes.windows(4).any(|w| w == ZSTD_MAGIC));
        assert_eq!(read_all(&bytes), batches);
        assert_eq!(
            get_forward_reader(Cursor::new(&bytes))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            batches
        );
        assert_eq!(
            get_reverse_reader(Cursor::new(&bytes))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            reversed
        );
        std::fs::rename(&sealed.part, &sealed.arrow).unwrap();
        let plan = MergedForwardRecordReader::try_new(std::slice::from_ref(&sealed.arrow))
            .into_file_plans()
            .next()
            .unwrap();
        assert_eq!(
            plan.open_lanes(1)
                .unwrap()
                .pop()
                .unwrap()
                .reader
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            batches
        );
    }

    #[test]
    fn preencoding_leaves_small_and_dictionary_batches_to_the_writer() {
        use arrow_array::{DictionaryArray, types::Int32Type};
        // Small batches are cheap to encode and are combined in the queue.
        assert!(PreEncodedBatch::for_push(&ids_batch(0..99)).is_none());
        assert!(PreEncodedBatch::for_push(&ids_batch(0..100)).is_some());
        // The explicit helper encodes them too, uncompressed like the writer.
        let small = PreEncodedBatch::encode_with(&ids_batch(0..3), StagingIpcCompression::Zstd)
            .unwrap()
            .unwrap();
        let large = PreEncodedBatch::encode_with(&ids_batch(0..3000), StagingIpcCompression::Zstd)
            .unwrap()
            .unwrap();
        assert!(small.len() < large.len());

        let dictionary = RecordBatch::try_from_iter([(
            "dict",
            Arc::new(DictionaryArray::<Int32Type>::from_iter(
                (0..1000).map(|_| "same"),
            )) as ArrayRef,
        )])
        .unwrap();
        for compression in StagingIpcCompression::ALL {
            assert!(
                PreEncodedBatch::encode_with(&dictionary, compression)
                    .unwrap()
                    .is_none()
            );
        }
        assert!(PreEncodedBatch::for_push(&dictionary).is_none());

        // A dictionary stream ignores bytes offered to it and encodes the
        // batch itself, keeping its dictionary messages in order.
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("dictionary.data.arrows");
        let mut writer = DiskWriter::try_new(&path, &dictionary.schema(), current()).unwrap();
        let foreign = PreEncodedBatch {
            schema: dictionary.schema(),
            rows: dictionary.num_rows(),
            columns: dictionary.columns().iter().map(Arc::downgrade).collect(),
            timestamp: TimestampBounds::Unknown,
            bytes: b"not an IPC message".to_vec(),
        };
        writer
            .write_preencoded(&dictionary, Some(&foreign))
            .unwrap();
        writer.write_preencoded(&dictionary, None).unwrap();
        drop(writer);
        assert_eq!(
            read_all(&std::fs::read(path).unwrap()),
            vec![dictionary.clone(), dictionary]
        );
    }

    #[test]
    fn preencoded_bytes_of_another_schema_or_column_order_are_not_written() {
        let dir = TempDir::new().unwrap();
        let fields = [
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Utf8, true),
        ];
        let columns: [ArrayRef; 2] = [
            Arc::new(Int32Array::from_iter_values(0..500)),
            Arc::new(StringArray::from_iter_values(
                (0..500).map(|i| format!("row {i}")),
            )),
        ];
        let ordered =
            RecordBatch::try_new(Arc::new(Schema::new(fields.to_vec())), columns.to_vec()).unwrap();
        let reordered = RecordBatch::try_new(
            Arc::new(Schema::new(vec![fields[1].clone(), fields[0].clone()])),
            vec![columns[1].clone(), columns[0].clone()],
        )
        .unwrap();
        let nullable = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int32, true),
                fields[1].clone(),
            ])),
            columns.to_vec(),
        )
        .unwrap();
        let encode = |batch: &RecordBatch| PreEncodedBatch::for_push(batch).unwrap();

        // DiskWriter: bytes for another schema, or for other rows, are
        // ignored and the batch given is the one encoded.
        let mut direct = DiskWriter::try_new(
            dir.path().join("direct.data.arrows"),
            &ordered.schema(),
            current(),
        )
        .unwrap();
        direct
            .write_preencoded(&ordered, Some(&encode(&reordered)))
            .unwrap();
        direct
            .write_preencoded(&ordered, Some(&encode(&ordered.slice(0, 200))))
            .unwrap();
        direct
            .write_preencoded(&ordered, Some(&encode(&ordered)))
            .unwrap();
        let sealed = direct.seal().unwrap_or_else(|(_, e)| panic!("{e}"));
        assert_eq!(
            read_all(&std::fs::read(sealed.part).unwrap()),
            vec![ordered.clone(), ordered.clone(), ordered.clone()]
        );

        // Writer: a reordered batch joins the file in the file's column
        // order, re-encoded; another nullability goes to a sibling file,
        // where its own bytes fit as they are.
        let budget = StagingMemoryBudget::new(0);
        let mut writer = writer(&budget);
        let (first, second, third) = (encode(&ordered), encode(&reordered), encode(&nullable));
        let name = "k.date=2020-01-02.data.arrows";
        let push = |batch, preencoded| StagedPush {
            file: Some(StagedFile {
                name,
                path: dir.path().join(name),
                range: current(),
            }),
            schema_key: "k",
            batch,
            preencoded: Some(preencoded),
        };
        let results = writer.push_group(
            vec![
                push(&ordered, &first),
                push(&reordered, &second),
                push(&nullable, &third),
                push(&reordered, &second),
            ],
            &mut DeferredDrop::default(),
        );
        assert!(results.iter().all(Result::is_ok), "{results:?}");
        assert_eq!(writer.disk.len(), 2);
        let paths = writer
            .disk
            .iter()
            .map(|(key, disk)| (key.clone(), disk.path().to_path_buf()))
            .collect::<std::collections::HashMap<_, _>>();
        drop(writer);
        // Dropping the writers finished their parts as `.arrows` files.
        let read = |key: &str| read_all(&std::fs::read(paths[key].with_extension("")).unwrap());
        assert_eq!(
            read(name),
            vec![ordered.clone(), ordered.clone(), ordered.clone()]
        );
        assert_eq!(read("k-1.date=2020-01-02.data.arrows"), vec![nullable]);
    }

    #[test]
    fn preencoded_batch_rejects_same_shape_different_data_batches() {
        let dir = TempDir::new().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("msg", DataType::Utf8, false),
        ]));
        let make = |start: i32| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from_iter_values(start..start + 250)),
                    Arc::new(StringArray::from_iter_values(
                        (start..start + 250).map(|i| format!("payload-{i}")),
                    )),
                ],
            )
            .unwrap()
        };

        let batch_a = make(0);
        let batch_b = make(1000);
        let pre_a = PreEncodedBatch::for_push(&batch_a).unwrap();

        // Exact batch and its clone (sharing the same Arc<dyn Array> columns) match.
        assert!(pre_a.is_for(&batch_a));
        assert!(pre_a.is_for(&batch_a.clone()));
        // Same schema + same row count, different data must be rejected.
        assert!(!pre_a.is_for(&batch_b));

        // Same-shape slices of one parent batch must not be confused either.
        let wide = make(0);
        let slice_0 = wide.slice(0, 120);
        let slice_1 = wide.slice(60, 120);
        let pre_slice_0 = PreEncodedBatch::for_push(&slice_0).unwrap();
        assert!(pre_slice_0.is_for(&slice_0));
        assert!(!pre_slice_0.is_for(&slice_1));

        // Writing `batch_b` with `pre_a` must ignore `pre_a` and encode `batch_b`.
        let mut direct = DiskWriter::try_new(
            dir.path().join("same_shape.data.arrows"),
            &schema,
            current(),
        )
        .unwrap();
        direct.write_preencoded(&batch_b, Some(&pre_a)).unwrap();
        direct
            .write_preencoded(&slice_1, Some(&pre_slice_0))
            .unwrap();
        direct.write_preencoded(&batch_a, Some(&pre_a)).unwrap();
        let sealed = direct.seal().unwrap_or_else(|(_, e)| panic!("{e}"));
        let written = read_all(&std::fs::read(sealed.part).unwrap());
        assert_eq!(written, vec![batch_b, slice_1, batch_a.clone()]);

        // Dropping `batch_a` frees its Arrow buffers while Weak refs prevent
        // ABA allocator reuse from falsely matching a freshly allocated batch.
        drop(batch_a);
        let batch_c = make(2000);
        assert!(!pre_a.is_for(&batch_c));
    }

    #[test]
    fn group_is_flushed_once_and_acknowledged_exactly() {
        let dir = TempDir::new().unwrap();
        let budget = StagingMemoryBudget::new(1 << 30);
        let mut writer = writer(&budget);
        let batches = [0..2500, 2500..2501, 2501..9000, 9000..9099]
            .map(ids_batch)
            .to_vec();
        let encoded = batches
            .iter()
            .map(PreEncodedBatch::for_push)
            .collect::<Vec<_>>();
        assert_eq!(
            encoded.iter().map(Option::is_some).collect::<Vec<_>>(),
            [true, false, true, false]
        );
        let results = writer.push_group(
            batches
                .iter()
                .zip(&encoded)
                .map(|(batch, preencoded)| staged(&dir, batch, preencoded.as_ref()))
                .collect(),
            &mut DeferredDrop::default(),
        );
        assert!(results.iter().all(Result::is_ok), "{results:?}");
        let disk = &writer.disk[FILE];
        assert_eq!(disk.flush_count(), 1);
        // Everything acknowledged is in the file, with nothing left behind
        // in the buffer.
        let on_disk = std::fs::metadata(disk.path()).unwrap().len();
        assert_eq!(disk.acknowledged_len(), on_disk);
        assert_eq!(disk.staged_len(), on_disk);
        let file = read_all(&std::fs::read(disk.path()).unwrap()[..on_disk as usize]);
        // One message per batch: nothing was concatenated.
        assert_eq!(file, batches);
        assert_eq!(captured(&writer), (0..9099).collect::<Vec<_>>());

        // A second group appends after the first, again with one flush, and
        // the cache follows the file exactly: evicted, every row is read back
        // from the acknowledged prefix.
        let more = [9099..9100, 9100..12000].map(ids_batch);
        let results = writer.push_group(
            more.iter().map(|batch| staged(&dir, batch, None)).collect(),
            &mut DeferredDrop::default(),
        );
        assert!(results.iter().all(Result::is_ok));
        assert_eq!(writer.disk[FILE].flush_count(), 2);
        let mut deferred = DeferredDrop::default();
        assert!(writer.evict_pending_or_segments_deferred(&mut deferred) > 0);
        assert_eq!(budget.used(), 0);
        let capture = writer.capture(&id_schema()).unwrap();
        assert!(capture.memory.is_empty());
        assert_eq!(
            (capture.disk[0].start(), capture.disk[0].len()),
            (0, writer.disk[FILE].acknowledged_len())
        );
        assert_eq!(captured(&writer), (0..12000).collect::<Vec<_>>());
    }

    #[test]
    fn cache_evicted_inside_a_group_is_served_from_the_flushed_file() {
        let dir = TempDir::new().unwrap();
        let first = ids_batch(0..1000);
        // Room for the first batch only: the second evicts mid-group, while
        // both are still in the write buffer.
        let budget = StagingMemoryBudget::new(first.get_array_memory_size() + 16);
        let mut writer = writer(&budget);
        let batches = [first, ids_batch(1000..2000), ids_batch(2000..3000)];
        let mut deferred = DeferredDrop::default();
        let results = writer.push_group(
            batches
                .iter()
                .map(|batch| staged(&dir, batch, None))
                .collect(),
            &mut deferred,
        );
        assert!(results.iter().all(Result::is_ok));
        assert!(deferred.bytes() > 0 && !deferred.is_empty());
        assert_eq!(budget.used(), writer.mem.as_ref().unwrap().memory_bytes());
        let capture = writer.capture(&id_schema()).unwrap();
        assert_eq!(capture.disk.len(), 1);
        assert!(capture.disk[0].len() <= writer.disk[FILE].acknowledged_len());
        assert_eq!(captured(&writer), (0..3000).collect::<Vec<_>>());
    }

    fn full_device() -> File {
        std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap()
    }

    #[test]
    fn failed_group_flush_fails_every_staged_batch_and_keeps_the_acknowledged_prefix() {
        let dir = TempDir::new().unwrap();
        let budget = StagingMemoryBudget::new(1 << 30);
        let mut writer = writer(&budget);
        let acknowledged = ids_batch(0..500);
        writer
            .push_group(
                vec![staged(&dir, &acknowledged, None)],
                &mut DeferredDrop::default(),
            )
            .pop()
            .unwrap()
            .unwrap();
        let prefix = writer.disk[FILE].acknowledged_len();
        let part = writer.disk[FILE].path().to_path_buf();
        // Appends now stay in the buffer and the group's one flush fails.
        writer
            .disk
            .get_mut(FILE)
            .unwrap()
            .inner
            .get_mut()
            .get_mut()
            .file = full_device();
        let group = [
            ids_batch(500..501),
            ids_batch(501..900),
            ids_batch(900..901),
        ];
        let mut deferred = DeferredDrop::default();
        let results = writer.push_group(
            group
                .iter()
                .map(|batch| staged(&dir, batch, None))
                .collect(),
            &mut deferred,
        );
        assert_eq!(results.len(), 3);
        for result in &results {
            assert!(
                matches!(result, Err(StagingError::CombinedPush(_))),
                "{result:?}"
            );
        }
        // The writer is retired; rows acknowledged before the group are
        // still served, from exactly their prefix of the file, and nothing
        // of the failed group is.
        assert!(writer.disk.is_empty());
        assert_eq!(budget.used(), 0);
        assert!(deferred.bytes() > 0);
        let capture = writer.capture(&id_schema()).unwrap();
        assert!(capture.memory.is_empty());
        assert_eq!(
            (capture.disk[0].start(), capture.disk[0].len()),
            (0, prefix)
        );
        assert_eq!(capture.disk[0].path(), part.as_path());
        let index = capture.disk[0].indexed_batches().unwrap();
        assert_eq!(index.len(), 1);
        assert_eq!(index[0].num_rows, 500);
        assert_eq!(index[0].offset + u64::from(index[0].length), prefix);
        assert_eq!(captured(&writer), (0..500).collect::<Vec<_>>());

        // The next push opens a fresh part and the stream carries on.
        let next = ids_batch(2000..2100);
        writer
            .push_group(
                vec![staged(&dir, &next, None)],
                &mut DeferredDrop::default(),
            )
            .pop()
            .unwrap()
            .unwrap();
        assert_ne!(writer.disk[FILE].path(), part.as_path());
        assert_eq!(
            captured(&writer),
            (0..500).chain(2000..2100).collect::<Vec<_>>()
        );
        drop(deferred);
        drop(writer);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn failed_append_fails_the_batches_staged_before_it_and_spares_the_ones_after() {
        let dir = TempDir::new().unwrap();
        let budget = StagingMemoryBudget::new(1 << 30);
        let mut writer = writer(&budget);
        let acknowledged = ids_batch(0..10);
        writer
            .push_group(
                vec![staged(&dir, &acknowledged, None)],
                &mut DeferredDrop::default(),
            )
            .pop()
            .unwrap()
            .unwrap();
        writer
            .disk
            .get_mut(FILE)
            .unwrap()
            .inner
            .get_mut()
            .get_mut()
            .file = full_device();
        // Incompressible and larger than the write buffer: it reaches the
        // file, and fails, in its own append rather than in the flush.
        let noise = (0..200_000i32)
            .map(|i| i.wrapping_mul(-1640531527) ^ (i << 13))
            .collect::<Vec<_>>();
        let big =
            RecordBatch::try_new(id_schema(), vec![Arc::new(Int32Array::from(noise))]).unwrap();
        let group = [ids_batch(10..20), big, ids_batch(30..40), ids_batch(40..45)];
        let results = writer.push_group(
            group
                .iter()
                .map(|batch| staged(&dir, batch, None))
                .collect(),
            &mut DeferredDrop::default(),
        );
        assert!(matches!(results[0], Err(StagingError::CombinedPush(_))));
        assert!(matches!(results[1], Err(StagingError::CombinedPush(_))));
        // Written to a new part after the failure, flushed, acknowledged.
        assert!(results[2].is_ok() && results[3].is_ok(), "{results:?}");
        assert_eq!(writer.disk[FILE].flush_count(), 1);
        assert_eq!(captured(&writer), (0..10).chain(30..45).collect::<Vec<_>>());
        drop(writer);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn lone_failure_keeps_its_own_error() {
        // No directory can be created under a file: the open fails, nothing
        // else is staged, and the caller sees the error itself.
        let dir = TempDir::new().unwrap();
        let blocker = dir.path().join("blocker");
        std::fs::write(&blocker, b"").unwrap();
        let mut writer = writer(&StagingMemoryBudget::new(0));
        let batch = ids_batch(0..5);
        let results = writer.push_group(
            vec![StagedPush {
                file: Some(StagedFile {
                    name: FILE,
                    path: blocker.join(FILE),
                    range: current(),
                }),
                schema_key: "id",
                batch: &batch,
                preencoded: None,
            }],
            &mut DeferredDrop::default(),
        );
        assert!(matches!(results[0], Err(StagingError::ObjectStorage(_))));
    }

    #[test]
    fn memory_only_pushes_join_a_group() {
        let budget = StagingMemoryBudget::new(1 << 20);
        let mut writer = writer(&budget);
        let batch = ids_batch(0..7);
        let results = writer.push_group(
            vec![StagedPush {
                file: None,
                schema_key: "id",
                batch: &batch,
                preencoded: None,
            }],
            &mut DeferredDrop::default(),
        );
        assert!(results[0].is_ok());
        assert!(writer.disk.is_empty());
        assert_eq!(captured(&writer), (0..7).collect::<Vec<_>>());
    }

    /// Strong count of the batch's only column: `1` when nothing else holds
    /// its data.
    fn holders(batch: &RecordBatch) -> usize {
        Arc::strong_count(batch.column(0))
    }

    #[test]
    fn detach_moves_the_cache_out_and_settles_the_budget_at_once() {
        let dir = TempDir::new().unwrap();
        let budget = StagingMemoryBudget::new(1 << 30);
        let mut writer = writer(&budget);
        let batch = ids_batch(0..1000);
        // Query-only rows without a file expire at the same flush.
        let ownerless = ids_batch(5000..5010);
        writer
            .push_group(
                vec![staged(&dir, &batch, None)],
                &mut DeferredDrop::default(),
            )
            .pop()
            .unwrap()
            .unwrap();
        writer.mem.as_mut().unwrap().push("id", &ownerless).unwrap();
        let cached = budget.used();
        assert!(cached > 0);
        assert_eq!((holders(&batch), holders(&ownerless)), (2, 2));

        let mut deferred = DeferredDrop::default();
        let detached = writer.detach_flushable_disk_deferred_at(true, Utc::now(), &mut deferred);
        assert_eq!(detached.len(), 1);
        // Released from the budget while the batches are still alive...
        assert_eq!(budget.used(), 0);
        assert_eq!(writer.mem.as_ref().unwrap().memory_bytes(), 0);
        assert_eq!(deferred.bytes(), cached);
        assert_eq!((holders(&batch), holders(&ownerless)), (2, 2));
        // ...and their rows are served from the detached file meanwhile.
        assert_eq!(captured(&writer), (0..1000).collect::<Vec<_>>());
        // Freed only when the holder goes, with nothing subtracted twice.
        drop(deferred);
        assert_eq!((holders(&batch), holders(&ownerless)), (1, 1));
        assert_eq!(budget.used(), 0);
        drop(detached);
        drop(writer);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn eviction_moves_the_cache_out_and_settles_the_budget_at_once() {
        let dir = TempDir::new().unwrap();
        let first = ids_batch(0..1000);
        let budget = StagingMemoryBudget::new(first.get_array_memory_size() + 16);
        let mut writer = writer(&budget);
        let mut deferred = DeferredDrop::default();
        writer
            .push_group(vec![staged(&dir, &first, None)], &mut deferred)
            .pop()
            .unwrap()
            .unwrap();
        assert!(deferred.is_empty());
        assert_eq!(holders(&first), 2);
        assert_eq!(budget.used(), first.get_array_memory_size());

        // Over budget: the push evicts the segment into the holder.
        let second = ids_batch(1000..2000);
        writer
            .push_group(vec![staged(&dir, &second, None)], &mut deferred)
            .pop()
            .unwrap()
            .unwrap();
        assert_eq!(budget.used(), 0);
        assert_eq!(deferred.bytes(), first.get_array_memory_size());
        assert_eq!((holders(&first), holders(&second)), (2, 1));
        assert_eq!(captured(&writer), (0..2000).collect::<Vec<_>>());
        drop(deferred);
        assert_eq!(holders(&first), 1);

        // The old segment stays spilled. A new file can cache and then be
        // explicitly evicted under pressure.
        let detached = writer.detach_flushable_disk_at(true, Utc::now());
        budget.set_limit(1 << 30);
        let third = ids_batch(2000..3000);
        writer
            .push_group(
                vec![staged(&dir, &third, None)],
                &mut DeferredDrop::default(),
            )
            .pop()
            .unwrap()
            .unwrap();
        assert_eq!(holders(&third), 2);
        let mut deferred = DeferredDrop::default();
        let released = writer.evict_pending_or_segments_deferred(&mut deferred);
        assert_eq!(released, third.get_array_memory_size());
        assert_eq!(deferred.bytes(), released);
        assert_eq!(budget.used(), 0);
        assert_eq!(holders(&third), 2);
        drop(deferred);
        assert_eq!(holders(&third), 1);
        assert_eq!(captured(&writer), (0..3000).collect::<Vec<_>>());
        drop(detached);
        drop(writer);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn large_evictions_are_freed_by_the_drop_thread() {
        let batch = ids_batch(0..1000);
        let mut holder = DeferredDrop::default();
        holder.take(&mut vec![batch.clone()], BACKGROUND_DROP_MIN_BYTES);
        assert_eq!(holders(&batch), 2);
        drop(holder);
        // Handed over, not freed here: wait for the thread.
        let deadline = Instant::now() + Duration::from_secs(30);
        while holders(&batch) != 1 {
            assert!(Instant::now() < deadline, "the drop thread freed nothing");
            std::thread::sleep(Duration::from_millis(1));
        }

        let mut oversized = DeferredDrop::default();
        oversized.take(&mut vec![batch.clone()], MAX_DEFERRED_DROP_BYTES + 1);
        drop(oversized);
        assert_eq!(holders(&batch), 1);

        // Below the cutoff, and for callers that free in place, the batches
        // are gone when the holder is.
        let mut small = DeferredDrop::default();
        small.take(&mut vec![batch.clone()], BACKGROUND_DROP_MIN_BYTES - 1);
        drop(small);
        assert_eq!(holders(&batch), 1);
        let mut inline = DeferredDrop::inline();
        inline.take(&mut vec![batch.clone()], usize::MAX);
        drop(inline);
        assert_eq!(holders(&batch), 1);
    }

    #[test]
    fn budget_matches_the_cache_through_every_deferred_path_and_returns_to_zero() {
        let dir = TempDir::new().unwrap();
        // Tight enough that pushes evict, loose enough that some are cached.
        let budget = StagingMemoryBudget::new(40_000);
        let mut writer = writer(&budget);
        let mut holders = Vec::new();
        let mut next = 0;
        let mut expected = Vec::new();
        // A fixed pseudo-random walk over pushes, groups, evictions, detaches
        // and clears, some dropping their holder at once and some keeping it.
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut roll = |bound: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % bound
        };
        for step in 0..400 {
            let mut deferred = DeferredDrop::default();
            match roll(10) {
                0..=4 => {
                    let batches = (0..1 + roll(4))
                        .map(|_| {
                            let rows = [1, 50, 100, 700, 5000][roll(5) as usize];
                            let batch = ids_batch(next..next + rows);
                            expected.extend(next..next + rows);
                            next += rows;
                            batch
                        })
                        .collect::<Vec<_>>();
                    let encoded = batches
                        .iter()
                        .map(PreEncodedBatch::for_push)
                        .collect::<Vec<_>>();
                    let results = writer.push_group(
                        batches
                            .iter()
                            .zip(&encoded)
                            .map(|(batch, preencoded)| staged(&dir, batch, preencoded.as_ref()))
                            .collect(),
                        &mut deferred,
                    );
                    assert!(
                        results.iter().all(Result::is_ok),
                        "step {step}: {results:?}"
                    );
                }
                5 => {
                    let batch = ids_batch(next..next + 30);
                    expected.extend(next..next + 30);
                    next += 30;
                    writer
                        .push_disk_and_memory(FILE, "id", &batch, dir.path().join(FILE), current())
                        .unwrap();
                }
                6 | 7 => {
                    writer.evict_pending_or_segments_deferred(&mut deferred);
                }
                8 => {
                    // Detached rows stay queryable as pending sources; keep
                    // the writers alive so their files stay in place.
                    let detached =
                        writer.detach_flushable_disk_deferred_at(true, Utc::now(), &mut deferred);
                    std::mem::forget(detached);
                }
                _ => {
                    writer.mem.as_mut().unwrap().clear();
                    expected.clear();
                }
            }
            // Exact at every step, whether or not the evicted batches have
            // been freed yet.
            assert_eq!(
                budget.used(),
                writer.mem.as_ref().unwrap().memory_bytes(),
                "step {step}"
            );
            if step % 3 == 0 {
                holders.push(deferred);
            }
            if step % 40 == 0 {
                assert_eq!(captured(&writer), expected, "step {step}");
            }
        }
        assert_eq!(captured(&writer), expected);
        drop(holders);
        assert_eq!(budget.used(), writer.mem.as_ref().unwrap().memory_bytes());
        let mut deferred = DeferredDrop::default();
        writer.evict_pending_or_segments_deferred(&mut deferred);
        assert_eq!(budget.used(), 0);
        drop(writer);
        assert_eq!(budget.used(), 0);
        drop(deferred);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn retired_writer_keeps_part_path_truncates_unacked_tail_and_preserves_pending_rows() {
        let dir = TempDir::new().unwrap();
        let budget = StagingMemoryBudget::new(1024 * 1024);
        let mut writer = writer(&budget);
        let first = ids_batch(0..10);
        writer
            .push_disk_and_memory(FILE, "id", &first, dir.path().join(FILE), current())
            .unwrap();

        let (part_path, ack_len) = {
            let disk = writer.disk.get_mut(FILE).unwrap();
            let part_path = disk.path().to_path_buf();
            let ack_len = disk.acknowledged_len();
            assert!(ack_len > 0);
            // Stage an unacknowledged batch in BufWriter and also append trailing
            // garbage past `ack_len` on disk to simulate a partial/failed flush.
            let unacked = ids_batch(10..20);
            disk.append(&unacked, None).unwrap();
            assert_eq!(disk.provisional.len(), 1);
            assert!(disk.index_snapshot(0, disk.staged_len()).is_none());
            assert!(disk.index_snapshot(0, ack_len).is_some());
            {
                use std::io::Write;
                let mut f = std::fs::OpenOptions::new()
                    .append(true)
                    .open(&part_path)
                    .unwrap();
                f.write_all(b"partial-unacked-tail").unwrap();
            }
            (part_path, ack_len)
        };

        let mut deferred = DeferredDrop::default();
        writer.retire(FILE, &mut deferred);
        drop(deferred);

        // The retired `.part` file must stay at its exact path (not renamed to `.arrows`
        // by Drop) and be truncated to the last acknowledged message boundary (with no
        // stale bytes flushed by `BufWriter::drop`).
        assert!(
            part_path.exists(),
            "retired .part file must remain in place"
        );
        assert!(
            !sealed_arrow_path(&part_path).exists(),
            "retired writer must not rename .part to .arrows on Drop"
        );
        assert_eq!(
            std::fs::metadata(&part_path).unwrap().len(),
            ack_len,
            "retired .part file must be truncated to acknowledged length"
        );
        // Only the 10 acknowledged rows are queryable from `mem.pending`.
        assert_eq!(captured(&writer), (0..10).collect::<Vec<_>>());
        assert_eq!(budget.used(), 0);
    }
}

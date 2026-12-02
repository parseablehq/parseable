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

use std::{
    collections::{HashMap, VecDeque},
    io::{Read, Write},
    path::Path,
    sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use parquet::{
    basic::{
        ConvertedType, LogicalType, SortOrder as ParquetSortOrder, TimeUnit as ParquetTimeUnit,
        Type as PhysicalType,
    },
    file::{
        metadata::{ParquetMetaData, RowGroupMetaData, SortingColumn},
        reader::FileReader,
        statistics::Statistics,
    },
    schema::types::ColumnDescriptor,
};

use crate::metastore::metastore_traits::MetastoreObject;

use super::column::{Column, ManifestTimeUnit, StatsProvenance, TypedStatistics};

#[derive(
    Debug,
    Default,
    Clone,
    Copy,
    PartialEq,
    Eq,
    serde_repr::Serialize_repr,
    serde_repr::Deserialize_repr,
)]
#[repr(u8)]
pub enum SortOrder {
    AscNullsFirst = 0,
    AscNullsLast,
    DescNullsLast,
    #[default]
    DescNullsFirst,
}

pub type SortInfo = (String, SortOrder);
pub const CURRENT_MANIFEST_VERSION: &str = "v1";

/// Leading bytes of a zstd frame, used to tell a compressed manifest from a
/// plain JSON one. Manifests written before compression was introduced are
/// still read as-is, and the file name is identical either way, so this is the
/// only thing distinguishing the two encodings.
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];

/// Compression level for manifests. Manifest JSON repeats the same column names
/// across thousands of file entries, so it compresses roughly 15-25x even at
/// this cheap level; higher levels cost write time for very little extra.
const ZSTD_LEVEL: i32 = 3;

/// JSON the serializer hands to the compressor at a time.
///
/// A manifest's JSON is 15-25x its stored size, so it is never held whole:
/// it is produced and compressed in pieces of about this size, and read back
/// through a window of [`DECODE_WINDOW_BYTES`].
const ENCODE_CHUNK_BYTES: usize = 256 * 1024;

/// Buffer between the serializer, which writes a few bytes at a time, and the
/// compressor in [`encode_manifest`].
const ENCODE_BUFFER_BYTES: usize = 64 * 1024;

/// Decompressed JSON a decode reads ahead of its parser. One file entry of a
/// wide stream is tens of kilobytes; an entry larger than the window grows it.
const DECODE_WINDOW_BYTES: usize = 1024 * 1024;

/// Manifests [`decode_manifest_blocking`] decodes at once: half the cores,
/// but no fewer than two and no more than four.
///
/// Decoding is CPU bound, and each in-flight decode holds the manifest it is
/// building, which for a large daily manifest is hundreds of megabytes. One
/// decode per core let a burst of them hold gigabytes on a large machine.
fn decode_permits(cores: Option<usize>) -> usize {
    cores.map_or(4, |cores| (cores / 2).clamp(2, 4))
}

/// Cap on manifests being decoded at once by [`decode_manifest_blocking`].
static DECODE_PERMITS: LazyLock<Arc<tokio::sync::Semaphore>> = LazyLock::new(|| {
    let cores = std::thread::available_parallelism()
        .ok()
        .map(std::num::NonZeroUsize::get);
    Arc::new(tokio::sync::Semaphore::new(decode_permits(cores)))
});

#[derive(Debug, thiserror::Error)]
pub enum ManifestCodecError {
    #[error("failed to compress manifest: {0}")]
    Compress(std::io::Error),

    #[error("manifest codec task failed: {0}")]
    Join(#[from] tokio::task::JoinError),

    #[error("failed to decompress manifest: {0}")]
    Decompress(std::io::Error),

    #[error("failed to serialize manifest: {0}")]
    Serialize(serde_json::Error),

    #[error("failed to parse manifest: {0}")]
    Parse(serde_json::Error),
}

type ManifestEncoder = zstd::stream::write::Encoder<'static, Vec<u8>>;

fn manifest_encoder() -> Result<ManifestEncoder, ManifestCodecError> {
    zstd::stream::write::Encoder::new(Vec::new(), ZSTD_LEVEL).map_err(ManifestCodecError::Compress)
}

/// The error of a serializer that writes into the compressor: its own, or the
/// compressor's, which it reports as an I/O error.
fn encode_error(err: serde_json::Error) -> ManifestCodecError {
    if err.is_io() {
        ManifestCodecError::Compress(err.into())
    } else {
        ManifestCodecError::Serialize(err)
    }
}

/// Encode a manifest for storage. This, [`encode_manifest_blocking`] and
/// [`decode_manifest`] are the only places manifest bytes are produced or
/// interpreted; going around them would write a manifest nothing else can
/// read.
///
/// The JSON is compressed as it is written, so the uncompressed form is never
/// in memory beyond a buffer.
pub fn encode_manifest(manifest: &Manifest) -> Result<bytes::Bytes, ManifestCodecError> {
    let mut writer = std::io::BufWriter::with_capacity(ENCODE_BUFFER_BYTES, manifest_encoder()?);
    serde_json::to_writer(&mut writer, manifest).map_err(encode_error)?;
    let encoder = writer
        .into_inner()
        .map_err(|err| ManifestCodecError::Compress(err.into_error()))?;
    let compressed = encoder.finish().map_err(ManifestCodecError::Compress)?;
    Ok(bytes::Bytes::from(compressed))
}

/// Compresses `json` on the blocking pool, and returns the encoder with the
/// emptied buffer for the next chunk.
async fn compress_chunk(
    encoder: Option<ManifestEncoder>,
    mut json: Vec<u8>,
) -> Result<(ManifestEncoder, Vec<u8>), ManifestCodecError> {
    tokio::task::spawn_blocking(move || {
        let mut encoder = match encoder {
            Some(encoder) => encoder,
            None => manifest_encoder()?,
        };
        encoder
            .write_all(&json)
            .map_err(ManifestCodecError::Compress)?;
        json.clear();
        Ok::<_, ManifestCodecError>((encoder, json))
    })
    .await?
}

/// Encode a manifest with the compression on the blocking pool, so zstd for a
/// large daily manifest does not stall async Tokio workers.
///
/// The manifest is only borrowed. Its JSON is written here, a chunk of file
/// entries at a time, and each chunk is handed to the blocking pool, which
/// this awaits: the caller's task yields between chunks, and neither a copy
/// of the manifest nor its whole JSON is ever held. The bytes decompress to
/// exactly the JSON [`encode_manifest`] compresses.
pub async fn encode_manifest_blocking(
    manifest: &Manifest,
) -> Result<bytes::Bytes, ManifestCodecError> {
    // Every field is named, so that one added to `Manifest` has to be written
    // here as the derived `Serialize` writes it.
    let Manifest { version, files } = manifest;
    let mut json = Vec::new();
    json.extend_from_slice(b"{\"version\":");
    serde_json::to_writer(&mut json, version).map_err(ManifestCodecError::Serialize)?;
    json.extend_from_slice(b",\"files\":[");
    let mut encoder = None;
    for (index, file) in files.iter().enumerate() {
        if index > 0 {
            json.push(b',');
        }
        serde_json::to_writer(&mut json, file).map_err(ManifestCodecError::Serialize)?;
        if json.len() >= ENCODE_CHUNK_BYTES {
            let (next, emptied) = compress_chunk(encoder.take(), json).await?;
            encoder = Some(next);
            json = emptied;
        }
    }
    json.extend_from_slice(b"]}");
    tokio::task::spawn_blocking(move || {
        let mut encoder = match encoder {
            Some(encoder) => encoder,
            None => manifest_encoder()?,
        };
        encoder
            .write_all(&json)
            .map_err(ManifestCodecError::Compress)?;
        // Not needed while the last blocks are flushed
        drop(json);
        let compressed = encoder.finish().map_err(ManifestCodecError::Compress)?;
        Ok::<_, ManifestCodecError>(bytes::Bytes::from(compressed))
    })
    .await?
}

/// Decode a manifest, accepting both the compressed and the plain JSON form.
///
/// Existing manifests are never rewritten, so uncompressed ones stay readable
/// indefinitely rather than being migrated.
///
/// A compressed manifest is parsed as it is decompressed, one file entry at a
/// time, so its JSON is never in memory beyond a window. That path only takes
/// a manifest laid out as the encoders write it; any other compressed
/// manifest, and every one that fails to decode, is decompressed whole and
/// parsed as before, which also keeps the errors what they were.
pub fn decode_manifest(bytes: &[u8]) -> Result<Manifest, ManifestCodecError> {
    if !bytes.starts_with(&ZSTD_MAGIC) {
        return serde_json::from_slice(bytes).map_err(ManifestCodecError::Parse);
    }
    match decode_compressed_streaming(bytes, DECODE_WINDOW_BYTES) {
        Some(manifest) => Ok(manifest),
        None => decode_compressed_buffered(bytes),
    }
}

/// Decompresses a manifest whole, then parses it. This is the reference
/// [`decode_compressed_streaming`] must agree with wherever it succeeds.
fn decode_compressed_buffered(bytes: &[u8]) -> Result<Manifest, ManifestCodecError> {
    let json = zstd::decode_all(bytes).map_err(ManifestCodecError::Decompress)?;
    serde_json::from_slice(&json).map_err(ManifestCodecError::Parse)
}

/// Decodes a compressed manifest through a window of about `window` bytes of
/// its JSON, without ever holding the whole of it.
///
/// `Some` only for a stream that decompresses to its end without error into
/// exactly `{"version": <string>, "files": [<object>, ...]}`, with any JSON
/// whitespace between the tokens and nothing but whitespace after it. For
/// that shape the derived `Deserialize` of `Manifest` does what is done here:
/// it reads the version as a `String` and each element with `File`'s
/// `Deserialize`, from the same bytes. The one difference is that an element
/// is parsed on its own, so serde_json's nesting limit counts from the
/// element instead of from two levels above it. No manifest comes near it.
///
/// `None` for everything else: other key orders, unknown or repeated keys,
/// values of other types, invalid JSON and broken streams. The caller then
/// decodes the manifest whole, so nothing is accepted or refused here that
/// was not before.
fn decode_compressed_streaming(bytes: &[u8], window: usize) -> Option<Manifest> {
    let mut json = JsonWindow::new(bytes, window)?;
    json.token(b'{')?;
    json.literal(b"\"version\"")?;
    json.token(b':')?;
    let version: String = json.value(b'"')?;
    json.token(b',')?;
    json.literal(b"\"files\"")?;
    json.token(b':')?;
    json.token(b'[')?;
    let mut files = Vec::new();
    if json.peek()? == b']' {
        json.token(b']')?;
    } else {
        loop {
            files.push(json.value::<File>(b'{')?);
            if json.peek()? == b']' {
                json.token(b']')?;
                break;
            }
            json.token(b',')?;
        }
    }
    json.token(b'}')?;
    json.end()?;
    Some(Manifest { version, files })
}

/// The decompressed JSON of a manifest, read a window at a time. Every
/// method returns `None` to give up on the stream.
struct JsonWindow<'a> {
    decoder: zstd::stream::read::Decoder<'static, &'a [u8]>,
    /// Decompressed bytes; those before `pos` have been parsed.
    buf: Vec<u8>,
    pos: usize,
    /// Bytes to read at the next refill
    chunk: usize,
    /// Upper bound of `chunk`
    window: usize,
    /// The decoder reached the end of its last frame
    exhausted: bool,
}

impl<'a> JsonWindow<'a> {
    fn new(compressed: &'a [u8], window: usize) -> Option<Self> {
        let window = window.max(1);
        Some(Self {
            decoder: zstd::stream::read::Decoder::with_buffer(compressed).ok()?,
            buf: Vec::new(),
            pos: 0,
            // A small manifest is read in one piece of about its size, not
            // into a window sized for a large one.
            chunk: compressed.len().saturating_mul(32).clamp(1, window),
            window,
            exhausted: false,
        })
    }

    /// Drops the parsed bytes and reads on behind the others, by at least
    /// `at_least` bytes if the stream has them. `Some(false)` at the end of
    /// the stream.
    fn refill(&mut self, at_least: usize) -> Option<bool> {
        if self.exhausted {
            return Some(false);
        }
        let start = self.buf.len() - self.pos;
        self.buf.copy_within(self.pos.., 0);
        self.buf.truncate(start);
        self.pos = 0;
        let want = self.chunk.max(at_least);
        self.chunk = self.chunk.saturating_mul(2).min(self.window);
        self.buf.resize(start.saturating_add(want), 0);
        let mut end = start;
        while end < self.buf.len() {
            match self.decoder.read(&mut self.buf[end..]) {
                Ok(0) => {
                    self.exhausted = true;
                    break;
                }
                Ok(read) => end += read,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => return None,
            }
        }
        self.buf.truncate(end);
        Some(end > start)
    }

    /// The next byte that is not whitespace, left in place. `Some(None)` at
    /// the end of the stream.
    fn skip_whitespace(&mut self) -> Option<Option<u8>> {
        loop {
            while let Some(&byte) = self.buf.get(self.pos) {
                // The whitespace of JSON
                if !matches!(byte, b' ' | b'\n' | b'\t' | b'\r') {
                    return Some(Some(byte));
                }
                self.pos += 1;
            }
            if !self.refill(0)? {
                return Some(None);
            }
        }
    }

    /// The next byte that is not whitespace, left in place
    fn peek(&mut self) -> Option<u8> {
        self.skip_whitespace().flatten()
    }

    /// Takes the next byte that is not whitespace, which has to be `expected`
    fn token(&mut self, expected: u8) -> Option<()> {
        if self.peek()? != expected {
            return None;
        }
        self.pos += 1;
        Some(())
    }

    /// Takes `expected`, after any whitespace
    fn literal(&mut self, expected: &[u8]) -> Option<()> {
        self.peek()?;
        while self.buf.len() - self.pos < expected.len() {
            if !self.refill(0)? {
                return None;
            }
        }
        if !self.buf[self.pos..].starts_with(expected) {
            return None;
        }
        self.pos += expected.len();
        Some(())
    }

    /// Takes the JSON value after any whitespace, which has to start with
    /// `first`: a `"` or a `{`, so that the value ends where its own syntax
    /// says and not where the window does.
    fn value<T: serde::de::DeserializeOwned>(&mut self, first: u8) -> Option<T> {
        debug_assert!(matches!(first, b'"' | b'{'));
        if self.peek()? != first {
            return None;
        }
        loop {
            let unparsed = &self.buf[self.pos..];
            let parsed = {
                let mut values = serde_json::Deserializer::from_slice(unparsed).into_iter::<T>();
                values.next().map(|value| (value, values.byte_offset()))
            };
            match parsed {
                Some((Ok(value), consumed)) => {
                    self.pos += consumed;
                    return Some(value);
                }
                // The window ends inside the value: read on and parse it
                // again, from at least twice the bytes, so a value larger
                // than the window is not parsed again for every chunk of it.
                Some((Err(err), _)) if stopped_at_end(&err, unparsed) => {
                    let pending = unparsed.len();
                    if !self.refill(pending)? {
                        return None;
                    }
                }
                _ => return None,
            }
        }
    }

    /// Reads to the end of the stream, which may only hold whitespace
    fn end(&mut self) -> Option<()> {
        match self.skip_whitespace()? {
            None => Some(()),
            Some(_) => None,
        }
    }
}

/// Whether serde_json gave up on `json` at its very end, as it does for a
/// value that is cut off. Most such errors are of its EOF category, but a
/// number cut after its sign or exponent mark is reported as invalid, at the
/// position this compares: the line and column of the end of the input.
fn stopped_at_end(err: &serde_json::Error, json: &[u8]) -> bool {
    if err.is_eof() {
        return true;
    }
    let line_start = json
        .iter()
        .rposition(|&byte| byte == b'\n')
        .map_or(0, |newline| newline + 1);
    let line = 1 + json[..line_start]
        .iter()
        .filter(|&&byte| byte == b'\n')
        .count();
    err.line() == line && err.column() == json.len() - line_start
}

/// Decode a manifest on the blocking pool.
///
/// Decompressing and parsing a manifest is hundreds of milliseconds of pure
/// CPU. Run inline on an async task it serialises against every other decode
/// that task drives — callers fetch manifests with `buffered(..)`, which gives
/// concurrent I/O but polls all those futures from one task, so the decodes
/// queue up behind each other and each pending GET appears to take longer and
/// longer. Handing the work to the blocking pool lets them actually run in
/// parallel.
pub async fn decode_manifest_blocking(bytes: bytes::Bytes) -> Result<Manifest, ManifestCodecError> {
    // Owned permit moved into the task: dropping this future cancels the await
    // but not the blocking work, so the permit has to outlive it to keep
    // detached decodes counted.
    let permit = DECODE_PERMITS
        .clone()
        .acquire_owned()
        .await
        .expect("decode semaphore is never closed");

    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        decode_manifest(&bytes)
    })
    .await?
}

/// An entry in a manifest which points to a single file.
/// Additionally, it is meant to store the statistics for the file it
/// points to. Used for pruning file at planning level.
#[derive(Debug, Default, Clone, serde::Serialize, serde::Deserialize)]
pub struct File {
    pub file_path: String,
    pub num_rows: u64,
    pub file_size: u64,
    pub ingestion_size: u64,
    pub columns: Vec<Column>,
    pub sort_order_id: Vec<SortInfo>,
}

/// A manifest file composed of multiple file entries.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Manifest {
    pub version: String,
    pub files: Vec<File>,
}

impl Default for Manifest {
    fn default() -> Self {
        Self {
            version: CURRENT_MANIFEST_VERSION.to_string(),
            files: Vec::default(),
        }
    }
}

impl File {
    /// Estimate of the bytes this entry holds in memory, its columns
    /// included. Like `ParquetMetaData::memory_size`, it counts what was
    /// asked of the allocator and not what the allocator adds to it.
    pub fn memory_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.file_path.capacity()
            + self.columns.capacity() * std::mem::size_of::<Column>()
            + self
                .columns
                .iter()
                .map(|column| {
                    column.name.capacity()
                        + match &column.stats {
                            Some(TypedStatistics::String(stats)) => {
                                stats.min.capacity() + stats.max.capacity()
                            }
                            _ => 0,
                        }
                })
                .sum::<usize>()
            + self.sort_order_id.capacity() * std::mem::size_of::<SortInfo>()
            + self
                .sort_order_id
                .iter()
                .map(|(column, _)| column.capacity())
                .sum::<usize>()
    }
}

impl Manifest {
    /// Estimate of the bytes a decoded manifest holds in memory: what a
    /// cache of manifests is bounded by. See [`File::memory_size`].
    pub fn memory_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.version.capacity()
            + (self.files.capacity() - self.files.len()) * std::mem::size_of::<File>()
            + self.files.iter().map(File::memory_size).sum::<usize>()
    }

    pub fn apply_change(&mut self, change: File) {
        if let Some(pos) = self
            .files
            .iter()
            .position(|file| file.file_path == change.file_path)
        {
            self.files[pos] = change
        } else {
            self.files.push(change)
        }
    }

    /// Applies multiple file additions/updates in `O(F + B)` instead of `O(F * B)`
    /// by indexing existing file paths once for the batch.
    pub fn apply_changes<I>(&mut self, changes: I)
    where
        I: IntoIterator<Item = File>,
    {
        let mut iter = changes.into_iter();
        let Some(first) = iter.next() else {
            return;
        };
        let Some(second) = iter.next() else {
            self.apply_change(first);
            return;
        };

        let (lower_hint, _) = iter.size_hint();
        let mut index: HashMap<String, usize> = HashMap::with_capacity(
            self.files
                .len()
                .saturating_add(2)
                .saturating_add(lower_hint),
        );
        for (pos, file) in self.files.iter().enumerate() {
            // Preserve `Iterator::position` first-match semantics if duplicates exist.
            index.entry(file.file_path.clone()).or_insert(pos);
        }

        self.files.reserve(2usize.saturating_add(lower_hint));
        for change in [first, second].into_iter().chain(iter) {
            if let Some(&pos) = index.get(&change.file_path) {
                self.files[pos] = change;
            } else {
                let pos = self.files.len();
                index.insert(change.file_path.clone(), pos);
                self.files.push(change);
            }
        }
    }
}

impl MetastoreObject for Manifest {
    fn get_object_path(&self) -> String {
        unimplemented!()
    }

    fn get_object_id(&self) -> String {
        unimplemented!()
    }
}

const MAX_PARQUET_METADATA_CACHE_ENTRIES: usize = 2048;
/// Bytes of footers kept for staged files, as `ParquetMetaData::memory_size`
/// estimates them. The footer of a wide file is megabytes, so a count alone
/// let a backlog of them hold gigabytes.
const MAX_PARQUET_METADATA_CACHE_BYTES: usize = 64 * 1024 * 1024;
const PARQUET_METADATA_CACHE_TTL: Duration = Duration::from_secs(900);

struct CachedParquetMetaData {
    metadata: Arc<ParquetMetaData>,
    inserted_at: Instant,
    /// `ParquetMetaData::memory_size` of `metadata`
    bytes: usize,
    /// Tells this entry from an earlier one cached under the same path
    sequence: u64,
}

/// Footers of staged Parquet files by path, bounded in entries and in bytes.
///
/// Entries leave in the order they were cached, which is also the order they
/// expire in, so making room is a pop from the front of `order` rather than a
/// scan for the oldest entry.
struct ParquetMetadataCache {
    entries: HashMap<Arc<Path>, CachedParquetMetaData>,
    /// Paths as they were cached, oldest first. An entry that was taken,
    /// removed or replaced leaves its path here; its sequence then matches no
    /// entry, and it is skipped when it reaches the front.
    order: VecDeque<(u64, Arc<Path>)>,
    bytes: usize,
    next_sequence: u64,
    max_entries: usize,
    max_bytes: usize,
}

impl ParquetMetadataCache {
    fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            bytes: 0,
            next_sequence: 0,
            max_entries,
            max_bytes,
        }
    }

    fn remove(&mut self, path: &Path) -> Option<CachedParquetMetaData> {
        let entry = self.entries.remove(path)?;
        self.bytes = self.bytes.saturating_sub(entry.bytes);
        Some(entry)
    }

    /// When the oldest entry was cached. Paths at the front of `order` whose
    /// entry is gone are dropped on the way.
    fn oldest(&mut self) -> Option<Instant> {
        loop {
            let (sequence, path) = self.order.front()?;
            let cached = self
                .entries
                .get::<Path>(path)
                .filter(|entry| entry.sequence == *sequence)
                .map(|entry| entry.inserted_at);
            if cached.is_some() {
                return cached;
            }
            drop(self.order.pop_front());
        }
    }

    fn remove_oldest(&mut self) -> Option<CachedParquetMetaData> {
        self.oldest()?;
        let (_, path) = self.order.pop_front()?;
        self.remove(&path)
    }

    /// Caches `metadata` of `bytes` for `path` as of `now`, and returns the
    /// entries this displaced for the caller to drop once it holds no lock:
    /// an earlier one of the same path, those that expired, and the oldest
    /// ones for as long as the cache is over one of its limits.
    ///
    /// A footer larger than the whole byte limit is not cached. It is then
    /// read back from its file, like any other that is no longer here.
    fn insert(
        &mut self,
        path: &Path,
        metadata: Arc<ParquetMetaData>,
        bytes: usize,
        now: Instant,
    ) -> Vec<CachedParquetMetaData> {
        // The footer of an earlier file of this path is never served for
        // this one, whether or not this one is cached.
        let mut displaced: Vec<_> = self.remove(path).into_iter().collect();
        if bytes > self.max_bytes || self.max_entries == 0 {
            return displaced;
        }
        while self
            .oldest()
            .is_some_and(|cached| now.duration_since(cached) >= PARQUET_METADATA_CACHE_TTL)
            || self.entries.len() >= self.max_entries
            || self.bytes.saturating_add(bytes) > self.max_bytes
        {
            match self.remove_oldest() {
                Some(entry) => displaced.push(entry),
                None => break,
            }
        }
        let path: Arc<Path> = Arc::from(path);
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        self.order.push_back((sequence, path.clone()));
        self.entries.insert(
            path,
            CachedParquetMetaData {
                metadata,
                inserted_at: now,
                bytes,
                sequence,
            },
        );
        self.bytes += bytes;
        // Paths of entries that left by `remove` are only dropped from the
        // front. Staged files are cached and taken in about the same order,
        // which keeps the front moving; this bounds the queue when they are
        // not, at a cost spread over the removals that made it necessary.
        if self.order.len() > 2 * self.entries.len() + 64 {
            let entries = &self.entries;
            self.order.retain(|(sequence, path)| {
                entries
                    .get::<Path>(path)
                    .is_some_and(|entry| entry.sequence == *sequence)
            });
        }
        displaced
    }

    /// Empties the cache and returns what it held
    fn clear(&mut self) -> HashMap<Arc<Path>, CachedParquetMetaData> {
        self.order.clear();
        self.bytes = 0;
        std::mem::take(&mut self.entries)
    }
}

static PARQUET_METADATA_CACHE: LazyLock<Mutex<ParquetMetadataCache>> = LazyLock::new(|| {
    Mutex::new(ParquetMetadataCache::new(
        MAX_PARQUET_METADATA_CACHE_ENTRIES,
        MAX_PARQUET_METADATA_CACHE_BYTES,
    ))
});

/// The cache is only ever a shortcut for reading a footer back from its file,
/// so a panic while it was locked is no reason to stop using it.
fn parquet_metadata_cache() -> MutexGuard<'static, ParquetMetadataCache> {
    PARQUET_METADATA_CACHE
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// Caches the `ParquetMetaData` returned by `ArrowWriter::close()` for a newly
/// staged Parquet file so upload manifest creation can reuse it in memory
/// without re-opening the file and re-parsing its footer.
///
/// The cache is bounded in entries and in bytes, and makes room by dropping
/// the footers cached first. A footer that is no longer cached is read from
/// its file.
pub fn cache_parquet_metadata(path: &Path, metadata: Arc<ParquetMetaData>) {
    // Sized before the lock is taken: it walks every column of every row group
    let bytes = metadata.memory_size();
    let displaced = parquet_metadata_cache().insert(path, metadata, bytes, Instant::now());
    // Freed here, with the lock released
    drop(displaced);
}

/// Takes and removes cached `ParquetMetaData` for a staged Parquet path, if present and fresh.
pub fn take_parquet_metadata(path: &Path) -> Option<Arc<ParquetMetaData>> {
    let entry = parquet_metadata_cache().remove(path)?;
    (entry.inserted_at.elapsed() < PARQUET_METADATA_CACHE_TTL).then_some(entry.metadata)
}

/// Removes any cached `ParquetMetaData` for `path` (e.g. when a staged file is retired).
pub fn evict_parquet_metadata(path: &Path) {
    let removed = parquet_metadata_cache().remove(path);
    drop(removed);
}

/// Clears all cached staged `ParquetMetaData` entries under memory pressure and
/// returns the number of evicted entries.
pub fn clear_parquet_metadata_cache() -> usize {
    let cleared = parquet_metadata_cache().clear();
    cleared.len()
}

/// Builds a manifest `File` entry directly from in-memory `ParquetMetaData` and
/// the known on-disk `file_size`, avoiding any disk I/O or footer re-parse.
pub fn create_from_parquet_metadata(
    object_store_path: String,
    file_size: u64,
    metadata: &ParquetMetaData,
) -> File {
    let file_meta = metadata.file_metadata();
    let row_groups = metadata.row_groups();

    let mut manifest_file = File {
        file_path: object_store_path,
        file_size,
        num_rows: file_meta.num_rows() as u64,
        ingestion_size: row_groups
            .iter()
            .fold(0, |acc, x| acc + x.total_byte_size() as u64),
        columns: column_statistics(row_groups).into_values().collect(),
        sort_order_id: Vec::new(),
    };

    let mut sort_orders = sort_order(row_groups);
    if let Some(last_sort_order) = sort_orders.pop()
        && sort_orders
            .into_iter()
            .all(|sort_order| sort_order == last_sort_order)
    {
        manifest_file.sort_order_id = last_sort_order;
    }

    manifest_file
}

pub fn create_from_parquet_file(
    object_store_path: String,
    fs_file_path: &std::path::Path,
) -> anyhow::Result<File> {
    if let Some(metadata) = take_parquet_metadata(fs_file_path) {
        let file_size = std::fs::metadata(fs_file_path)?.len();
        return Ok(create_from_parquet_metadata(
            object_store_path,
            file_size,
            &metadata,
        ));
    }

    let file = std::fs::File::open(fs_file_path)?;
    let file_size = file.metadata()?.len();
    let file = parquet::file::serialized_reader::SerializedFileReader::new(file)?;
    Ok(create_from_parquet_metadata(
        object_store_path,
        file_size,
        file.metadata(),
    ))
}

fn sort_order(
    row_groups: &[parquet::file::metadata::RowGroupMetaData],
) -> Vec<Vec<(String, SortOrder)>> {
    let mut sort_orders = Vec::new();
    for row_group in row_groups {
        // Keep an empty claim for unknown groups so file-level comparison
        // still includes every row group.
        let sort_order = row_group
            .sorting_columns()
            .map(Vec::as_slice)
            .unwrap_or_default();
        let sort_order = sort_order
            .iter()
            .map(|sort_order| {
                let SortingColumn {
                    column_idx,
                    descending,
                    nulls_first,
                } = sort_order;
                let col = row_group
                    .columns()
                    .get(usize::try_from(*column_idx).ok()?)?
                    .column_descr()
                    .path()
                    .string();
                let sort_info = match (descending, nulls_first) {
                    (true, true) => SortOrder::DescNullsFirst,
                    (true, false) => SortOrder::DescNullsLast,
                    (false, true) => SortOrder::AscNullsFirst,
                    (false, false) => SortOrder::AscNullsLast,
                };

                Some((col, sort_info))
            })
            // An invalid key invalidates the whole claim, including any
            // valid prefix or suffix of the sorting columns.
            .collect::<Option<Vec<_>>>()
            .unwrap_or_default();

        sort_orders.push(sort_order);
    }
    sort_orders
}

fn extract_timestamp_unit(descr: &ColumnDescriptor) -> Option<ManifestTimeUnit> {
    if let Some(LogicalType::Timestamp(ts)) = descr.logical_type_ref() {
        return Some(match ts.unit {
            ParquetTimeUnit::MILLIS => ManifestTimeUnit::Millisecond,
            ParquetTimeUnit::MICROS => ManifestTimeUnit::Microsecond,
            ParquetTimeUnit::NANOS => ManifestTimeUnit::Nanosecond,
        });
    }
    match descr.converted_type() {
        ConvertedType::TIMESTAMP_MILLIS => return Some(ManifestTimeUnit::Millisecond),
        ConvertedType::TIMESTAMP_MICROS => return Some(ManifestTimeUnit::Microsecond),
        _ => {}
    }
    if descr.physical_type() == PhysicalType::INT96 {
        return Some(ManifestTimeUnit::Nanosecond);
    }
    None
}

struct ColumnStatsAccumulator {
    name: String,
    stats: Option<TypedStatistics>,
    poisoned: bool,
    complete_row_groups: bool,
    exact_min_max: bool,
    timestamp_unit: Option<ManifestTimeUnit>,
    null_count: Option<u64>,
    uncompressed_size: u64,
    compressed_size: u64,
    row_groups_seen: usize,
}

fn column_statistics(row_groups: &[RowGroupMetaData]) -> HashMap<String, Column> {
    let mut accumulators: HashMap<String, ColumnStatsAccumulator> = HashMap::new();
    let total_row_groups = row_groups.len();

    for row_group in row_groups {
        let rg_rows = u64::try_from(row_group.num_rows()).ok();
        for col in row_group.columns() {
            let descr = col.column_descr();
            let col_name = descr.path().string();
            let col_ts_unit = extract_timestamp_unit(descr);
            let is_defined_order = descr.physical_type() != PhysicalType::INT96
                && descr.sort_order() != ParquetSortOrder::UNDEFINED;
            let col_null_count = col.statistics().and_then(Statistics::null_count_opt);
            let uncompressed = u64::try_from(col.uncompressed_size()).unwrap_or(0);
            let compressed = u64::try_from(col.compressed_size()).unwrap_or(0);

            let entry =
                accumulators
                    .entry(col_name.clone())
                    .or_insert_with(|| ColumnStatsAccumulator {
                        name: col_name,
                        stats: None,
                        poisoned: false,
                        complete_row_groups: true,
                        exact_min_max: is_defined_order,
                        timestamp_unit: col_ts_unit,
                        null_count: Some(0),
                        uncompressed_size: 0,
                        compressed_size: 0,
                        row_groups_seen: 0,
                    });

            entry.row_groups_seen += 1;
            entry.uncompressed_size = entry.uncompressed_size.saturating_add(uncompressed);
            entry.compressed_size = entry.compressed_size.saturating_add(compressed);
            entry.null_count = entry
                .null_count
                .zip(col_null_count)
                .and_then(|(current, other)| current.checked_add(other));

            if entry.timestamp_unit != col_ts_unit {
                entry.timestamp_unit = None;
                entry.stats = None;
                entry.poisoned = true;
                entry.complete_row_groups = false;
                entry.exact_min_max = false;
            }
            if !is_defined_order {
                entry.exact_min_max = false;
            }

            let Some(rg_rows) = rg_rows else {
                entry.stats = None;
                entry.poisoned = true;
                entry.complete_row_groups = false;
                continue;
            };
            if rg_rows == 0 {
                continue;
            }

            // A non-empty row group that is provably all-null contributes no
            // non-null values and preserves row-group completeness.
            let provably_all_null = col_null_count == Some(rg_rows);
            if provably_all_null {
                continue;
            }

            match col.statistics() {
                Some(pq_stats) => match TypedStatistics::try_from(pq_stats) {
                    Ok(typed) => {
                        let rg_exact =
                            is_defined_order && pq_stats.min_is_exact() && pq_stats.max_is_exact();
                        entry.exact_min_max &= rg_exact;
                        if !entry.poisoned {
                            match entry.stats.take() {
                                None => entry.stats = Some(typed),
                                Some(existing) => match existing.update(typed) {
                                    Some(merged) => entry.stats = Some(merged),
                                    None => {
                                        entry.stats = None;
                                        entry.poisoned = true;
                                        entry.complete_row_groups = false;
                                    }
                                },
                            }
                        }
                    }
                    Err(_) => {
                        // Non-empty, not provably all-null, yet lacks usable min/max stats.
                        entry.stats = None;
                        entry.poisoned = true;
                        entry.complete_row_groups = false;
                    }
                },
                None => {
                    entry.stats = None;
                    entry.poisoned = true;
                    entry.complete_row_groups = false;
                }
            }
        }
    }

    accumulators
        .into_iter()
        .map(|(name, mut acc)| {
            if acc.row_groups_seen != total_row_groups {
                acc.stats = None;
                acc.null_count = None;
                acc.complete_row_groups = false;
            }
            let col = Column {
                name: acc.name,
                stats: acc.stats,
                null_count: acc.null_count,
                uncompressed_size: acc.uncompressed_size,
                compressed_size: acc.compressed_size,
                stats_provenance: Some(StatsProvenance {
                    complete_row_groups: acc.complete_row_groups,
                    exact_min_max: acc.exact_min_max,
                    timestamp_unit: acc.timestamp_unit,
                }),
            };
            (name, col)
        })
        .collect()
}

#[cfg(test)]
mod codec_tests {
    use super::*;

    fn sample_manifest(file_count: usize) -> Manifest {
        let files = (0..file_count)
            .map(|i| File {
                file_path: format!("stream/date=2026-07-29/hour=00/file-{i}.parquet"),
                num_rows: 262_144,
                file_size: 1_048_576,
                ingestion_size: 2_097_152,
                columns: (0..64)
                    .map(|c| Column {
                        name: format!("some_reasonably_long_column_name_{c}"),
                        stats: None,
                        null_count: None,
                        uncompressed_size: 1024,
                        compressed_size: 512,
                        stats_provenance: None,
                    })
                    .collect(),
                sort_order_id: Vec::new(),
            })
            .collect();
        Manifest {
            version: CURRENT_MANIFEST_VERSION.to_string(),
            files,
        }
    }

    #[test]
    fn round_trips() {
        let manifest = sample_manifest(4);
        let decoded = decode_manifest(&encode_manifest(&manifest).unwrap()).unwrap();

        assert_eq!(decoded.version, manifest.version);
        assert_eq!(decoded.files.len(), manifest.files.len());
        assert_eq!(decoded.files[0].file_path, manifest.files[0].file_path);
        assert_eq!(
            decoded.files[0].columns.len(),
            manifest.files[0].columns.len()
        );
    }

    #[test]
    fn encodes_as_zstd() {
        let encoded = encode_manifest(&sample_manifest(1)).unwrap();
        assert!(
            encoded.starts_with(&ZSTD_MAGIC),
            "manifest was not compressed"
        );
    }

    /// Manifests written before compression are never rewritten, so plain JSON
    /// has to stay readable forever.
    #[test]
    fn reads_uncompressed_manifests() {
        let manifest = sample_manifest(3);
        let plain = serde_json::to_vec(&manifest).unwrap();
        assert!(!plain.starts_with(&ZSTD_MAGIC));

        let decoded = decode_manifest(&plain).unwrap();
        assert_eq!(decoded.files.len(), 3);
        assert_eq!(decoded.files[2].file_path, manifest.files[2].file_path);
    }

    /// Guards against the codec silently degrading to a no-op: this shape is
    /// the whole reason compression is worth doing.
    #[test]
    fn compresses_repetitive_manifests_substantially() {
        let manifest = sample_manifest(64);
        let plain_len = serde_json::to_vec(&manifest).unwrap().len();
        let encoded_len = encode_manifest(&manifest).unwrap().len();

        assert!(
            encoded_len * 10 < plain_len,
            "expected >10x compression, got {plain_len} -> {encoded_len}"
        );
    }

    #[test]
    fn rejects_truncated_compressed_input() {
        let encoded = encode_manifest(&sample_manifest(8)).unwrap();
        let truncated = &encoded[..encoded.len() / 2];

        assert!(matches!(
            decode_manifest(truncated),
            Err(ManifestCodecError::Decompress(_))
        ));
    }

    #[test]
    fn rejects_garbage_input() {
        assert!(matches!(
            decode_manifest(b"not json, not zstd"),
            Err(ManifestCodecError::Parse(_))
        ));
    }

    /// A manifest with every kind of value a manifest holds: strings that
    /// are escaped, numbers with signs and exponents, absent optional fields.
    fn varied_manifest(file_count: usize) -> Manifest {
        use crate::catalog::column::{BoolType, Float64Type, Int64Type, Utf8Type};

        let column = |file: usize, index: usize| Column {
            name: format!("col\t{index} \u{1f600}"),
            stats: match (file + index) % 5 {
                0 => None,
                1 => Some(TypedStatistics::Bool(BoolType {
                    min: false,
                    max: true,
                })),
                2 => Some(TypedStatistics::Int(Int64Type {
                    min: i64::MIN + index as i64,
                    max: -(file as i64),
                })),
                3 => Some(TypedStatistics::Float(Float64Type {
                    min: -1.5e-7 * (file as f64 + 1.0),
                    max: 2.5e300,
                })),
                _ => Some(TypedStatistics::String(Utf8Type {
                    min: "a\\\"\u{0}".to_owned(),
                    max: "z\u{7f}\u{e9}\n".to_owned(),
                })),
            },
            null_count: index.is_multiple_of(2).then_some(index as u64),
            uncompressed_size: 1024 + index as u64,
            compressed_size: 512,
            stats_provenance: index.is_multiple_of(3).then_some(StatsProvenance {
                complete_row_groups: true,
                exact_min_max: index.is_multiple_of(2),
                timestamp_unit: index
                    .is_multiple_of(6)
                    .then_some(ManifestTimeUnit::Millisecond),
            }),
        };
        let files = (0..file_count)
            .map(|file| File {
                file_path: format!("tenant/a \"stream\"\\{file}/date=2026-07-29/\u{96ea}.parquet"),
                num_rows: file as u64 * 7,
                file_size: u64::MAX - file as u64,
                ingestion_size: file as u64,
                columns: (0..file % 7).map(|index| column(file, index)).collect(),
                sort_order_id: if file.is_multiple_of(3) {
                    vec![("ts".to_owned(), SortOrder::DescNullsLast)]
                } else {
                    Vec::new()
                },
            })
            .collect();
        Manifest {
            version: CURRENT_MANIFEST_VERSION.to_string(),
            files,
        }
    }

    fn json_of(manifest: &Manifest) -> Vec<u8> {
        serde_json::to_vec(manifest).unwrap()
    }

    /// A manifest as it was stored while it was compressed in one piece
    fn compress(json: &[u8]) -> Vec<u8> {
        zstd::encode_all(json, ZSTD_LEVEL).unwrap()
    }

    fn manifests() -> Vec<Manifest> {
        vec![
            Manifest::default(),
            Manifest {
                version: "a \"quoted\" \\ version\n".to_owned(),
                files: Vec::new(),
            },
            sample_manifest(1),
            varied_manifest(1),
            varied_manifest(40),
        ]
    }

    #[test]
    fn memory_size_counts_the_entries_and_what_they_point_to() {
        let empty = Manifest::default();
        assert_eq!(
            empty.memory_size(),
            std::mem::size_of::<Manifest>() + empty.version.capacity()
        );
        let manifest = sample_manifest(8);
        let file = &manifest.files[3];
        // The entry, its path, its columns and their names
        assert!(
            file.memory_size()
                >= std::mem::size_of::<File>()
                    + file.file_path.len()
                    + file.columns.len() * std::mem::size_of::<Column>()
                    + file
                        .columns
                        .iter()
                        .map(|column| column.name.len())
                        .sum::<usize>()
        );
        assert!(
            manifest.memory_size() >= manifest.files.iter().map(File::memory_size).sum::<usize>()
        );
        // More than the JSON it was decoded from would suggest is never
        // charged: the estimate stays in the range of the data itself
        let json = json_of(&manifest).len();
        assert!((json / 4..json * 4).contains(&manifest.memory_size()));
        // Strings of statistics and sort columns are counted
        let varied = varied_manifest(30);
        let fixed: usize = varied
            .files
            .iter()
            .map(|file| {
                std::mem::size_of::<File>()
                    + file.file_path.capacity()
                    + file.columns.capacity() * std::mem::size_of::<Column>()
                    + file
                        .columns
                        .iter()
                        .map(|column| column.name.capacity())
                        .sum::<usize>()
            })
            .sum();
        assert!(varied.memory_size() > fixed + varied.version.capacity());
    }

    #[test]
    fn decode_permits_are_half_the_cores_between_two_and_four() {
        for (cores, permits) in [
            (None, 4),
            (Some(1), 2),
            (Some(2), 2),
            (Some(4), 2),
            (Some(5), 2),
            (Some(6), 3),
            (Some(7), 3),
            (Some(8), 4),
            (Some(64), 4),
        ] {
            assert_eq!(decode_permits(cores), permits, "{cores:?}");
        }
    }

    /// The stored form is still the zstd frame of the JSON serde writes, so
    /// every reader of it, old or new, reads what it read before.
    #[test]
    fn a_manifest_is_stored_as_the_compressed_json_serde_writes() {
        // Larger than the buffer between the serializer and the compressor
        let large = sample_manifest(40);
        assert!(json_of(&large).len() > 2 * ENCODE_BUFFER_BYTES);
        for manifest in manifests().into_iter().chain([large]) {
            let encoded = encode_manifest(&manifest).unwrap();
            assert!(encoded.starts_with(&ZSTD_MAGIC));
            assert_eq!(zstd::decode_all(&encoded[..]).unwrap(), json_of(&manifest));
        }
    }

    #[tokio::test]
    async fn the_borrowing_encoder_stores_the_same_json() {
        // Compressed in several chunks
        let large = sample_manifest(140);
        assert!(json_of(&large).len() > 3 * ENCODE_CHUNK_BYTES);
        // One file entry that is a chunk of its own
        let mut wide = sample_manifest(3);
        wide.files[1].columns = (0..4096)
            .map(|c| Column {
                name: format!("a_column_of_a_very_wide_stream_{c}"),
                stats: None,
                null_count: Some(c),
                uncompressed_size: 1024,
                compressed_size: 512,
                stats_provenance: None,
            })
            .collect();
        assert!(serde_json::to_vec(&wide.files[1]).unwrap().len() > ENCODE_CHUNK_BYTES);
        for manifest in manifests().into_iter().chain([large, wide]) {
            let json = json_of(&manifest);
            let encoded = encode_manifest_blocking(&manifest).await.unwrap();
            assert!(encoded.starts_with(&ZSTD_MAGIC));
            assert_eq!(zstd::decode_all(&encoded[..]).unwrap(), json);
            // And it is read back like any other manifest
            assert_eq!(json_of(&decode_manifest(&encoded).unwrap()), json);
            assert_eq!(
                json_of(&decode_manifest_blocking(encoded).await.unwrap()),
                json
            );
        }
    }

    /// The decoder that never holds the whole JSON returns what parsing the
    /// whole JSON returns, wherever its window happens to cut the JSON.
    #[test]
    fn a_manifest_is_decoded_the_same_through_any_window() {
        for manifest in manifests() {
            let json = json_of(&manifest);
            // As both encoders store it, and as it was stored before them
            for encoded in [
                encode_manifest(&manifest).unwrap().to_vec(),
                compress(&json),
                // Whitespace between the tokens is skipped
                compress(&serde_json::to_vec_pretty(&manifest).unwrap()),
            ] {
                for window in (1..=67).chain([256, 4096, DECODE_WINDOW_BYTES]) {
                    let decoded = decode_compressed_streaming(&encoded, window)
                        .unwrap_or_else(|| panic!("not streamed through a window of {window}"));
                    assert_eq!(json_of(&decoded), json, "window {window}");
                }
                assert_eq!(
                    json_of(&decode_compressed_buffered(&encoded).unwrap()),
                    json
                );
                assert_eq!(json_of(&decode_manifest(&encoded).unwrap()), json);
            }
            // Plain JSON never was compressed, and is parsed as it always was
            assert_eq!(json_of(&decode_manifest(&json).unwrap()), json);
        }
    }

    /// Several windows of a manifest larger than the window of a decode
    #[test]
    fn a_manifest_larger_than_the_window_is_decoded() {
        let manifest = sample_manifest(400);
        let json = json_of(&manifest);
        assert!(json.len() > 2 * DECODE_WINDOW_BYTES);
        let encoded = encode_manifest(&manifest).unwrap();
        let decoded = decode_compressed_streaming(&encoded, DECODE_WINDOW_BYTES)
            .expect("an encoded manifest is streamed");
        assert_eq!(json_of(&decoded), json);
        assert_eq!(json_of(&decode_manifest(&encoded).unwrap()), json);
    }

    /// A value the window cuts off is read again with more of the stream,
    /// whatever byte it is cut after; a value that is wrong is not.
    #[test]
    fn a_cut_off_value_is_told_from_an_invalid_one() {
        fn error(json: &[u8]) -> serde_json::Error {
            serde_json::Deserializer::from_slice(json)
                .into_iter::<File>()
                .next()
                .expect("not only whitespace")
                .expect_err("not a whole file entry")
        }
        for file in &varied_manifest(12).files {
            for json in [
                serde_json::to_vec(file).unwrap(),
                serde_json::to_vec_pretty(file).unwrap(),
            ] {
                for cut in 1..json.len() {
                    let cut_off = &json[..cut];
                    assert!(
                        stopped_at_end(&error(cut_off), cut_off),
                        "{}",
                        String::from_utf8_lossy(cut_off)
                    );
                }
            }
        }
        for invalid in [
            &br#"{"file_path":1,"num_rows":2,"file_size":3}"#[..],
            br#"{"file_path":"a","num_rows":-1,"file_size":3}"#,
            b"{\"file_path\":\"a\",\n\"num_rows\":tru,\n\"file_size\":3}",
            br#"{"file_path":"a" "num_rows":1}"#,
            br#"[1,2,3]   "#,
        ] {
            assert!(
                !stopped_at_end(&error(invalid), invalid),
                "{}",
                String::from_utf8_lossy(invalid)
            );
        }
    }

    /// Manifests laid out in another way than the encoders write them are
    /// left to the decoder that parses the whole JSON.
    #[test]
    fn other_layouts_are_decoded_whole() {
        let manifest = varied_manifest(9);
        let json = json_of(&manifest);
        let files = serde_json::to_string(&manifest.files).unwrap();
        for body in [
            format!(r#"{{"files":{files},"version":"v1"}}"#),
            format!(r#"{{"version":"v1","since":{{"a":[1,"]}}"]}},"files":{files}}}"#),
            format!(r#"{{"version":"v1","files":{files},"since":null}}"#),
            format!(r#"{{"\u0076ersion":"v1","files":{files}}}"#),
        ] {
            let encoded = compress(body.as_bytes());
            for window in [1, 64, DECODE_WINDOW_BYTES] {
                assert!(
                    decode_compressed_streaming(&encoded, window).is_none(),
                    "{body}"
                );
            }
            assert_eq!(json_of(&decode_manifest(&encoded).unwrap()), json, "{body}");
        }
    }

    /// What the whole-JSON decoder refuses is refused with its error.
    #[test]
    fn refused_manifests_are_refused_as_before() {
        let files = serde_json::to_string(&varied_manifest(5).files).unwrap();
        for body in [
            String::new(),
            " ".to_owned(),
            "null".to_owned(),
            "[]".to_owned(),
            r#"{"version":"v1"}"#.to_owned(),
            r#"{"version":"v1","files":null}"#.to_owned(),
            r#"{"version":1,"files":[]}"#.to_owned(),
            r#"{"version":"v1","files":[1]}"#.to_owned(),
            r#"{"version":"v1","files":[{}]}"#.to_owned(),
            r#"{"version":"v1","files":[],}"#.to_owned(),
            r#"{"version":"v1","files":["#.to_owned(),
            r#"{"version":"v1","files":[]"#.to_owned(),
            r#"{"version":"v1" "files":[]}"#.to_owned(),
            format!(r#"{{"version":"v1","files":{files}}} x"#),
            format!(r#"{{"version":"v1","files":{files}}}{{}}"#),
            format!(r#"{{"version":"v1","version":"v1","files":{files}}}"#),
            format!(r#"{{"version":"v1","files":{files},"files":[]}}"#),
            format!(
                r#"{{"version":"v1","files":{}}}"#,
                files.replacen("num_rows", "rows", 1)
            ),
            format!(
                r#"{{"version":"v1","files":{}}}"#,
                &files[..files.len() - 2]
            ),
            format!(
                r#"{{"version":"v1","files":{},]}}"#,
                &files[..files.len() - 1]
            ),
        ] {
            let encoded = compress(body.as_bytes());
            for window in [1, 16, DECODE_WINDOW_BYTES] {
                assert!(
                    decode_compressed_streaming(&encoded, window).is_none(),
                    "{body}"
                );
            }
            let refused = decode_manifest(&encoded).expect_err(&body);
            let before = decode_compressed_buffered(&encoded).expect_err(&body);
            assert!(matches!(refused, ManifestCodecError::Parse(_)), "{body}");
            assert_eq!(refused.to_string(), before.to_string(), "{body}");
        }
    }

    /// A stream that does not decompress to its end is refused, however much
    /// of the manifest came out of it before.
    #[test]
    fn broken_streams_are_refused_as_before() {
        let encoded = encode_manifest(&sample_manifest(8)).unwrap();
        let mut trailing = encoded.to_vec();
        trailing.extend_from_slice(b"not a zstd frame");
        for broken in [
            &encoded[..encoded.len() - 1],
            &encoded[..encoded.len() / 2],
            &encoded[..ZSTD_MAGIC.len()],
            &trailing[..],
        ] {
            for window in [1, 4096, DECODE_WINDOW_BYTES] {
                assert!(decode_compressed_streaming(broken, window).is_none());
            }
            let refused = decode_manifest(broken).unwrap_err();
            let before = decode_compressed_buffered(broken).unwrap_err();
            assert!(matches!(refused, ManifestCodecError::Decompress(_)));
            assert_eq!(refused.to_string(), before.to_string());
        }
        // Two frames are one stream, as they are to the whole-JSON decoder
        let json = json_of(&sample_manifest(2));
        let (head, tail) = json.split_at(json.len() / 3);
        let mut frames = compress(head);
        frames.extend_from_slice(&compress(tail));
        for window in [1, 4096, DECODE_WINDOW_BYTES] {
            let decoded = decode_compressed_streaming(&frames, window).expect("two frames");
            assert_eq!(json_of(&decoded), json);
        }
        assert_eq!(json_of(&decode_manifest(&frames).unwrap()), json);
    }
}

/// The cache of staged footers stays within its limits by dropping the
/// footers cached first, one at a time.
#[cfg(test)]
mod parquet_metadata_cache_tests {
    use std::path::PathBuf;

    use parquet::{
        file::{properties::WriterProperties, writer::SerializedFileWriter},
        schema::parser::parse_message_type,
    };

    use super::*;

    fn footer() -> Arc<ParquetMetaData> {
        let schema = Arc::new(parse_message_type("message test { REQUIRED INT64 n; }").unwrap());
        let writer = SerializedFileWriter::new(
            Vec::new(),
            schema,
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();
        Arc::new(writer.close().unwrap())
    }

    fn path(index: usize) -> PathBuf {
        PathBuf::from(format!("/staging/stream/file-{index}.parquet"))
    }

    fn cached(cache: &ParquetMetadataCache) -> Vec<usize> {
        let mut cached: Vec<usize> = (0..64)
            .filter(|&index| cache.entries.contains_key(path(index).as_path()))
            .collect();
        cached.sort_unstable();
        cached
    }

    #[test]
    fn the_byte_limit_drops_the_footers_cached_first() {
        let footer = footer();
        let now = Instant::now();
        let mut cache = ParquetMetadataCache::new(1000, 100);
        for index in 0..4 {
            assert!(
                cache
                    .insert(&path(index), footer.clone(), 25, now)
                    .is_empty()
            );
        }
        assert_eq!((cache.bytes, cached(&cache)), (100, vec![0, 1, 2, 3]));

        // Room is made for exactly what is added, oldest first
        let displaced = cache.insert(&path(4), footer.clone(), 30, now);
        assert_eq!(displaced.len(), 2);
        assert_eq!((cache.bytes, cached(&cache)), (80, vec![2, 3, 4]));
        let displaced = cache.insert(&path(5), footer.clone(), 100, now);
        assert_eq!(displaced.len(), 3);
        assert_eq!((cache.bytes, cached(&cache)), (100, vec![5]));

        // A footer over the whole limit is not cached, and displaces nothing
        // but an earlier footer of its own path
        assert!(cache.insert(&path(6), footer.clone(), 101, now).is_empty());
        assert_eq!((cache.bytes, cached(&cache)), (100, vec![5]));
        assert_eq!(cache.insert(&path(5), footer.clone(), 101, now).len(), 1);
        assert_eq!((cache.bytes, cached(&cache)), (0, vec![]));
        assert!(cache.remove(&path(5)).is_none());
    }

    #[test]
    fn the_entry_limit_drops_one_footer_for_each_added() {
        let footer = footer();
        let now = Instant::now();
        let mut cache = ParquetMetadataCache::new(3, usize::MAX);
        for index in 0..10 {
            let displaced = cache.insert(&path(index), footer.clone(), 1, now);
            assert_eq!(displaced.len(), usize::from(index >= 3), "{index}");
            assert!(cache.entries.len() <= 3);
        }
        assert_eq!((cache.bytes, cached(&cache)), (3, vec![7, 8, 9]));
    }

    #[test]
    fn a_footer_cached_again_replaces_the_earlier_one() {
        let footer = footer();
        let now = Instant::now();
        let mut cache = ParquetMetadataCache::new(3, 100);
        for index in 0..3 {
            cache.insert(&path(index), footer.clone(), 10, now);
        }
        // The earlier footer of the path is displaced, and the path is now
        // the one cached last
        assert_eq!(cache.insert(&path(0), footer.clone(), 40, now).len(), 1);
        assert_eq!((cache.bytes, cached(&cache)), (60, vec![0, 1, 2]));
        assert_eq!(cache.insert(&path(3), footer.clone(), 10, now).len(), 1);
        assert_eq!((cache.bytes, cached(&cache)), (60, vec![0, 2, 3]));
        assert_eq!(cache.insert(&path(4), footer.clone(), 10, now).len(), 1);
        assert_eq!((cache.bytes, cached(&cache)), (60, vec![0, 3, 4]));
        assert_eq!(cache.remove(&path(0)).map(|entry| entry.bytes), Some(40));
        assert_eq!((cache.bytes, cached(&cache)), (20, vec![3, 4]));
    }

    #[test]
    fn expired_footers_are_dropped_when_one_is_cached() {
        let footer = footer();
        let start = Instant::now();
        let mut cache = ParquetMetadataCache::new(1000, usize::MAX);
        cache.insert(&path(0), footer.clone(), 1, start);
        cache.insert(&path(1), footer.clone(), 1, start);
        let later = start + PARQUET_METADATA_CACHE_TTL / 2;
        assert!(cache.insert(&path(2), footer.clone(), 1, later).is_empty());
        let expired = start + PARQUET_METADATA_CACHE_TTL;
        assert_eq!(cache.insert(&path(3), footer.clone(), 1, expired).len(), 2);
        assert_eq!((cache.bytes, cached(&cache)), (2, vec![2, 3]));
    }

    /// Footers are mostly taken by the upload of their file, in no fixed
    /// order. The paths they leave in the queue do not pile up.
    #[test]
    fn taken_footers_do_not_grow_the_queue() {
        let footer = footer();
        let now = Instant::now();
        let mut cache = ParquetMetadataCache::new(1000, usize::MAX);
        // One footer that is never taken keeps the front of the queue still
        cache.insert(&path(0), footer.clone(), 1, now);
        for index in 1..10_000 {
            let staged = PathBuf::from(format!("/staging/stream/taken-{index}.parquet"));
            cache.insert(&staged, footer.clone(), 1, now);
            assert!(cache.remove(&staged).is_some());
            assert!(cache.order.len() <= 128, "{}", cache.order.len());
        }
        assert_eq!((cache.bytes, cached(&cache)), (1, vec![0]));
        assert_eq!(cache.clear().len(), 1);
        assert!(cache.order.is_empty() && cache.entries.is_empty());
        assert_eq!(cache.bytes, 0);
    }

    #[test]
    fn a_staged_footer_is_weighed_cached_and_taken_once() {
        let footer = footer();
        assert!(footer.memory_size() > 0);
        assert!(footer.memory_size() < MAX_PARQUET_METADATA_CACHE_BYTES);
        let staged = PathBuf::from(format!(
            "/staging/{}/weighed.parquet",
            ulid::Ulid::new().to_string().to_lowercase()
        ));
        // Another test may clear the cache under memory pressure in between
        let taken = (0..1000)
            .find_map(|_| {
                cache_parquet_metadata(&staged, footer.clone());
                take_parquet_metadata(&staged)
            })
            .expect("cached");
        assert!(Arc::ptr_eq(&taken, &footer));
        assert!(take_parquet_metadata(&staged).is_none());
        cache_parquet_metadata(&staged, footer);
        evict_parquet_metadata(&staged);
        assert!(take_parquet_metadata(&staged).is_none());
    }
}

#[cfg(test)]
mod sorting_tests {
    use std::{io::Write, sync::Arc};

    use parquet::{
        data_type::Int64Type,
        file::{
            metadata::{ParquetMetaData, ParquetMetaDataWriter},
            properties::WriterProperties,
            serialized_reader::SerializedFileReader,
            writer::{SerializedFileWriter, TrackedWrite},
        },
        schema::parser::parse_message_type,
    };
    use tempfile::NamedTempFile;

    use super::*;

    fn sorting_column(column_idx: i32, descending: bool, nulls_first: bool) -> SortingColumn {
        SortingColumn {
            column_idx,
            descending,
            nulls_first,
        }
    }

    // Write real column pages, then replace only the footer's per-row-group
    // sorting declarations (WriterProperties applies one declaration to all groups).
    fn parquet_with_sorting(sorting: Vec<Option<Vec<SortingColumn>>>) -> NamedTempFile {
        let schema = Arc::new(
            parse_message_type(
                "message test { REQUIRED INT64 first; \
                 REQUIRED GROUP nested { REQUIRED INT64 leaf; } }",
            )
            .unwrap(),
        );
        let mut bytes = Vec::new();
        let mut writer = SerializedFileWriter::new(
            &mut bytes,
            schema,
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();
        for _ in &sorting {
            let mut row_group = writer.next_row_group().unwrap();
            while let Some(mut column) = row_group.next_column().unwrap() {
                column
                    .typed::<Int64Type>()
                    .write_batch(&[1, 2], None, None)
                    .unwrap();
                column.close().unwrap();
            }
            row_group.close().unwrap();
        }
        let metadata = writer.close().unwrap();
        let row_groups = metadata
            .row_groups()
            .iter()
            .cloned()
            .zip(sorting.iter().cloned())
            .map(|(group, sorting)| {
                group
                    .into_builder()
                    .set_sorting_columns(sorting)
                    .build()
                    .unwrap()
            })
            .collect();
        let metadata = ParquetMetaData::new(metadata.file_metadata().clone(), row_groups);
        let footer_len =
            u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap());
        let file = NamedTempFile::new().unwrap();
        let mut output = TrackedWrite::new(file.reopen().unwrap());
        output
            .write_all(&bytes[..bytes.len() - 8 - footer_len as usize])
            .unwrap();
        ParquetMetaDataWriter::new_with_tracked(output, &metadata)
            .finish()
            .unwrap();

        let reader = SerializedFileReader::new(file.reopen().unwrap()).unwrap();
        assert_eq!(
            reader
                .metadata()
                .row_groups()
                .iter()
                .map(|group| group.sorting_columns().cloned())
                .collect::<Vec<_>>(),
            sorting,
        );
        let rows = reader
            .get_row_iter(None)
            .unwrap()
            .collect::<parquet::errors::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(rows.len(), sorting.len() * 2);
        file
    }

    fn manifest_with_sorting(sorting: Vec<Option<Vec<SortingColumn>>>) -> File {
        let row_count = sorting.len() as u64 * 2;
        let file = parquet_with_sorting(sorting);
        let manifest = create_from_parquet_file("object.parquet".to_owned(), file.path()).unwrap();
        assert_eq!(manifest.file_path, "object.parquet");
        assert_eq!(manifest.num_rows, row_count);
        assert_eq!(manifest.file_size, file.as_file().metadata().unwrap().len());
        assert!(manifest.ingestion_size > 0);
        let mut names = manifest
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>();
        names.sort_unstable();
        assert_eq!(names, ["first", "nested.leaf"]);
        manifest
    }

    #[test]
    fn sort_order_preserves_row_group_alignment() {
        let valid = vec![sorting_column(1, true, false)];
        let file = parquet_with_sorting(vec![
            None,
            Some(valid.clone()),
            Some(vec![]),
            None,
            Some(valid),
        ]);
        let reader = SerializedFileReader::new(file.reopen().unwrap()).unwrap();
        let claim = vec![("nested.leaf".to_owned(), SortOrder::DescNullsLast)];
        assert_eq!(
            sort_order(reader.metadata().row_groups()),
            vec![vec![], claim.clone(), vec![], vec![], claim]
        );
    }

    #[test]
    fn manifest_from_parquet_without_sorting_columns() {
        for sorting in [None, Some(vec![])] {
            assert!(
                manifest_with_sorting(vec![sorting.clone(), sorting])
                    .sort_order_id
                    .is_empty()
            );
        }
    }

    #[test]
    fn manifest_from_parquet_mixed_sorting_columns_has_no_claim() {
        let valid = Some(vec![sorting_column(1, true, false)]);
        for missing in [None, Some(vec![])] {
            // Unknown groups at either end must participate in the file-level comparison.
            for sorting in [
                vec![missing.clone(), valid.clone()],
                vec![valid.clone(), missing],
            ] {
                assert!(manifest_with_sorting(sorting).sort_order_id.is_empty());
            }
        }
        let different = Some(vec![sorting_column(1, false, false)]);
        assert!(
            manifest_with_sorting(vec![valid, different])
                .sort_order_id
                .is_empty()
        );
    }

    #[test]
    fn manifest_from_parquet_preserves_sort_flags_and_nested_paths() {
        for (descending, nulls_first, expected) in [
            (false, false, SortOrder::AscNullsLast),
            (false, true, SortOrder::AscNullsFirst),
            (true, false, SortOrder::DescNullsLast),
            (true, true, SortOrder::DescNullsFirst),
        ] {
            let sorting = Some(vec![
                sorting_column(1, descending, nulls_first),
                sorting_column(0, false, true),
            ]);
            assert_eq!(
                manifest_with_sorting(vec![sorting.clone(), sorting]).sort_order_id,
                vec![
                    ("nested.leaf".to_owned(), expected),
                    ("first".to_owned(), SortOrder::AscNullsFirst)
                ],
            );
        }
    }

    #[test]
    fn sort_order_invalid_index_discards_entire_row_group() {
        let valid = sorting_column(0, false, true);
        for index in [-1, 2, i32::MIN, i32::MAX] {
            for position in 0..=2 {
                let mut sorting = vec![valid.clone(), sorting_column(1, true, false)];
                sorting.insert(position, sorting_column(index, true, false));
                let file = parquet_with_sorting(vec![Some(sorting), Some(vec![valid.clone()])]);
                let reader = SerializedFileReader::new(file.reopen().unwrap()).unwrap();
                assert_eq!(
                    sort_order(reader.metadata().row_groups()),
                    vec![vec![], vec![("first".to_owned(), SortOrder::AscNullsFirst)]]
                );
                assert!(
                    create_from_parquet_file("object.parquet".to_owned(), file.path())
                        .unwrap()
                        .sort_order_id
                        .is_empty()
                );
            }
        }
    }
}

#[cfg(test)]
mod handoff_and_batch_tests {
    use std::sync::Arc;

    use arrow_array::{BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field as ArrowField, Schema};
    use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
    use tempfile::NamedTempFile;

    use super::*;

    fn test_file(path: &str, num_rows: u64) -> File {
        File {
            file_path: path.to_owned(),
            num_rows,
            file_size: num_rows * 16,
            ingestion_size: num_rows * 32,
            columns: Vec::new(),
            sort_order_id: Vec::new(),
        }
    }

    #[test]
    fn cached_parquet_metadata_matches_disk_parse() {
        let schema = Arc::new(Schema::new(vec![
            ArrowField::new("ts", DataType::Int64, false),
            ArrowField::new("msg", DataType::Utf8, true),
            ArrowField::new("score", DataType::Float64, true),
            ArrowField::new("ok", DataType::Boolean, true),
        ]));
        let batch1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![100, 200, 300, 400])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    None,
                    Some("c"),
                    Some("b"),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(1.5),
                    Some(2.5),
                    None,
                    Some(0.5),
                ])),
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    None,
                    Some(true),
                ])),
            ],
        )
        .unwrap();
        let batch2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![500, 600, 700])),
                Arc::new(StringArray::from(vec![Some("z"), Some("m"), None])),
                Arc::new(Float64Array::from(vec![Some(9.25), None, Some(-3.0)])),
                Arc::new(BooleanArray::from(vec![
                    Some(false),
                    Some(false),
                    Some(true),
                ])),
            ],
        )
        .unwrap();

        let file = NamedTempFile::new().unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(4))
            .set_sorting_columns(Some(vec![SortingColumn {
                column_idx: 0,
                descending: false,
                nulls_first: false,
            }]))
            .build();
        let mut writer = ArrowWriter::try_new(file.reopen().unwrap(), schema, Some(props)).unwrap();
        writer.write(&batch1).unwrap();
        writer.write(&batch2).unwrap();
        let writer_metadata = Arc::new(writer.close().unwrap());

        let disk_manifest =
            create_from_parquet_file("stream/part.parquet".to_owned(), file.path()).unwrap();

        cache_parquet_metadata(file.path(), writer_metadata);
        let cached_manifest =
            create_from_parquet_file("stream/part.parquet".to_owned(), file.path()).unwrap();

        // Cache entry is consumed on first read.
        assert!(take_parquet_metadata(file.path()).is_none());

        assert_eq!(disk_manifest.file_path, cached_manifest.file_path);
        assert_eq!(disk_manifest.num_rows, cached_manifest.num_rows);
        assert_eq!(disk_manifest.file_size, cached_manifest.file_size);
        assert_eq!(disk_manifest.ingestion_size, cached_manifest.ingestion_size);
        assert_eq!(disk_manifest.sort_order_id, cached_manifest.sort_order_id);

        let mut disk_cols = disk_manifest.columns;
        let mut cached_cols = cached_manifest.columns;
        disk_cols.sort_by(|a, b| a.name.cmp(&b.name));
        cached_cols.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(
            serde_json::to_value(&disk_cols).unwrap(),
            serde_json::to_value(&cached_cols).unwrap()
        );
    }

    #[test]
    fn manifest_apply_changes_matches_sequential_apply_change() {
        let initial = Manifest {
            version: CURRENT_MANIFEST_VERSION.to_owned(),
            files: (0..25)
                .map(|i| test_file(&format!("stream/file-{i}.parquet"), i as u64 + 1))
                .collect(),
        };

        // Empty and single-item batches.
        let mut empty = initial.clone();
        empty.apply_changes(Vec::new());
        assert_eq!(empty.files.len(), initial.files.len());

        let mut single_batch = initial.clone();
        let mut single_seq = initial.clone();
        single_batch.apply_changes(vec![test_file("stream/file-5.parquet", 999)]);
        single_seq.apply_change(test_file("stream/file-5.parquet", 999));
        assert_eq!(
            serde_json::to_value(&single_batch).unwrap(),
            serde_json::to_value(&single_seq).unwrap()
        );

        // Multi-item batch with replacements, new appends, and duplicate keys within the batch.
        let batch = vec![
            test_file("stream/file-2.parquet", 200),
            test_file("stream/file-25.parquet", 250),
            test_file("stream/file-10.parquet", 1000),
            test_file("stream/file-25.parquet", 251),
            test_file("stream/file-26.parquet", 260),
            test_file("stream/file-2.parquet", 201),
        ];

        let mut batched = initial.clone();
        batched.apply_changes(batch.clone());

        let mut sequential = initial;
        for change in batch {
            sequential.apply_change(change);
        }

        assert_eq!(
            serde_json::to_value(&batched).unwrap(),
            serde_json::to_value(&sequential).unwrap()
        );
    }

    #[tokio::test]
    async fn encode_manifest_blocking_round_trips() {
        let manifest = Manifest {
            version: CURRENT_MANIFEST_VERSION.to_owned(),
            files: vec![
                test_file("stream/file-0.parquet", 10),
                test_file("stream/file-1.parquet", 20),
            ],
        };
        let encoded = encode_manifest_blocking(&manifest).await.unwrap();
        let decoded = decode_manifest_blocking(encoded).await.unwrap();
        assert_eq!(
            serde_json::to_value(&decoded).unwrap(),
            serde_json::to_value(&manifest).unwrap()
        );
    }

    #[test]
    fn multi_row_group_missing_stats_invalidates_column_and_complete_flag() {
        use parquet::{
            data_type::Int64Type as ParquetInt64Type,
            file::{
                metadata::ParquetMetaData,
                properties::{EnabledStatistics, WriterProperties},
                writer::SerializedFileWriter,
            },
            schema::parser::parse_message_type,
        };

        let write_single_rg = |vals: &[i64], stats: EnabledStatistics| -> ParquetMetaData {
            let schema =
                Arc::new(parse_message_type("message test { OPTIONAL INT64 val; }").unwrap());
            let mut bytes = Vec::new();
            let props = WriterProperties::builder()
                .set_statistics_enabled(stats)
                .build();
            let mut writer =
                SerializedFileWriter::new(&mut bytes, schema, Arc::new(props)).unwrap();
            let mut rg = writer.next_row_group().unwrap();
            let mut col = rg.next_column().unwrap().unwrap();
            col.typed::<ParquetInt64Type>()
                .write_batch(vals, Some(&[1, 1]), None)
                .unwrap();
            col.close().unwrap();
            rg.close().unwrap();
            writer.close().unwrap()
        };

        let rg1_meta = write_single_rg(&[10, 20], EnabledStatistics::Chunk);
        let rg2_meta = write_single_rg(&[30, 40], EnabledStatistics::None);
        assert!(rg1_meta.row_group(0).column(0).statistics().is_some());
        assert!(rg2_meta.row_group(0).column(0).statistics().is_none());

        let combined = ParquetMetaData::new(
            rg1_meta.file_metadata().clone(),
            vec![rg1_meta.row_group(0).clone(), rg2_meta.row_group(0).clone()],
        );

        let manifest_file =
            create_from_parquet_metadata("test.parquet".to_owned(), 1024, &combined);
        let col = manifest_file
            .columns
            .iter()
            .find(|c| c.name == "val")
            .unwrap();
        assert!(col.stats.is_none(), "missing RG2 stats must poison stats");
        let prov = col.stats_provenance.expect("provenance set");
        assert!(!prov.complete_row_groups);
        assert!(col.certified_min_max_as_scalar(&DataType::Int64).is_none());
    }

    #[test]
    fn all_null_row_group_preserves_completeness_and_merges_other_row_group_stats() {
        let schema = Arc::new(Schema::new(vec![ArrowField::new(
            "val",
            DataType::Int64,
            true,
        )]));
        let all_null_batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![None, None, None]))],
        )
        .unwrap();
        let non_null_batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![Some(10), Some(50), None]))],
        )
        .unwrap();

        let file = NamedTempFile::new().unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(3))
            .build();
        let mut writer = ArrowWriter::try_new(file.reopen().unwrap(), schema, Some(props)).unwrap();
        writer.write(&all_null_batch).unwrap();
        writer.write(&non_null_batch).unwrap();
        let metadata = writer.close().unwrap();
        assert_eq!(metadata.num_row_groups(), 2);

        let manifest_file =
            create_from_parquet_metadata("all_null_rg.parquet".to_owned(), 512, &metadata);
        let col = manifest_file
            .columns
            .iter()
            .find(|c| c.name == "val")
            .unwrap();
        let prov = col.stats_provenance.expect("provenance set");
        assert!(prov.complete_row_groups);
        assert!(prov.exact_min_max);
        assert_eq!(col.null_count, Some(4));
        assert_eq!(
            col.certified_min_max_as_scalar(&DataType::Int64),
            Some((
                datafusion::scalar::ScalarValue::Int64(Some(10)),
                datafusion::scalar::ScalarValue::Int64(Some(50)),
            ))
        );
    }

    #[test]
    fn truncated_parquet_string_stats_set_exact_min_max_false() {
        let schema = Arc::new(Schema::new(vec![ArrowField::new(
            "msg",
            DataType::Utf8,
            false,
        )]));
        let long_a = format!("{}_a", "x".repeat(80));
        let long_z = format!("{}_z", "x".repeat(80));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![
                long_a.as_str(),
                long_z.as_str(),
            ]))],
        )
        .unwrap();

        let file = NamedTempFile::new().unwrap();
        let props = WriterProperties::builder()
            .set_statistics_truncate_length(Some(16))
            .build();
        let mut writer = ArrowWriter::try_new(file.reopen().unwrap(), schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let metadata = writer.close().unwrap();

        let manifest_file =
            create_from_parquet_metadata("trunc.parquet".to_owned(), 512, &metadata);
        let col = manifest_file
            .columns
            .iter()
            .find(|c| c.name == "msg")
            .unwrap();
        let prov = col.stats_provenance.expect("provenance set");
        assert!(prov.complete_row_groups);
        assert!(
            !prov.exact_min_max,
            "truncated string stats must not be marked exact"
        );
        assert!(col.certified_min_max_as_scalar(&DataType::Utf8).is_none());
    }

    #[test]
    fn parquet_timestamp_units_and_int96_provenance() {
        use arrow_array::{
            TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        };
        use arrow_schema::TimeUnit;
        use parquet::{
            data_type::{Int96, Int96Type},
            file::writer::SerializedFileWriter,
            schema::parser::parse_message_type,
        };

        let schema = Arc::new(Schema::new(vec![
            ArrowField::new(
                "ts_ms",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            ArrowField::new(
                "ts_us",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            ),
            ArrowField::new(
                "ts_ns",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![1_000, 2_000])),
                Arc::new(TimestampMicrosecondArray::from(vec![1_000_000, 2_000_000])),
                Arc::new(TimestampNanosecondArray::from(vec![
                    1_000_000_000,
                    2_000_000_000,
                ])),
            ],
        )
        .unwrap();
        let file = NamedTempFile::new().unwrap();
        let mut writer = ArrowWriter::try_new(file.reopen().unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        let metadata = writer.close().unwrap();
        let mf = create_from_parquet_metadata("ts.parquet".to_owned(), 512, &metadata);
        for (name, expected_unit) in [
            ("ts_ms", ManifestTimeUnit::Millisecond),
            ("ts_us", ManifestTimeUnit::Microsecond),
            ("ts_ns", ManifestTimeUnit::Nanosecond),
        ] {
            let col = mf.columns.iter().find(|c| c.name == name).unwrap();
            let prov = col.stats_provenance.unwrap();
            assert!(prov.complete_row_groups);
            assert!(prov.exact_min_max);
            assert_eq!(prov.timestamp_unit, Some(expected_unit));
        }

        // INT96 physical type records Nanosecond unit and forces exact_min_max = false.
        let int96_schema =
            Arc::new(parse_message_type("message m { REQUIRED INT96 ts; }").unwrap());
        let mut bytes = Vec::new();
        let mut writer = SerializedFileWriter::new(
            &mut bytes,
            int96_schema,
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();
        let mut rg = writer.next_row_group().unwrap();
        let mut col_writer = rg.next_column().unwrap().unwrap();
        let mut v = Int96::new();
        v.set_data(0, 0, 2_440_588); // 1970-01-01T00:00:00Z
        col_writer
            .typed::<Int96Type>()
            .write_batch(&[v], None, None)
            .unwrap();
        col_writer.close().unwrap();
        rg.close().unwrap();
        let int96_meta = writer.close().unwrap();
        let int96_mf = create_from_parquet_metadata("int96.parquet".to_owned(), 256, &int96_meta);
        let ts_col = int96_mf.columns.iter().find(|c| c.name == "ts").unwrap();
        let prov = ts_col.stats_provenance.unwrap();
        assert_eq!(prov.timestamp_unit, Some(ManifestTimeUnit::Nanosecond));
        assert!(!prov.exact_min_max);
        assert!(
            ts_col
                .certified_min_max_as_scalar(&DataType::Timestamp(TimeUnit::Millisecond, None))
                .is_none()
        );
    }
}

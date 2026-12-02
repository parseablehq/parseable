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

//! Validated small-file bodies with sharded LRU storage, bound parsed
//! `ParquetMetaData`, and `LocalImmutable` fast-path support.
//!
//! Remote requests validate before serving bytes (unless `trust_immutable` is
//! enabled), so remote overwrites and deletes are visible without a TTL.
//! Published local Parquet files (`LocalImmutable`) bypass `LocalFileSystem`'s
//! chunked stream with single-shot blocking reads, bound footer metadata,
//! `stat`-based `(dev, ino, size, mtime_ns)` or in-process invalidation, and
//! per-reader inode-pinned FD fallback for oversized files. Cache scope
//! identifies the configured provider across per-query runtime instances.
use bytes::Bytes;
use datafusion::{
    datasource::{
        listing::PartitionedFile,
        physical_plan::parquet::{
            DefaultParquetFileReaderFactory, ParquetFileMetrics, ParquetFileReaderFactory,
        },
    },
    physical_plan::metrics::ExecutionPlanMetricsSet,
};
use futures_util::{FutureExt, future::BoxFuture};
use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt, path::Path};
use once_cell::sync::OnceCell as SyncOnceCell;
use parquet::{
    arrow::{arrow_reader::ArrowReaderOptions, async_reader::AsyncFileReader},
    errors::{ParquetError, Result},
    file::{
        metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader},
        reader::{ChunkReader, Length},
    },
};
use rustc_hash::FxHashMap;
use std::{
    collections::HashMap,
    io::{self, Read},
    ops::Range,
    path::{Component, Path as FsPath, PathBuf},
    sync::{
        Arc, LazyLock, Mutex, Once, PoisonError,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

const MAX_FILE: u64 = 256 * 1024;
/// Default maximum single-file size cached in memory for immutable local
/// Parquet files (2 MiB). Larger files degrade to a per-reader inode-pinned FD.
#[allow(dead_code)]
pub(super) const DEFAULT_LOCAL_MAX_FILE: u64 = 2 * 1024 * 1024;
/// Default process-wide small-file cache budget (`P_SMALL_FILE_CACHE_SIZE`).
#[allow(dead_code)]
pub(super) const DEFAULT_SMALL_FILE_CACHE_SIZE: usize = 64 * 1024 * 1024;
#[cfg(test)]
const MAX_BYTES: usize = 64 * 1024 * 1024;
const MAX_ENTRIES: usize = 4096;
const SHARDS: usize = 16;
const LOCAL_PATH_EPOCH_STRIPES: usize = 64;

/// Coalescing parameters for per-reader pinned local FD `get_byte_ranges`.
const PINNED_COALESCE_GAP: u64 = 8 * 1024;
const PINNED_MAX_COALESCE_SPAN: u64 = 4 * 1024 * 1024;
/// Upper bound on simultaneously open per-reader pinned local FDs across
/// concurrent scans, keeping `RLIMIT_NOFILE` headroom deterministic.
const MAX_CONCURRENT_PINNED_FDS: usize = 256;

static PINNED_FD_SEMAPHORE: LazyLock<Arc<tokio::sync::Semaphore>> =
    LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_PINNED_FDS)));

/// Validation strategy for published immutable local Parquet files.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LocalValidationMode {
    /// Standalone single-writer mode (`Mode::All`): `LocalFS` / `HotTier`
    /// synchronously invalidate cached paths on put/delete/prefix-delete; warm
    /// hits verify `bytes.len() as u64 == planned_size` with 0 syscalls.
    InProcessInvalidation,
    /// Multi-process / external-writer safe: a single `std::fs::metadata`
    /// (`stat`) verifies `(dev, ino, size, mtime_sec, mtime_nsec)` — omitting
    /// `ctime` so staging hard-link lease link/unlink never thrashes the cache.
    Stat,
}

/// Cache policy for Parquet scans, separating remote stores, immutable local
/// published files, and ephemeral staging leases.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ParquetCachePolicy {
    /// Ephemeral staging leases (`.query-parquet-*/N.lease`) or cache disabled.
    Bypass,
    /// Cloud object stores (`s3://`, `gs://`, `az://`): `MAX_FILE = 256 KiB`,
    /// ETag / `trust_immutable` validation.
    Remote { scope: usize, budget: usize },
    /// Published `LocalFS` or `HotTier` Parquet files: caches files up to
    /// `max_file_bytes` (recommended `min(DEFAULT_LOCAL_MAX_FILE, budget / 8)`)
    /// and uses a per-reader inode-pinned FD for larger files.
    LocalImmutable {
        scope: usize,
        budget: usize,
        max_file_bytes: u64,
        validate: LocalValidationMode,
    },
}

#[allow(dead_code)]
impl ParquetCachePolicy {
    /// Constructs a `LocalImmutable` policy with `max_file_bytes` clamped to
    /// `min(DEFAULT_LOCAL_MAX_FILE, budget / 8)`.
    pub(super) fn local_immutable(
        scope: usize,
        budget: usize,
        validate: LocalValidationMode,
    ) -> Self {
        Self::LocalImmutable {
            scope,
            budget,
            max_file_bytes: DEFAULT_LOCAL_MAX_FILE.min((budget / 8) as u64),
            validate,
        }
    }
}

/// Resolves the effective small-file cache budget coupled with
/// `P_QUERY_MEMORY_LIMIT` and the host/cgroup effective memory limit.
///
/// When the user did not explicitly override `P_SMALL_FILE_CACHE_SIZE`, the
/// default budget is clamped to `min(configured, effective_headroom / 4)` where
/// `effective_headroom = effective_memory_limit_bytes.saturating_sub(query_pool_bytes)`.
/// Explicit overrides (`explicitly_configured == true`) and `configured == 0`
/// are honored verbatim.
#[allow(dead_code)]
pub(super) fn resolve_small_file_cache_budget(
    configured: usize,
    explicitly_configured: bool,
    query_memory_pool_size: Option<usize>,
    mode: crate::option::Mode,
    effective_memory_limit_bytes: u64,
) -> usize {
    if configured == 0 || explicitly_configured {
        return configured;
    }
    let (pool_base, fraction) = super::resolve_query_memory_pool(
        query_memory_pool_size,
        mode,
        effective_memory_limit_bytes,
    );
    let query_pool_bytes = ((pool_base as f64) * fraction).clamp(0.0, usize::MAX as f64) as usize;
    let effective_limit = usize::try_from(effective_memory_limit_bytes).unwrap_or(usize::MAX);
    let headroom = effective_limit.saturating_sub(query_pool_bytes);
    configured.min(headroom / 4)
}

/// Convenience wrapper reading `effective_memory_limit_bytes()` and detecting
/// whether `P_SMALL_FILE_CACHE_SIZE` was explicitly overridden.
#[allow(dead_code)]
pub(super) fn effective_small_file_cache_budget(
    configured: usize,
    query_memory_pool_size: Option<usize>,
    mode: crate::option::Mode,
) -> usize {
    let explicitly_configured = configured != DEFAULT_SMALL_FILE_CACHE_SIZE
        || std::env::var_os("P_SMALL_FILE_CACHE_SIZE").is_some();
    let effective_limit = crate::handlers::http::resource_check::effective_memory_limit_bytes();
    resolve_small_file_cache_budget(
        configured,
        explicitly_configured,
        query_memory_pool_size,
        mode,
        effective_limit,
    )
}

/// Stat fingerprint for immutable published local Parquet files.
///
/// Deliberately omits `ctime` and `nlink`: published LocalFS Parquet files
/// share an inode with the staged file and active query staging hard-link
/// leases, so every lease link/unlink bumps `ctime` without mutating content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LocalFileFingerprint {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    size: u64,
    #[cfg(unix)]
    mtime_sec: i64,
    #[cfg(unix)]
    mtime_nsec: i64,
    #[cfg(not(unix))]
    modified: Option<std::time::SystemTime>,
}

impl LocalFileFingerprint {
    fn from_metadata(meta: &std::fs::Metadata) -> Option<Self> {
        if !meta.is_file() {
            return None;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Some(Self {
                dev: meta.dev(),
                ino: meta.ino(),
                size: meta.len(),
                mtime_sec: meta.mtime(),
                mtime_nsec: meta.mtime_nsec(),
            })
        }
        #[cfg(not(unix))]
        {
            Some(Self {
                size: meta.len(),
                modified: meta.modified().ok(),
            })
        }
    }
}

/// Cached immutable file body paired with its permanently bound parsed
/// `ParquetMetaData` (always decoded with `PageIndexPolicy::Optional` so warm
/// queries with or without page indexes hit with 0 Thrift parses and 0 clones).
#[derive(Debug)]
struct CachedBody {
    bytes: Bytes,
    etag: Option<String>,
    local_path: Option<PathBuf>,
    local_fp: Option<LocalFileFingerprint>,
    metadata: SyncOnceCell<Arc<ParquetMetaData>>,
    metadata_charged: AtomicUsize,
    #[cfg(test)]
    parse_count: AtomicUsize,
}

impl CachedBody {
    fn new_remote(bytes: Bytes, etag: Option<String>) -> Self {
        Self {
            bytes,
            etag,
            local_path: None,
            local_fp: None,
            metadata: SyncOnceCell::new(),
            metadata_charged: AtomicUsize::new(0),
            #[cfg(test)]
            parse_count: AtomicUsize::new(0),
        }
    }

    fn new_local(
        bytes: Bytes,
        local_path: PathBuf,
        local_fp: Option<LocalFileFingerprint>,
    ) -> Self {
        Self {
            bytes,
            etag: None,
            local_path: Some(local_path),
            local_fp,
            metadata: SyncOnceCell::new(),
            metadata_charged: AtomicUsize::new(0),
            #[cfg(test)]
            parse_count: AtomicUsize::new(0),
        }
    }

    fn total_weight(&self) -> usize {
        self.bytes
            .len()
            .saturating_add(self.metadata_charged.load(Ordering::Acquire))
    }

    fn sync_metadata_charge(&self) -> usize {
        let total_meta = self.metadata.get().map_or(0, |m| m.memory_size());
        let mut delta = 0usize;
        let _ = self
            .metadata_charged
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |prev| {
                if total_meta > prev {
                    delta = total_meta - prev;
                    Some(total_meta)
                } else {
                    delta = 0;
                    None
                }
            });
        delta
    }

    fn get_or_parse_metadata(
        &self,
        options: Option<&ArrowReaderOptions>,
    ) -> Result<(Arc<ParquetMetaData>, usize)> {
        if !can_cache_metadata(options) {
            let parsed = ParquetMetaDataReader::new()
                .with_arrow_reader_options(options)
                .parse_and_finish(&self.bytes)?;
            #[cfg(test)]
            self.parse_count.fetch_add(1, Ordering::Relaxed);
            return Ok((Arc::new(parsed), 0));
        }

        let column_policy = options.map_or(PageIndexPolicy::Skip, |o| o.column_index_policy());
        let offset_policy = options.map_or(PageIndexPolicy::Skip, |o| o.offset_index_policy());

        // Always populate the bound metadata with `PageIndexPolicy::Optional`
        // (ignoring `Skip` on miss) because `self.bytes` is already in RAM
        // (0 extra I/O) and DataFusion's `load_page_index` can then short-circuit
        // with 0 syscalls, 0 parses, and 0 clones on warm queries.
        let meta = self.metadata.get_or_try_init(|| {
            let parsed = ParquetMetaDataReader::new()
                .with_arrow_reader_options(options)
                .with_column_index_policy(PageIndexPolicy::Optional)
                .with_offset_index_policy(PageIndexPolicy::Optional)
                .parse_and_finish(&self.bytes)?;
            #[cfg(test)]
            self.parse_count.fetch_add(1, Ordering::Relaxed);
            Ok::<_, ParquetError>(Arc::new(parsed))
        })?;
        let delta = self.sync_metadata_charge();

        let col_ok = column_policy != PageIndexPolicy::Required || meta.column_index().is_some();
        let off_ok = offset_policy != PageIndexPolicy::Required || meta.offset_index().is_some();
        if col_ok && off_ok {
            return Ok((Arc::clone(meta), delta));
        }
        // Required index absent in file: let ParquetMetaDataReader emit its exact error.
        let parsed = ParquetMetaDataReader::new()
            .with_arrow_reader_options(options)
            .parse_and_finish(&self.bytes)?;
        #[cfg(test)]
        self.parse_count.fetch_add(1, Ordering::Relaxed);
        Ok((Arc::new(parsed), delta))
    }
}

fn can_cache_metadata(options: Option<&ArrowReaderOptions>) -> bool {
    let Some(options) = options else {
        return true;
    };
    let meta = options.metadata_options();
    meta.schema().is_none()
        && meta.encoding_stats_as_mask()
        && !meta.skip_column_stats(0)
        && !meta.skip_encoding_stats(0)
        && !meta.skip_size_stats(0)
}

type Key = (usize, Path);

#[derive(Debug)]
struct SlabNode {
    key: Key,
    body: Arc<CachedBody>,
    charged_bytes: usize,
    prev: Option<usize>,
    next: Option<usize>,
}

/// O(1) slab-indexed doubly-linked LRU shard: hits re-link integer indices
/// in place with zero `HashMap::remove`, zero `Path` clones, and zero `String`
/// allocations.
#[derive(Debug, Default)]
struct CacheShard {
    index: FxHashMap<Key, usize>,
    nodes: Vec<Option<SlabNode>>,
    free: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
    bytes: usize,
    len: usize,
}

impl CacheShard {
    fn move_to_tail(&mut self, idx: usize) {
        if self.tail == Some(idx) {
            return;
        }
        let (prev, next) = {
            let node = self.nodes[idx].as_ref().expect("live slab node");
            (node.prev, node.next)
        };
        if let Some(p) = prev {
            self.nodes[p].as_mut().expect("live prev node").next = next;
        } else {
            self.head = next;
        }
        if let Some(n) = next {
            self.nodes[n].as_mut().expect("live next node").prev = prev;
        } else {
            self.tail = prev;
        }
        let old_tail = self.tail;
        if let Some(t) = old_tail {
            self.nodes[t].as_mut().expect("live tail node").next = Some(idx);
        } else {
            self.head = Some(idx);
        }
        let node = self.nodes[idx].as_mut().expect("live slab node");
        node.prev = old_tail;
        node.next = None;
        self.tail = Some(idx);
    }

    fn get(&mut self, key: &Key) -> Option<Arc<CachedBody>> {
        let &idx = self.index.get(key)?;
        self.move_to_tail(idx);
        Some(Arc::clone(
            &self.nodes[idx].as_ref().expect("live slab node").body,
        ))
    }

    fn remove_idx(&mut self, idx: usize) -> (Arc<CachedBody>, usize) {
        let node = self.nodes[idx].take().expect("live slab node");
        if let Some(p) = node.prev {
            self.nodes[p].as_mut().expect("live prev node").next = node.next;
        } else {
            self.head = node.next;
        }
        if let Some(n) = node.next {
            self.nodes[n].as_mut().expect("live next node").prev = node.prev;
        } else {
            self.tail = node.prev;
        }
        self.index.remove(&node.key);
        self.free.push(idx);
        self.bytes -= node.charged_bytes;
        self.len -= 1;
        (node.body, node.charged_bytes)
    }

    fn remove(&mut self, key: &Key) -> Option<(Arc<CachedBody>, usize)> {
        let &idx = self.index.get(key)?;
        Some(self.remove_idx(idx))
    }

    fn pop_lru(&mut self) -> Option<usize> {
        let head = self.head?;
        let (_, freed) = self.remove_idx(head);
        Some(freed)
    }

    fn insert(
        &mut self,
        key: Key,
        body: Arc<CachedBody>,
        weight: usize,
        budget: usize,
        max_entries: usize,
    ) -> (usize, usize, usize, bool) {
        let mut removed_bytes = 0usize;
        let mut removed_entries = 0usize;
        if let Some((_, old_bytes)) = self.remove(&key) {
            removed_bytes += old_bytes;
            removed_entries += 1;
        }
        // S6c: `budget == 0` must never admit entries, including 0-byte bodies.
        if budget == 0 || max_entries == 0 || weight > budget {
            return (0, removed_bytes, removed_entries, false);
        }
        while (self.bytes + weight > budget || self.len >= max_entries) && self.head.is_some() {
            removed_bytes += self.pop_lru().expect("nonempty shard");
            removed_entries += 1;
        }
        let idx = if let Some(slot) = self.free.pop() {
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(None);
            slot
        };
        let old_tail = self.tail;
        if let Some(t) = old_tail {
            self.nodes[t].as_mut().expect("live tail node").next = Some(idx);
        } else {
            self.head = Some(idx);
        }
        self.nodes[idx] = Some(SlabNode {
            key: key.clone(),
            body,
            charged_bytes: weight,
            prev: old_tail,
            next: None,
        });
        self.tail = Some(idx);
        self.index.insert(key, idx);
        self.bytes += weight;
        self.len += 1;
        (weight, removed_bytes, removed_entries, true)
    }

    fn remove_matching(&mut self, mut predicate: impl FnMut(&SlabNode) -> bool) -> (usize, usize) {
        let mut to_remove = Vec::new();
        for (&_, &idx) in &self.index {
            if let Some(node) = self.nodes[idx].as_ref()
                && predicate(node)
            {
                to_remove.push(idx);
            }
        }
        let mut freed_bytes = 0usize;
        let removed_entries = to_remove.len();
        for idx in to_remove {
            let (_, freed) = self.remove_idx(idx);
            freed_bytes += freed;
        }
        (freed_bytes, removed_entries)
    }

    fn clear(&mut self) -> (usize, usize) {
        let freed = self.bytes;
        let removed = self.len;
        self.index.clear();
        self.nodes.clear();
        self.free.clear();
        self.head = None;
        self.tail = None;
        self.bytes = 0;
        self.len = 0;
        (freed, removed)
    }
}

fn shard_index(scope: usize, path: &Path) -> usize {
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    hasher.update(&(scope as u64).to_le_bytes());
    hasher.update(path.as_ref().as_bytes());
    (hasher.digest() as usize) & (SHARDS - 1)
}

fn local_path_stripe(path: &FsPath) -> usize {
    (xxhash_rust::xxh3::xxh3_64(path.as_os_str().as_encoded_bytes()) as usize)
        & (LOCAL_PATH_EPOCH_STRIPES - 1)
}

#[derive(Clone, Copy, Debug)]
struct LocalInsertEpoch {
    stripe: usize,
    path_epoch: u64,
    prefix_epoch: u64,
}

const RECENT_PREFIX_INVALIDATIONS: usize = 32;

#[derive(Debug)]
struct ShardedCache {
    shards: [Mutex<CacheShard>; SHARDS],
    total_bytes: AtomicUsize,
    total_entries: AtomicUsize,
    /// Monotonically incremented before remote invalidations or global clears.
    remote_epoch: AtomicU64,
    /// Monotonically incremented before directory-prefix invalidations or clears.
    prefix_epoch: AtomicU64,
    /// Striped per-path invalidation counters so single-file `.parquet` writes
    /// do not stall unrelated concurrent local cold fills.
    local_path_epochs: [AtomicU64; LOCAL_PATH_EPOCH_STRIPES],
    /// Recent `(epoch, Option<PathBuf>)` prefix invalidations (`None` = global
    /// clear or scope-prefix invalidation). Consulted only on the rare slow
    /// path when `prefix_epoch` changed during a local cold read so unrelated
    /// retention deletes never discard valid cold fills for other directories.
    recent_prefix_invalidations: Mutex<std::collections::VecDeque<(u64, Option<PathBuf>)>>,
}

impl Default for ShardedCache {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardedCache {
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(CacheShard::default())),
            total_bytes: AtomicUsize::new(0),
            total_entries: AtomicUsize::new(0),
            remote_epoch: AtomicU64::new(0),
            prefix_epoch: AtomicU64::new(0),
            local_path_epochs: std::array::from_fn(|_| AtomicU64::new(0)),
            recent_prefix_invalidations: Mutex::new(std::collections::VecDeque::with_capacity(
                RECENT_PREFIX_INVALIDATIONS,
            )),
        }
    }

    fn record_prefix_invalidation(&self, prefix: Option<PathBuf>) -> u64 {
        let mut recent = self
            .recent_prefix_invalidations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let new_epoch = self.prefix_epoch.fetch_add(1, Ordering::SeqCst) + 1;
        if recent.len() >= RECENT_PREFIX_INVALIDATIONS {
            recent.pop_front();
        }
        recent.push_back((new_epoch, prefix));
        new_epoch
    }

    fn local_prefix_invalidated_since(&self, fs_path: &FsPath, expected_prefix_epoch: u64) -> bool {
        let current = self.prefix_epoch.load(Ordering::Acquire);
        if current == expected_prefix_epoch {
            return false;
        }
        let recent = self
            .recent_prefix_invalidations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let current = self.prefix_epoch.load(Ordering::Acquire);
        if current == expected_prefix_epoch {
            return false;
        }
        // If the ring wrapped past `expected_prefix_epoch`, fail closed.
        let Some(&(oldest_epoch, _)) = recent.front() else {
            return true;
        };
        if oldest_epoch > expected_prefix_epoch + 1 {
            return true;
        }
        for (epoch, prefix) in recent.iter() {
            if *epoch <= expected_prefix_epoch {
                continue;
            }
            match prefix {
                None => return true,
                Some(dir) if fs_path.starts_with(dir) => return true,
                Some(_) => {}
            }
        }
        false
    }

    fn epoch(&self) -> u64 {
        self.remote_epoch.load(Ordering::Acquire)
    }

    fn local_epoch_for(&self, cleaned_path: &FsPath) -> LocalInsertEpoch {
        let stripe = local_path_stripe(cleaned_path);
        LocalInsertEpoch {
            stripe,
            path_epoch: self.local_path_epochs[stripe].load(Ordering::Acquire),
            prefix_epoch: self.prefix_epoch.load(Ordering::Acquire),
        }
    }

    fn lock_shard(&self, idx: usize) -> std::sync::MutexGuard<'_, CacheShard> {
        self.shards[idx]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn get(&self, scope: usize, path: &Path) -> Option<Arc<CachedBody>> {
        let idx = shard_index(scope, path);
        let key = (scope, path.clone());
        let mut shard = self.lock_shard(idx);
        shard.get(&key)
    }

    fn remove(&self, scope: usize, path: &Path) -> Option<Arc<CachedBody>> {
        let idx = shard_index(scope, path);
        let key = (scope, path.clone());
        let mut shard = self.lock_shard(idx);
        let (body, freed) = shard.remove(&key)?;
        self.total_bytes.fetch_sub(freed, Ordering::AcqRel);
        self.total_entries.fetch_sub(1, Ordering::AcqRel);
        Some(body)
    }

    fn insert_with_epoch(
        &self,
        scope: usize,
        path: Path,
        body: Arc<CachedBody>,
        budget: usize,
        expected_epoch: Option<u64>,
    ) -> bool {
        self.insert_checked(scope, path, body, budget, || {
            expected_epoch
                .is_none_or(|expected| self.remote_epoch.load(Ordering::Acquire) == expected)
        })
    }

    fn insert_local_with_epoch(
        &self,
        scope: usize,
        path: Path,
        body: Arc<CachedBody>,
        budget: usize,
        expected: LocalInsertEpoch,
    ) -> bool {
        let local_path = body.local_path.clone();
        self.insert_checked(scope, path, body, budget, || {
            if self.local_path_epochs[expected.stripe].load(Ordering::Acquire)
                != expected.path_epoch
            {
                return false;
            }
            match local_path.as_deref() {
                Some(fs_path) => {
                    !self.local_prefix_invalidated_since(fs_path, expected.prefix_epoch)
                }
                None => self.prefix_epoch.load(Ordering::Acquire) == expected.prefix_epoch,
            }
        })
    }

    fn insert_checked(
        &self,
        scope: usize,
        path: Path,
        body: Arc<CachedBody>,
        budget: usize,
        epoch_ok: impl FnOnce() -> bool,
    ) -> bool {
        let idx = shard_index(scope, &path);
        let weight = body.total_weight();
        let inserted = {
            let mut shard = self.lock_shard(idx);
            if !epoch_ok() {
                return false;
            }
            if budget == 0 || weight > budget {
                if let Some((_, freed)) = shard.remove(&(scope, path)) {
                    self.total_bytes.fetch_sub(freed, Ordering::AcqRel);
                    self.total_entries.fetch_sub(1, Ordering::AcqRel);
                }
                return false;
            }
            let shard_soft_cap = (budget / SHARDS).max(weight);
            let (added, removed, removed_entries, inserted) =
                shard.insert((scope, path), body, weight, shard_soft_cap, MAX_ENTRIES);
            if added > 0 {
                self.total_bytes.fetch_add(added, Ordering::AcqRel);
            }
            if removed > 0 {
                self.total_bytes.fetch_sub(removed, Ordering::AcqRel);
            }
            if inserted {
                self.total_entries.fetch_add(1, Ordering::AcqRel);
            }
            if removed_entries > 0 {
                self.total_entries
                    .fetch_sub(removed_entries, Ordering::AcqRel);
            }
            inserted
        };
        if inserted {
            self.evict_global_overflow(idx, budget, MAX_ENTRIES);
        }
        inserted
    }

    fn charge_metadata(
        &self,
        scope: usize,
        path: &Path,
        body: &Arc<CachedBody>,
        delta: usize,
        budget: usize,
    ) {
        if delta == 0 {
            return;
        }
        let idx = shard_index(scope, path);
        let key = (scope, path.clone());
        let charged = {
            let mut shard = self.lock_shard(idx);
            let Some(&slot_idx) = shard.index.get(&key) else {
                return;
            };
            let matches = shard.nodes[slot_idx]
                .as_ref()
                .is_some_and(|node| Arc::ptr_eq(&node.body, body));
            if !matches {
                return;
            }
            let node = shard.nodes[slot_idx].as_mut().expect("live slab node");
            node.charged_bytes = node.charged_bytes.saturating_add(delta);
            shard.bytes = shard.bytes.saturating_add(delta);
            self.total_bytes.fetch_add(delta, Ordering::AcqRel);
            true
        };
        if charged {
            self.evict_global_overflow(idx, budget, MAX_ENTRIES);
        }
    }

    fn evict_global_overflow(&self, origin_shard: usize, budget: usize, max_entries: usize) {
        while self.total_bytes.load(Ordering::Acquire) > budget
            || self.total_entries.load(Ordering::Acquire) > max_entries
        {
            let mut evicted_any = false;
            // Visit other shards first, then origin_shard last so the freshly
            // inserted entry is evicted only if it alone exceeds budget.
            for offset in 1..=SHARDS {
                if self.total_bytes.load(Ordering::Acquire) <= budget
                    && self.total_entries.load(Ordering::Acquire) <= max_entries
                {
                    return;
                }
                let idx = (origin_shard + offset) & (SHARDS - 1);
                let mut shard = self.lock_shard(idx);
                if let Some(freed) = shard.pop_lru() {
                    self.total_bytes.fetch_sub(freed, Ordering::AcqRel);
                    self.total_entries.fetch_sub(1, Ordering::AcqRel);
                    evicted_any = true;
                }
            }
            if !evicted_any {
                break;
            }
        }
    }

    fn invalidate_path(&self, scope: usize, path: &Path) -> usize {
        self.remote_epoch.fetch_add(1, Ordering::SeqCst);
        let idx = shard_index(scope, path);
        let key = (scope, path.clone());
        let mut shard = self.lock_shard(idx);
        let Some((_, freed)) = shard.remove(&key) else {
            return 0;
        };
        self.total_bytes.fetch_sub(freed, Ordering::AcqRel);
        self.total_entries.fetch_sub(1, Ordering::AcqRel);
        freed
    }

    fn invalidate_prefix(&self, scope: usize, prefix: &str) -> usize {
        self.remote_epoch.fetch_add(1, Ordering::SeqCst);
        self.record_prefix_invalidation(None);
        let mut total_freed = 0usize;
        for idx in 0..SHARDS {
            let mut shard = self.lock_shard(idx);
            let (freed, count) = shard.remove_matching(|node| {
                node.key.0 == scope && node.key.1.as_ref().starts_with(prefix)
            });
            if freed > 0 {
                self.total_bytes.fetch_sub(freed, Ordering::AcqRel);
            }
            if count > 0 {
                self.total_entries.fetch_sub(count, Ordering::AcqRel);
            }
            total_freed += freed;
        }
        total_freed
    }

    fn invalidate_local_path(&self, fs_path: &FsPath) -> usize {
        let cleaned = path_clean::clean(fs_path);
        // Non-Parquet metadata files (`.stream.json`, `manifest.json`, etc.)
        // are never stored in `small_file_cache`; skip shard locks and epoch bumps.
        if !is_cacheable_local_parquet_path(&cleaned) {
            return 0;
        }
        let stripe = local_path_stripe(&cleaned);
        self.local_path_epochs[stripe].fetch_add(1, Ordering::SeqCst);
        let mut total_freed = 0usize;
        for idx in 0..SHARDS {
            let mut shard = self.lock_shard(idx);
            let (freed, count) = shard.remove_matching(|node| {
                node.body
                    .local_path
                    .as_deref()
                    .is_some_and(|p| p == cleaned.as_path())
            });
            if freed > 0 {
                self.total_bytes.fetch_sub(freed, Ordering::AcqRel);
            }
            if count > 0 {
                self.total_entries.fetch_sub(count, Ordering::AcqRel);
            }
            total_freed += freed;
        }
        total_freed
    }

    fn invalidate_local_prefix(&self, fs_prefix: &FsPath) -> usize {
        let cleaned = path_clean::clean(fs_prefix);
        self.record_prefix_invalidation(Some(cleaned.clone()));
        let mut total_freed = 0usize;
        for idx in 0..SHARDS {
            let mut shard = self.lock_shard(idx);
            let (freed, count) = shard.remove_matching(|node| {
                node.body
                    .local_path
                    .as_deref()
                    .is_some_and(|p| p.starts_with(cleaned.as_path()))
            });
            if freed > 0 {
                self.total_bytes.fetch_sub(freed, Ordering::AcqRel);
            }
            if count > 0 {
                self.total_entries.fetch_sub(count, Ordering::AcqRel);
            }
            total_freed += freed;
        }
        total_freed
    }

    fn clear(&self) -> usize {
        self.remote_epoch.fetch_add(1, Ordering::SeqCst);
        self.record_prefix_invalidation(None);
        let mut total_freed = 0usize;
        for idx in 0..SHARDS {
            let mut shard = self.lock_shard(idx);
            let (freed, count) = shard.clear();
            if freed > 0 {
                self.total_bytes.fetch_sub(freed, Ordering::AcqRel);
            }
            if count > 0 {
                self.total_entries.fetch_sub(count, Ordering::AcqRel);
            }
            total_freed += freed;
        }
        total_freed
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.total_entries.load(Ordering::Acquire)
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[cfg(test)]
    fn bytes(&self) -> usize {
        self.total_bytes.load(Ordering::Acquire)
    }

    #[cfg(test)]
    fn contains_key(&self, scope: usize, path: &Path) -> bool {
        let idx = shard_index(scope, path);
        let shard = self.lock_shard(idx);
        shard.index.contains_key(&(scope, path.clone()))
    }
}

static CACHE: LazyLock<ShardedCache> = LazyLock::new(ShardedCache::new);
static LOCAL_INVALIDATION_HOOK_REGISTERED: Once = Once::new();

fn ensure_local_invalidation_hook_registered() {
    LOCAL_INVALIDATION_HOOK_REGISTERED.call_once(|| {
        crate::storage::FSConfig::register_local_cache_invalidator(|path, is_prefix| {
            if is_prefix {
                CACHE.invalidate_local_prefix(path);
            } else {
                CACHE.invalidate_local_path(path);
            }
        });
    });
}

/// Evicts all resident small-file cache entries (raw bodies and bound parsed
/// `ParquetMetaData`) across every shard under memory pressure and returns the
/// number of cached bytes released.
pub(crate) fn clear_cache() -> usize {
    CACHE.clear()
}

/// Invalidates a single `(scope, path)` cache entry and advances the
/// invalidation epoch.
#[allow(dead_code)]
pub(super) fn invalidate_path(scope: usize, path: &Path) -> usize {
    CACHE.invalidate_path(scope, path)
}

/// Invalidates all entries under `(scope, prefix)` across every shard and
/// advances the invalidation epoch.
#[allow(dead_code)]
pub(super) fn invalidate_prefix(scope: usize, prefix: &str) -> usize {
    CACHE.invalidate_prefix(scope, prefix)
}

/// Invalidates any local cached entry matching `path` across all scopes.
#[allow(dead_code)]
pub(super) fn invalidate_local_path(path: &FsPath) -> usize {
    CACHE.invalidate_local_path(path)
}

/// Invalidates all local cached entries under directory `prefix` across all
/// scopes.
#[allow(dead_code)]
pub(super) fn invalidate_local_prefix(prefix: &FsPath) -> usize {
    CACHE.invalidate_local_prefix(prefix)
}

/// Converts a `file://` namespace + `object_store::path::Path` into a cleaned
/// local filesystem path, rejecting any path traversal segments.
fn local_fs_path(namespace: &str, location: &Path) -> Option<PathBuf> {
    let url = url::Url::parse(namespace).ok()?;
    if url.scheme() != "file" {
        return None;
    }
    let mut path = url.to_file_path().ok()?;
    for part in location.parts() {
        let segment = part.as_ref();
        if segment.is_empty() || segment == "." || segment == ".." {
            return None;
        }
        path.push(segment);
    }
    let cleaned = path_clean::clean(path);
    if cleaned
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return None;
    }
    Some(cleaned)
}

/// Returns `true` only for published immutable local `.parquet` files,
/// excluding ephemeral staging leases (`.query-parquet-*/N.lease`) and
/// temporary upload files (`.parseable-upload-*.tmp`, `*.partial`).
fn is_cacheable_local_parquet_path(path: &FsPath) -> bool {
    let has_parquet_ext = path
        .extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"));
    if !has_parquet_ext {
        return false;
    }
    for component in path.components() {
        let Component::Normal(name) = component else {
            continue;
        };
        let Some(name) = name.to_str() else {
            continue;
        };
        if name.starts_with(".query-parquet-")
            || name.starts_with(".parseable-upload-")
            || name.ends_with(".lease")
            || name.ends_with(".tmp")
            || name.ends_with(".partial")
        {
            return false;
        }
    }
    true
}

#[cfg(test)]
async fn load(
    cache: &ShardedCache,
    scope: usize,
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    namespace: &str,
    budget: usize,
) -> object_store::Result<(u64, Option<Bytes>)> {
    load_trusting(cache, scope, store, path, namespace, budget, None)
        .await
        .map(|(size, body)| (size, body.map(|b| b.bytes.clone())))
}

/// With `trusted_size`, a resident body of exactly that size is served without
/// a conditional GET: manifest-listed Parquet data files are write-once, so
/// the size recorded at publication identifies the cached body. Any other
/// size falls back to revalidation.
async fn load_trusting(
    cache: &ShardedCache,
    scope: usize,
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    namespace: &str,
    budget: usize,
    trusted_size: Option<u64>,
) -> object_store::Result<(u64, Option<Arc<CachedBody>>)> {
    tracing::trace!(scope, path = %path, "CACHE_LOAD");
    let key = Path::from(format!("{namespace}{}", path.as_ref()));
    // Keep a private reference during validation; eviction cannot lose the body
    // needed for a 304. Do not hold any shard lock across network I/O.
    let old = cache.get(scope, &key);
    if let (Some(size), Some(body)) = (trusted_size, &old)
        && body.bytes.len() as u64 == size
    {
        return Ok((size, Some(Arc::clone(body))));
    }
    let epoch_before = cache.epoch();
    let response = store
        .get_opts(
            path,
            GetOptions {
                if_none_match: old.as_ref().and_then(|e| e.etag.clone()),
                range: Some(GetRange::Bounded(0..MAX_FILE + 1)),
                ..Default::default()
            },
        )
        .await;
    match response {
        Err(object_store::Error::NotModified { .. }) if old.is_some() => {
            let body = old.unwrap();
            Ok((body.bytes.len() as u64, Some(body)))
        }
        Ok(response) => {
            let size = response.meta.size;
            let etag = response.meta.e_tag.clone();
            if size > MAX_FILE {
                cache.remove(scope, &key);
                return Ok((size, None));
            }
            let bytes = match response.bytes().await {
                Ok(bytes) => bytes,
                Err(error) => {
                    cache.remove(scope, &key);
                    return Err(error);
                }
            };
            let strong_etag = etag.filter(|tag| !tag.starts_with("W/"));
            let body = Arc::new(CachedBody::new_remote(bytes, strong_etag.clone()));
            if strong_etag.is_some() {
                cache.insert_with_epoch(scope, key, Arc::clone(&body), budget, Some(epoch_before));
            } else {
                cache.remove(scope, &key);
            }
            Ok((size, Some(body)))
        }
        Err(error) if non_partial(&error) => {
            cache.remove(scope, &key);
            // HEAD obtains the current size without trusting a stale manifest.
            match store.head(path).await {
                Ok(meta) => Ok((meta.size, None)),
                Err(_) => Err(error),
            }
        }
        Err(error) => {
            cache.remove(scope, &key);
            Err(error)
        }
    }
}

enum LocalColdRead {
    Small {
        bytes: Bytes,
        fp: Option<LocalFileFingerprint>,
    },
    LargePinned {
        file: Arc<std::fs::File>,
        size: u64,
        fp: Option<LocalFileFingerprint>,
    },
}

enum LocalLoadResult {
    Cached(Arc<CachedBody>),
    LargePinned {
        file: Arc<std::fs::File>,
        size: u64,
        fp: Option<LocalFileFingerprint>,
    },
}

fn io_to_object_store_error(path: &Path, err: io::Error) -> object_store::Error {
    if err.kind() == io::ErrorKind::NotFound {
        object_store::Error::NotFound {
            path: path.to_string(),
            source: Box::new(err),
        }
    } else {
        object_store::Error::Generic {
            store: "local_immutable_cache",
            source: Box::new(err),
        }
    }
}

/// Loads an immutable published local Parquet file using a single blocking read
/// on cold miss (never `LocalFileSystem`'s 8 KiB chunked stream), validating
/// warm hits via either zero-syscall `InProcessInvalidation` or a single `stat`
/// comparing `(dev, ino, size, mtime_sec, mtime_nsec)`.
#[allow(clippy::too_many_arguments)]
async fn load_local_immutable(
    cache: &ShardedCache,
    scope: usize,
    path: &Path,
    fs_path: &FsPath,
    namespace: &str,
    budget: usize,
    max_file_bytes: u64,
    validate: LocalValidationMode,
    planned_size: u64,
) -> object_store::Result<LocalLoadResult> {
    ensure_local_invalidation_hook_registered();
    let key = Path::from(format!("{namespace}{}", path.as_ref()));
    let old = cache.get(scope, &key);
    if let Some(body) = old {
        match validate {
            LocalValidationMode::InProcessInvalidation => {
                if body.bytes.len() as u64 == planned_size {
                    return Ok(LocalLoadResult::Cached(body));
                }
            }
            LocalValidationMode::Stat => {
                let stat_path = fs_path.to_path_buf();
                let meta_res = tokio::task::spawn_blocking(move || std::fs::metadata(&stat_path))
                    .await
                    .map_err(|err| object_store::Error::Generic {
                        store: "local_immutable_cache",
                        source: Box::new(err),
                    })?;
                match meta_res {
                    Ok(meta) => {
                        let current_fp = LocalFileFingerprint::from_metadata(&meta);
                        if current_fp.is_some() && current_fp == body.local_fp {
                            return Ok(LocalLoadResult::Cached(body));
                        }
                    }
                    Err(err) => {
                        cache.remove(scope, &key);
                        return Err(io_to_object_store_error(path, err));
                    }
                }
            }
        }
    }

    let cleaned_fs_path = path_clean::clean(fs_path);
    let epoch_before = cache.local_epoch_for(&cleaned_fs_path);
    let read_path = cleaned_fs_path.clone();
    let cold = tokio::task::spawn_blocking(move || -> io::Result<LocalColdRead> {
        let mut file = std::fs::File::open(&read_path)?;
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "local parquet path is not a regular file",
            ));
        }
        let size = meta.len();
        let fp = LocalFileFingerprint::from_metadata(&meta);
        if size > max_file_bytes {
            return Ok(LocalColdRead::LargePinned {
                file: Arc::new(file),
                size,
                fp,
            });
        }
        let mut buf = Vec::with_capacity(size as usize);
        file.read_to_end(&mut buf)?;
        let actual_size = buf.len() as u64;
        // Close FD immediately on drop so unlinked retention files never pin disk blocks.
        drop(file);
        let fp = fp.map(|mut f| {
            f.size = actual_size;
            f
        });
        Ok(LocalColdRead::Small {
            bytes: Bytes::from(buf),
            fp,
        })
    })
    .await
    .map_err(|err| object_store::Error::Generic {
        store: "local_immutable_cache",
        source: Box::new(err),
    })?;

    match cold {
        Ok(LocalColdRead::LargePinned { file, size, fp }) => {
            cache.remove(scope, &key);
            Ok(LocalLoadResult::LargePinned { file, size, fp })
        }
        Ok(LocalColdRead::Small { bytes, fp }) => {
            let body = Arc::new(CachedBody::new_local(bytes, cleaned_fs_path, fp));
            if budget > 0 {
                cache.insert_local_with_epoch(scope, key, Arc::clone(&body), budget, epoch_before);
            }
            Ok(LocalLoadResult::Cached(body))
        }
        Err(err) => {
            cache.remove(scope, &key);
            Err(io_to_object_store_error(path, err))
        }
    }
}

fn pread_exact(file: &std::fs::File, offset: u64, len: usize) -> io::Result<Bytes> {
    if len == 0 {
        return Ok(Bytes::new());
    }
    let mut buf = vec![0u8; len];
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(&mut buf, offset)?;
    }
    #[cfg(not(unix))]
    {
        use std::io::Seek;
        let mut cloned = file.try_clone()?;
        cloned.seek(io::SeekFrom::Start(offset))?;
        cloned.read_exact(&mut buf)?;
    }
    Ok(Bytes::from(buf))
}

struct PreadFileChunkReader {
    file: Arc<std::fs::File>,
    len: u64,
}

impl Length for PreadFileChunkReader {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for PreadFileChunkReader {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> Result<Self::T> {
        let remaining = self
            .len
            .checked_sub(start)
            .ok_or_else(|| ParquetError::EOF("read start past EOF".into()))?;
        let length = usize::try_from(remaining)
            .map_err(|_| ParquetError::General("read length exceeds usize".into()))?;
        let bytes = self.get_bytes(start, length)?;
        Ok(bytes::Buf::reader(bytes))
    }

    fn get_bytes(&self, start: u64, length: usize) -> Result<Bytes> {
        let end = start
            .checked_add(length as u64)
            .ok_or_else(|| ParquetError::General("byte range overflow".into()))?;
        if end > self.len {
            return Err(ParquetError::EOF(format!(
                "Expected to read {length} bytes at {start}, file length is {}",
                self.len
            )));
        }
        pread_exact(&self.file, start, length).map_err(|e| ParquetError::External(Box::new(e)))
    }
}

/// Per-reader inode-pinned local FD reader for large (`> max_file_bytes`) or
/// capacity-overflow unranged local Parquet files. Executes 1 `openat`,
/// coalesced `pread64`s in a single blocking call per `get_byte_ranges`, and 1
/// `close` on `Drop` (never holding persistent FDs across queries).
struct PinnedLocalFileReader {
    // Field order matters: `file` is dropped (closing the OS FD) before
    // `_fd_permit` releases the concurrency slot.
    file: Arc<std::fs::File>,
    _fd_permit: Option<tokio::sync::OwnedSemaphorePermit>,
    len: u64,
    fp: Option<LocalFileFingerprint>,
    file_metrics: ParquetFileMetrics,
    cached_metadata: Option<Arc<ParquetMetaData>>,
}

impl PinnedLocalFileReader {
    async fn open(path: PathBuf, file_metrics: ParquetFileMetrics) -> Result<Self> {
        let permit = Arc::clone(&PINNED_FD_SEMAPHORE)
            .acquire_owned()
            .await
            .map_err(|e| ParquetError::External(Box::new(e)))?;
        let (file, len, fp) = tokio::task::spawn_blocking(move || -> io::Result<_> {
            let file = std::fs::File::open(&path)?;
            let meta = file.metadata()?;
            if !meta.is_file() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "local parquet path is not a regular file",
                ));
            }
            let len = meta.len();
            let fp = LocalFileFingerprint::from_metadata(&meta);
            Ok((Arc::new(file), len, fp))
        })
        .await
        .map_err(|e| ParquetError::External(Box::new(e)))?
        .map_err(|e| ParquetError::External(Box::new(e)))?;
        Ok(Self {
            file,
            _fd_permit: Some(permit),
            len,
            fp,
            file_metrics,
            cached_metadata: None,
        })
    }

    async fn from_open_file(
        file: Arc<std::fs::File>,
        len: u64,
        fp: Option<LocalFileFingerprint>,
        file_metrics: ParquetFileMetrics,
    ) -> Result<Self> {
        let permit = Arc::clone(&PINNED_FD_SEMAPHORE)
            .acquire_owned()
            .await
            .map_err(|e| ParquetError::External(Box::new(e)))?;
        Ok(Self {
            file,
            _fd_permit: Some(permit),
            len,
            fp,
            file_metrics,
            cached_metadata: None,
        })
    }

    async fn get_bytes(&mut self, range: Range<u64>) -> Result<Bytes> {
        if range.start > range.end || range.end > self.len {
            return Err(ParquetError::General("Invalid parquet byte range".into()));
        }
        let len = (range.end - range.start) as usize;
        self.file_metrics.bytes_scanned.add(len);
        if len == 0 {
            return Ok(Bytes::new());
        }
        let file = Arc::clone(&self.file);
        let start = range.start;
        tokio::task::spawn_blocking(move || pread_exact(&file, start, len))
            .await
            .map_err(|e| ParquetError::External(Box::new(e)))?
            .map_err(|e| ParquetError::External(Box::new(e)))
    }

    async fn get_byte_ranges(&mut self, ranges: Vec<Range<u64>>) -> Result<Vec<Bytes>> {
        if ranges.is_empty() {
            return Ok(Vec::new());
        }
        let mut total_bytes = 0usize;
        for range in &ranges {
            if range.start > range.end || range.end > self.len {
                return Err(ParquetError::General("Invalid parquet byte range".into()));
            }
            total_bytes = total_bytes.saturating_add((range.end - range.start) as usize);
        }
        self.file_metrics.bytes_scanned.add(total_bytes);
        let file = Arc::clone(&self.file);
        tokio::task::spawn_blocking(move || read_coalesced_ranges(&file, &ranges))
            .await
            .map_err(|e| ParquetError::External(Box::new(e)))?
            .map_err(|e| ParquetError::External(Box::new(e)))
    }

    async fn get_metadata(
        &mut self,
        options: Option<&ArrowReaderOptions>,
    ) -> Result<Arc<ParquetMetaData>> {
        if let Some(cached) = &self.cached_metadata
            && can_cache_metadata(options)
        {
            let col_policy = options.map_or(PageIndexPolicy::Skip, |o| o.column_index_policy());
            let off_policy = options.map_or(PageIndexPolicy::Skip, |o| o.offset_index_policy());
            let col_ok = col_policy == PageIndexPolicy::Skip || cached.column_index().is_some();
            let off_ok = off_policy == PageIndexPolicy::Skip || cached.offset_index().is_some();
            if col_ok && off_ok {
                return Ok(Arc::clone(cached));
            }
        }
        let file = Arc::clone(&self.file);
        let len = self.len;
        let opts = options.cloned();
        let meta = tokio::task::spawn_blocking(move || {
            let chunk_reader = PreadFileChunkReader { file, len };
            ParquetMetaDataReader::new()
                .with_arrow_reader_options(opts.as_ref())
                .parse_and_finish(&chunk_reader)
                .map(Arc::new)
        })
        .await
        .map_err(|e| ParquetError::External(Box::new(e)))??;
        if can_cache_metadata(options) {
            self.cached_metadata = Some(Arc::clone(&meta));
        }
        Ok(meta)
    }
}

fn read_coalesced_ranges(file: &std::fs::File, ranges: &[Range<u64>]) -> io::Result<Vec<Bytes>> {
    let mut indexed: Vec<(usize, Range<u64>)> = ranges.iter().cloned().enumerate().collect();
    indexed.sort_by_key(|(_, r)| (r.start, r.end));

    let mut out = vec![Bytes::new(); ranges.len()];
    let mut i = 0usize;
    while i < indexed.len() {
        if indexed[i].1.start == indexed[i].1.end {
            i += 1;
            continue;
        }
        let span_start = indexed[i].1.start;
        let mut span_end = indexed[i].1.end;
        let mut j = i + 1;
        while j < indexed.len() {
            let next = &indexed[j].1;
            if next.start == next.end {
                j += 1;
                continue;
            }
            let proposed_end = span_end.max(next.end);
            if next.start <= span_end.saturating_add(PINNED_COALESCE_GAP)
                && proposed_end.saturating_sub(span_start) <= PINNED_MAX_COALESCE_SPAN
            {
                span_end = proposed_end;
                j += 1;
            } else {
                break;
            }
        }
        let span_len = (span_end - span_start) as usize;
        let span_bytes = pread_exact(file, span_start, span_len)?;
        for (orig_idx, range) in &indexed[i..j] {
            if range.start < range.end {
                let rel_start = (range.start - span_start) as usize;
                let rel_end = (range.end - span_start) as usize;
                out[*orig_idx] = span_bytes.slice(rel_start..rel_end);
            }
        }
        i = j;
    }
    Ok(out)
}

fn non_partial(error: &object_store::Error) -> bool {
    use std::error::Error;
    // object_store 0.13's private GetResultError::NotPartial is exposed only
    // through Generic. Match its leaf message, never arbitrary wrapper text.
    if !matches!(error, object_store::Error::Generic { .. }) {
        return false;
    }
    let mut cause: &dyn Error = error;
    loop {
        if cause.source().is_none()
            && cause.to_string() == "Received non-partial response when range requested"
        {
            return true;
        }
        match cause.source() {
            Some(source) => cause = source,
            None => return false,
        }
    }
}

// Validated bodies live for the request, including concurrent opens and separate
// physical scans. Unlike the process LRU this map must not evict: a late decoder
// must see the same validation as its metadata reader. Dropping the request's
// plans releases these references; subsequent requests get a fresh view.
#[derive(Clone, Debug)]
enum ViewBody {
    Cached(Arc<CachedBody>),
    UncachedRemote,
    PinnedLocal,
}

type Loaded = std::result::Result<(u64, ViewBody), Arc<object_store::Error>>;

#[derive(Debug)]
pub(super) struct RequestView {
    files: Mutex<HashMap<Key, Arc<tokio::sync::OnceCell<Loaded>>>>,
    /// Pins `(dev, ino, size, mtime)` across sibling byte-range partitions when
    /// a local file degrades to `PinnedLocalFileReader`, preventing version
    /// mixing across concurrent `atomic_replace_parquet_from_file`.
    pinned_fingerprints: Mutex<HashMap<Key, LocalFileFingerprint>>,
    admission: Mutex<Admission>,
    trust_immutable: bool,
    capacity: &'static ViewCapacity,
}

// A view reserves what it may hold before it loads anything: the sizes the
// manifests record for the bodies it is admitted for, plus some slack, and
// never more than those bodies can be. A manifest can understate a body, so
// when the bodies loaded outgrow the reservation the difference is reserved
// as well, or the body is not kept (`RequestView::retain`). The reservation
// is therefore always at least what the view holds, without charging a tiny
// file as a maximal one. Reservations also cover bodies held by readers after
// their plans are dropped: every reader owns the view. No network operation
// waits for capacity.
const VIEW_BYTES_LIMIT: usize = 64 * 1024 * 1024;
/// Reserved with each admission on top of the sizes its manifests record.
const RESERVATION_SLACK: usize = 64 * 1024;
static VIEW_CAPACITY: ViewCapacity = ViewCapacity::new(VIEW_BYTES_LIMIT);

/// Bytes of small bodies the request views of this process may hold at once.
#[derive(Debug)]
struct ViewCapacity {
    used: AtomicUsize,
    limit: usize,
}
impl ViewCapacity {
    const fn new(limit: usize) -> Self {
        Self {
            used: AtomicUsize::new(0),
            limit,
        }
    }

    /// Takes `bytes` if they fit under the limit, and nothing otherwise.
    fn try_reserve(&self, bytes: usize) -> bool {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|total| *total <= self.limit)
            })
            .is_ok()
    }

    fn release(&self, bytes: usize) {
        self.used.fetch_sub(bytes, Ordering::AcqRel);
    }
}

/// Gives a view's reservation back when dropped, also while unwinding.
struct Reserved(&'static ViewCapacity, usize);
impl Drop for Reserved {
    fn drop(&mut self) {
        self.0.release(self.1);
    }
}

/// Bytes to reserve for `files` bodies not admitted before, whose manifests
/// record `predicted` bytes in total, capped at `files * max_file`.
fn reservation_for(files: usize, predicted: u128, max_file: u64) -> usize {
    let largest = files.saturating_mul(max_file as usize);
    let predicted = usize::try_from(predicted)
        .unwrap_or(usize::MAX)
        .saturating_add(RESERVATION_SLACK);
    largest.min(predicted)
}

#[cfg(test)]
fn reservation(files: usize, predicted: u128) -> usize {
    reservation_for(files, predicted, MAX_FILE)
}

#[derive(Debug, Default)]
struct Admission {
    predicted: u128,
    reserved: usize,
    // Bytes of the admitted bodies the view holds; at most `reserved`.
    held: usize,
    files: HashMap<Key, u64>,
}
impl Admission {
    /// Counts a loaded body of `bytes` bytes as held, calling `reserve` for
    /// what the bodies held then exceed the reservation by. Returns whether
    /// the body may be held: `false`, with nothing changed, when `reserve`
    /// refuses.
    fn hold(&mut self, bytes: usize, reserve: impl FnOnce(usize) -> bool) -> bool {
        let held = self.held.saturating_add(bytes);
        let missing = held.saturating_sub(self.reserved);
        if missing > 0 {
            if !reserve(missing) {
                return false;
            }
            self.reserved += missing;
        }
        self.held = held;
        true
    }
}
impl Default for RequestView {
    fn default() -> Self {
        Self::new(false)
    }
}
impl RequestView {
    pub(super) fn new(trust_immutable: bool) -> Self {
        Self::with_capacity(trust_immutable, &VIEW_CAPACITY)
    }

    fn with_capacity(trust_immutable: bool, capacity: &'static ViewCapacity) -> Self {
        Self {
            files: Mutex::default(),
            pinned_fingerprints: Mutex::default(),
            admission: Mutex::default(),
            trust_immutable,
            capacity,
        }
    }

    fn admit_with_max_file(&self, files: HashMap<Key, u64>, budget: usize, max_file: u64) -> bool {
        let mut admission = self
            .admission
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let new: Vec<_> = files
            .into_iter()
            .filter(|(key, _)| !admission.files.contains_key(key))
            .collect();
        let new_predicted = new.iter().map(|(_, size)| *size as u128).sum::<u128>();
        let predicted = admission.predicted + new_predicted;
        if predicted > budget as u128 || admission.files.len() + new.len() > MAX_ENTRIES {
            return false;
        }
        let reserve = reservation_for(new.len(), new_predicted, max_file);
        if !self.capacity.try_reserve(reserve) {
            return false;
        }
        admission.predicted = predicted;
        admission.reserved += reserve;
        admission.files.extend(new);
        true
    }

    #[cfg(test)]
    fn admit(&self, files: HashMap<Key, u64>, budget: usize) -> bool {
        self.admit_with_max_file(files, budget, MAX_FILE)
    }

    /// Whether the loaded body of `key`, of `bytes` bytes, may stay in this
    /// view until the request ends.
    ///
    /// Fix S1: EVERY retained body is accounted against `VIEW_CAPACITY` through
    /// `admission.hold`, never bypassing capacity for unadmitted keys.
    fn retain(&self, _key: &Key, bytes: usize) -> bool {
        let mut admission = self
            .admission
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        admission.hold(bytes, |missing| self.capacity.try_reserve(missing))
    }

    /// Records the first observed fingerprint for a ranged local file or
    /// checks that subsequent range partitions opened the identical inode.
    fn verify_or_pin_local_fp(&self, key: &Key, fp: LocalFileFingerprint) -> bool {
        let mut fps = self
            .pinned_fingerprints
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match fps.get(key) {
            Some(&existing) => existing == fp,
            None => {
                fps.insert(key.clone(), fp);
                true
            }
        }
    }
}
impl Drop for RequestView {
    fn drop(&mut self) {
        // A poisoned lock only records that a holder panicked. The reservation
        // behind it is still returned, exactly once, and only after the bodies
        // it covers are dropped: also if dropping them should unwind.
        let admission = self
            .admission
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        let _reserved = Reserved(self.capacity, std::mem::take(&mut admission.reserved));
        drop(std::mem::take(
            self.files.get_mut().unwrap_or_else(PoisonError::into_inner),
        ));
    }
}

// object_store::Error is not Clone. Reconstruct public classifications while
// retaining the original error and its source chain in the shared source.
fn shared_error(error: Arc<object_store::Error>) -> object_store::Error {
    use object_store::Error::*;
    match error.as_ref() {
        NotFound { path, .. } => NotFound {
            path: path.clone(),
            source: Box::new(error),
        },
        AlreadyExists { path, .. } => AlreadyExists {
            path: path.clone(),
            source: Box::new(error),
        },
        Precondition { path, .. } => Precondition {
            path: path.clone(),
            source: Box::new(error),
        },
        NotModified { path, .. } => NotModified {
            path: path.clone(),
            source: Box::new(error),
        },
        PermissionDenied { path, .. } => PermissionDenied {
            path: path.clone(),
            source: Box::new(error),
        },
        Unauthenticated { path, .. } => Unauthenticated {
            path: path.clone(),
            source: Box::new(error),
        },
        NotSupported { .. } => NotSupported {
            source: Box::new(error),
        },
        NotImplemented {
            operation,
            implementer,
        } => NotImplemented {
            operation: operation.clone(),
            implementer: implementer.clone(),
        },
        UnknownConfigurationKey { store, key } => UnknownConfigurationKey {
            store,
            key: key.clone(),
        },
        Generic { store, .. } => Generic {
            store,
            source: Box::new(error),
        },
        _ => Generic {
            store: "request small-file cache",
            source: Box::new(error),
        },
    }
}

#[cfg(test)]
async fn load_for_scan(
    view: &RequestView,
    scope: usize,
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    namespace: &str,
    budget: usize,
) -> object_store::Result<(u64, Option<Bytes>)> {
    load_planned(view, scope, store, path, namespace, budget, 0)
        .await
        .map(|(size, body)| match body {
            ViewBody::Cached(b) => (size, Some(b.bytes.clone())),
            ViewBody::UncachedRemote | ViewBody::PinnedLocal => (size, None),
        })
}

async fn load_planned(
    view: &RequestView,
    scope: usize,
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    namespace: &str,
    budget: usize,
    planned_size: u64,
) -> object_store::Result<(u64, ViewBody)> {
    let key = (scope, Path::from(format!("{namespace}{}", path.as_ref())));
    let cell = view
        .files
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(key.clone())
        .or_default()
        .clone();
    let trusted_size = view.trust_immutable.then_some(planned_size);
    cell.get_or_init(|| async {
        match load_trusting(&CACHE, scope, store, path, namespace, budget, trusted_size).await {
            Ok((size, Some(body))) => {
                if view.retain(&key, body.bytes.len()) {
                    Ok((size, ViewBody::Cached(body)))
                } else {
                    // Fail closed on mutable remote stores rather than falling
                    // back to unpinned path reads that could mix versions.
                    Err(Arc::new(object_store::Error::Generic {
                        store: "small_file_cache",
                        source: format!(
                            "small file {path} ({} bytes) exceeded request view reservation budget",
                            body.bytes.len()
                        )
                        .into(),
                    }))
                }
            }
            Ok((size, None)) => Ok((size, ViewBody::UncachedRemote)),
            Err(err) => Err(Arc::new(err)),
        }
    })
    .await
    .clone()
    .map_err(shared_error)
}

#[allow(clippy::too_many_arguments)]
async fn load_planned_local(
    view: &RequestView,
    scope: usize,
    path: &Path,
    fs_path: &FsPath,
    namespace: &str,
    budget: usize,
    max_file_bytes: u64,
    validate: LocalValidationMode,
    planned_size: u64,
    is_ranged: bool,
) -> object_store::Result<(
    u64,
    ViewBody,
    Option<(Arc<std::fs::File>, Option<LocalFileFingerprint>)>,
)> {
    let key = (scope, Path::from(format!("{namespace}{}", path.as_ref())));
    let cell = view
        .files
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(key.clone())
        .or_default()
        .clone();
    let mut open_large_fd: Option<(Arc<std::fs::File>, Option<LocalFileFingerprint>)> = None;
    let loaded = cell
        .get_or_init(|| async {
            match load_local_immutable(
                &CACHE,
                scope,
                path,
                fs_path,
                namespace,
                budget,
                max_file_bytes,
                validate,
                planned_size,
            )
            .await
            {
                Ok(LocalLoadResult::Cached(body)) => {
                    let size = body.bytes.len() as u64;
                    if view.retain(&key, body.bytes.len()) {
                        Ok((size, ViewBody::Cached(body)))
                    } else if is_ranged {
                        // Fail closed for ranged scans rather than letting
                        // sibling partitions reopen ranges across rename-replace.
                        Err(Arc::new(object_store::Error::Generic {
                            store: "small_file_cache",
                            source: format!(
                                "local ranged file {path} ({size} bytes) exceeded request view reservation budget"
                            )
                            .into(),
                        }))
                    } else {
                        // S2: unranged immutable local files degrade cleanly to
                        // a per-reader inode-pinned FD without failing the query.
                        Ok((size, ViewBody::PinnedLocal))
                    }
                }
                Ok(LocalLoadResult::LargePinned { file, size, fp }) => {
                    open_large_fd = Some((file, fp));
                    Ok((size, ViewBody::PinnedLocal))
                }
                Err(err) => Err(Arc::new(err)),
            }
        })
        .await
        .clone()
        .map_err(shared_error)?;
    Ok((loaded.0, loaded.1, open_large_fd))
}

/// Backwards-compatible entry point for remote small-file caching.
#[cfg(test)]
pub(super) fn install(
    plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    store: Arc<dyn ObjectStore>,
    scope: usize,
    budget: usize,
    enabled: bool,
    view: Arc<RequestView>,
) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
    let policy = if enabled && budget > 0 {
        ParquetCachePolicy::Remote { scope, budget }
    } else {
        ParquetCachePolicy::Bypass
    };
    install_with_policy(plan, store, policy, view)
}

/// Installs the small-file / `LocalImmutable` Parquet reader factory on a
/// `DataSourceExec` plan according to `policy`.
pub(super) fn install_with_policy(
    plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    store: Arc<dyn ObjectStore>,
    policy: ParquetCachePolicy,
    view: Arc<RequestView>,
) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
    use datafusion::datasource::{
        physical_plan::{FileScanConfigBuilder, ParquetSource},
        source::DataSourceExec,
    };

    let (mode, namespace, exec, conf, source) = match policy {
        ParquetCachePolicy::Bypass => return Ok(plan),
        ParquetCachePolicy::Remote { scope, budget } => {
            if budget == 0 {
                return Ok(plan);
            }
            let exec = plan
                .downcast_ref::<DataSourceExec>()
                .expect("ParquetFormat returns DataSourceExec");
            let (conf, source) = exec
                .downcast_to_file_source::<ParquetSource>()
                .expect("parquet source");
            let namespace = conf.object_store_url.to_string();
            let files = conf
                .file_groups
                .iter()
                .flat_map(|group| group.iter())
                .filter(|file| file.object_meta.size <= MAX_FILE)
                .map(|file| {
                    (
                        (
                            scope,
                            Path::from(format!("{namespace}{}", file.object_meta.location)),
                        ),
                        file.object_meta.size,
                    )
                })
                .collect();
            if !view.admit_with_max_file(files, budget, MAX_FILE) {
                return Ok(plan);
            }
            (
                ReaderMode::Remote { scope, budget },
                namespace,
                exec,
                conf,
                source,
            )
        }
        ParquetCachePolicy::LocalImmutable {
            scope,
            budget,
            max_file_bytes,
            validate,
        } => {
            ensure_local_invalidation_hook_registered();
            let exec = plan
                .downcast_ref::<DataSourceExec>()
                .expect("ParquetFormat returns DataSourceExec");
            let (conf, source) = exec
                .downcast_to_file_source::<ParquetSource>()
                .expect("parquet source");
            let namespace = conf.object_store_url.to_string();
            if !namespace.starts_with("file://") {
                return Ok(plan);
            }
            let effective_max_file = if budget == 0 {
                0
            } else {
                max_file_bytes.min(budget as u64)
            };
            let mut has_any_cacheable_local_file = false;
            let mut files = HashMap::new();
            for file in conf.file_groups.iter().flat_map(|group| group.iter()) {
                let Some(fs_path) = local_fs_path(&namespace, &file.object_meta.location) else {
                    continue;
                };
                if !is_cacheable_local_parquet_path(&fs_path) {
                    continue;
                }
                has_any_cacheable_local_file = true;
                if file.object_meta.size <= effective_max_file {
                    files.insert(
                        (
                            scope,
                            Path::from(format!("{namespace}{}", file.object_meta.location)),
                        ),
                        file.object_meta.size,
                    );
                }
            }
            // Never intercept scans consisting purely of ephemeral staging leases.
            if !has_any_cacheable_local_file {
                return Ok(plan);
            }
            let admitted_to_cache = budget > 0
                && !files.is_empty()
                && view.admit_with_max_file(files, budget, effective_max_file);
            (
                ReaderMode::LocalImmutable {
                    scope,
                    budget,
                    max_file_bytes: effective_max_file,
                    validate,
                    admitted_to_cache,
                },
                namespace,
                exec,
                conf,
                source,
            )
        }
    };

    let fallback = source
        .parquet_file_reader_factory()
        .cloned()
        .unwrap_or_else(|| Arc::new(DefaultParquetFileReaderFactory::new(store.clone())));
    let source =
        source
            .clone()
            .with_parquet_file_reader_factory(Arc::new(SmallFileReaderFactory {
                store,
                fallback,
                mode,
                namespace,
                view,
            }));
    Ok(Arc::new(
        exec.clone().with_data_source(Arc::new(
            FileScanConfigBuilder::from(conf.clone())
                .with_source(Arc::new(source))
                .build(),
        )),
    ))
}

#[derive(Clone, Copy, Debug)]
enum ReaderMode {
    Remote {
        scope: usize,
        budget: usize,
    },
    LocalImmutable {
        scope: usize,
        budget: usize,
        max_file_bytes: u64,
        validate: LocalValidationMode,
        admitted_to_cache: bool,
    },
}

#[derive(Debug)]
pub(super) struct SmallFileReaderFactory {
    view: Arc<RequestView>,
    mode: ReaderMode,
    namespace: String,
    pub store: Arc<dyn ObjectStore>,
    fallback: Arc<dyn ParquetFileReaderFactory>,
}
impl ParquetFileReaderFactory for SmallFileReaderFactory {
    fn create_reader(
        &self,
        partition: usize,
        file: PartitionedFile,
        hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> datafusion::common::Result<Box<dyn AsyncFileReader + Send>> {
        tracing::trace!(view = ?Arc::as_ptr(&self.view), partition, path = %file.object_meta.location, range = ?file.range, "CACHE_READER");
        let file_metrics =
            ParquetFileMetrics::new(partition, file.object_meta.location.as_ref(), metrics);
        // Construct fallback lazily so cached hits skip allocating fallback
        // readers and duplicate ParquetFileMetrics.
        Ok(Box::new(Reader {
            file_metrics,
            hint,
            view: self.view.clone(),
            store: self.store.clone(),
            mode: self.mode,
            namespace: self.namespace.clone(),
            planned_size: file.object_meta.size,
            file,
            partition,
            metrics: metrics.clone(),
            fallback: None,
            factory: self.fallback.clone(),
            initialized: false,
            body: None,
            pinned_local: None,
        }))
    }
}
struct Reader {
    planned_size: u64,
    hint: Option<usize>,
    view: Arc<RequestView>,
    file_metrics: ParquetFileMetrics,
    mode: ReaderMode,
    namespace: String,
    factory: Arc<dyn ParquetFileReaderFactory>,
    store: Arc<dyn ObjectStore>,
    file: PartitionedFile,
    partition: usize,
    metrics: ExecutionPlanMetricsSet,
    fallback: Option<Box<dyn AsyncFileReader + Send>>,
    initialized: bool,
    body: Option<Arc<CachedBody>>,
    pinned_local: Option<PinnedLocalFileReader>,
}
impl Drop for Reader {
    fn drop(&mut self) {
        // The view may be this reader's last reference. Release private body
        // ownership before its reservation can be returned by RequestView::drop.
        self.body = None;
        self.pinned_local = None;
    }
}
impl Reader {
    fn ensure_fallback(&mut self) -> Result<&mut Box<dyn AsyncFileReader + Send>> {
        if self.fallback.is_none() {
            let reader = self
                .factory
                .create_reader(self.partition, self.file.clone(), self.hint, &self.metrics)
                .map_err(|e| ParquetError::External(Box::new(e)))?;
            self.fallback = Some(reader);
        }
        Ok(self.fallback.as_mut().expect("fallback initialized"))
    }

    async fn open_pinned_local(
        &mut self,
        scope: usize,
        fs_path: PathBuf,
        preopened: Option<(Arc<std::fs::File>, u64, Option<LocalFileFingerprint>)>,
    ) -> Result<()> {
        let pinned = match preopened {
            Some((file, len, fp)) => {
                PinnedLocalFileReader::from_open_file(file, len, fp, self.file_metrics.clone())
                    .await?
            }
            None => PinnedLocalFileReader::open(fs_path, self.file_metrics.clone()).await?,
        };
        // S5 + P0: ranged scans must fail closed if size changed or a sibling
        // partition observed a different inode across rename-replace.
        if self.file.range.is_some() {
            if pinned.len != self.planned_size {
                return Err(ParquetError::General(
                    "Stale manifest: ranged parquet file size changed from planned size".into(),
                ));
            }
            let key = (
                scope,
                Path::from(format!(
                    "{}{}",
                    self.namespace, self.file.object_meta.location
                )),
            );
            if let Some(fp) = pinned.fp
                && !self.view.verify_or_pin_local_fp(&key, fp)
            {
                return Err(ParquetError::General(
                    "Stale manifest: ranged local parquet inode changed across partitions".into(),
                ));
            }
        }
        self.file.object_meta.size = pinned.len;
        self.pinned_local = Some(pinned);
        Ok(())
    }

    async fn init(&mut self) -> Result<()> {
        if self.initialized {
            return Ok(());
        }
        match self.mode {
            ReaderMode::Remote { scope, budget } => {
                if self.planned_size > MAX_FILE {
                    self.initialized = true;
                    return Ok(());
                }
                let (size, view_body) = load_planned(
                    &self.view,
                    scope,
                    &self.store,
                    &self.file.object_meta.location,
                    &self.namespace,
                    budget,
                    self.planned_size,
                )
                .await
                .map_err(|e| ParquetError::External(Box::new(e)))?;
                // Fix S5: fail closed on BOTH ranged growth and ranged shrink.
                if self.file.range.is_some() && size != self.planned_size {
                    return Err(ParquetError::General(
                        "Stale manifest: ranged parquet file size changed from planned size".into(),
                    ));
                }
                match view_body {
                    ViewBody::Cached(body) => {
                        self.body = Some(body);
                    }
                    ViewBody::UncachedRemote | ViewBody::PinnedLocal => {
                        self.file.object_meta.size = size;
                        self.fallback = Some(
                            self.factory
                                .create_reader(
                                    self.partition,
                                    self.file.clone(),
                                    self.hint,
                                    &self.metrics,
                                )
                                .map_err(|e| ParquetError::External(Box::new(e)))?,
                        );
                    }
                }
                self.initialized = true;
                Ok(())
            }
            ReaderMode::LocalImmutable {
                scope,
                budget,
                max_file_bytes,
                validate,
                admitted_to_cache,
            } => {
                let Some(fs_path) = local_fs_path(&self.namespace, &self.file.object_meta.location)
                else {
                    self.ensure_fallback()?;
                    self.initialized = true;
                    return Ok(());
                };
                // Never cache ephemeral staging leases or temp upload files.
                if !is_cacheable_local_parquet_path(&fs_path) {
                    self.ensure_fallback()?;
                    self.initialized = true;
                    return Ok(());
                }
                if !admitted_to_cache || self.planned_size > max_file_bytes || budget == 0 {
                    self.open_pinned_local(scope, fs_path, None).await?;
                    self.initialized = true;
                    return Ok(());
                }
                let (size, view_body, preopened) = load_planned_local(
                    &self.view,
                    scope,
                    &self.file.object_meta.location,
                    &fs_path,
                    &self.namespace,
                    budget,
                    max_file_bytes,
                    validate,
                    self.planned_size,
                    self.file.range.is_some(),
                )
                .await
                .map_err(|e| ParquetError::External(Box::new(e)))?;
                // Fix S5: fail closed on BOTH ranged growth and ranged shrink.
                if self.file.range.is_some() && size != self.planned_size {
                    return Err(ParquetError::General(
                        "Stale manifest: ranged parquet file size changed from planned size".into(),
                    ));
                }
                match view_body {
                    ViewBody::Cached(body) => {
                        self.body = Some(body);
                    }
                    ViewBody::PinnedLocal | ViewBody::UncachedRemote => {
                        let preopened = preopened.map(|(file, fp)| (file, size, fp));
                        self.open_pinned_local(scope, fs_path, preopened).await?;
                    }
                }
                self.initialized = true;
                Ok(())
            }
        }
    }
}
impl AsyncFileReader for Reader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes>> {
        async move {
            self.init().await?;
            if let Some(body) = &self.body {
                if range.start > range.end || range.end > body.bytes.len() as u64 {
                    return Err(ParquetError::General("Invalid parquet byte range".into()));
                }
                self.file_metrics
                    .bytes_scanned
                    .add((range.end - range.start) as usize);
                Ok(body.bytes.slice(range.start as usize..range.end as usize))
            } else if let Some(pinned) = &mut self.pinned_local {
                pinned.get_bytes(range).await
            } else {
                self.ensure_fallback()?.get_bytes(range).await
            }
        }
        .boxed()
    }
    fn get_byte_ranges(&mut self, ranges: Vec<Range<u64>>) -> BoxFuture<'_, Result<Vec<Bytes>>> {
        async move {
            self.init().await?;
            if let Some(body) = &self.body {
                let mut out = Vec::with_capacity(ranges.len());
                let mut total = 0usize;
                for range in ranges {
                    if range.start > range.end || range.end > body.bytes.len() as u64 {
                        return Err(ParquetError::General("Invalid parquet byte range".into()));
                    }
                    total = total.saturating_add((range.end - range.start) as usize);
                    out.push(body.bytes.slice(range.start as usize..range.end as usize));
                }
                self.file_metrics.bytes_scanned.add(total);
                Ok(out)
            } else if let Some(pinned) = &mut self.pinned_local {
                pinned.get_byte_ranges(ranges).await
            } else {
                self.ensure_fallback()?.get_byte_ranges(ranges).await
            }
        }
        .boxed()
    }
    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>>> {
        async move {
            self.init().await?;
            if let Some(body) = self.body.clone() {
                // Fix S7: serve parsed ParquetMetaData bound to CachedBody
                // without re-parsing Thrift footer on warm queries.
                let (metadata, delta) = body.get_or_parse_metadata(options)?;
                if delta > 0 {
                    let (scope, budget) = match self.mode {
                        ReaderMode::Remote { scope, budget } => (scope, budget),
                        ReaderMode::LocalImmutable { scope, budget, .. } => (scope, budget),
                    };
                    let key_path = Path::from(format!(
                        "{}{}",
                        self.namespace, self.file.object_meta.location
                    ));
                    CACHE.charge_metadata(scope, &key_path, &body, delta, budget);
                }
                return Ok(metadata);
            }
            if let Some(pinned) = &mut self.pinned_local {
                return pinned.get_metadata(options).await;
            }
            let result = self.ensure_fallback()?.get_metadata(options).await;
            match result {
                Ok(metadata) => Ok(metadata),
                Err(error) => {
                    // Fixes S3 (Shrink Bug A), S4 (Shrink Bug B), and S5 (Shrink Bug C):
                    // An unranged formerly large object may have changed size while the
                    // manifest still describes its old footer offset. Refresh ObjectMeta
                    // via HEAD, fail closed on any ranged size change, rebuild fallback
                    // directly, and do NOT re-enter `self.init()` (avoiding both stale
                    // `planned_size` and memoized `OnceCell` size clobbering).
                    let current = match self.store.head(&self.file.object_meta.location).await {
                        Ok(current) => current,
                        Err(_) => return Err(error),
                    };
                    if current.size == self.file.object_meta.size
                        || (self.file.range.is_some() && current.size != self.planned_size)
                    {
                        return Err(error);
                    }
                    self.file.object_meta = current;
                    let rebuilt = self
                        .factory
                        .create_reader(self.partition, self.file.clone(), self.hint, &self.metrics)
                        .map_err(|e| ParquetError::External(Box::new(e)))?;
                    self.fallback = Some(rebuilt);
                    self.fallback
                        .as_mut()
                        .expect("rebuilt fallback")
                        .get_metadata(options)
                        .await
                }
            }
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{StorageMetricWindow, metrics_layer::MetricLayer};
    use object_store::{ObjectStoreExt, memory::InMemory};

    #[tokio::test]
    async fn hit_miss_overwrite_delete_recreate_and_store_isolation() {
        let store: Arc<dyn ObjectStore> =
            Arc::new(MetricLayer::new(InMemory::new(), "small-cache-test"));
        let cache = ShardedCache::default();
        let path = Path::from("tenant/stream/file.parquet");
        store
            .put(&path, Bytes::from_static(b"old").into())
            .await
            .unwrap();
        let window = StorageMetricWindow::start("small-cache-test");
        assert_eq!(
            load(&cache, 1, &store, &path, "", MAX_BYTES)
                .await
                .unwrap()
                .1
                .unwrap(),
            "old"
        );
        assert_eq!(
            load(&cache, 1, &store, &path, "", MAX_BYTES)
                .await
                .unwrap()
                .1
                .unwrap(),
            "old"
        );
        assert_eq!(window.delta().get_requests, 2, "one validation per reader");
        assert_eq!(window.delta().read_bytes, 3);
        assert_eq!(window.delta().not_modified_requests, 1);
        assert_eq!(window.delta().non_2xx_requests, 0);
        assert_eq!(
            crate::metrics::STORAGE_REQUEST_RESPONSE_TIME
                .with_label_values(&["small-cache-test", "GET", "304"])
                .get_sample_count(),
            1
        );
        assert_eq!(cache.len(), 1);
        store
            .put(&path, Bytes::from_static(b"new").into())
            .await
            .unwrap();
        assert_eq!(
            load(&cache, 1, &store, &path, "", MAX_BYTES)
                .await
                .unwrap()
                .1
                .unwrap(),
            "new"
        );
        store.delete(&path).await.unwrap();
        assert!(load(&cache, 1, &store, &path, "", MAX_BYTES).await.is_err());
        assert!(cache.is_empty());
        store
            .put(&path, Bytes::from_static(b"reborn").into())
            .await
            .unwrap();
        assert_eq!(
            load(&cache, 1, &store, &path, "", MAX_BYTES)
                .await
                .unwrap()
                .1
                .unwrap(),
            "reborn"
        );
        let other: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        other
            .put(&path, Bytes::from_static(b"separate").into())
            .await
            .unwrap();
        assert_eq!(
            load(&cache, 1, &other, &path, "s3://other/", MAX_BYTES)
                .await
                .unwrap()
                .1
                .unwrap(),
            "separate"
        );
        assert_eq!(
            load(&cache, 1, &store, &path, "s3://original/", MAX_BYTES)
                .await
                .unwrap()
                .1
                .unwrap(),
            "reborn"
        );
        other.delete(&path).await.unwrap();
        assert!(load(&cache, 2, &other, &path, "", MAX_BYTES).await.is_err());
        store
            .put(&path, Bytes::from(vec![0; MAX_FILE as usize + 1]).into())
            .await
            .unwrap();
        assert!(
            load(&cache, 1, &store, &path, "", MAX_BYTES)
                .await
                .unwrap()
                .1
                .is_none()
        );
        assert!(cache.remove(1, &path).is_none());
    }

    #[tokio::test]
    async fn request_view_retains_bodies_and_new_request_validates_changes() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let scope = 99881;
        let path = Path::from("view/file.parquet");
        let view = RequestView::default();
        store
            .put(&path, Bytes::from_static(b"one").into())
            .await
            .unwrap();
        assert_eq!(
            load_for_scan(&view, scope, &store, &path, "", MAX_BYTES)
                .await
                .unwrap()
                .1
                .unwrap(),
            "one"
        );
        store
            .put(&path, Bytes::from_static(b"two").into())
            .await
            .unwrap();
        assert_eq!(
            load_for_scan(&view, scope, &store, &path, "", MAX_BYTES)
                .await
                .unwrap()
                .1
                .unwrap(),
            "one",
            "one scan retains its validated body"
        );
        let next = RequestView::default();
        assert_eq!(
            load_for_scan(&next, scope, &store, &path, "", MAX_BYTES)
                .await
                .unwrap()
                .1
                .unwrap(),
            "two",
            "new scan must validate"
        );
        store.delete(&path).await.unwrap();
        let next = RequestView::default();
        assert!(
            load_for_scan(&next, scope, &store, &path, "", MAX_BYTES)
                .await
                .is_err()
        );
        // A late reader must not revalidate even after traversing more than
        // the old 8 MiB scan LRU. The process cache may still evict freely.
        for i in 0..40 {
            let other = Path::from(format!("view/{i}.parquet"));
            store
                .put(&other, Bytes::from(vec![0; MAX_FILE as usize]).into())
                .await
                .unwrap();
            load_for_scan(&view, scope, &store, &other, "", MAX_BYTES)
                .await
                .unwrap();
        }
        assert_eq!(
            load_for_scan(&view, scope, &store, &path, "", MAX_BYTES)
                .await
                .unwrap()
                .1
                .unwrap(),
            "one"
        );
    }

    #[tokio::test]
    async fn concurrent_readers_share_validation_but_new_requests_do_not() {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        let store: Arc<dyn ObjectStore> = Arc::new(MetricLayer::new(
            ThrottledStore::new(
                InMemory::new(),
                ThrottleConfig {
                    wait_get_per_call: std::time::Duration::from_millis(10),
                    ..Default::default()
                },
            ),
            "request-cache-concurrent",
        ));
        let path = Path::from("concurrent/file.parquet");
        store
            .put(&path, Bytes::from_static(b"first").into())
            .await
            .unwrap();
        for request in 0..2 {
            let view = RequestView::default();
            let window = StorageMetricWindow::start("request-cache-concurrent");
            let readers =
                (0..32).map(|_| load_for_scan(&view, 99882, &store, &path, "", MAX_BYTES));
            for result in futures_util::future::join_all(readers).await {
                assert_eq!(
                    result.unwrap().1.unwrap(),
                    if request == 0 { "first" } else { "second" }
                );
            }
            assert_eq!(window.delta().get_requests, 1);
            store
                .put(&path, Bytes::from_static(b"second").into())
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn request_context_keeps_catalog_and_isolates_validation_views() {
        let shared = datafusion::prelude::SessionContext::new();
        shared
            .register_table(
                "sentinel",
                Arc::new(datafusion::datasource::empty::EmptyTable::new(Arc::new(
                    arrow_schema::Schema::empty(),
                ))),
            )
            .unwrap();
        let first = super::super::request_context_with(shared.state(), false);
        let second = super::super::request_context_with(shared.state(), false);
        assert!(!Arc::ptr_eq(
            &first
                .state()
                .config()
                .get_extension::<RequestView>()
                .unwrap(),
            &second
                .state()
                .config()
                .get_extension::<RequestView>()
                .unwrap()
        ));
        assert!(
            shared
                .state()
                .config()
                .get_extension::<RequestView>()
                .is_none()
        );
        for context in [&shared, &first, &second] {
            assert!(context.table("sentinel").await.is_ok());
        }
    }

    #[tokio::test]
    async fn shared_not_found_keeps_its_kind() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let view = RequestView::default();
        for _ in 0..2 {
            assert!(matches!(
                load_for_scan(&view, 98901, &store, &Path::from("absent"), "", MAX_BYTES).await,
                Err(object_store::Error::NotFound { .. })
            ));
        }
    }

    #[tokio::test]
    async fn dependency_non_partial_error_contract() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            assert!(
                String::from_utf8(request)
                    .unwrap()
                    .to_ascii_lowercase()
                    .contains("range: bytes=0-1")
            );
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\nETag: \"v1\"\r\nConnection: close\r\n\r\nabc").await.unwrap();
        });
        let store = object_store::aws::AmazonS3Builder::new()
            .with_endpoint(format!("http://{address}"))
            .with_allow_http(true)
            .with_region("us-east-1")
            .with_bucket_name("test")
            .with_access_key_id("test")
            .with_secret_access_key("test")
            .with_retry(object_store::RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()
            .unwrap();
        let error = store
            .get_opts(
                &Path::from("file"),
                GetOptions {
                    range: Some(GetRange::Bounded(0..2)),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        server.await.unwrap();
        assert!(matches!(error, object_store::Error::Generic { .. }));
        assert!(
            non_partial(&error),
            "object_store's private non-partial error contract changed: {error:?}"
        );
        let unrelated = object_store::Error::Generic {
            store: "test",
            source: Box::new(std::io::Error::other("unrelated")),
        };
        assert!(!non_partial(&unrelated));
    }

    #[test]
    fn cache_boolean_matches_existing_boolean_options() {
        use clap::Parser;
        for value in ["true", "false", "1", "0", "yes", "no", "TRUE", "FALSE"] {
            let cache = crate::cli::Cli::try_parse_from([
                "parseable",
                "local-store",
                "target/cache-cli-test",
                "--small-file-cache-enabled",
                value,
            ]);
            let existing = crate::cli::Cli::try_parse_from([
                "parseable",
                "local-store",
                "target/cache-cli-test",
                "--dashboard-agent-writes",
                value,
            ]);
            assert_eq!(cache.is_ok(), existing.is_ok(), "{value}");
            assert_eq!(cache.is_ok(), matches!(value, "true" | "false"));
        }
    }

    /// A capacity of its own for one test: the views of other tests running
    /// in this process neither see its reservations nor add to them.
    fn capacity(limit: usize) -> &'static ViewCapacity {
        Box::leak(Box::new(ViewCapacity::new(limit)))
    }

    fn used(capacity: &ViewCapacity) -> usize {
        capacity.used.load(Ordering::Acquire)
    }

    #[test]
    fn cumulative_admission_and_process_bound() {
        let capacity = capacity(VIEW_BYTES_LIMIT);
        let view = RequestView::with_capacity(false, capacity);
        let files = |name: &str, size| [((717, Path::from(name)), size)].into();
        assert!(view.admit(files("a", 10), 15));
        assert!(
            view.admit(files("a", 10), 15),
            "repeated paths cost no extra reservation"
        );
        assert!(
            !view.admit(files("b", 10), 15),
            "UNION scans share a request budget"
        );
        // What the manifest records and the slack, not a maximal body.
        assert_eq!(
            view.admission.lock().unwrap().reserved,
            10 + RESERVATION_SLACK
        );
        assert_eq!(used(capacity), 10 + RESERVATION_SLACK);

        // Bodies the process has no room for bypass the cache at once.
        let too_large = (0..300)
            .map(|i| ((718, Path::from(i.to_string())), 250 * 1024))
            .collect();
        let other = RequestView::with_capacity(false, capacity);
        assert!(
            !other.admit(too_large, usize::MAX),
            "process capacity bypasses without waiting"
        );
        assert_eq!(other.admission.lock().unwrap().reserved, 0);
        assert_eq!(used(capacity), 10 + RESERVATION_SLACK);
        drop(other);
        drop(view);
        assert_eq!(used(capacity), 0);
    }

    #[test]
    fn reservation_is_the_predicted_size_capped_at_maximal_bodies() {
        let max = MAX_FILE as usize;
        assert_eq!(reservation(0, 0), 0);
        assert_eq!(reservation(1, 10), 10 + RESERVATION_SLACK);
        assert_eq!(
            reservation(300, 300 * 20 * 1024),
            300 * 20 * 1024 + RESERVATION_SLACK
        );
        // Never more than the bodies can be, whatever the manifests record.
        assert_eq!(reservation(1, MAX_FILE as u128), max);
        assert_eq!(reservation(2, 2 * MAX_FILE as u128 - 1), 2 * max);
        assert_eq!(reservation(1, u128::MAX), max);
        assert_eq!(reservation(usize::MAX, 5), 5 + RESERVATION_SLACK);
    }

    /// A query over many tiny files keeps its cache. 300 files of 20 KiB
    /// reserve what they hold; a maximal body for each is more than the
    /// process allows, which turned the cache off for the whole scan.
    #[test]
    fn many_tiny_files_reserve_their_predicted_size() {
        const FILES: usize = 300;
        const SIZE: usize = 20 * 1024;
        const PREDICTED: usize = FILES * SIZE;
        const { assert!(FILES * MAX_FILE as usize > VIEW_BYTES_LIMIT) };
        let files = |scope: usize| -> HashMap<Key, u64> {
            (0..FILES)
                .map(|i| {
                    (
                        (scope, Path::from(format!("tiny/{i}.parquet"))),
                        SIZE as u64,
                    )
                })
                .collect()
        };
        let capacity = capacity(VIEW_BYTES_LIMIT);
        let view = RequestView::with_capacity(false, capacity);
        assert!(view.admit(files(719), MAX_BYTES));
        assert_eq!(
            view.admission.lock().unwrap().reserved,
            PREDICTED + RESERVATION_SLACK
        );
        assert_eq!(used(capacity), PREDICTED + RESERVATION_SLACK);

        // Another scan of the same files in the request reserves nothing.
        assert!(view.admit(files(719), MAX_BYTES));
        assert_eq!(used(capacity), PREDICTED + RESERVATION_SLACK);

        // The bodies are then held within that reservation.
        for key in files(719).keys() {
            assert!(view.retain(key, SIZE));
        }
        {
            let admission = view.admission.lock().unwrap();
            assert_eq!(admission.held, PREDICTED);
            assert_eq!(admission.reserved, PREDICTED + RESERVATION_SLACK);
        }
        assert_eq!(used(capacity), PREDICTED + RESERVATION_SLACK);

        // Ten such requests at once fit the process, and each returns what
        // it reserved.
        let concurrent = (0..9)
            .map(|request| {
                let view = RequestView::with_capacity(false, capacity);
                assert!(view.admit(files(1000 + request), MAX_BYTES));
                view
            })
            .collect::<Vec<_>>();
        assert_eq!(used(capacity), 10 * (PREDICTED + RESERVATION_SLACK));
        drop(concurrent);
        assert_eq!(used(capacity), PREDICTED + RESERVATION_SLACK);
        drop(view);
        assert_eq!(used(capacity), 0);
    }

    /// A manifest may understate a body. The view then reserves the rest, or
    /// does not keep the body when the process has no room for it: what a
    /// view holds never exceeds what it reserved.
    #[test]
    fn bodies_larger_than_predicted_are_reserved_or_not_kept() {
        const MAX: usize = MAX_FILE as usize;
        let capacity = capacity(2 * MAX);
        let view = RequestView::with_capacity(false, capacity);
        let key = |name: &str| (720, Path::from(name));
        assert!(view.admit(
            [(key("a"), 10), (key("b"), 10), (key("c"), 10)].into(),
            MAX_BYTES
        ));
        let state = || {
            let admission = view.admission.lock().unwrap();
            (admission.held, admission.reserved, used(capacity))
        };
        let reserved = 30 + RESERVATION_SLACK;
        assert_eq!(state(), (0, reserved, reserved));

        // A body the reservation covers, its slack included.
        assert!(view.retain(&key("a"), RESERVATION_SLACK));
        assert_eq!(state(), (RESERVATION_SLACK, reserved, reserved));

        // One that outgrows it reserves what is missing.
        assert!(view.retain(&key("b"), MAX));
        let held = RESERVATION_SLACK + MAX;
        assert_eq!(state(), (held, held, held));

        // One the process has no room for is not kept, and changes nothing.
        assert!(!view.retain(&key("c"), MAX));
        assert_eq!(state(), (held, held, held));

        // Fix S1: an unadmitted key must STILL be accounted against VIEW_CAPACITY.
        assert!(!view.retain(&key("unplanned"), MAX));
        assert_eq!(state(), (held, held, held));
        // An unadmitted key that fits within remaining capacity is charged.
        assert!(view.retain(&key("unplanned-small"), 1024));
        let held = held + 1024;
        assert_eq!(state(), (held, held, held));

        drop(view);
        assert_eq!(used(capacity), 0);
    }

    #[tokio::test]
    async fn body_without_capacity_is_read_uncached_by_every_reader() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let scope = 99883;
        let path = Path::from("grown/file.parquet");
        let body = vec![7u8; 100 * 1024];
        store
            .put(&path, Bytes::from(body.clone()).into())
            .await
            .unwrap();
        let planned = || [((scope, path.clone()), 10)].into();

        // Room for what the manifest records and the slack, not for the body.
        // Fail closed rather than falling back to unpinned path reads that could
        // mix versions mid-query.
        let tight = RequestView::with_capacity(false, capacity(10 + RESERVATION_SLACK));
        assert!(tight.admit(planned(), MAX_BYTES));
        for _ in 0..2 {
            assert!(
                load_for_scan(&tight, scope, &store, &path, "", MAX_BYTES)
                    .await
                    .is_err()
            );
        }
        assert_eq!(tight.admission.lock().unwrap().held, 0);

        // With room, the same body is kept and accounted.
        let roomy = RequestView::with_capacity(false, capacity(VIEW_BYTES_LIMIT));
        assert!(roomy.admit(planned(), MAX_BYTES));
        let (size, bytes) = load_for_scan(&roomy, scope, &store, &path, "", MAX_BYTES)
            .await
            .unwrap();
        assert_eq!(size, body.len() as u64);
        assert_eq!(bytes.unwrap(), body);
        let admission = roomy.admission.lock().unwrap();
        assert_eq!(admission.held, body.len());
        assert_eq!(admission.reserved, body.len());
    }

    /// The reservation is returned when the view is dropped, also after a
    /// panic poisoned its locks, and the view stays usable until then.
    #[test]
    fn poisoned_view_still_admits_and_returns_its_reservation() {
        let capacity = capacity(VIEW_BYTES_LIMIT);
        let view = Arc::new(RequestView::with_capacity(false, capacity));
        let files = |name: &str| [((721, Path::from(name)), 10)].into();
        assert!(view.admit(files("a"), MAX_BYTES));
        assert_eq!(used(capacity), 10 + RESERVATION_SLACK);

        let poisoner = view.clone();
        let panicked = std::thread::spawn(move || {
            let _files = poisoner.files.lock().unwrap();
            let _admission = poisoner.admission.lock().unwrap();
            panic!("poison the locks of the view");
        })
        .join();
        assert!(panicked.is_err());
        assert!(view.files.is_poisoned());
        assert!(view.admission.is_poisoned());

        assert!(view.admit(files("b"), MAX_BYTES));
        assert!(view.retain(&(721, Path::from("b")), 10));
        assert_eq!(used(capacity), 2 * (10 + RESERVATION_SLACK));

        drop(Arc::into_inner(view).expect("the poisoning thread dropped its view"));
        assert_eq!(used(capacity), 0);
    }

    #[test]
    fn bounds_eviction_and_replacement() {
        let mut cache = CacheShard::default();
        let insert = |cache: &mut CacheShard, name: &str, len: usize, budget: usize| {
            let body = Arc::new(CachedBody::new_remote(
                Bytes::from(vec![0; len]),
                Some("v1".into()),
            ));
            cache.insert((1, Path::from(name)), body, len, budget, MAX_ENTRIES);
        };
        insert(&mut cache, "a", 3, 5);
        insert(&mut cache, "b", 3, 5);
        assert!(cache.remove(&(1, Path::from("a"))).is_none());
        assert_eq!(cache.bytes, 3);
        insert(&mut cache, "b", 2, 5);
        assert_eq!(cache.bytes, 2);
        insert(&mut cache, "huge", 6, 5);
        assert_eq!(cache.bytes, 2);
        for i in 0..MAX_ENTRIES + 1 {
            insert(&mut cache, &i.to_string(), 0, 5);
        }
        assert_eq!(cache.len, MAX_ENTRIES);
        assert!(cache.remove(&(1, Path::from("0"))).is_none());
        // Fix S6c: `budget == 0` must never admit even 0-byte entries.
        let mut zero_budget = CacheShard::default();
        insert(&mut zero_budget, "empty", 0, 0);
        assert_eq!(zero_budget.len, 0);
    }
}

#[cfg(test)]
mod measurement {
    use super::*;
    use crate::{
        promql::{self, QueryPlan, Sample, Series},
        storage::{StorageMetricWindow, metrics_layer::MetricLayer},
    };
    use arrow_array::{Array, Float64Array, RecordBatch, StringArray, TimestampMillisecondArray};
    use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
    use datafusion::{
        catalog::Session,
        datasource::TableProvider,
        execution::object_store::ObjectStoreUrl,
        logical_expr::TableType,
        physical_plan::ExecutionPlan,
        prelude::{Expr, SessionConfig, SessionContext},
    };
    use object_store::ObjectStoreExt;
    use parquet::arrow::ArrowWriter;

    fn metric_writer(schema: &Schema) -> parquet::file::properties::WriterProperties {
        use crate::{
            cli::{Cli, StorageOptions},
            event::format::{LogSource, LogSourceEntry},
            metadata::LogStreamMetadata,
            parseable::Stream,
        };
        use clap::Parser;
        let StorageOptions::Local(args) =
            Cli::try_parse_from(["parseable", "local-store", "target/cache-fixture-store"])
                .unwrap()
                .storage
        else {
            unreachable!()
        };
        let stream = Stream::new(
            Arc::new(args.options),
            "cache-fixture",
            LogStreamMetadata {
                log_source: vec![LogSourceEntry::new(
                    LogSource::OtelMetrics,
                    Default::default(),
                )],
                ..Default::default()
            },
            None,
            &None,
        );
        stream.parquet_writer_props(schema, None, None, false)
    }

    /// Synthetic historical minute partitions, using the ingest writer and manifest
    /// builder. Publish before starting the isolated server; normal OTLP ingestion
    /// can then populate its staging window without waiting 390 wall-clock minutes.
    #[tokio::test]
    #[ignore = "publishes an isolated HTTP reproduction fixture to MinIO"]
    async fn publish_request_fixture() {
        use crate::{
            catalog::{
                manifest::{Manifest, create_from_parquet_file, encode_manifest},
                snapshot::ManifestItem,
            },
            event::format::{LogSource, LogSourceEntry},
            storage::ObjectStoreFormat,
        };
        let endpoint = std::env::var("P_CACHE_TEST_MINIO_ENDPOINT").unwrap();
        let store = s3(&endpoint);
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "p_timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new(
                "time_unix_nano",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("metric_name", DataType::Utf8, true),
            Field::new("metric_type", DataType::Utf8, true),
            Field::new("host", DataType::Utf8, true),
            Field::new("metric_description", DataType::Utf8, true),
            Field::new("data_point_value", DataType::Float64, true),
        ]));
        let end = chrono::Utc::now().timestamp_millis() / 60_000 * 60_000;
        let mut days = std::collections::BTreeMap::<String, Manifest>::new();
        let local = std::path::Path::new("target/cache-repro");
        std::fs::create_dir_all(local).unwrap();
        for minute in 3..393 {
            let time = end - minute * 60_000;
            let times: Vec<_> = (0..480).map(|i| time + (i % 120) * 500).collect();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(times.clone())),
                    Arc::new(TimestampMillisecondArray::from(times)),
                    Arc::new(StringArray::from(
                        (0..480)
                            .map(|i| ["cpu", "disk", "memory", "network"][(i / 120) as usize])
                            .collect::<Vec<_>>(),
                    )),
                    Arc::new(StringArray::from(vec!["gauge"; 480])),
                    Arc::new(StringArray::from(
                        (0..480)
                            .map(|i| format!("host-{}", i % 12))
                            .collect::<Vec<_>>(),
                    )),
                    Arc::new(StringArray::from(
                        (0..480)
                            .map(|i| {
                                format!(
                                    "{:016x}{:04x}",
                                    ((minute * 480 + i) as u64).wrapping_mul(0x9e3779b97f4a7c15),
                                    (i as u16).wrapping_mul(40503)
                                )
                            })
                            .collect::<Vec<_>>(),
                    )),
                    Arc::new(Float64Array::from(
                        (0..480)
                            .map(|i| ((minute * 480 + i) as f64).sin())
                            .collect::<Vec<_>>(),
                    )),
                ],
            )
            .unwrap();
            let date = chrono::DateTime::from_timestamp_millis(time)
                .unwrap()
                .format("%Y-%m-%d")
                .to_string();
            let path = format!("repro/date={date}/{minute}.parquet");
            let file = local.join("minute.parquet");
            let mut writer = ArrowWriter::try_new(
                std::fs::File::create(&file).unwrap(),
                schema.clone(),
                Some(metric_writer(&schema)),
            )
            .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            days.entry(date)
                .or_default()
                .files
                .push(create_from_parquet_file(path.clone(), &file).unwrap());
            store
                .put(
                    &Path::from(path),
                    Bytes::from(std::fs::read(&file).unwrap()).into(),
                )
                .await
                .unwrap();
        }
        let mut format = ObjectStoreFormat {
            created_at: chrono::DateTime::from_timestamp_millis(end - 393 * 60_000)
                .unwrap()
                .to_rfc3339(),
            log_source: vec![LogSourceEntry::new(
                LogSource::OtelMetrics,
                Default::default(),
            )],
            ..Default::default()
        };
        for (date, manifest) in days {
            let lower = chrono::NaiveDate::parse_from_str(&date, "%Y-%m-%d")
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
                .and_utc();
            let path = format!("repro/date={date}/manifest.json");
            store
                .put(
                    &Path::from(path.clone()),
                    encode_manifest(&manifest).unwrap().into(),
                )
                .await
                .unwrap();
            format.snapshot.manifest_list.push(ManifestItem {
                manifest_path: path,
                time_lower_bound: lower,
                time_upper_bound: lower + chrono::Duration::days(1)
                    - chrono::Duration::nanoseconds(1),
                events_ingested: 0,
                ingestion_size: 0,
                storage_size: 0,
            });
        }
        store
            .put(
                &Path::from("repro/.stream/.stream.json"),
                Bytes::from(serde_json::to_vec(&format).unwrap()).into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("repro/.stream/.schema"),
                Bytes::from(serde_json::to_vec(schema.as_ref()).unwrap()).into(),
            )
            .await
            .unwrap();
        println!("Published 390 production-writer minute files ending at {end}");
    }

    #[derive(Debug)]
    struct Table {
        schema: SchemaRef,
        files: Vec<PartitionedFile>,
        cached: bool,
        disabled: bool,
    }
    #[async_trait::async_trait]
    impl TableProvider for Table {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }
        fn table_type(&self) -> TableType {
            TableType::Base
        }
        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> datafusion::common::Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>>
        {
            Ok(vec![datafusion::logical_expr::TableProviderFilterPushDown::Inexact; filters.len()])
        }
        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
            super::super::stream_schema_provider::parquet_scan_plan_with_cache_options(
                self.schema.clone(),
                ObjectStoreUrl::parse("s3://cache-measurement").unwrap(),
                self.files.chunks(15).map(|files| files.to_vec()).collect(),
                datafusion::common::Statistics::new_unknown(&self.schema),
                projection,
                filters,
                limit,
                state,
                8192,
                (12345, MAX_BYTES, self.cached && !self.disabled),
            )
            .await
        }
    }

    fn split_context(store: Arc<dyn ObjectStore>, files: Vec<PartitionedFile>) -> SessionContext {
        let mut config = SessionConfig::new().with_target_partitions(32);
        config.options_mut().optimizer.repartition_file_min_size = 1;
        config.options_mut().optimizer.repartition_file_scans = true;
        config
            .options_mut()
            .execution
            .enable_file_stream_work_stealing = true;
        let shared = SessionContext::new_with_config(config);
        shared
            .runtime_env()
            .register_object_store(&url::Url::parse("s3://cache-measurement").unwrap(), store);
        shared
            .register_table(
                "metrics",
                Arc::new(Table {
                    schema: Arc::new(Schema::new(vec![Field::new(
                        "value",
                        DataType::Int64,
                        false,
                    )])),
                    files,
                    cached: true,
                    disabled: false,
                }),
            )
            .unwrap();
        shared
    }

    #[tokio::test]
    async fn production_request_validates_once_across_range_readers() {
        let store: Arc<dyn ObjectStore> = Arc::new(MetricLayer::new(
            object_store::memory::InMemory::new(),
            "production-request",
        ));
        let body = parquet((0..1000).collect());
        let mut files = Vec::new();
        for i in 0..4 {
            let path = format!("production/{i}.parquet");
            store
                .put(&Path::from(path.clone()), body.clone().into())
                .await
                .unwrap();
            files.push(PartitionedFile::new(path, body.len() as u64));
        }
        let shared = split_context(store, files);
        for _ in 0..2 {
            let ctx = super::super::request_context_with(shared.state(), false);
            let window = StorageMetricWindow::start("production-request");
            let plan = ctx
                .sql("SELECT SUM(value) FROM metrics WHERE value >= 0 UNION ALL SELECT SUM(value) FROM metrics WHERE value > -1")
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let display = datafusion::physical_plan::displayable(plan.as_ref())
                .indent(true)
                .to_string();
            assert!(
                display.contains("parquet:0.."),
                "must split into byte ranges: {display}"
            );
            let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
                .await
                .unwrap();
            assert_eq!(
                batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                2
            );
            for batch in &batches {
                for value in batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .unwrap()
                    .values()
                {
                    assert_eq!(*value, 4 * 999 * 1000 / 2);
                }
            }
            assert_eq!(window.delta().get_requests, 4);
            assert_eq!(window.delta().get_ranges_requests, 0);
        }
    }

    #[tokio::test]
    async fn trusted_request_skips_revalidation_of_resident_bodies() {
        let _soft_guard = crate::handlers::http::resource_check::SOFT_PRESSURE_TEST_LOCK
            .lock()
            .await;
        let _guard = phase3_track3b_tests::GLOBAL_CACHE_TEST_LOCK.lock().await;
        let store: Arc<dyn ObjectStore> = Arc::new(MetricLayer::new(
            object_store::memory::InMemory::new(),
            "trusted-request",
        ));
        let body = parquet((0..1000).collect());
        let mut files = Vec::new();
        for i in 0..4 {
            let path = format!("trusted/{i}.parquet");
            store
                .put(&Path::from(path.clone()), body.clone().into())
                .await
                .unwrap();
            files.push(PartitionedFile::new(path, body.len() as u64));
        }
        let shared = split_context(store, files);
        for expected_gets in [4, 0, 0] {
            let ctx = super::super::request_context_with(shared.state(), true);
            let window = StorageMetricWindow::start("trusted-request");
            let batches = ctx
                .sql("SELECT SUM(value) FROM metrics")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let sum = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap()
                .value(0);
            assert_eq!(sum, 4 * 999 * 1000 / 2);
            assert_eq!(window.delta().get_requests, expected_gets);
            assert_eq!(window.delta().not_modified_requests, 0);
        }
        // An untrusting request still validates every resident body.
        let ctx = super::super::request_context_with(shared.state(), false);
        let window = StorageMetricWindow::start("trusted-request");
        ctx.sql("SELECT SUM(value) FROM metrics")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(window.delta().get_requests, 4);
        assert_eq!(window.delta().not_modified_requests, 4);
    }

    #[tokio::test]
    async fn trusted_load_requires_the_planned_size() {
        let store: Arc<dyn ObjectStore> = Arc::new(MetricLayer::new(
            object_store::memory::InMemory::new(),
            "trusted-load",
        ));
        let cache = ShardedCache::default();
        let path = Path::from("trusted/size.parquet");
        store
            .put(&path, Bytes::from_static(b"old").into())
            .await
            .unwrap();
        let window = StorageMetricWindow::start("trusted-load");
        // Nothing resident yet: trust cannot skip the first fetch.
        let first = load_trusting(&cache, 1, &store, &path, "", MAX_BYTES, Some(3))
            .await
            .unwrap();
        assert_eq!(first.1.unwrap().bytes, "old");
        let hit = load_trusting(&cache, 1, &store, &path, "", MAX_BYTES, Some(3))
            .await
            .unwrap();
        assert_eq!(hit.0, 3);
        assert_eq!(hit.1.unwrap().bytes, Bytes::from_static(b"old"));
        assert_eq!(window.delta().get_requests, 1, "trusted hit is local");
        // A manifest that records a different size revalidates and refreshes.
        store
            .put(&path, Bytes::from_static(b"longer").into())
            .await
            .unwrap();
        let changed = load_trusting(&cache, 1, &store, &path, "", MAX_BYTES, Some(6))
            .await
            .unwrap();
        assert_eq!(changed.1.unwrap().bytes, "longer");
        assert_eq!(window.delta().get_requests, 2);
        // Untrusted loads keep revalidating.
        load_trusting(&cache, 1, &store, &path, "", MAX_BYTES, None)
            .await
            .unwrap();
        assert_eq!(window.delta().get_requests, 3);
        assert_eq!(window.delta().not_modified_requests, 1);
    }

    #[tokio::test]
    async fn ranged_growth_must_fail_instead_of_losing_row_groups() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        // Separate uncompressed row groups put first-page offsets beyond the
        // stale manifest EOF, for both formerly small and formerly large files.
        let batch = RecordBatch::try_from_iter(vec![(
            "value",
            Arc::new(arrow_array::Int64Array::from(
                (0..100_000).collect::<Vec<i64>>(),
            )) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let mut body = Vec::new();
        let props = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(1000))
            .set_dictionary_enabled(false)
            .build();
        let mut writer = ArrowWriter::try_new(&mut body, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let metadata = ParquetMetaDataReader::new()
            .parse_and_finish(&Bytes::copy_from_slice(&body))
            .unwrap();
        for planned in [1024, MAX_FILE + 1024] {
            assert!(
                metadata
                    .row_groups()
                    .iter()
                    .any(|rg| rg.column(0).data_page_offset() as u64 >= planned)
            );
            store
                .put(
                    &Path::from("growth.parquet"),
                    Bytes::copy_from_slice(&body).into(),
                )
                .await
                .unwrap();
            let shared = split_context(
                store.clone(),
                vec![PartitionedFile::new("growth.parquet", planned)],
            );
            let ctx = super::super::request_context_with(shared.state(), false);
            let df = ctx.sql("SELECT SUM(value) FROM metrics").await.unwrap();
            assert!(
                df.collect().await.is_err(),
                "growth beyond planned ranges must not succeed with missing rows"
            );
        }
        // A fetched small body may also grow beyond its stale planned ranges.
        let body = parquet((0..1000).collect());
        store
            .put(&Path::from("growth.parquet"), body.into())
            .await
            .unwrap();
        let ctx = super::super::request_context_with(
            split_context(store, vec![PartitionedFile::new("growth.parquet", 32)]).state(),
            false,
        );
        assert!(
            ctx.sql("SELECT SUM(value) FROM metrics")
                .await
                .unwrap()
                .collect()
                .await
                .is_err()
        );
    }

    // This uses the production ParquetFormat, scan components, metrics layer,
    // and PromQL evaluator. It isolates file I/O from HTTP admission and mutable
    // catalog reads; those costs must not be presented as measured here.
    #[tokio::test]
    #[ignore = "requires real MinIO; set P_CACHE_TEST_MINIO_ENDPOINT and run --ignored --nocapture"]
    async fn repeated_sixty_file_queries() {
        let endpoint = std::env::var("P_CACHE_TEST_MINIO_ENDPOINT")
            .expect("HTTP test requires P_CACHE_TEST_MINIO_ENDPOINT");
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "p_timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                "time_unix_nano",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("metric_name", DataType::Utf8, false),
            Field::new("job", DataType::Utf8, false),
            Field::new("data_point_value", DataType::Float64, false),
        ]));
        let backend: Arc<dyn ObjectStore> = s3(&endpoint);
        let store: Arc<dyn ObjectStore> = Arc::new(MetricLayer::new(backend, "cache-measurement"));
        let mut files = Vec::new();
        for minute in 0..60 {
            let times: Vec<i64> = (0..480).map(|i| minute * 60_000 + i * 125).collect();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(times.clone())),
                    Arc::new(TimestampMillisecondArray::from(times)),
                    Arc::new(StringArray::from(vec!["requests"; 480])),
                    Arc::new(StringArray::from(
                        (0..480)
                            .map(|i| if i % 2 == 0 { "api" } else { "worker" })
                            .collect::<Vec<_>>(),
                    )),
                    Arc::new(Float64Array::from(
                        (0..480)
                            .map(|i| (minute * 480 + i) as f64)
                            .collect::<Vec<_>>(),
                    )),
                ],
            )
            .unwrap();
            let mut body = Vec::new();
            let mut writer =
                ArrowWriter::try_new(&mut body, schema.clone(), Some(metric_writer(&schema)))
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let metadata = ParquetMetaDataReader::new()
                .parse_and_finish(&Bytes::copy_from_slice(&body))
                .unwrap();
            let metric = metadata
                .row_group(0)
                .column(schema.index_of("metric_name").unwrap());
            assert!(metric.bloom_filter_offset().is_some());
            assert!(metric.column_index_offset().is_some());
            assert!(metric.offset_index_offset().is_some());
            let path = format!("metrics/{minute}.parquet");
            files.push(PartitionedFile::new(path.clone(), body.len() as u64));
            store
                .put(&Path::from(path), Bytes::from(body).into())
                .await
                .unwrap();
        }
        println!(
            "CACHE_MEASUREMENT stored_bytes={} files={}",
            files.iter().map(|file| file.object_meta.size).sum::<u64>(),
            files.len()
        );
        let queries = [
            ("count", "SELECT COUNT(*) FROM metrics"),
            (
                "group",
                "SELECT job, SUM(data_point_value) FROM metrics WHERE data_point_value > 100 GROUP BY job ORDER BY job",
            ),
            (
                "promql",
                "SELECT time_unix_nano, data_point_value FROM metrics WHERE metric_name = 'requests' AND job = 'api' ORDER BY time_unix_nano",
            ),
        ];
        for (name, sql) in queries {
            let mut reference = None;
            let mut reference_bytes = None;
            for (cached, disabled) in [(false, false), (false, true), (true, false)] {
                if cached {
                    for file in &files {
                        CACHE.remove(
                            12345,
                            &Path::from(format!(
                                "s3://cache-measurement/{}",
                                file.object_meta.location
                            )),
                        );
                    }
                }
                let runtime = Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default());
                for run in 0..2 {
                    let mut config = SessionConfig::new()
                        .with_target_partitions(32)
                        .with_extension(Arc::new(RequestView::default()));
                    config
                        .options_mut()
                        .execution
                        .enable_file_stream_work_stealing = true;
                    config
                        .options_mut()
                        .execution
                        .use_row_number_estimates_to_optimize_partitioning = true;
                    // Exercise byte-range splits even for this compact fixture.
                    config.options_mut().optimizer.repartition_file_min_size = 1;
                    config.options_mut().execution.parquet.metadata_size_hint =
                        Some(2 * 1024 * 1024);
                    config.options_mut().execution.parquet.enable_page_index = true;
                    config.options_mut().execution.parquet.pushdown_filters = true;
                    let ctx = super::super::request_context_with(
                        SessionContext::new_with_config_rt(config, runtime.clone()).state(),
                        false,
                    );
                    ctx.runtime_env().register_object_store(
                        &url::Url::parse("s3://cache-measurement").unwrap(),
                        store.clone(),
                    );
                    ctx.register_table(
                        "metrics",
                        Arc::new(Table {
                            schema: schema.clone(),
                            files: files.clone(),
                            cached,
                            disabled,
                        }),
                    )
                    .unwrap();
                    let not_modified = || {
                        crate::metrics::STORAGE_REQUEST_RESPONSE_TIME
                            .with_label_values(&["cache-measurement", "GET", "304"])
                            .get_sample_count()
                    };
                    let before_304 = not_modified();
                    let window = StorageMetricWindow::start("cache-measurement");
                    let df = ctx.sql(sql).await.unwrap();
                    let task = ctx.task_ctx();
                    let plan = df.create_physical_plan().await.unwrap();
                    let batches = datafusion::physical_plan::collect(plan.clone(), task)
                        .await
                        .unwrap();
                    let scanned = scanned_bytes(&plan);
                    if let Some(expected) = reference_bytes {
                        assert_eq!(scanned, expected, "{name} cached={cached} run={run}");
                    } else {
                        reference_bytes = Some(scanned);
                    }
                    let result = arrow::util::pretty::pretty_format_batches(&batches)
                        .unwrap()
                        .to_string();
                    if let Some(reference) = &reference {
                        assert_eq!(&result, reference);
                    } else {
                        reference = Some(result);
                    }
                    if name == "promql" {
                        let mut samples = Vec::new();
                        for batch in &batches {
                            let times = batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<TimestampMillisecondArray>()
                                .unwrap();
                            let values = batch
                                .column(1)
                                .as_any()
                                .downcast_ref::<Float64Array>()
                                .unwrap();
                            for i in 0..times.len() {
                                samples.push(Sample {
                                    timestamp_ms: times.value(i),
                                    value: values.value(i),
                                });
                            }
                        }
                        let series = Series {
                            labels: [
                                ("__name__".into(), "requests".into()),
                                ("job".into(), "api".into()),
                            ]
                            .into(),
                            samples,
                        };
                        let plan =
                            QueryPlan::parse("sum(rate(requests{job=\"api\"}[5m]))").unwrap();
                        let result =
                            promql::evaluate_range(&plan, &[series], 300_000, 3_540_000, 60_000)
                                .unwrap();
                        let json = result.into_json();
                        let values = json["result"][0]["values"].as_array().unwrap();
                        assert_eq!(values.len(), 55);
                        for (i, point) in values.iter().enumerate() {
                            assert_eq!(point[0].as_f64().unwrap(), 300.0 + i as f64 * 60.0);
                            let value: f64 = point[1].as_str().unwrap().parse().unwrap();
                            assert!((value - 8.0).abs() < 1e-9, "{point}");
                        }
                    }
                    let delta = window.delta();
                    // The original reader's request count varies with concurrent
                    // metadata-cache races across byte-range partitions. Plan
                    // identity below tests the kill switch deterministically.
                    println!(
                        "CACHE_MEASUREMENT {name} cached={cached} disabled={disabled} run={run} GET={} GET_RANGES={}",
                        delta.get_requests, delta.get_ranges_requests
                    );
                    if cached {
                        assert_eq!(delta.non_2xx_requests, 0);
                        assert_eq!(
                            delta.read_bytes,
                            if run == 0 {
                                files.iter().map(|f| f.object_meta.size).sum()
                            } else {
                                0
                            }
                        );
                        if run == 1 {
                            assert_eq!(
                                not_modified() - before_304,
                                60,
                                "warm scans validate with 304"
                            );
                        }
                        assert_eq!(delta.get_ranges_requests, 0);
                        assert_eq!(delta.get_requests, 60);
                    }
                }
            }
        }
    }
    #[tokio::test]
    async fn disabled_and_oversized_install_preserve_original_plan() {
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        ctx.runtime_env().register_object_store(
            &url::Url::parse("s3://cache-measurement").unwrap(),
            store.clone(),
        );
        for count in [1, MAX_ENTRIES + 1] {
            let table = Table {
                schema: Arc::new(Schema::new(vec![Field::new(
                    "value",
                    DataType::Int64,
                    false,
                )])),
                files: (0..count)
                    .map(|i| PartitionedFile::new(format!("{i}.parquet"), 10))
                    .collect(),
                cached: false,
                disabled: false,
            };
            let plan = table.scan(&ctx.state(), None, &[], None).await.unwrap();
            for (enabled, budget) in [(false, MAX_BYTES), (true, 0), (true, 9)] {
                let actual = install(
                    plan.clone(),
                    store.clone(),
                    0,
                    budget,
                    enabled,
                    Arc::default(),
                )
                .unwrap();
                assert!(Arc::ptr_eq(&actual, &plan));
            }
            if count > MAX_ENTRIES {
                assert!(Arc::ptr_eq(
                    &install(
                        plan.clone(),
                        store.clone(),
                        0,
                        MAX_BYTES,
                        true,
                        Arc::default()
                    )
                    .unwrap(),
                    &plan
                ));
            }
        }
    }

    fn s3(endpoint: &str) -> Arc<dyn ObjectStore> {
        Arc::new(
            object_store::aws::AmazonS3Builder::new()
                .with_retry(object_store::RetryConfig {
                    max_retries: 0,
                    ..Default::default()
                })
                .with_endpoint(endpoint)
                .with_allow_http(true)
                .with_region("us-east-1")
                .with_bucket_name("cache-measurement")
                .with_access_key_id("minioadmin")
                .with_secret_access_key("minioadmin")
                .build()
                .unwrap(),
        )
    }

    fn scanned_bytes(plan: &Arc<dyn ExecutionPlan>) -> usize {
        plan.metrics()
            .and_then(|m| m.sum_by_name("bytes_scanned"))
            .map(|m| m.as_usize())
            .unwrap_or(0)
            + plan
                .children()
                .iter()
                .map(|p| scanned_bytes(p))
                .sum::<usize>()
    }

    struct Proxy(std::process::Child);
    impl Drop for Proxy {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    async fn query(
        store: Arc<dyn ObjectStore>,
        size: u64,
        cached: bool,
    ) -> datafusion::common::Result<Vec<i64>> {
        let ctx = SessionContext::new();
        ctx.runtime_env()
            .register_object_store(&url::Url::parse("s3://cache-measurement").unwrap(), store);
        ctx.register_table(
            "metrics",
            Arc::new(Table {
                schema: Arc::new(Schema::new(vec![Field::new(
                    "value",
                    DataType::Int64,
                    false,
                )])),
                files: vec![PartitionedFile::new("mutations/data.parquet", size)],
                cached,
                disabled: false,
            }),
        )?;
        let batches = ctx
            .sql("SELECT value FROM metrics ORDER BY value")
            .await?
            .collect()
            .await?;
        Ok(batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect())
    }

    fn parquet(values: Vec<i64>) -> Bytes {
        let batch = RecordBatch::try_from_iter(vec![(
            "value",
            Arc::new(arrow_array::Int64Array::from(values)) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let mut body = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut body, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(body)
    }

    #[tokio::test]
    #[ignore = "requires real MinIO; set P_CACHE_TEST_MINIO_ENDPOINT and run --ignored --nocapture"]
    async fn http_mutations_and_faults() {
        use std::io::{BufRead, BufReader};
        let endpoint = std::env::var("P_CACHE_TEST_MINIO_ENDPOINT")
            .expect("HTTP test requires P_CACHE_TEST_MINIO_ENDPOINT");
        let dir = tempfile::tempdir_in(".").unwrap();
        let mode = dir.path().join("mode");
        std::fs::write(&mode, "normal").unwrap();
        let mut proxy = Proxy(
            std::process::Command::new("python3")
                .args([
                    "-u",
                    concat!(
                        env!("CARGO_MANIFEST_DIR"),
                        "/tests/fixtures/cache_http_proxy.py"
                    ),
                    &endpoint,
                    mode.to_str().unwrap(),
                ])
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let mut port = String::new();
        BufReader::new(proxy.0.stdout.take().unwrap())
            .read_line(&mut port)
            .unwrap();
        let backend = s3(&endpoint);
        let store: Arc<dyn ObjectStore> = Arc::new(MetricLayer::new(
            s3(&format!("http://127.0.0.1:{}", port.trim())),
            "http-mutations",
        ));
        let path = Path::from("mutations/data.parquet");
        let old = parquet(vec![1, 2, 3]);
        let new = parquet(vec![4, 5, 6]);
        assert_eq!(old.len(), new.len());
        backend.put(&path, old.clone().into()).await.unwrap();
        for _ in 0..2 {
            assert_eq!(
                query(store.clone(), old.len() as u64, true).await.unwrap(),
                [1, 2, 3]
            );
        }
        backend.put(&path, new.clone().into()).await.unwrap();
        assert_eq!(
            query(store.clone(), old.len() as u64, true).await.unwrap(),
            [4, 5, 6]
        );
        backend.delete(&path).await.unwrap();
        assert!(query(store.clone(), old.len() as u64, false).await.is_err());
        assert!(query(store.clone(), old.len() as u64, true).await.is_err());
        backend.put(&path, old.clone().into()).await.unwrap();
        assert_eq!(
            query(store.clone(), old.len() as u64, true).await.unwrap(),
            [1, 2, 3]
        );
        std::fs::write(&mode, "fail").unwrap();
        assert!(query(store.clone(), old.len() as u64, true).await.is_err());
        std::fs::write(&mode, "normal").unwrap();
        assert_eq!(
            query(store.clone(), old.len() as u64, true).await.unwrap(),
            [1, 2, 3]
        );
        backend.put(&path, new.clone().into()).await.unwrap();
        std::fs::write(&mode, "broken").unwrap();
        assert!(query(store.clone(), old.len() as u64, true).await.is_err());
        assert!(!CACHE.contains_key(
            12345,
            &Path::from("s3://cache-measurement/mutations/data.parquet")
        ));
        std::fs::write(&mode, "normal").unwrap();
        assert_eq!(
            query(store.clone(), new.len() as u64, true).await.unwrap(),
            [4, 5, 6]
        );
        for fault in ["absent", "weak", "full"] {
            // Remove a prior strong validator, then exercise two independent scans.
            backend.delete(&path).await.unwrap();
            assert!(query(store.clone(), old.len() as u64, true).await.is_err());
            backend.put(&path, new.clone().into()).await.unwrap();
            std::fs::write(&mode, fault).unwrap();
            std::fs::write(mode.with_extension("requests"), "").unwrap();
            if fault == "full" {
                let error = store
                    .get_opts(
                        &path,
                        GetOptions {
                            range: Some(GetRange::Bounded(0..MAX_FILE + 1)),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap_err();
                assert!(matches!(error, object_store::Error::Generic { .. }));
                assert!(
                    non_partial(&error),
                    "object_store non-partial error contract changed: {error:?}"
                );
            }
            let window = StorageMetricWindow::start("http-mutations");
            for _ in 0..2 {
                assert_eq!(
                    query(store.clone(), new.len() as u64, true).await.unwrap(),
                    [4, 5, 6]
                );
            }
            assert_eq!(window.delta().not_modified_requests, 0, "{fault}");
            if fault != "full" {
                assert_eq!(
                    std::fs::read_to_string(mode.with_extension("requests")).unwrap(),
                    "False\nFalse\n",
                    "{fault}"
                );
            }
            std::fs::write(&mode, "normal").unwrap();
        }
        std::fs::write(&mode, "headfail").unwrap();
        backend
            .put(&path, Bytes::from(vec![0; MAX_FILE as usize + 1]).into())
            .await
            .unwrap();
        let original = query(store.clone(), MAX_FILE + 1, false)
            .await
            .unwrap_err()
            .to_string();
        let recovered = query(store.clone(), MAX_FILE + 1, true)
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(
            recovered, original,
            "HEAD failure must preserve the metadata error"
        );
        std::fs::write(&mode, "normal").unwrap();
        // Unique integers defeat dictionary compression, producing a real large parquet file.
        let values = (0..100_000).collect::<Vec<i64>>();
        let large = parquet(values.clone());
        assert!(large.len() as u64 > MAX_FILE);
        backend.put(&path, large.clone().into()).await.unwrap();
        for size in [old.len(), large.len()] {
            assert_eq!(
                query(store.clone(), size as u64, true).await.unwrap(),
                values
            );
        }
        backend.put(&path, old.clone().into()).await.unwrap();
        for size in [large.len(), old.len()] {
            assert_eq!(
                query(store.clone(), size as u64, true).await.unwrap(),
                [1, 2, 3]
            );
        }
        backend.delete(&path).await.unwrap();
    }
}

#[cfg(test)]
mod phase3_track3b_tests {
    use super::*;
    use crate::storage::{LocalFS, ObjectStorage, StorageMetricWindow, metrics_layer::MetricLayer};
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::{
        datasource::{
            file_format::{FileFormat, parquet::ParquetFormat},
            listing::FileRange,
            physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource},
        },
        execution::object_store::ObjectStoreUrl,
        prelude::{SessionConfig, SessionContext},
    };
    use object_store::{ObjectStoreExt, local::LocalFileSystem, memory::InMemory};
    use parquet::{
        arrow::ArrowWriter,
        file::properties::{EnabledStatistics, WriterProperties},
    };
    use relative_path::RelativePath;

    pub(super) static GLOBAL_CACHE_TEST_LOCK: LazyLock<tokio::sync::Mutex<()>> =
        LazyLock::new(|| tokio::sync::Mutex::new(()));

    fn test_capacity(limit: usize) -> &'static ViewCapacity {
        Box::leak(Box::new(ViewCapacity::new(limit)))
    }

    fn test_parquet(values: Vec<i64>, page_index: bool) -> Bytes {
        let batch = RecordBatch::try_from_iter(vec![(
            "value",
            Arc::new(Int64Array::from(values)) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let mut body = Vec::new();
        let props = if page_index {
            WriterProperties::builder()
                .set_statistics_enabled(EnabledStatistics::Page)
                .build()
        } else {
            WriterProperties::default()
        };
        let mut writer = ArrowWriter::try_new(&mut body, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(body)
    }

    fn int64_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]))
    }

    async fn build_parquet_plan(
        ctx: &SessionContext,
        url: ObjectStoreUrl,
        files: Vec<PartitionedFile>,
    ) -> Arc<dyn datafusion::physical_plan::ExecutionPlan> {
        let schema = int64_schema();
        let source = ParquetSource::new(schema.clone());
        let conf = FileScanConfigBuilder::new(url, Arc::new(source))
            .with_file_groups(vec![FileGroup::new(files)])
            .build();
        ParquetFormat::default()
            .create_physical_plan(&ctx.state(), conf)
            .await
            .unwrap()
    }

    async fn collect_i64_values(
        plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        ctx: &SessionContext,
    ) -> datafusion::common::Result<Vec<i64>> {
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
        let mut values: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        values.sort_unstable();
        Ok(values)
    }

    fn scanned_bytes(plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>) -> usize {
        plan.metrics()
            .and_then(|m| m.sum_by_name("bytes_scanned"))
            .map(|m| m.as_usize())
            .unwrap_or(0)
            + plan
                .children()
                .iter()
                .map(|p| scanned_bytes(p))
                .sum::<usize>()
    }

    fn fs_path_to_object_path(path: &FsPath) -> Path {
        Path::from_filesystem_path(path).unwrap()
    }

    #[test]
    fn s1_retain_accounts_unadmitted_keys_against_capacity() {
        let cap = test_capacity(100);
        let view = RequestView::with_capacity(false, cap);
        let k1 = (401, Path::from("unadmitted-a.parquet"));
        let k2 = (401, Path::from("unadmitted-b.parquet"));

        assert!(view.retain(&k1, 60));
        assert_eq!(cap.used.load(Ordering::Acquire), 60);
        {
            let admission = view.admission.lock().unwrap();
            assert_eq!(admission.held, 60);
            assert_eq!(admission.reserved, 60);
        }

        // Second unadmitted body exceeding capacity must be refused.
        assert!(!view.retain(&k2, 60));
        assert_eq!(cap.used.load(Ordering::Acquire), 60);
        {
            let admission = view.admission.lock().unwrap();
            assert_eq!(admission.held, 60);
            assert_eq!(admission.reserved, 60);
        }

        drop(view);
        assert_eq!(cap.used.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn s2_local_capacity_overflow_degrades_to_pinned_fd_while_remote_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let bytes = test_parquet(vec![10, 20, 30, 40], false);
        let file_path = dir.path().join("overflow.parquet");
        std::fs::write(&file_path, &bytes).unwrap();
        let obj_path = fs_path_to_object_path(&file_path);

        // Tight capacity that cannot hold the parquet body.
        let tight_cap = test_capacity(64);
        let remote_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        remote_store
            .put(&Path::from("overflow.parquet"), bytes.clone().into())
            .await
            .unwrap();
        let remote_view = RequestView::with_capacity(false, tight_cap);
        assert!(
            load_planned(
                &remote_view,
                501,
                &remote_store,
                &Path::from("overflow.parquet"),
                "s3://bucket/",
                MAX_BYTES,
                bytes.len() as u64,
            )
            .await
            .is_err(),
            "remote must fail closed when VIEW_CAPACITY is saturated"
        );

        // Unranged LocalImmutable degrades cleanly to PinnedLocalFileReader.
        let local_view = Arc::new(RequestView::with_capacity(false, tight_cap));
        let local_store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let ctx = SessionContext::new();
        let plan = build_parquet_plan(
            &ctx,
            ObjectStoreUrl::parse("file:///").unwrap(),
            vec![PartitionedFile::new(
                obj_path.as_ref().to_owned(),
                bytes.len() as u64,
            )],
        )
        .await;
        let installed = install_with_policy(
            plan,
            local_store.clone(),
            ParquetCachePolicy::LocalImmutable {
                scope: 502,
                budget: MAX_BYTES,
                max_file_bytes: DEFAULT_LOCAL_MAX_FILE,
                validate: LocalValidationMode::InProcessInvalidation,
            },
            Arc::clone(&local_view),
        )
        .unwrap();
        let rows = collect_i64_values(installed, &ctx).await.unwrap();
        assert_eq!(rows, vec![10, 20, 30, 40]);

        // Ranged LocalImmutable must fail closed on VIEW_CAPACITY overflow so
        // sibling range partitions never mix inodes across rename-replace.
        let ranged_view = RequestView::with_capacity(false, tight_cap);
        assert!(
            load_planned_local(
                &ranged_view,
                503,
                &obj_path,
                &file_path,
                "file:///",
                MAX_BYTES,
                DEFAULT_LOCAL_MAX_FILE,
                LocalValidationMode::InProcessInvalidation,
                bytes.len() as u64,
                true,
            )
            .await
            .is_err(),
            "ranged LocalImmutable must fail closed when VIEW_CAPACITY is saturated"
        );

        // PinnedLocalFileReader stays inode-pinned even after unlink mid-scan.
        let metrics = ExecutionPlanMetricsSet::new();
        let file_metrics = ParquetFileMetrics::new(0, obj_path.as_ref(), &metrics);
        let mut pinned = PinnedLocalFileReader::open(file_path.clone(), file_metrics)
            .await
            .unwrap();
        std::fs::remove_file(&file_path).unwrap();
        assert!(!file_path.exists());
        let meta = pinned.get_metadata(None).await.unwrap();
        assert_eq!(meta.file_metadata().num_rows(), 4);
        let magic = pinned.get_bytes(0..4).await.unwrap();
        assert_eq!(&magic[..], b"PAR1");
        let ranges = pinned
            .get_byte_ranges(vec![4..8, 0..4, 2..6, 0..0])
            .await
            .unwrap();
        assert_eq!(ranges[0], bytes.slice(4..8));
        assert_eq!(ranges[1], bytes.slice(0..4));
        assert_eq!(ranges[2], bytes.slice(2..6));
        assert!(ranges[3].is_empty());
    }

    #[tokio::test]
    async fn s3_shrink_bug_a_large_planned_to_small_actual_succeeds_without_bypass() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let small = test_parquet(vec![10, 20, 30], false);
        assert!((small.len() as u64) < MAX_FILE);
        store
            .put(&Path::from("shrink-a.parquet"), small.clone().into())
            .await
            .unwrap();

        let cap = test_capacity(0);
        let view = Arc::new(RequestView::with_capacity(false, cap));
        let ctx = SessionContext::new();
        ctx.runtime_env()
            .register_object_store(&url::Url::parse("s3://shrink-a").unwrap(), store.clone());
        // Stale manifest claims a 1 MiB file (> MAX_FILE and > DataFusion's
        // 512 KiB default footer prefetch window) while actual object is small.
        let stale_large = 1024 * 1024;
        let plan = build_parquet_plan(
            &ctx,
            ObjectStoreUrl::parse("s3://shrink-a").unwrap(),
            vec![PartitionedFile::new("shrink-a.parquet", stale_large)],
        )
        .await;
        let installed = install_with_policy(
            plan,
            store,
            ParquetCachePolicy::Remote {
                scope: 601,
                budget: MAX_BYTES,
            },
            Arc::clone(&view),
        )
        .unwrap();
        let rows = collect_i64_values(installed, &ctx).await.unwrap();
        assert_eq!(rows, vec![10, 20, 30]);
        assert_eq!(
            cap.used.load(Ordering::Acquire),
            0,
            "Bug A recovery must not bypass VIEW_CAPACITY"
        );
    }

    #[tokio::test]
    async fn s4_shrink_bug_b_small_grew_large_then_shrunk_recovers_without_clobber() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("shrink-b.parquet");
        let large = test_parquet((0..100_000).collect(), false);
        assert!(large.len() as u64 > MAX_FILE);
        let small = test_parquet(vec![7, 8, 9], false);
        assert!((small.len() as u64) < MAX_FILE);
        store.put(&path, large.clone().into()).await.unwrap();

        let cap = test_capacity(VIEW_BYTES_LIMIT);
        let view = Arc::new(RequestView::with_capacity(false, cap));
        let factory = SmallFileReaderFactory {
            view: Arc::clone(&view),
            mode: ReaderMode::Remote {
                scope: 602,
                budget: MAX_BYTES,
            },
            namespace: "s3://shrink-b/".to_owned(),
            store: store.clone(),
            fallback: Arc::new(DefaultParquetFileReaderFactory::new(store.clone())),
        };
        let metrics = ExecutionPlanMetricsSet::new();
        // Planned size <= MAX_FILE, so Reader::init calls load_planned and
        // memoizes (large.len(), ViewBody::UncachedRemote) in view.files.
        let file = PartitionedFile::new("shrink-b.parquet", 4096);
        let mut reader = factory.create_reader(0, file, None, &metrics).unwrap();
        // Trigger init via a dummy get_bytes? No — drive init via load_planned
        // first so the memoized cell holds (large.len(), UncachedRemote), then
        // shrink the object BEFORE get_metadata runs!
        let (observed_size, observed_body) =
            load_planned(&view, 602, &store, &path, "s3://shrink-b/", MAX_BYTES, 4096)
                .await
                .unwrap();
        assert_eq!(observed_size, large.len() as u64);
        assert!(matches!(observed_body, ViewBody::UncachedRemote));

        // Now shrink the file on the store before get_metadata runs.
        store.put(&path, small.clone().into()).await.unwrap();

        // Old buggy code reset `self.initialized = false` and re-entered
        // `self.init()`, which read the memoized `(large.len(), None)` and
        // clobbered `object_meta.size` back to `large.len()`, failing!
        let meta = reader.get_metadata(None).await.unwrap();
        assert_eq!(meta.file_metadata().num_rows(), 3);
    }

    #[tokio::test]
    async fn s5_shrink_bug_c_ranged_shrink_fails_closed() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let small = test_parquet(vec![1, 2, 3], false);
        let path = Path::from("shrink-c.parquet");
        store.put(&path, small.clone().into()).await.unwrap();

        let cap = test_capacity(VIEW_BYTES_LIMIT);
        let view = Arc::new(RequestView::with_capacity(false, cap));
        let factory = SmallFileReaderFactory {
            view,
            mode: ReaderMode::Remote {
                scope: 603,
                budget: MAX_BYTES,
            },
            namespace: "s3://shrink-c/".to_owned(),
            store: store.clone(),
            fallback: Arc::new(DefaultParquetFileReaderFactory::new(store.clone())),
        };
        let metrics = ExecutionPlanMetricsSet::new();

        // Case 1: planned <= MAX_FILE, shrunk before init -> fail closed.
        let mut ranged_small = PartitionedFile::new("shrink-c.parquet", small.len() as u64 + 2048);
        ranged_small.range = Some(FileRange { start: 0, end: 512 });
        let mut reader1 = factory
            .create_reader(0, ranged_small, None, &metrics)
            .unwrap();
        assert!(
            reader1.get_metadata(None).await.is_err(),
            "ranged shrink (small planned) must fail closed"
        );

        // Case 2: planned > MAX_FILE, shrunk before get_metadata -> fail closed.
        let mut ranged_large = PartitionedFile::new("shrink-c.parquet", MAX_FILE + 4096);
        ranged_large.range = Some(FileRange { start: 0, end: 512 });
        let mut reader2 = factory
            .create_reader(1, ranged_large, None, &metrics)
            .unwrap();
        assert!(
            reader2.get_metadata(None).await.is_err(),
            "ranged shrink (large planned) must fail closed"
        );

        // Case 3: LocalImmutable ranged shrink -> fail closed.
        let dir = tempfile::tempdir().unwrap();
        let local_file = dir.path().join("shrink-c-local.parquet");
        std::fs::write(&local_file, &small).unwrap();
        let local_obj = fs_path_to_object_path(&local_file);
        let local_store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let local_factory = SmallFileReaderFactory {
            view: Arc::new(RequestView::with_capacity(false, cap)),
            mode: ReaderMode::LocalImmutable {
                scope: 604,
                budget: MAX_BYTES,
                max_file_bytes: DEFAULT_LOCAL_MAX_FILE,
                validate: LocalValidationMode::Stat,
                admitted_to_cache: true,
            },
            namespace: "file:///".to_owned(),
            store: local_store.clone(),
            fallback: Arc::new(DefaultParquetFileReaderFactory::new(local_store)),
        };
        let mut local_ranged =
            PartitionedFile::new(local_obj.as_ref().to_owned(), small.len() as u64 + 1024);
        local_ranged.range = Some(FileRange { start: 0, end: 256 });
        let mut local_reader = local_factory
            .create_reader(2, local_ranged, None, &metrics)
            .unwrap();
        assert!(
            local_reader.get_metadata(None).await.is_err(),
            "LocalImmutable ranged shrink must fail closed"
        );
    }

    #[test]
    fn s6_sharded_concurrent_access_poison_recovery_and_zero_budget() {
        // In-place LRU promotion order on CacheShard.
        let mut shard = CacheShard::default();
        let body3 = || {
            Arc::new(CachedBody::new_remote(
                Bytes::from(vec![1u8; 3]),
                Some("e".into()),
            ))
        };
        shard.insert((1, Path::from("a")), body3(), 3, 6, MAX_ENTRIES);
        shard.insert((1, Path::from("b")), body3(), 3, 6, MAX_ENTRIES);
        assert!(shard.get(&(1, Path::from("a"))).is_some());
        shard.insert((1, Path::from("c")), body3(), 3, 6, MAX_ENTRIES);
        assert!(shard.get(&(1, Path::from("a"))).is_some(), "MRU entry kept");
        assert!(
            shard.get(&(1, Path::from("b"))).is_none(),
            "LRU entry evicted"
        );
        assert!(shard.get(&(1, Path::from("c"))).is_some());

        // Zero budget admits nothing, including 0-byte payloads.
        let cache = Arc::new(ShardedCache::new());
        let empty = Arc::new(CachedBody::new_remote(Bytes::new(), Some("e".into())));
        assert!(!cache.insert_with_epoch(1, Path::from("zero.parquet"), empty, 0, None));
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.bytes(), 0);

        // Concurrent 16-thread stress across shards stays within budget.
        let budget = 16 * 1024;
        let handles: Vec<_> = (0..16)
            .map(|tid| {
                let cache = Arc::clone(&cache);
                std::thread::spawn(move || {
                    for i in 0..200 {
                        let p = Path::from(format!("t{tid}/file-{i}.parquet"));
                        let b = Arc::new(CachedBody::new_remote(
                            Bytes::from(vec![tid as u8; 256]),
                            Some(format!("e{i}")),
                        ));
                        cache.insert_with_epoch(tid, p.clone(), b, budget, None);
                        let _ = cache.get(tid, &p);
                        if i % 7 == 0 {
                            cache.remove(tid, &p);
                        }
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert!(cache.bytes() <= budget);
        assert!(cache.len() <= MAX_ENTRIES);

        // Poison a shard mutex and verify all subsequent operations recover.
        let target_path = Path::from("poisoned-target.parquet");
        let target_shard = shard_index(777, &target_path);
        let cache_for_panic = Arc::clone(&cache);
        let panicked = std::thread::spawn(move || {
            let _guard = cache_for_panic.shards[target_shard].lock().unwrap();
            panic!("intentional shard mutex poison");
        })
        .join();
        assert!(panicked.is_err());
        assert!(cache.shards[target_shard].is_poisoned());

        let body = Arc::new(CachedBody::new_remote(
            Bytes::from_static(b"recovered"),
            Some("v1".into()),
        ));
        assert!(cache.insert_with_epoch(777, target_path.clone(), body, budget, None));
        assert_eq!(
            cache.get(777, &target_path).unwrap().bytes,
            Bytes::from_static(b"recovered")
        );
        assert!(cache.clear() > 0);
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.bytes(), 0);
    }

    #[tokio::test]
    async fn s7_bound_parquet_metadata_avoids_reparse_and_charges_budget() {
        let _soft_guard = crate::handlers::http::resource_check::SOFT_PRESSURE_TEST_LOCK
            .lock()
            .await;
        let _guard = GLOBAL_CACHE_TEST_LOCK.lock().await;
        invalidate_prefix(701, "");

        let dir = tempfile::tempdir().unwrap();
        let bytes = test_parquet((0..500).collect(), true);
        let file_path = dir.path().join("indexed.parquet");
        std::fs::write(&file_path, &bytes).unwrap();
        let obj_path = fs_path_to_object_path(&file_path);
        let cache_key = Path::from(format!("file:///{}", obj_path.as_ref()));

        let local_store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let mut config = SessionConfig::new();
        config.options_mut().execution.parquet.enable_page_index = true;
        let ctx_idx = SessionContext::new_with_config(config);

        // Cold scan with page index -> parses once; warm scan -> 0 parses.
        for run in 0..2 {
            let plan = build_parquet_plan(
                &ctx_idx,
                ObjectStoreUrl::parse("file:///").unwrap(),
                vec![PartitionedFile::new(
                    obj_path.as_ref().to_owned(),
                    bytes.len() as u64,
                )],
            )
            .await;
            let installed = install_with_policy(
                plan,
                local_store.clone(),
                ParquetCachePolicy::local_immutable(
                    701,
                    MAX_BYTES,
                    LocalValidationMode::InProcessInvalidation,
                ),
                Arc::new(RequestView::default()),
            )
            .unwrap();
            let rows = collect_i64_values(installed, &ctx_idx).await.unwrap();
            assert_eq!(rows.len(), 500, "run={run}");
        }
        let resident = CACHE.get(701, &cache_key).expect("resident cached body");
        assert_eq!(
            resident.parse_count.load(Ordering::Relaxed),
            1,
            "warm scan must reuse bound ParquetMetaData without re-parsing Thrift footer"
        );

        // Scan with enable_page_index = false still reuses cached metadata (0 parses).
        let mut no_idx_cfg = SessionConfig::new();
        no_idx_cfg.options_mut().execution.parquet.enable_page_index = false;
        let ctx_no_idx = SessionContext::new_with_config(no_idx_cfg);
        let plan = build_parquet_plan(
            &ctx_no_idx,
            ObjectStoreUrl::parse("file:///").unwrap(),
            vec![PartitionedFile::new(
                obj_path.as_ref().to_owned(),
                bytes.len() as u64,
            )],
        )
        .await;
        let installed = install_with_policy(
            plan,
            local_store.clone(),
            ParquetCachePolicy::local_immutable(
                701,
                MAX_BYTES,
                LocalValidationMode::InProcessInvalidation,
            ),
            Arc::new(RequestView::default()),
        )
        .unwrap();
        assert_eq!(
            collect_i64_values(installed, &ctx_no_idx)
                .await
                .unwrap()
                .len(),
            500
        );
        assert_eq!(
            resident.parse_count.load(Ordering::Relaxed),
            1,
            "Skip page-index scan must reuse bound metadata with 0 parses"
        );

        // Cache byte accounting includes both raw file bytes AND ParquetMetaData::memory_size().
        let freed = invalidate_prefix(701, "");
        assert!(
            freed > bytes.len(),
            "charged cache bytes ({freed}) must exceed raw file size ({}) once metadata is charged",
            bytes.len()
        );

        // Tight budget eviction when metadata charging pushes total over budget.
        let tight_cache = ShardedCache::new();
        let body = Arc::new(CachedBody::new_local(
            bytes.clone(),
            file_path.clone(),
            None,
        ));
        let key = Path::from("tight-meta.parquet");
        let tight_budget = bytes.len() + 1;
        assert!(tight_cache.insert_with_epoch(
            702,
            key.clone(),
            Arc::clone(&body),
            tight_budget,
            None
        ));
        let (meta, delta) = body.get_or_parse_metadata(None).unwrap();
        assert!(delta == meta.memory_size() && delta > 1);
        tight_cache.charge_metadata(702, &key, &body, delta, tight_budget);
        assert!(
            tight_cache.bytes() <= tight_budget,
            "metadata charge over budget must evict to keep total_bytes <= budget"
        );
    }

    #[tokio::test]
    async fn local_immutable_warm_hit_zero_store_reads_stat_ctime_non_thrash_and_staging_bypass() {
        let _soft_guard = crate::handlers::http::resource_check::SOFT_PRESSURE_TEST_LOCK
            .lock()
            .await;
        let _guard = GLOBAL_CACHE_TEST_LOCK.lock().await;
        invalidate_prefix(801, "");
        invalidate_prefix(803, "");

        let dir = tempfile::tempdir().unwrap();
        let mut pfiles = Vec::new();
        let mut expected = Vec::new();
        for i in 0..16i64 {
            let vals: Vec<i64> = (i * 10..(i + 1) * 10).collect();
            expected.extend_from_slice(&vals);
            let bytes = test_parquet(vals, true);
            let path = dir.path().join(format!("part-{i}.parquet"));
            std::fs::write(&path, &bytes).unwrap();
            pfiles.push(PartitionedFile::new(
                fs_path_to_object_path(&path).as_ref().to_owned(),
                bytes.len() as u64,
            ));
        }

        let store: Arc<dyn ObjectStore> =
            Arc::new(MetricLayer::new(LocalFileSystem::new(), "local-imm-test"));
        let mut cfg = SessionConfig::new();
        cfg.options_mut().execution.parquet.enable_page_index = true;
        let ctx = SessionContext::new_with_config(cfg);
        ctx.runtime_env()
            .register_object_store(&url::Url::parse("file:///").unwrap(), store.clone());

        // Reference uncached scan bytes_scanned.
        let ref_plan = build_parquet_plan(
            &ctx,
            ObjectStoreUrl::parse("file:///").unwrap(),
            pfiles.clone(),
        )
        .await;
        let ref_rows = collect_i64_values(ref_plan.clone(), &ctx).await.unwrap();
        let ref_scanned = scanned_bytes(&ref_plan);
        assert_eq!(ref_rows, expected);

        let window = StorageMetricWindow::start("local-imm-test");
        for run in 0..2 {
            let plan = build_parquet_plan(
                &ctx,
                ObjectStoreUrl::parse("file:///").unwrap(),
                pfiles.clone(),
            )
            .await;
            let installed = install_with_policy(
                plan,
                store.clone(),
                ParquetCachePolicy::local_immutable(
                    801,
                    MAX_BYTES,
                    LocalValidationMode::InProcessInvalidation,
                ),
                Arc::new(RequestView::default()),
            )
            .unwrap();
            let rows = collect_i64_values(installed.clone(), &ctx).await.unwrap();
            assert_eq!(rows, expected, "run={run}");
            assert_eq!(
                scanned_bytes(&installed),
                ref_scanned,
                "bytes_scanned parity on run={run}"
            );
        }
        // LocalImmutable bypasses LocalFileSystem's chunked_stream completely.
        let delta = window.delta();
        assert_eq!(delta.get_requests, 0);
        assert_eq!(delta.get_ranges_requests, 0);
        for pf in &pfiles {
            let key = Path::from(format!("file:///{}", pf.object_meta.location));
            let body = CACHE
                .get(801, &key)
                .expect("every local parquet file must remain resident");
            assert_eq!(
                body.parse_count.load(Ordering::Relaxed),
                1,
                "each file must be parsed once on cold run and 0 times on warm run"
            );
        }

        // Stat mode + ctime non-thrash: hard-link/unlink bumps ctime & nlink
        // (like staging query leases) and must NOT invalidate the cache entry.
        let local_cache = ShardedCache::new();
        let stat_path = dir.path().join("stat-ctime.parquet");
        let v1 = test_parquet(vec![100, 200], false);
        std::fs::write(&stat_path, &v1).unwrap();
        let stat_obj = fs_path_to_object_path(&stat_path);

        let first = match load_local_immutable(
            &local_cache,
            802,
            &stat_obj,
            &stat_path,
            "file:///",
            MAX_BYTES,
            DEFAULT_LOCAL_MAX_FILE,
            LocalValidationMode::Stat,
            v1.len() as u64,
        )
        .await
        .unwrap()
        {
            LocalLoadResult::Cached(b) => b,
            LocalLoadResult::LargePinned { .. } => panic!("expected cached small file"),
        };

        // Simulate staging hard-link lease creation & drop (bumps ctime).
        let lease_link = dir.path().join("sim.lease");
        std::fs::hard_link(&stat_path, &lease_link).unwrap();
        std::fs::remove_file(&lease_link).unwrap();

        let second = match load_local_immutable(
            &local_cache,
            802,
            &stat_obj,
            &stat_path,
            "file:///",
            MAX_BYTES,
            DEFAULT_LOCAL_MAX_FILE,
            LocalValidationMode::Stat,
            v1.len() as u64,
        )
        .await
        .unwrap()
        {
            LocalLoadResult::Cached(b) => b,
            LocalLoadResult::LargePinned { .. } => panic!("expected cached small file"),
        };
        assert!(
            Arc::ptr_eq(&first, &second),
            "ctime bump from hard-link lease must NOT thrash Stat-validated cache"
        );

        // Atomic rename replacement with new content must be detected immediately.
        let v2 = test_parquet(vec![300, 400, 500], false);
        let tmp = dir.path().join("replace.tmp");
        std::fs::write(&tmp, &v2).unwrap();
        std::fs::rename(&tmp, &stat_path).unwrap();
        let third = match load_local_immutable(
            &local_cache,
            802,
            &stat_obj,
            &stat_path,
            "file:///",
            MAX_BYTES,
            DEFAULT_LOCAL_MAX_FILE,
            LocalValidationMode::Stat,
            v1.len() as u64,
        )
        .await
        .unwrap()
        {
            LocalLoadResult::Cached(b) => b,
            LocalLoadResult::LargePinned { .. } => panic!("expected cached small file"),
        };
        assert!(!Arc::ptr_eq(&first, &third));
        assert_eq!(third.bytes, v2);

        // Ephemeral staging leases & temp files must bypass LocalImmutable completely.
        let lease_dir = dir.path().join(".query-parquet-9999-1-abcd");
        std::fs::create_dir_all(&lease_dir).unwrap();
        let lease_file = lease_dir.join("0.lease");
        std::fs::write(&lease_file, &v1).unwrap();
        assert!(!is_cacheable_local_parquet_path(&lease_file));
        assert!(!is_cacheable_local_parquet_path(
            &dir.path().join(".parseable-upload-123.tmp")
        ));
        assert!(!is_cacheable_local_parquet_path(
            &dir.path().join("foo.parquet.partial")
        ));
        assert!(!is_cacheable_local_parquet_path(
            &dir.path().join("manifest.json")
        ));

        invalidate_prefix(801, "");
        invalidate_prefix(803, "");
        let lease_obj = fs_path_to_object_path(&lease_file);
        let lease_plan = build_parquet_plan(
            &ctx,
            ObjectStoreUrl::parse("file:///").unwrap(),
            vec![PartitionedFile::new(
                lease_obj.as_ref().to_owned(),
                v1.len() as u64,
            )],
        )
        .await;
        let returned = install_with_policy(
            lease_plan.clone(),
            store,
            ParquetCachePolicy::local_immutable(
                803,
                MAX_BYTES,
                LocalValidationMode::InProcessInvalidation,
            ),
            Arc::new(RequestView::default()),
        )
        .unwrap();
        assert!(
            Arc::ptr_eq(&returned, &lease_plan),
            "staging lease scan must bypass LocalImmutable untouched"
        );
        assert!(!CACHE.contains_key(803, &Path::from(format!("file:///{}", lease_obj.as_ref()))));
    }

    #[tokio::test]
    async fn localfs_overwrite_retention_delete_and_epoch_guard() {
        let _soft_guard = crate::handlers::http::resource_check::SOFT_PRESSURE_TEST_LOCK
            .lock()
            .await;
        let _guard = GLOBAL_CACHE_TEST_LOCK.lock().await;
        invalidate_prefix(901, "");

        let dir = tempfile::tempdir().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());
        let rel = RelativePath::new("logs/date=2026-01-01/part.parquet");
        let v1 = test_parquet(vec![1, 2, 3], false);
        let v2 = test_parquet(vec![4, 5, 6], false);
        assert_eq!(v1.len(), v2.len());
        storage.put_object(rel, v1.clone(), &None).await.unwrap();

        let abs = storage.path_in_root(rel);
        let obj = fs_path_to_object_path(&abs);
        let cache_key = Path::from(format!("file:///{}", obj.as_ref()));
        let ctx = SessionContext::new();
        let local_store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());

        let run_query = |size: u64| {
            let ctx = ctx.clone();
            let local_store = local_store.clone();
            let obj = obj.clone();
            async move {
                let plan = build_parquet_plan(
                    &ctx,
                    ObjectStoreUrl::parse("file:///").unwrap(),
                    vec![PartitionedFile::new(obj.as_ref().to_owned(), size)],
                )
                .await;
                let installed = install_with_policy(
                    plan,
                    local_store,
                    ParquetCachePolicy::local_immutable(
                        901,
                        MAX_BYTES,
                        LocalValidationMode::InProcessInvalidation,
                    ),
                    Arc::new(RequestView::default()),
                )
                .unwrap();
                collect_i64_values(installed, &ctx).await
            }
        };

        assert_eq!(run_query(v1.len() as u64).await.unwrap(), vec![1, 2, 3]);
        assert!(CACHE.contains_key(901, &cache_key));

        // Overwrite same-size Parquet via LocalFS::put_object -> must invalidate immediately!
        storage.put_object(rel, v2.clone(), &None).await.unwrap();
        assert!(
            !CACHE.contains_key(901, &cache_key),
            "LocalFS::put_object must invalidate cache"
        );
        assert_eq!(run_query(v2.len() as u64).await.unwrap(), vec![4, 5, 6]);
        assert!(CACHE.contains_key(901, &cache_key));

        // Retention delete_prefix -> must invalidate immediately and subsequent scan errors.
        storage
            .delete_prefix(RelativePath::new("logs/date=2026-01-01"), &None)
            .await
            .unwrap();
        assert!(
            !CACHE.contains_key(901, &cache_key),
            "LocalFS::delete_prefix must evict cached partition files"
        );
        assert!(run_query(v2.len() as u64).await.is_err());

        // Upload via upload_multipart, cache, then delete_stream -> must invalidate.
        let staged = dir.path().join("staged.parquet");
        std::fs::write(&staged, &v1).unwrap();
        let rel2 = RelativePath::new("metrics/date=2026-01-02/m.parquet");
        storage
            .upload_multipart(rel2, &staged, &None)
            .await
            .unwrap();
        let abs2 = storage.path_in_root(rel2);
        let obj2 = fs_path_to_object_path(&abs2);
        let cache_key2 = Path::from(format!("file:///{}", obj2.as_ref()));
        let _ = load_local_immutable(
            &CACHE,
            901,
            &obj2,
            &abs2,
            "file:///",
            MAX_BYTES,
            DEFAULT_LOCAL_MAX_FILE,
            LocalValidationMode::InProcessInvalidation,
            v1.len() as u64,
        )
        .await
        .unwrap();
        assert!(CACHE.contains_key(901, &cache_key2));
        storage.delete_stream("metrics", &None).await.unwrap();
        assert!(
            !CACHE.contains_key(901, &cache_key2),
            "LocalFS::delete_stream must evict cached stream files"
        );

        // Epoch guard blocks late stale fill after invalidation.
        let cache = ShardedCache::new();
        let cleaned_abs = path_clean::clean(&abs);
        let epoch_before = cache.local_epoch_for(&cleaned_abs);
        cache.invalidate_local_path(&abs);
        let stale = Arc::new(CachedBody::new_local(v1, cleaned_abs, None));
        assert!(
            !cache.insert_local_with_epoch(
                902,
                Path::from("stale.parquet"),
                stale,
                MAX_BYTES,
                epoch_before,
            ),
            "late cold fill started before invalidation must not repopulate cache"
        );
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn budget_coupling_with_query_memory_limit() {
        const MIB: usize = 1024 * 1024;
        const GIB: u64 = 1024 * 1024 * 1024;
        use crate::option::Mode;

        // Abundant RAM (16 GiB, Mode::All -> 8 GiB pool, 8 GiB headroom): keeps 64 MiB default.
        assert_eq!(
            resolve_small_file_cache_budget(
                DEFAULT_SMALL_FILE_CACHE_SIZE,
                false,
                None,
                Mode::All,
                16 * GIB,
            ),
            64 * MIB
        );

        // Tight 512 MiB container with explicit P_QUERY_MEMORY_LIMIT = 400 MiB ->
        // headroom = 112 MiB, headroom / 4 = 28 MiB.
        assert_eq!(
            resolve_small_file_cache_budget(
                DEFAULT_SMALL_FILE_CACHE_SIZE,
                false,
                Some(400 * MIB),
                Mode::All,
                512 * MIB as u64,
            ),
            28 * MIB
        );

        // Tight 256 MiB container in Mode::Query (70% pool -> 30% headroom = 76.8 MiB -> /4 = 19.2 MiB).
        let expected_256 = (256 * MIB - ((256 * MIB) as f64 * 0.70) as usize) / 4;
        assert_eq!(
            resolve_small_file_cache_budget(
                DEFAULT_SMALL_FILE_CACHE_SIZE,
                false,
                None,
                Mode::Query,
                256 * MIB as u64,
            ),
            expected_256
        );

        // Zero headroom disables default cache cleanly.
        assert_eq!(
            resolve_small_file_cache_budget(
                DEFAULT_SMALL_FILE_CACHE_SIZE,
                false,
                Some(512 * MIB),
                Mode::All,
                512 * MIB as u64,
            ),
            0
        );

        // Explicit P_SMALL_FILE_CACHE_SIZE override is respected verbatim.
        assert_eq!(
            resolve_small_file_cache_budget(
                128 * MIB,
                true,
                Some(512 * MIB),
                Mode::All,
                512 * MIB as u64,
            ),
            128 * MIB
        );

        // Configured 0 always disables caching.
        assert_eq!(
            resolve_small_file_cache_budget(0, false, None, Mode::All, 16 * GIB),
            0
        );
    }

    #[tokio::test]
    async fn soft_pressure_relief_clears_all_shards_and_bound_metadata() {
        let _soft_guard = crate::handlers::http::resource_check::SOFT_PRESSURE_TEST_LOCK
            .lock()
            .await;
        let _guard = GLOBAL_CACHE_TEST_LOCK.lock().await;
        invalidate_prefix(990, "");

        let dir = tempfile::tempdir().unwrap();
        let mut raw_total = 0usize;
        let mut keys = Vec::with_capacity(32);
        for i in 0..32 {
            let bytes = test_parquet(vec![i, i + 1, i + 2], true);
            raw_total += bytes.len();
            let path = dir.path().join(format!("pressure-{i}.parquet"));
            std::fs::write(&path, &bytes).unwrap();
            let obj = fs_path_to_object_path(&path);
            let key = Path::from(format!("file:///{}", obj.as_ref()));
            let body = Arc::new(CachedBody::new_local(bytes, path, None));
            assert!(CACHE.insert_with_epoch(990, key.clone(), Arc::clone(&body), MAX_BYTES, None));
            let (_meta, delta) = body.get_or_parse_metadata(None).unwrap();
            CACHE.charge_metadata(990, &key, &body, delta, MAX_BYTES);
            keys.push(key);
        }

        assert!(keys.iter().all(|k| CACHE.contains_key(990, k)));
        assert!(
            CACHE.bytes() > raw_total,
            "resident bytes must include bound ParquetMetaData"
        );

        crate::handlers::http::resource_check::run_soft_pressure_relief();

        assert!(
            keys.iter().all(|k| !CACHE.contains_key(990, k)),
            "soft pressure must evict every shard"
        );
        assert_eq!(
            invalidate_prefix(990, ""),
            0,
            "soft pressure must release both raw bodies and bound ParquetMetaData"
        );
    }
}

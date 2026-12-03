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

//! Process-wide, short-lived cache for read-mostly stream metadata.
//!
//! Dashboards fire many concurrent queries at one stream. Without this cache
//! every query re-fetches and decodes the same `.stream.json` and manifests.
//! Entries are coalesced (concurrent misses share one load), bounded, and
//! expire `P_METADATA_CACHE_TTL_MS` milliseconds after they were filled
//! (default 2000, `0` disables the cache).
//!
//! Each kind of entry is bounded twice: in entries, and in the bytes its
//! values hold. A decoded manifest of a busy stream is megabytes, so a count
//! alone bounds very little. Room is made an entry at a time: the entries
//! past their TTL first, then the ones filled longest ago. A value is charged
//! when its load completes; a value that is over the byte limit by itself is
//! still kept, alone, so that the queries of a burst share its load. A slot
//! that is still loading holds no bytes and is the last to make way.
//!
//! Every metastore write that changes what an entry describes (stream JSON,
//! manifests, partitions, schema, stream deletion) invalidates the stream's
//! entries after the write returns, so writes made on this node are visible to
//! the next read without waiting for the TTL. Writes made by other nodes become
//! visible after at most one TTL. Callers must bypass the cache for reads that
//! need staging-window freshness.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    hash::Hash,
    sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use bytes::Bytes;
use indexmap::IndexSet;

use crate::{catalog::manifest::Manifest, storage::ObjectStoreFormat};

const DEFAULT_TTL_MS: u64 = 2000;
/// Upper bound on resident manifests; one per stream partition per node.
const MAX_MANIFESTS: usize = 4096;
/// Upper bound on resident per-stream (and per-tenant listing) entries.
const MAX_STREAMS: usize = 1024;
/// Upper bound on the bytes of resident manifests, as
/// [`Manifest::memory_size`] estimates them.
const MAX_MANIFEST_BYTES: usize = 128 * 1024 * 1024;
/// Upper bound on the bytes of resident stream JSONs: half of it for the raw
/// `.stream.json` of every node of a stream, half for the decoded ones.
const MAX_STREAM_JSON_BYTES: usize = 32 * 1024 * 1024;
/// Upper bound on the bytes of each kind of resident listing: the date
/// partitions of a stream, and the streams of a tenant.
const MAX_LISTING_BYTES: usize = 4 * 1024 * 1024;

pub const TTL_ENV: &str = "P_METADATA_CACHE_TTL_MS";

pub static METADATA_CACHE: LazyLock<MetadataCache> =
    LazyLock::new(|| MetadataCache::new(parse_ttl(std::env::var(TTL_ENV).ok().as_deref())));

/// Drops every entry of the process-wide cache, for a process that is short
/// of memory. Nothing is lost but the loads the entries saved: the next reads
/// fetch and decode again, and a load in flight still serves its waiters.
pub fn clear_metadata_cache() -> Evicted {
    METADATA_CACHE.clear()
}

/// Drops the entries of the process-wide cache that are past their TTL. They
/// are never served again, and otherwise stay until room is needed.
pub fn evict_expired() -> Evicted {
    METADATA_CACHE.evict_expired()
}

fn parse_ttl(value: Option<&str>) -> Duration {
    let millis = match value.map(str::trim) {
        None | Some("") => DEFAULT_TTL_MS,
        Some(value) => value.parse::<u64>().unwrap_or_else(|_| {
            tracing::warn!(
                "{TTL_ENV}={value:?} is not a number of milliseconds; using {DEFAULT_TTL_MS}"
            );
            DEFAULT_TTL_MS
        }),
    };
    Duration::from_millis(millis)
}

/// Entries dropped from the cache, and the bytes that were charged for them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Evicted {
    pub entries: usize,
    pub bytes: usize,
}

/// Bytes a cached value is charged for against the byte limit of its kind:
/// an estimate of what the value keeps in memory.
trait CacheWeight {
    fn cache_weight(&self) -> usize;
}

impl CacheWeight for Option<Manifest> {
    fn cache_weight(&self) -> usize {
        self.as_ref().map_or(0, Manifest::memory_size)
    }
}

impl CacheWeight for ObjectStoreFormat {
    fn cache_weight(&self) -> usize {
        // Account for variable-size collections that grow with the stream:
        // manifest list, log sources + fields, permissions, tags, and labels.
        let manifests = &self.snapshot.manifest_list;
        let log_source_bytes = self.log_source.capacity()
            * std::mem::size_of::<crate::event::format::LogSourceEntry>()
            + self
                .log_source
                .iter()
                .map(|entry| {
                    let name_bytes = match &entry.log_source_format {
                        crate::event::format::LogSource::Custom(name) => name.capacity(),
                        _ => 0,
                    };
                    let fields_bytes = entry.fields.capacity() * std::mem::size_of::<String>()
                        + entry.fields.iter().map(String::capacity).sum::<usize>();
                    name_bytes + fields_bytes
                })
                .sum::<usize>();
        let permissions_bytes = self.permissions.capacity()
            * std::mem::size_of::<crate::storage::Permisssion>()
            + self
                .permissions
                .iter()
                .map(|perm| {
                    perm.id.capacity()
                        + perm.group.capacity()
                        + perm.access.capacity() * std::mem::size_of::<String>()
                        + perm.access.iter().map(String::capacity).sum::<usize>()
                })
                .sum::<usize>();
        let labels_bytes = self.dataset_labels.capacity() * std::mem::size_of::<String>()
            + self
                .dataset_labels
                .iter()
                .map(String::capacity)
                .sum::<usize>();
        let tags_bytes =
            self.dataset_tags.capacity() * std::mem::size_of::<crate::handlers::DatasetTag>();

        std::mem::size_of::<Self>()
            + manifests.capacity() * std::mem::size_of::<crate::catalog::snapshot::ManifestItem>()
            + manifests
                .iter()
                .map(|item| item.manifest_path.capacity())
                .sum::<usize>()
            + log_source_bytes
            + permissions_bytes
            + labels_bytes
            + tags_bytes
    }
}

impl CacheWeight for Vec<Bytes> {
    fn cache_weight(&self) -> usize {
        self.capacity() * std::mem::size_of::<Bytes>() + self.iter().map(Bytes::len).sum::<usize>()
    }
}

impl CacheWeight for Vec<String> {
    fn cache_weight(&self) -> usize {
        self.capacity() * std::mem::size_of::<String>()
            + self.iter().map(String::capacity).sum::<usize>()
    }
}

impl CacheWeight for HashSet<String> {
    fn cache_weight(&self) -> usize {
        self.capacity() * std::mem::size_of::<String>()
            + self.iter().map(String::capacity).sum::<usize>()
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(super) struct StreamKey {
    pub(super) tenant: Option<String>,
    stream: String,
}

impl StreamKey {
    pub(super) fn new(stream: &str, tenant: &Option<String>) -> Self {
        Self {
            // `None`, "" and the default tenant all address the same root.
            tenant: tenant
                .as_deref()
                .filter(|t| !t.is_empty() && *t != crate::parseable::DEFAULT_TENANT)
                .map(str::to_owned),
            stream: stream.to_owned(),
        }
    }
}

fn tenant_key(tenant: &Option<String>) -> Option<String> {
    StreamKey::new("", tenant).tenant
}

/// One cached value. The cell is filled by the first caller; concurrent
/// callers that find the slot unfilled wait for that load instead of issuing
/// their own. A failed load leaves the cell empty so the next caller retries.
#[derive(Debug)]
struct Slot<T> {
    cell: tokio::sync::OnceCell<(Instant, Arc<T>)>,
    /// Gates concurrent waiters while a batch owner is fetching for this slot.
    /// Released automatically if the batch owner fulfills or is cancelled.
    batch_sem: Arc<tokio::sync::Semaphore>,
}

impl<T> Slot<T> {
    fn new() -> Self {
        Self {
            cell: tokio::sync::OnceCell::new(),
            batch_sem: Arc::new(tokio::sync::Semaphore::new(1)),
        }
    }
}

// Preserve the ownership contract of existing callers. Shared readers keep
// the same Manifest allocation in both tiers; neither cache retains a copy.
#[derive(Debug)]
enum CachedManifest {
    Owned(Arc<Option<Manifest>>),
    Shared(Option<Arc<Manifest>>),
}

impl CachedManifest {
    fn owned(&self) -> Arc<Option<Manifest>> {
        match self {
            Self::Owned(m) => m.clone(),
            Self::Shared(m) => Arc::new(m.as_deref().cloned()),
        }
    }

    fn shared(&self) -> Option<Arc<Manifest>> {
        match self {
            Self::Owned(m) => m.as_ref().as_ref().cloned().map(Arc::new),
            Self::Shared(m) => m.clone(),
        }
    }
}

impl CacheWeight for CachedManifest {
    fn cache_weight(&self) -> usize {
        match self {
            Self::Owned(m) => m.cache_weight(),
            Self::Shared(m) => m.as_deref().map_or(0, Manifest::memory_size),
        }
    }
}

/// The cache a manifest slot was reserved in, and its key there: where the
/// manifest is charged once the slot is filled.
#[derive(Clone)]
struct ManifestHome {
    inner: Arc<Mutex<Inner>>,
    key: ManifestKey,
    ttl: Duration,
}

impl std::fmt::Debug for ManifestHome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Only the key: `inner` is the whole cache
        f.debug_struct("ManifestHome")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

impl ManifestHome {
    fn charge(&self, slot: &Arc<Slot<CachedManifest>>, bytes: usize) {
        let evicted =
            lock(&self.inner)
                .manifests
                .charge(&self.key, slot, bytes, self.ttl, Instant::now());
        // Dropped with the cache unlocked
        drop(evicted);
    }
}

/// Handle to a reserved manifest slot in [`MetadataCache`].
#[derive(Clone, Debug)]
pub struct ManifestSlot {
    slot: Arc<Slot<CachedManifest>>,
    home: ManifestHome,
}

impl ManifestSlot {
    /// Returns the cached manifest if populated, waiting for any in-flight
    /// batch owner first and falling back to `load` if no batch populated it.
    pub async fn get_or_load<E, F, Fut>(&self, load: F) -> Result<Arc<Option<Manifest>>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<Manifest>, E>>,
    {
        self.load(|| async { Ok(CachedManifest::Owned(Arc::new(load().await?))) })
            .await
            .map(|v| v.owned())
    }

    pub async fn get_or_load_shared<E, F, Fut>(&self, load: F) -> Result<Option<Arc<Manifest>>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<Arc<Manifest>>, E>>,
    {
        self.load(|| async { load().await.map(CachedManifest::Shared) })
            .await
            .map(|v| v.shared())
    }

    async fn load<E, F, Fut>(&self, load: F) -> Result<Arc<CachedManifest>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<CachedManifest, E>>,
    {
        if let Some((_, value)) = self.slot.cell.get() {
            return Ok(value.clone());
        }
        let _permit = self
            .slot
            .batch_sem
            .acquire()
            .await
            .expect("slot semaphore is never closed");
        // Set by the load only, so the manifest is charged by whoever loaded it
        let mut loaded = None;
        let loaded_bytes = &mut loaded;
        let (_, value) = self
            .slot
            .cell
            .get_or_try_init(move || async move {
                let value = Arc::new(load().await?);
                *loaded_bytes = Some(value.cache_weight());
                Ok((Instant::now(), value))
            })
            .await?;
        let value = value.clone();
        if let Some(bytes) = loaded {
            self.home.charge(&self.slot, bytes);
        }
        Ok(value)
    }
}

/// Ownership of a single reserved manifest slot for a batched fetch.
///
/// Fulfilling populates ONLY the originally reserved slot; if an invalidation
/// detached that slot mid-batch, subsequent queries will never see the stale
/// value. Dropping without fulfilling releases the semaphore so waiters fall
/// back cleanly to a single fetch.
#[derive(Debug)]
pub struct ManifestBatchLease {
    slot: Arc<Slot<CachedManifest>>,
    home: ManifestHome,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl ManifestBatchLease {
    pub fn fulfill(self, value: Option<Manifest>) {
        self.fill(CachedManifest::Owned(Arc::new(value)));
    }

    pub fn fulfill_shared(self, value: Option<Arc<Manifest>>) {
        self.fill(CachedManifest::Shared(value));
    }

    fn fill(self, value: CachedManifest) {
        let value = Arc::new(value);
        let bytes = value.cache_weight();
        if self.slot.cell.set((Instant::now(), value)).is_ok() {
            self.home.charge(&self.slot, bytes);
        }
        // Dropping `self` releases `_permit` and wakes any waiters.
    }
}

#[derive(Debug)]
struct Entry<T> {
    slot: Arc<Slot<T>>,
    /// Bytes charged for the value of the slot; none before it is filled
    bytes: usize,
    /// Where the entry is queued, in `loading` or in `filled`
    sequence: u64,
}

/// Manifest keys are shared by the lookup table, eviction queues and stream index.
type ManifestKey = Arc<(StreamKey, String)>;
type ManifestIndex = HashMap<StreamKey, IndexSet<ManifestKey>>;

trait SlotIndex<K>: Default {
    fn insert_key(&mut self, key: &K);
    fn remove_key(&mut self, key: &K);
}

// The other maps already have a single entry per stream or tenant.
impl<K> SlotIndex<K> for () {
    fn insert_key(&mut self, _: &K) {}
    fn remove_key(&mut self, _: &K) {}
}

impl SlotIndex<ManifestKey> for ManifestIndex {
    fn insert_key(&mut self, key: &ManifestKey) {
        self.entry(key.0.clone()).or_default().insert(key.clone());
    }

    fn remove_key(&mut self, key: &ManifestKey) {
        if let Some(keys) = self.get_mut(&key.0) {
            keys.swap_remove(key);
            if keys.is_empty() {
                self.remove(&key.0);
            }
        }
    }
}

#[derive(Debug)]
struct SlotMap<K, T, I = ()> {
    slots: HashMap<K, Entry<T>>,
    index: I,
    /// Keys of the slots that are still loading, in the order they were
    /// reserved in.
    loading: VecDeque<(u64, K)>,
    /// Keys of the filled entries with the time they were filled at, in the
    /// order they were filled in, which is the order they expire in.
    ///
    /// An entry that is removed, or that moves from `loading` to here, leaves
    /// its key where it was queued. The sequence there then matches no entry,
    /// and the key is skipped when it reaches the front of its queue.
    filled: VecDeque<(u64, Instant, K)>,
    next_sequence: u64,
    capacity: usize,
    max_bytes: usize,
    /// Bytes charged for the filled entries
    bytes: usize,
}

impl<K: Eq + Hash + Clone, T, I: SlotIndex<K>> SlotMap<K, T, I> {
    fn new(capacity: usize, max_bytes: usize) -> Self {
        Self {
            slots: HashMap::new(),
            index: I::default(),
            loading: VecDeque::new(),
            filled: VecDeque::new(),
            next_sequence: 0,
            capacity,
            max_bytes,
            bytes: 0,
        }
    }

    fn expired(slot: &Slot<T>, ttl: Duration, now: Instant) -> bool {
        slot.cell
            .get()
            .is_some_and(|(filled, _)| now.duration_since(*filled) >= ttl)
    }

    fn get(&self, key: &K) -> Option<&Arc<Slot<T>>> {
        self.slots.get(key).map(|entry| &entry.slot)
    }

    fn remove(&mut self, key: &K) -> Option<Arc<Slot<T>>> {
        let entry = self.slots.remove(key)?;
        self.index.remove_key(key);
        self.bytes = self.bytes.saturating_sub(entry.bytes);
        Some(entry.slot)
    }

    /// Keys of entries that are gone are only dropped from the front of
    /// their queue. This bounds the queues when a front stays put, at a cost
    /// spread over the removals that made it necessary.
    fn compact(&mut self) {
        if self.loading.len() + self.filled.len() > 2 * self.slots.len() + 64 {
            let slots = &self.slots;
            let queued = |sequence: u64, key: &K| {
                slots
                    .get(key)
                    .is_some_and(|entry| entry.sequence == sequence)
            };
            self.loading
                .retain(|(sequence, key)| queued(*sequence, key));
            self.filled
                .retain(|(sequence, _, key)| queued(*sequence, key));
        }
    }

    /// Drops the entries that are past their TTL: those at the front of
    /// `filled`, up to the first one that was filled less than a TTL ago.
    /// While that one is at the front, which is nearly always, this looks at
    /// nothing but its time.
    fn drop_expired(&mut self, ttl: Duration, now: Instant, evicted: &mut Vec<Arc<Slot<T>>>) {
        while let Some((sequence, filled, key)) = self.filled.front() {
            if now.duration_since(*filled) < ttl {
                break;
            }
            // Unless its entry is gone, or was filled anew since
            let queued = self
                .slots
                .get(key)
                .is_some_and(|entry| entry.sequence == *sequence);
            if let Some((_, _, key)) = self.filled.pop_front()
                && queued
                && let Some(slot) = self.remove(&key)
            {
                evicted.push(slot);
            }
        }
    }

    /// Removes the entry that was filled longest ago, unless it is `keep`
    fn evict_filled(&mut self, keep: Option<&K>) -> Option<Arc<Slot<T>>> {
        loop {
            let (sequence, _, key) = self.filled.front()?;
            let queued = self
                .slots
                .get(key)
                .is_some_and(|entry| entry.sequence == *sequence);
            if queued && keep == Some(key) {
                return None;
            }
            let (_, _, key) = self.filled.pop_front()?;
            if queued {
                return self.remove(&key);
            }
        }
    }

    /// Removes the slot that has been loading longest
    fn evict_loading(&mut self) -> Option<Arc<Slot<T>>> {
        loop {
            let (sequence, key) = self.loading.pop_front()?;
            if self
                .slots
                .get(&key)
                .is_some_and(|entry| entry.sequence == sequence)
            {
                return self.remove(&key);
            }
        }
    }

    /// Returns the slot of `key`, a new one unless a live one is resident,
    /// and the slots this evicted, for the caller to drop after releasing
    /// the cache mutex.
    ///
    /// A new slot holds no bytes yet, so it only has to fit the limit on
    /// entries. Entries past their TTL make way for it first, then the entry
    /// filled longest ago, and only when every entry is still loading the one
    /// reserved longest ago, whose load then serves its waiters alone.
    fn slot(&mut self, key: &K, ttl: Duration, now: Instant) -> (Arc<Slot<T>>, Vec<Arc<Slot<T>>>) {
        let mut evicted = Vec::new();
        self.drop_expired(ttl, now, &mut evicted);
        if let Some(entry) = self.slots.get(key)
            && !Self::expired(&entry.slot, ttl, now)
        {
            return (entry.slot.clone(), evicted);
        }
        // An expired slot of the key is replaced. In-flight loads keep the
        // slot they have, detached.
        if let Some(old) = self.remove(key) {
            evicted.push(old);
        }
        while self.slots.len() >= self.capacity {
            match self.evict_filled(None).or_else(|| self.evict_loading()) {
                Some(slot) => evicted.push(slot),
                None => break,
            }
        }
        let slot = Arc::new(Slot::new());
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        self.slots.insert(
            key.clone(),
            Entry {
                slot: slot.clone(),
                bytes: 0,
                sequence,
            },
        );
        self.loading.push_back((sequence, key.clone()));
        self.index.insert_key(key);
        self.compact();
        (slot, evicted)
    }

    /// Charges `bytes` for the value `slot` was just filled with, and returns
    /// the slots evicted to stay within the byte limit, for the caller to
    /// drop after releasing the cache mutex: the entries past their TTL
    /// first, then those filled longest ago, one at a time. The entry that is
    /// charged stays, also when it is over the limit by itself.
    ///
    /// Nothing is charged for a slot that is no longer the resident one of
    /// `key`: it was invalidated or evicted while it loaded, and is only held
    /// by those who wait for it.
    fn charge(
        &mut self,
        key: &K,
        slot: &Arc<Slot<T>>,
        bytes: usize,
        ttl: Duration,
        now: Instant,
    ) -> Vec<Arc<Slot<T>>> {
        let mut evicted = Vec::new();
        let sequence = self.next_sequence;
        let Some(entry) = self.slots.get_mut(key) else {
            return evicted;
        };
        if !Arc::ptr_eq(&entry.slot, slot) {
            return evicted;
        }
        let charged = std::mem::replace(&mut entry.bytes, bytes);
        // Order `filled` by actual fill instant so concurrent loads that finish
        // out of order still expire and evict in true chronological order.
        entry.sequence = sequence;
        let filled = slot.cell.get().map_or(now, |(filled, _)| *filled);
        self.next_sequence += 1;
        self.bytes = self.bytes.saturating_sub(charged).saturating_add(bytes);
        let insert_at = self
            .filled
            .iter()
            .rposition(|(_, existing, _)| *existing <= filled)
            .map_or(0, |idx| idx + 1);
        self.filled
            .insert(insert_at, (sequence, filled, key.clone()));
        self.drop_expired(ttl, now, &mut evicted);
        while self.bytes > self.max_bytes {
            match self.evict_filled(Some(key)) {
                Some(slot) => evicted.push(slot),
                None => break,
            }
        }
        self.compact();
        evicted
    }

    /// Empties the map and returns its slots
    fn clear(&mut self) -> Vec<Arc<Slot<T>>> {
        self.index = I::default();
        self.loading.clear();
        self.filled.clear();
        self.bytes = 0;
        self.slots.drain().map(|(_, entry)| entry.slot).collect()
    }
}

#[derive(Debug)]
struct Inner {
    formats: SlotMap<StreamKey, ObjectStoreFormat>,
    all_stream_jsons: SlotMap<StreamKey, Vec<Bytes>>,
    stream_dates: SlotMap<StreamKey, Vec<String>>,
    manifests: SlotMap<ManifestKey, CachedManifest, ManifestIndex>,
    listings: SlotMap<Option<String>, HashSet<String>>,
}

impl Inner {
    fn bytes(&self) -> usize {
        self.formats.bytes
            + self.all_stream_jsons.bytes
            + self.stream_dates.bytes
            + self.manifests.bytes
            + self.listings.bytes
    }

    fn entries(&self) -> usize {
        self.formats.slots.len()
            + self.all_stream_jsons.slots.len()
            + self.stream_dates.slots.len()
            + self.manifests.slots.len()
            + self.listings.slots.len()
    }
}

/// The cache state is whole between any two statements that change it, so a
/// panic while it was locked is no reason to fail every read after it.
fn lock(inner: &Mutex<Inner>) -> MutexGuard<'_, Inner> {
    inner.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug)]
pub struct MetadataCache {
    ttl: Duration,
    inner: Arc<Mutex<Inner>>,
}

impl MetadataCache {
    pub fn new(ttl: Duration) -> Self {
        Self::with_manifest_limits(ttl, MAX_MANIFESTS, MAX_MANIFEST_BYTES)
    }

    fn with_manifest_limits(ttl: Duration, manifests: usize, manifest_bytes: usize) -> Self {
        Self {
            ttl,
            inner: Arc::new(Mutex::new(Inner {
                formats: SlotMap::new(MAX_STREAMS, MAX_STREAM_JSON_BYTES / 2),
                all_stream_jsons: SlotMap::new(MAX_STREAMS, MAX_STREAM_JSON_BYTES / 2),
                stream_dates: SlotMap::new(MAX_STREAMS, MAX_LISTING_BYTES),
                manifests: SlotMap::new(manifests, manifest_bytes),
                listings: SlotMap::new(MAX_STREAMS, MAX_LISTING_BYTES),
            })),
        }
    }

    pub fn enabled(&self) -> bool {
        !self.ttl.is_zero()
    }

    /// How long an entry is served after it was filled
    pub fn ttl(&self) -> Duration {
        self.ttl
    }

    /// Bytes charged for the resident values of every kind
    pub fn resident_bytes(&self) -> usize {
        lock(&self.inner).bytes()
    }

    /// Drops every entry. A load in flight keeps its slot, detached, and
    /// still serves those who wait for it.
    pub fn clear(&self) -> Evicted {
        let (evicted, dropped) = {
            let mut inner = lock(&self.inner);
            let evicted = Evicted {
                entries: inner.entries(),
                bytes: inner.bytes(),
            };
            let dropped = (
                inner.formats.clear(),
                inner.all_stream_jsons.clear(),
                inner.stream_dates.clear(),
                inner.manifests.clear(),
                inner.listings.clear(),
            );
            (evicted, dropped)
        };
        // Dropped with the cache unlocked
        drop(dropped);
        evicted
    }

    /// Drops the entries that are past their TTL
    pub fn evict_expired(&self) -> Evicted {
        let now = Instant::now();
        let mut dropped = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let evicted = {
            let mut inner = lock(&self.inner);
            let (entries, bytes) = (inner.entries(), inner.bytes());
            inner.formats.drop_expired(self.ttl, now, &mut dropped.0);
            inner
                .all_stream_jsons
                .drop_expired(self.ttl, now, &mut dropped.1);
            inner
                .stream_dates
                .drop_expired(self.ttl, now, &mut dropped.2);
            inner.manifests.drop_expired(self.ttl, now, &mut dropped.3);
            inner.listings.drop_expired(self.ttl, now, &mut dropped.4);
            Evicted {
                entries: entries - inner.entries(),
                bytes: bytes.saturating_sub(inner.bytes()),
            }
        };
        // Dropped with the cache unlocked
        drop(dropped);
        evicted
    }

    async fn get_or_load<K, T, E, F, Fut>(
        &self,
        map: impl Fn(&mut Inner) -> &mut SlotMap<K, T>,
        key: &K,
        load: F,
    ) -> Result<Arc<T>, E>
    where
        K: Eq + Hash + Clone + 'static,
        T: CacheWeight + 'static,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        if !self.enabled() {
            return load().await.map(Arc::new);
        }
        let (slot, evicted) = map(&mut lock(&self.inner)).slot(key, self.ttl, Instant::now());
        // Drop evicted entries outside the mutex.
        drop(evicted);
        // Set by the load only, so the value is charged by whoever loaded it
        let mut loaded = None;
        let loaded_bytes = &mut loaded;
        // The lock is not held across the load.
        let (_, value) = slot
            .cell
            .get_or_try_init(move || async move {
                let value = Arc::new(load().await?);
                *loaded_bytes = Some(value.cache_weight());
                Ok((Instant::now(), value))
            })
            .await?;
        let value = value.clone();
        if let Some(bytes) = loaded {
            let evicted =
                map(&mut lock(&self.inner)).charge(key, &slot, bytes, self.ttl, Instant::now());
            drop(evicted);
        }
        Ok(value)
    }

    /// Decoded `.stream.json` of `stream` as read by the query planner.
    pub async fn stream_format<E, F, Fut>(
        &self,
        stream: &str,
        tenant: &Option<String>,
        load: F,
    ) -> Result<Arc<ObjectStoreFormat>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<ObjectStoreFormat, E>>,
    {
        let key = StreamKey::new(stream, tenant);
        self.get_or_load(|inner| &mut inner.formats, &key, load)
            .await
    }

    /// Raw bytes of every `.stream.json` of `stream` (all nodes).
    pub async fn all_stream_jsons<E, F, Fut>(
        &self,
        stream: &str,
        tenant: &Option<String>,
        load: F,
    ) -> Result<Arc<Vec<Bytes>>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Vec<Bytes>, E>>,
    {
        let key = StreamKey::new(stream, tenant);
        self.get_or_load(|inner| &mut inner.all_stream_jsons, &key, load)
            .await
    }

    /// Date partition directories (`date=YYYY-MM-DD`) of `stream` in object storage.
    pub async fn stream_dates<E, F, Fut>(
        &self,
        stream: &str,
        tenant: &Option<String>,
        load: F,
    ) -> Result<Arc<Vec<String>>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Vec<String>, E>>,
    {
        let key = StreamKey::new(stream, tenant);
        self.get_or_load(|inner| &mut inner.stream_dates, &key, load)
            .await
    }

    /// Decoded manifest at `path` of `stream`; `None` when it does not exist.
    #[cfg(test)]
    pub async fn manifest<E, F, Fut>(
        &self,
        stream: &str,
        tenant: &Option<String>,
        path: &str,
        load: F,
    ) -> Result<Arc<Option<Manifest>>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<Manifest>, E>>,
    {
        let Some((slot, lease)) = self.reserve_manifest_slot(stream, tenant, path) else {
            return load().await.map(Arc::new);
        };
        drop(lease);
        slot.get_or_load(load).await
    }

    /// Reserve a manifest slot before issuing a batched fetch.
    ///
    /// Returns `None` when caching is disabled. Otherwise returns the slot and
    /// an optional [`ManifestBatchLease`] if this caller should include `path`
    /// in its batch fetch; concurrent callers receive `None` for the lease and
    /// await the owner's result via [`ManifestSlot::get_or_load`].
    pub fn reserve_manifest_slot(
        &self,
        stream: &str,
        tenant: &Option<String>,
        path: &str,
    ) -> Option<(ManifestSlot, Option<ManifestBatchLease>)> {
        if !self.enabled() {
            return None;
        }
        let key = Arc::new((StreamKey::new(stream, tenant), path.to_owned()));
        let (slot, evicted) = {
            let mut inner = lock(&self.inner);
            inner.manifests.slot(&key, self.ttl, Instant::now())
        };
        drop(evicted);
        let home = ManifestHome {
            inner: self.inner.clone(),
            key,
            ttl: self.ttl,
        };
        let lease = if slot.cell.get().is_none() {
            slot.batch_sem
                .clone()
                .try_acquire_owned()
                .ok()
                .filter(|_| slot.cell.get().is_none())
                .map(|permit| ManifestBatchLease {
                    slot: slot.clone(),
                    home: home.clone(),
                    _permit: permit,
                })
        } else {
            None
        };
        Some((ManifestSlot { slot, home }, lease))
    }

    /// A resident manifest, without loading it.
    #[cfg(test)]
    pub fn cached_manifest(
        &self,
        stream: &str,
        tenant: &Option<String>,
        path: &str,
    ) -> Option<Arc<Option<Manifest>>> {
        if !self.enabled() {
            return None;
        }
        let key = Arc::new((StreamKey::new(stream, tenant), path.to_owned()));
        let inner = lock(&self.inner);
        let slot = inner.manifests.get(&key)?;
        let (filled, value) = slot.cell.get()?;
        (Instant::now().duration_since(*filled) < self.ttl).then(|| value.owned())
    }

    /// Whether a slot for the manifest is held, be it loading, live or expired.
    #[cfg(test)]
    pub fn holds_manifest(&self, stream: &str, tenant: &Option<String>, path: &str) -> bool {
        let key = Arc::new((StreamKey::new(stream, tenant), path.to_owned()));
        lock(&self.inner).manifests.get(&key).is_some()
    }

    /// Names of the tenant's streams, as returned by `Metastore::list_streams`.
    pub async fn stream_listing<E, F, Fut>(
        &self,
        tenant: &Option<String>,
        load: F,
    ) -> Result<Arc<HashSet<String>>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<HashSet<String>, E>>,
    {
        let key = tenant_key(tenant);
        self.get_or_load(|inner| &mut inner.listings, &key, load)
            .await
    }

    /// The stream's metadata changed on this node: drop its format, stream
    /// JSONs, cached dates, and manifests. The tenant listing is dropped too
    /// when it might not contain the stream (stream creation) or is still loading.
    pub fn invalidate_stream(&self, stream: &str, tenant: &Option<String>) {
        let key = StreamKey::new(stream, tenant);
        if LazyLock::get(&METADATA_CACHE).is_some_and(|global| std::ptr::eq(self, global)) {
            super::decoded_manifest_cache::DECODED_MANIFEST_CACHE.invalidate_stream(&key);
        }
        let (old_format, old_jsons, old_dates, old_manifests, old_listing) = {
            let mut inner = lock(&self.inner);
            let old_format = inner.formats.remove(&key);
            let old_jsons = inner.all_stream_jsons.remove(&key);
            let old_dates = inner.stream_dates.remove(&key);
            let manifest_keys = inner.manifests.index.remove(&key).unwrap_or_default();
            let old_manifests: Vec<_> = manifest_keys
                .into_iter()
                .filter_map(|manifest_key| inner.manifests.remove(&manifest_key))
                .collect();
            let listed = inner
                .listings
                .get(&key.tenant)
                .and_then(|slot| slot.cell.get())
                .is_some_and(|(_, names)| names.contains(stream));
            let old_listing = if !listed {
                inner.listings.remove(&key.tenant)
            } else {
                None
            };
            (old_format, old_jsons, old_dates, old_manifests, old_listing)
        };
        drop((old_format, old_jsons, old_dates, old_manifests, old_listing));
    }

    /// The stream was deleted (or marked for deletion) on this node.
    pub fn invalidate_stream_removed(&self, stream: &str, tenant: &Option<String>) {
        self.invalidate_stream(stream, tenant);
        let old_listing = lock(&self.inner).listings.remove(&tenant_key(tenant));
        drop(old_listing);
    }

    /// Drop every cached entry belonging to a deleted tenant.
    pub fn invalidate_tenant(&self, tenant: &str) {
        let key = tenant_key(&Some(tenant.to_owned()));
        if LazyLock::get(&METADATA_CACHE).is_some_and(|global| std::ptr::eq(self, global)) {
            super::decoded_manifest_cache::DECODED_MANIFEST_CACHE.invalidate_tenant(&key);
        }
        let (old_formats, old_jsons, old_dates, old_manifests, old_listing) = {
            let mut inner = lock(&self.inner);
            let format_keys: Vec<_> = inner
                .formats
                .slots
                .keys()
                .filter(|k| k.tenant == key)
                .cloned()
                .collect();
            let old_formats: Vec<_> = format_keys
                .into_iter()
                .filter_map(|k| inner.formats.remove(&k))
                .collect();
            let json_keys: Vec<_> = inner
                .all_stream_jsons
                .slots
                .keys()
                .filter(|k| k.tenant == key)
                .cloned()
                .collect();
            let old_jsons: Vec<_> = json_keys
                .into_iter()
                .filter_map(|k| inner.all_stream_jsons.remove(&k))
                .collect();
            let date_keys: Vec<_> = inner
                .stream_dates
                .slots
                .keys()
                .filter(|k| k.tenant == key)
                .cloned()
                .collect();
            let old_dates: Vec<_> = date_keys
                .into_iter()
                .filter_map(|k| inner.stream_dates.remove(&k))
                .collect();
            let manifest_stream_keys: Vec<_> = inner
                .manifests
                .index
                .keys()
                .filter(|k| k.tenant == key)
                .cloned()
                .collect();
            let mut old_manifests = Vec::new();
            for stream_key in manifest_stream_keys {
                let manifest_keys = inner
                    .manifests
                    .index
                    .remove(&stream_key)
                    .unwrap_or_default();
                for manifest_key in manifest_keys {
                    if let Some(slot) = inner.manifests.remove(&manifest_key) {
                        old_manifests.push(slot);
                    }
                }
            }
            let old_listing = inner.listings.remove(&key);
            (
                old_formats,
                old_jsons,
                old_dates,
                old_manifests,
                old_listing,
            )
        };
        drop((
            old_formats,
            old_jsons,
            old_dates,
            old_manifests,
            old_listing,
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    type R<T> = Result<T, String>;

    fn assert_manifest_index(cache: &MetadataCache) {
        let inner = lock(&cache.inner);
        let mut expected = ManifestIndex::new();
        for key in inner.manifests.slots.keys() {
            expected
                .entry(key.0.clone())
                .or_default()
                .insert(key.clone());
        }
        assert_eq!(inner.manifests.index, expected);
    }

    #[test]
    fn manifest_index_tracks_loading_slots_capacity_and_stream_invalidation() {
        let cache = MetadataCache::with_manifest_limits(Duration::from_secs(60), 3, usize::MAX);
        let tenant = Some("acme".to_owned());
        let reserve = |stream, tenant: &Option<String>, path| {
            cache
                .reserve_manifest_slot(stream, tenant, path)
                .unwrap()
                .1
                .unwrap()
        };
        let evicted = reserve("old", &None, "a");
        let other_tenant = reserve("logs", &tenant, "a");
        let first = reserve("logs", &None, "a");
        assert_manifest_index(&cache);
        let second = reserve("logs", &None, "b");
        assert!(!cache.holds_manifest("old", &None, "a"));
        evicted.fulfill(Some(manifest(1)));
        assert_manifest_index(&cache);

        first.fulfill(Some(manifest(2)));
        cache.invalidate_stream("logs", &Some(crate::parseable::DEFAULT_TENANT.into()));
        second.fulfill(Some(manifest(3)));
        assert_eq!(cache.resident_bytes(), 0);
        assert!(!cache.holds_manifest("logs", &None, "a"));
        assert!(!cache.holds_manifest("logs", &None, "b"));
        assert!(cache.holds_manifest("logs", &tenant, "a"));
        assert_manifest_index(&cache);
        other_tenant.fulfill(Some(manifest(4)));
        assert_eq!(cache.clear().entries, 1);
        assert_manifest_index(&cache);
    }

    fn manifest(rows: u64) -> Manifest {
        let mut manifest = Manifest::default();
        manifest.files.push(crate::catalog::manifest::File {
            file_path: format!("f{rows}.parquet"),
            num_rows: rows,
            file_size: 1,
            ingestion_size: 1,
            columns: vec![],
            sort_order_id: vec![],
        });
        manifest
    }

    #[test]
    fn ttl_parsing() {
        assert_eq!(parse_ttl(None), Duration::from_millis(2000));
        assert_eq!(parse_ttl(Some("")), Duration::from_millis(2000));
        assert_eq!(parse_ttl(Some(" 250 ")), Duration::from_millis(250));
        assert_eq!(parse_ttl(Some("0")), Duration::ZERO);
        assert_eq!(parse_ttl(Some("soon")), Duration::from_millis(2000));
        assert!(!MetadataCache::new(Duration::ZERO).enabled());
    }

    #[tokio::test]
    async fn concurrent_misses_share_one_load() {
        let cache = Arc::new(MetadataCache::new(Duration::from_secs(60)));
        let loads = Arc::new(AtomicUsize::new(0));
        let tasks = (0..19).map(|_| {
            let cache = cache.clone();
            let loads = loads.clone();
            tokio::spawn(async move {
                cache
                    .manifest("logs", &None, "m1", || async {
                        loads.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        R::Ok(Some(manifest(7)))
                    })
                    .await
                    .unwrap()
            })
        });
        for task in tasks {
            assert_eq!(
                task.await.unwrap().as_ref().as_ref().unwrap().files[0].num_rows,
                7
            );
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn errors_are_not_cached_and_disabled_cache_always_loads() {
        let cache = MetadataCache::new(Duration::from_secs(60));
        let err = cache
            .manifest("logs", &None, "m", || async {
                R::<Option<Manifest>>::Err("boom".into())
            })
            .await;
        assert_eq!(err.unwrap_err(), "boom");
        let ok = cache
            .manifest("logs", &None, "m", || async { R::Ok(None) })
            .await
            .unwrap();
        assert!(ok.is_none());

        let disabled = MetadataCache::new(Duration::ZERO);
        let loads = AtomicUsize::new(0);
        for _ in 0..3 {
            disabled
                .stream_listing(&None, || async {
                    loads.fetch_add(1, Ordering::SeqCst);
                    R::Ok(HashSet::new())
                })
                .await
                .unwrap();
        }
        assert_eq!(loads.load(Ordering::SeqCst), 3);
        assert!(disabled.cached_manifest("logs", &None, "m").is_none());
    }

    #[tokio::test]
    async fn entries_expire_after_ttl() {
        let cache = MetadataCache::new(Duration::from_millis(30));
        let loads = AtomicUsize::new(0);
        let load = || async {
            R::Ok(Bytes::from(
                loads.fetch_add(1, Ordering::SeqCst).to_string(),
            ))
        };
        let read =
            || cache.all_stream_jsons("logs", &None, || async { R::Ok(vec![load().await?]) });
        assert_eq!(read().await.unwrap()[0], "0");
        assert_eq!(read().await.unwrap()[0], "0");
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(read().await.unwrap()[0], "1");
    }

    #[tokio::test]
    async fn invalidation_is_scoped_to_one_stream_and_tenant() {
        let cache = MetadataCache::new(Duration::from_secs(60));
        let tenant = Some("acme".to_owned());
        for (stream, t) in [("a", &None), ("b", &None), ("a", &tenant)] {
            cache
                .manifest(stream, t, "m", || async { R::Ok(Some(manifest(1))) })
                .await
                .unwrap();
        }
        // The default tenant and `None` share a key.
        assert!(
            cache
                .cached_manifest("a", &Some(crate::parseable::DEFAULT_TENANT.into()), "m")
                .is_some()
        );
        cache.invalidate_stream("a", &None);
        assert!(cache.cached_manifest("a", &None, "m").is_none());
        assert!(cache.cached_manifest("b", &None, "m").is_some());
        assert!(cache.cached_manifest("a", &tenant, "m").is_some());

        // After invalidation the next read loads fresh metadata.
        let fresh = cache
            .manifest("a", &None, "m", || async { R::Ok(Some(manifest(2))) })
            .await
            .unwrap();
        assert_eq!(fresh.as_ref().as_ref().unwrap().files[0].num_rows, 2);
    }

    #[tokio::test]
    async fn load_in_flight_during_invalidation_is_not_published() {
        let cache = Arc::new(MetadataCache::new(Duration::from_secs(60)));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let stale = {
            let cache = cache.clone();
            tokio::spawn(async move {
                cache
                    .manifest("logs", &None, "m", || async move {
                        started_tx.send(()).unwrap();
                        release_rx.await.unwrap();
                        R::Ok(Some(manifest(1)))
                    })
                    .await
            })
        };
        started_rx.await.unwrap();
        // A write completes while the old read is in flight.
        cache.invalidate_stream("logs", &None);
        release_tx.send(()).unwrap();
        stale.await.unwrap().unwrap();
        let after = cache
            .manifest("logs", &None, "m", || async { R::Ok(Some(manifest(2))) })
            .await
            .unwrap();
        assert_eq!(after.as_ref().as_ref().unwrap().files[0].num_rows, 2);
    }

    #[tokio::test]
    async fn listing_survives_writes_to_listed_streams_only() {
        let cache = MetadataCache::new(Duration::from_secs(60));
        let loads = AtomicUsize::new(0);
        let list = || {
            cache.stream_listing(&None, || async {
                loads.fetch_add(1, Ordering::SeqCst);
                R::Ok(HashSet::from(["logs".to_owned()]))
            })
        };
        list().await.unwrap();
        // Upload to a listed stream: listing stays.
        cache.invalidate_stream("logs", &None);
        list().await.unwrap();
        assert_eq!(loads.load(Ordering::SeqCst), 1);
        // A write to an unlisted stream is a creation: listing reloads.
        cache.invalidate_stream("new", &None);
        list().await.unwrap();
        assert_eq!(loads.load(Ordering::SeqCst), 2);
        // Deletion reloads; other tenants are unaffected.
        cache.invalidate_stream_removed("logs", &Some("other".into()));
        list().await.unwrap();
        assert_eq!(loads.load(Ordering::SeqCst), 2);
        cache.invalidate_stream_removed("logs", &None);
        list().await.unwrap();
        assert_eq!(loads.load(Ordering::SeqCst), 3);
    }

    /// Fills `slot` as a load does, and charges `bytes` for it
    fn fill(
        map: &mut SlotMap<usize, ()>,
        key: usize,
        slot: &Arc<Slot<()>>,
        bytes: usize,
        ttl: Duration,
        now: Instant,
    ) -> usize {
        slot.cell.set((now, Arc::new(()))).unwrap();
        map.charge(&key, slot, bytes, ttl, now).len()
    }

    /// The keys of the map, sorted
    fn keys(map: &SlotMap<usize, ()>) -> Vec<usize> {
        let mut keys: Vec<usize> = map.slots.keys().copied().collect();
        keys.sort_unstable();
        keys
    }

    #[test]
    fn a_full_slot_map_evicts_one_entry_for_each_added() {
        let mut map = SlotMap::<usize, ()>::new(4, usize::MAX);
        let ttl = Duration::from_secs(60);
        let now = Instant::now();
        for key in 0..10 {
            let (slot, evicted) = map.slot(&key, ttl, now);
            // Never more than the one entry that has to go, and never all
            assert_eq!(evicted.len(), usize::from(key >= 4), "{key}");
            assert_eq!(fill(&mut map, key, &slot, 1, ttl, now), 0);
            assert_eq!(map.slots.len(), (key + 1).min(4));
        }
        // The entries added last are the ones that stay
        assert_eq!(keys(&map), [6, 7, 8, 9]);
        assert_eq!(map.bytes, 4);
        // A resident key is served its slot, and evicts nothing
        let (again, evicted) = map.slot(&9, ttl, now);
        assert!(evicted.is_empty() && again.cell.get().is_some());
        assert_eq!(keys(&map), [6, 7, 8, 9]);
    }

    #[test]
    fn the_byte_limit_evicts_the_entries_filled_first() {
        let mut map = SlotMap::<usize, ()>::new(1000, 100);
        let ttl = Duration::from_secs(60);
        let now = Instant::now();
        let mut slots = Vec::new();
        // Slots are reserved first and filled later, as a batch of a query is
        for key in 0..6 {
            let (slot, evicted) = map.slot(&key, ttl, now);
            assert!(evicted.is_empty());
            slots.push(slot);
        }
        // Nothing is charged for a slot before it is filled
        assert_eq!(map.bytes, 0);
        // Filled in another order than they were reserved in
        for (key, evicted) in [(3, 0), (0, 0), (5, 0), (1, 1), (2, 1)] {
            assert_eq!(
                fill(&mut map, key, &slots[key], 30, ttl, now),
                evicted,
                "{key}"
            );
            assert!(map.bytes <= 100);
        }
        // Those filled first went: 3 and 0. The slot that is still loading
        // holds no bytes, and stays, though it was reserved before them.
        assert_eq!(keys(&map), [1, 2, 4, 5]);
        assert_eq!(map.bytes, 90);
        // Its value takes the room of every other one
        assert_eq!(fill(&mut map, 4, &slots[4], 100, ttl, now), 3);
        assert_eq!((keys(&map), map.bytes), (vec![4], 100));
    }

    #[test]
    fn a_slot_that_is_loading_is_the_last_to_make_way() {
        let ttl = Duration::from_secs(60);
        let now = Instant::now();
        // A filled entry goes before the slots reserved ahead of it
        let mut map = SlotMap::<usize, ()>::new(3, usize::MAX);
        let (first, _) = map.slot(&0, ttl, now);
        let (slot, _) = map.slot(&1, ttl, now);
        fill(&mut map, 1, &slot, 5, ttl, now);
        let (_third, _) = map.slot(&2, ttl, now);
        let (_, evicted) = map.slot(&3, ttl, now);
        assert_eq!(evicted.len(), 1);
        assert_eq!((keys(&map), map.bytes), (vec![0, 2, 3], 0));
        // With nothing but loading slots, the one reserved first goes. Its
        // load still completes, for those who wait for it only.
        let (_, evicted) = map.slot(&4, ttl, now);
        assert_eq!(evicted.len(), 1);
        assert!(Arc::ptr_eq(&evicted[0], &first));
        assert_eq!(keys(&map), [2, 3, 4]);
        assert_eq!(fill(&mut map, 0, &first, 9, ttl, now), 0);
        assert_eq!((keys(&map), map.bytes), (vec![2, 3, 4], 0));
    }

    #[test]
    fn a_value_over_the_byte_limit_is_kept_alone() {
        let mut map = SlotMap::<usize, ()>::new(1000, 100);
        let ttl = Duration::from_secs(60);
        let now = Instant::now();
        for key in 0..3 {
            let (slot, _) = map.slot(&key, ttl, now);
            assert_eq!(fill(&mut map, key, &slot, 10, ttl, now), 0);
        }
        // The other entries make way; the value itself stays, so that the
        // queries waiting for its load and those right behind them share it
        let (large, _) = map.slot(&3, ttl, now);
        assert_eq!(fill(&mut map, 3, &large, 500, ttl, now), 3);
        assert_eq!((keys(&map), map.bytes), (vec![3], 500));
        let (resident, evicted) = map.slot(&3, ttl, now);
        assert!(Arc::ptr_eq(&resident, &large) && evicted.is_empty());
        // Until the next value is filled
        let (slot, evicted) = map.slot(&4, ttl, now);
        assert!(evicted.is_empty());
        assert_eq!(fill(&mut map, 4, &slot, 10, ttl, now), 1);
        assert_eq!((keys(&map), map.bytes), (vec![4], 10));
    }

    #[test]
    fn expired_entries_are_evicted_before_live_ones() {
        let ttl = Duration::from_secs(60);
        let start = Instant::now();
        let at = |seconds: u64| start + Duration::from_secs(seconds);

        // Expired entries are dropped as the map is used, full or not
        let mut map = SlotMap::<usize, ()>::new(3, usize::MAX);
        for (key, filled) in [(0, 0), (1, 10), (2, 20)] {
            let (slot, _) = map.slot(&key, ttl, at(filled));
            fill(&mut map, key, &slot, 7, ttl, at(filled));
        }
        let (_, evicted) = map.slot(&1, ttl, at(59));
        assert!(evicted.is_empty());
        let (_, evicted) = map.slot(&1, ttl, at(60));
        assert_eq!(evicted.len(), 1);
        assert_eq!((keys(&map), map.bytes), (vec![1, 2], 14));
        // And the key that expired gets a new slot
        let (renewed, evicted) = map.slot(&1, ttl, at(70));
        assert_eq!(evicted.len(), 1);
        assert!(renewed.cell.get().is_none());
        assert_eq!((keys(&map), map.bytes), (vec![1, 2], 7));

        // A slot that is still loading, and so does not expire, does not
        // hold back the expired entries reserved after it
        let mut map = SlotMap::<usize, ()>::new(3, usize::MAX);
        let (loading, _) = map.slot(&0, ttl, at(0));
        let (slot, _) = map.slot(&1, ttl, at(0));
        fill(&mut map, 1, &slot, 7, ttl, at(0));
        let (slot, _) = map.slot(&2, ttl, at(30));
        fill(&mut map, 2, &slot, 7, ttl, at(30));
        let (_, evicted) = map.slot(&3, ttl, at(60));
        assert_eq!(evicted.len(), 1);
        assert_eq!((keys(&map), map.bytes), (vec![0, 2, 3], 7));
        assert!(Arc::ptr_eq(map.get(&0).unwrap(), &loading));
    }

    #[test]
    fn a_slot_that_left_the_map_is_not_charged() {
        let mut map = SlotMap::<usize, ()>::new(4, 100);
        let ttl = Duration::from_secs(60);
        let now = Instant::now();
        // Invalidated while it loads
        let (stale, _) = map.slot(&0, ttl, now);
        assert!(map.remove(&0).is_some());
        assert_eq!(fill(&mut map, 0, &stale, 50, ttl, now), 0);
        assert_eq!((keys(&map), map.bytes), (vec![], 0));
        // Replaced while it loads: the new slot of the key is not charged
        // for it either
        let (stale, _) = map.slot(&0, ttl, now);
        assert!(map.remove(&0).is_some());
        let (fresh, _) = map.slot(&0, ttl, now);
        assert_eq!(fill(&mut map, 0, &stale, 50, ttl, now), 0);
        assert_eq!(map.bytes, 0);
        assert_eq!(fill(&mut map, 0, &fresh, 20, ttl, now), 0);
        assert_eq!(map.bytes, 20);
        // What was charged is released with the entry
        assert!(map.remove(&0).is_some());
        assert_eq!(map.bytes, 0);
        assert_eq!(map.clear().len(), 0);
    }

    /// Slots that are reserved and invalidated without ever reaching the
    /// front of the queue do not make it grow.
    #[test]
    fn removed_slots_do_not_grow_the_queue() {
        let mut map = SlotMap::<usize, ()>::new(1000, usize::MAX);
        let ttl = Duration::from_secs(60);
        let now = Instant::now();
        // A live entry at the front, which stays there
        let (slot, _) = map.slot(&0, ttl, now);
        fill(&mut map, 0, &slot, 1, ttl, now);
        for key in 1..10_000 {
            let (slot, _) = map.slot(&key, ttl, now);
            fill(&mut map, key, &slot, 1, ttl, now);
            assert!(map.remove(&key).is_some());
            let queued = map.loading.len() + map.filled.len();
            assert!(queued <= 128, "{queued}");
        }
        assert_eq!((keys(&map), map.bytes), (vec![0], 1));
    }

    /// A manifest of `columns` columns in each of `files` files
    fn sized_manifest(files: usize, columns: usize) -> Manifest {
        Manifest {
            version: "v1".to_owned(),
            files: (0..files)
                .map(|file| crate::catalog::manifest::File {
                    file_path: format!("stream/date=2026-01-01/file-{file}.parquet"),
                    num_rows: 1,
                    file_size: 1,
                    ingestion_size: 1,
                    columns: (0..columns)
                        .map(|column| crate::catalog::column::Column {
                            name: format!("column_{column}"),
                            stats: None,
                            null_count: None,
                            uncompressed_size: 1,
                            compressed_size: 1,
                            stats_provenance: None,
                        })
                        .collect(),
                    sort_order_id: vec![],
                })
                .collect(),
        }
    }

    #[test]
    fn values_are_weighed_by_what_they_hold() {
        assert_eq!(None::<Manifest>.cache_weight(), 0);
        let small = Some(sized_manifest(1, 1)).cache_weight();
        let wide = Some(sized_manifest(1, 100)).cache_weight();
        let long = Some(sized_manifest(100, 1)).cache_weight();
        assert!(small > 0);
        // At least the structs of the columns and files, and their names
        assert!(wide >= small + 99 * std::mem::size_of::<crate::catalog::column::Column>());
        assert!(long >= small + 99 * std::mem::size_of::<crate::catalog::manifest::File>());

        let jsons = vec![Bytes::from(vec![0u8; 1000]), Bytes::from(vec![0u8; 24])];
        assert!(jsons.cache_weight() >= 1024);
        assert!(vec!["date=2026-01-01".to_owned(); 10].cache_weight() >= 150);
        assert!(HashSet::from(["a-stream".to_owned()]).cache_weight() >= 8);
        assert!(
            ObjectStoreFormat::default().cache_weight() >= std::mem::size_of::<ObjectStoreFormat>()
        );
    }

    #[tokio::test]
    async fn resident_manifests_stay_within_the_byte_limit() {
        let weight = Some(sized_manifest(4, 16)).cache_weight();
        // Room for three manifests, not for four
        let cache =
            MetadataCache::with_manifest_limits(Duration::from_secs(60), 4096, 3 * weight + 1);
        let path = |index: usize| format!("m{index}");
        for index in 0..12 {
            let loaded = cache
                .manifest("logs", &None, &path(index), || async {
                    R::Ok(Some(sized_manifest(4, 16)))
                })
                .await
                .unwrap();
            assert_eq!(loaded.as_ref().as_ref().unwrap().files.len(), 4);
            // One manifest makes way for each one over the limit: the cache
            // never empties, and never holds more than its limit
            assert_eq!(cache.resident_bytes(), weight * (index + 1).min(3));
            assert_manifest_index(&cache);
            for resident in index.saturating_sub(2)..=index {
                assert!(
                    cache
                        .cached_manifest("logs", &None, &path(resident))
                        .is_some(),
                    "{resident} of {index}"
                );
            }
            if index >= 3 {
                assert!(
                    cache
                        .cached_manifest("logs", &None, &path(index - 3))
                        .is_none()
                );
            }
        }
        // A manifest that does not exist is cached, and weighs nothing
        cache
            .manifest("logs", &None, "missing", || async { R::Ok(None) })
            .await
            .unwrap();
        assert_eq!(cache.resident_bytes(), 3 * weight);
        assert!(cache.cached_manifest("logs", &None, "missing").is_some());

        // Invalidation releases what was charged for the stream
        cache.invalidate_stream("logs", &None);
        assert_eq!(cache.resident_bytes(), 0);
    }

    #[tokio::test]
    async fn batched_and_fallback_loads_are_charged_once() {
        let weight = Some(sized_manifest(2, 8)).cache_weight();
        let cache = MetadataCache::with_manifest_limits(Duration::from_secs(60), 4096, 2 * weight);

        // Filled by the owner of the batch
        let (slot, lease) = cache.reserve_manifest_slot("logs", &None, "a").unwrap();
        lease.unwrap().fulfill(Some(sized_manifest(2, 8)));
        assert_eq!(cache.resident_bytes(), weight);
        // Reading it back charges nothing more
        let read = slot
            .get_or_load(|| async { R::Ok(Some(sized_manifest(9, 9))) })
            .await
            .unwrap();
        assert_eq!(read.as_ref().as_ref().unwrap().files.len(), 2);
        assert_eq!(cache.resident_bytes(), weight);

        // Filled by a waiter, after the owner of the batch gave up
        let (slot, lease) = cache.reserve_manifest_slot("logs", &None, "b").unwrap();
        drop(lease);
        slot.get_or_load(|| async { R::Ok(Some(sized_manifest(2, 8))) })
            .await
            .unwrap();
        assert_eq!(cache.resident_bytes(), 2 * weight);

        // The third manifest evicts the first, whichever way it is loaded
        let (_slot, lease) = cache.reserve_manifest_slot("logs", &None, "c").unwrap();
        lease.unwrap().fulfill(Some(sized_manifest(2, 8)));
        assert_eq!(cache.resident_bytes(), 2 * weight);
        assert!(cache.cached_manifest("logs", &None, "a").is_none());
        assert!(cache.cached_manifest("logs", &None, "b").is_some());
        assert!(cache.cached_manifest("logs", &None, "c").is_some());

        // A slot invalidated before it is filled is charged nothing
        let (_slot, lease) = cache.reserve_manifest_slot("other", &None, "d").unwrap();
        cache.invalidate_stream("other", &None);
        lease.unwrap().fulfill(Some(sized_manifest(2, 8)));
        assert_eq!(cache.resident_bytes(), 2 * weight);
    }

    #[tokio::test]
    async fn stream_jsons_are_charged_by_their_bytes() {
        let cache = MetadataCache::new(Duration::from_secs(60));
        let jsons = cache
            .all_stream_jsons("logs", &None, || async {
                R::Ok(vec![
                    Bytes::from(vec![b' '; 4096]),
                    Bytes::from_static(b"{}"),
                ])
            })
            .await
            .unwrap();
        assert_eq!(jsons.len(), 2);
        let charged = cache.resident_bytes();
        assert!((4098..4098 + 1024).contains(&charged), "{charged}");
        cache
            .stream_dates("logs", &None, || async {
                R::Ok(vec!["date=2026-11-29".to_owned()])
            })
            .await
            .unwrap();
        assert!(cache.resident_bytes() > charged);
        cache.invalidate_stream("logs", &None);
        assert_eq!(cache.resident_bytes(), 0);
    }

    #[tokio::test]
    async fn clearing_drops_every_entry_and_keeps_loads_in_flight_working() {
        let cache = Arc::new(MetadataCache::new(Duration::from_secs(60)));
        assert_eq!(cache.clear(), Evicted::default());
        cache
            .manifest("logs", &None, "m", || async {
                R::Ok(Some(sized_manifest(2, 8)))
            })
            .await
            .unwrap();
        cache
            .stream_listing(&None, || async {
                R::Ok(HashSet::from(["logs".to_owned()]))
            })
            .await
            .unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let in_flight = {
            let cache = cache.clone();
            tokio::spawn(async move {
                cache
                    .manifest("logs", &None, "slow", || async move {
                        started_tx.send(()).unwrap();
                        release_rx.await.unwrap();
                        R::Ok(Some(sized_manifest(3, 8)))
                    })
                    .await
            })
        };
        started_rx.await.unwrap();

        let charged = cache.resident_bytes();
        assert!(charged > 0);
        // Two values and the slot of the load in flight
        assert_eq!(
            cache.clear(),
            Evicted {
                entries: 3,
                bytes: charged
            }
        );
        assert_eq!(cache.resident_bytes(), 0);
        assert!(cache.cached_manifest("logs", &None, "m").is_none());

        // The load in flight still answers its caller, and is not published
        release_tx.send(()).unwrap();
        let loaded = in_flight.await.unwrap().unwrap();
        assert_eq!(loaded.as_ref().as_ref().unwrap().files.len(), 3);
        assert_eq!(cache.resident_bytes(), 0);
        assert!(cache.cached_manifest("logs", &None, "slow").is_none());

        // The next read loads again
        let reloaded = cache
            .manifest("logs", &None, "m", || async {
                R::Ok(Some(sized_manifest(5, 8)))
            })
            .await
            .unwrap();
        assert_eq!(reloaded.as_ref().as_ref().unwrap().files.len(), 5);
    }

    #[tokio::test]
    async fn expired_entries_are_dropped_on_request() {
        let cache = MetadataCache::new(Duration::from_millis(200));
        for path in ["a", "b"] {
            cache
                .manifest("logs", &None, path, || async {
                    R::Ok(Some(sized_manifest(2, 8)))
                })
                .await
                .unwrap();
        }
        let expiring = cache.resident_bytes();
        assert_manifest_index(&cache);
        assert_eq!(cache.evict_expired(), Evicted::default());
        tokio::time::sleep(Duration::from_millis(260)).await;
        // Expired, and still resident: nothing has used the cache since
        assert_eq!(cache.resident_bytes(), expiring);
        assert_eq!(
            cache.evict_expired(),
            Evicted {
                entries: 2,
                bytes: expiring
            }
        );
        assert_eq!(cache.resident_bytes(), 0);
        assert_eq!(cache.evict_expired(), Evicted::default());
        assert_manifest_index(&cache);
    }

    #[tokio::test]
    async fn batch_reservation_coalesces_and_prevents_stale_repopulation() {
        let cache = Arc::new(MetadataCache::new(Duration::from_secs(60)));
        let (slot_a, lease_a) = cache
            .reserve_manifest_slot("logs", &None, "m")
            .expect("cache enabled");
        assert!(lease_a.is_some(), "first caller should own batch lease");

        // Concurrent caller sees the same slot with no duplicate batch lease.
        let (slot_b, lease_b) = cache
            .reserve_manifest_slot("logs", &None, "m")
            .expect("cache enabled");
        assert!(lease_b.is_none(), "concurrent caller must coalesce");

        let fallback_calls = Arc::new(AtomicUsize::new(0));
        let waiter = {
            let fallback_calls = fallback_calls.clone();
            tokio::spawn(async move {
                slot_b
                    .get_or_load(|| async move {
                        fallback_calls.fetch_add(1, Ordering::SeqCst);
                        R::Ok(Some(manifest(99)))
                    })
                    .await
            })
        };

        // A writer invalidates while the batch is in flight.
        cache.invalidate_stream("logs", &None);

        // Fulfilling the detached lease unblocks caller A and coalesced waiter B
        // with the batch value, without repopulating the cache for future reads.
        lease_a.unwrap().fulfill(Some(manifest(1)));
        let got_a = slot_a
            .get_or_load(|| async { R::Ok(Some(manifest(99))) })
            .await
            .unwrap();
        let got_b = waiter.await.unwrap().unwrap();
        assert_eq!(got_a.as_ref().as_ref().unwrap().files[0].num_rows, 1);
        assert_eq!(got_b.as_ref().as_ref().unwrap().files[0].num_rows, 1);
        assert_eq!(fallback_calls.load(Ordering::SeqCst), 0);

        // A subsequent query sees a fresh slot, never the invalidated batch value.
        let (slot_c, lease_c) = cache
            .reserve_manifest_slot("logs", &None, "m")
            .expect("cache enabled");
        assert!(lease_c.is_some());
        lease_c.unwrap().fulfill(Some(manifest(2)));
        let got_c = slot_c
            .get_or_load(|| async { R::Ok(Some(manifest(99))) })
            .await
            .unwrap();
        assert_eq!(got_c.as_ref().as_ref().unwrap().files[0].num_rows, 2);
    }

    #[tokio::test]
    async fn dropped_batch_lease_unblocks_waiter_to_fallback() {
        let cache = MetadataCache::new(Duration::from_secs(60));
        let (_slot_a, lease_a) = cache
            .reserve_manifest_slot("logs", &None, "m")
            .expect("cache enabled");
        let (slot_b, lease_b) = cache
            .reserve_manifest_slot("logs", &None, "m")
            .expect("cache enabled");
        assert!(lease_a.is_some() && lease_b.is_none());

        let waiter = tokio::spawn(async move {
            slot_b
                .get_or_load(|| async { R::Ok(Some(manifest(7))) })
                .await
        });
        // Simulate batch cancellation/error by dropping the lease unfulfilled.
        drop(lease_a);
        let got = waiter.await.unwrap().unwrap();
        assert_eq!(got.as_ref().as_ref().unwrap().files[0].num_rows, 7);
    }

    #[tokio::test]
    async fn stream_dates_coalesces_concurrent_calls_and_invalidates() {
        let cache = Arc::new(MetadataCache::new(Duration::from_secs(60)));
        let loads = Arc::new(AtomicUsize::new(0));

        let tasks = (0..12).map(|_| {
            let cache = cache.clone();
            let loads = loads.clone();
            tokio::spawn(async move {
                cache
                    .stream_dates("logs", &None, || async {
                        loads.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        R::Ok(vec!["date=2026-11-29".to_owned()])
                    })
                    .await
                    .unwrap()
            })
        });
        for task in tasks {
            assert_eq!(task.await.unwrap().as_slice(), ["date=2026-11-29"]);
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        // Other streams and tenants are unaffected by invalidating "logs".
        cache
            .stream_dates("other", &None, || async {
                R::Ok(vec!["date=2026-11-28".to_owned()])
            })
            .await
            .unwrap();
        let tenant = Some("acme".to_owned());
        cache
            .stream_dates("logs", &tenant, || async {
                R::Ok(vec!["date=2026-11-27".to_owned()])
            })
            .await
            .unwrap();

        cache.invalidate_stream("logs", &None);

        let reloaded = cache
            .stream_dates("logs", &None, || async {
                loads.fetch_add(1, Ordering::SeqCst);
                R::Ok(vec![
                    "date=2026-11-28".to_owned(),
                    "date=2026-11-29".to_owned(),
                ])
            })
            .await
            .unwrap();
        assert_eq!(reloaded.as_slice(), ["date=2026-11-28", "date=2026-11-29"]);
        assert_eq!(loads.load(Ordering::SeqCst), 2);

        // Unrelated entries stay cached.
        let other = cache
            .stream_dates("other", &None, || async {
                R::Ok(vec!["unexpected".to_owned()])
            })
            .await
            .unwrap();
        assert_eq!(other.as_slice(), ["date=2026-11-28"]);
        let tenant_dates = cache
            .stream_dates("logs", &tenant, || async {
                R::Ok(vec!["unexpected".to_owned()])
            })
            .await
            .unwrap();
        assert_eq!(tenant_dates.as_slice(), ["date=2026-11-27"]);

        // Errors are never cached.
        let err = cache
            .stream_dates("err_stream", &None, || async {
                R::<Vec<String>>::Err("s3 timeout".into())
            })
            .await;
        assert_eq!(err.unwrap_err(), "s3 timeout");
        let recovered = cache
            .stream_dates("err_stream", &None, || async {
                R::Ok(vec!["date=2026-11-29".to_owned()])
            })
            .await
            .unwrap();
        assert_eq!(recovered.as_slice(), ["date=2026-11-29"]);
    }
}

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
//! Every metastore write that changes what an entry describes (stream JSON,
//! manifests, partitions, schema, stream deletion) invalidates the stream's
//! entries after the write returns, so writes made on this node are visible to
//! the next read without waiting for the TTL. Writes made by other nodes become
//! visible after at most one TTL. Callers must bypass the cache for reads that
//! need staging-window freshness.

use std::{
    collections::{HashMap, HashSet},
    hash::Hash,
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, Instant},
};

use bytes::Bytes;

use crate::{catalog::manifest::Manifest, storage::ObjectStoreFormat};

const DEFAULT_TTL_MS: u64 = 2000;
/// Upper bound on resident manifests; one per stream partition per node.
const MAX_MANIFESTS: usize = 4096;
/// Upper bound on resident per-stream (and per-tenant listing) entries.
const MAX_STREAMS: usize = 1024;

pub const TTL_ENV: &str = "P_METADATA_CACHE_TTL_MS";

pub static METADATA_CACHE: LazyLock<MetadataCache> =
    LazyLock::new(|| MetadataCache::new(parse_ttl(std::env::var(TTL_ENV).ok().as_deref())));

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

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct StreamKey {
    tenant: Option<String>,
    stream: String,
}

impl StreamKey {
    fn new(stream: &str, tenant: &Option<String>) -> Self {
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

/// Handle to a reserved manifest slot in [`MetadataCache`].
#[derive(Clone, Debug)]
pub struct ManifestSlot(Arc<Slot<Option<Manifest>>>);

impl ManifestSlot {
    /// Returns the cached manifest if populated, waiting for any in-flight
    /// batch owner first and falling back to `load` if no batch populated it.
    pub async fn get_or_load<E, F, Fut>(&self, load: F) -> Result<Arc<Option<Manifest>>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<Manifest>, E>>,
    {
        if let Some((_, value)) = self.0.cell.get() {
            return Ok(value.clone());
        }
        let _permit = self
            .0
            .batch_sem
            .acquire()
            .await
            .expect("slot semaphore is never closed");
        let (_, value) = self
            .0
            .cell
            .get_or_try_init(|| async {
                let value = load().await?;
                Ok((Instant::now(), Arc::new(value)))
            })
            .await?;
        Ok(value.clone())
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
    slot: Arc<Slot<Option<Manifest>>>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl ManifestBatchLease {
    pub fn fulfill(self, value: Option<Manifest>) {
        let _ = self.slot.cell.set((Instant::now(), Arc::new(value)));
        // Dropping `self` releases `_permit` and wakes any waiters.
    }
}

#[derive(Debug)]
struct SlotMap<K, T> {
    slots: HashMap<K, Arc<Slot<T>>>,
    capacity: usize,
}

impl<K: Eq + Hash + Clone, T> SlotMap<K, T> {
    fn new(capacity: usize) -> Self {
        Self {
            slots: HashMap::new(),
            capacity,
        }
    }

    fn expired(slot: &Slot<T>, ttl: Duration, now: Instant) -> bool {
        slot.cell
            .get()
            .is_some_and(|(filled, _)| now.duration_since(*filled) >= ttl)
    }

    /// Returns `(slot, is_new, evicted)` so the caller can drop evicted slots
    /// after releasing the cache mutex.
    fn slot(&mut self, key: &K, ttl: Duration, now: Instant) -> (Arc<Slot<T>>, Vec<Arc<Slot<T>>>) {
        let mut evicted = Vec::new();
        if let Some(slot) = self.slots.get(key)
            && !Self::expired(slot, ttl, now)
        {
            return (slot.clone(), evicted);
        }
        if !self.slots.contains_key(key) && self.slots.len() >= self.capacity {
            let expired_keys: Vec<K> = self
                .slots
                .iter()
                .filter(|(_, slot)| Self::expired(slot, ttl, now))
                .map(|(k, _)| k.clone())
                .collect();
            for expired_key in expired_keys {
                if let Some(old) = self.slots.remove(&expired_key) {
                    evicted.push(old);
                }
            }
            if self.slots.len() >= self.capacity {
                // Still full of live entries: start over rather than track
                // recency. In-flight loads keep their detached slot.
                evicted.extend(self.slots.drain().map(|(_, slot)| slot));
            }
        }
        let slot = Arc::new(Slot::new());
        if let Some(old) = self.slots.insert(key.clone(), slot.clone()) {
            evicted.push(old);
        }
        (slot, evicted)
    }
}

#[derive(Debug)]
struct Inner {
    formats: SlotMap<StreamKey, ObjectStoreFormat>,
    all_stream_jsons: SlotMap<StreamKey, Vec<Bytes>>,
    stream_dates: SlotMap<StreamKey, Vec<String>>,
    manifests: SlotMap<(StreamKey, String), Option<Manifest>>,
    listings: SlotMap<Option<String>, HashSet<String>>,
}

#[derive(Debug)]
pub struct MetadataCache {
    ttl: Duration,
    inner: Mutex<Inner>,
}

impl MetadataCache {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            inner: Mutex::new(Inner {
                formats: SlotMap::new(MAX_STREAMS),
                all_stream_jsons: SlotMap::new(MAX_STREAMS),
                stream_dates: SlotMap::new(MAX_STREAMS),
                manifests: SlotMap::new(MAX_MANIFESTS),
                listings: SlotMap::new(MAX_STREAMS),
            }),
        }
    }

    pub fn enabled(&self) -> bool {
        !self.ttl.is_zero()
    }

    async fn get_or_load<T, E, F, Fut>(
        &self,
        select: impl FnOnce(&mut Inner, Duration, Instant) -> (Arc<Slot<T>>, Vec<Arc<Slot<T>>>),
        load: F,
    ) -> Result<Arc<T>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        if !self.enabled() {
            return load().await.map(Arc::new);
        }
        let (slot, evicted) = select(&mut self.inner.lock().unwrap(), self.ttl, Instant::now());
        // Drop evicted entries outside the mutex.
        drop(evicted);
        // The lock is not held across the load.
        let (_, value) = slot
            .cell
            .get_or_try_init(|| async {
                let value = load().await?;
                Ok((Instant::now(), Arc::new(value)))
            })
            .await?;
        Ok(value.clone())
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
        self.get_or_load(|inner, ttl, now| inner.formats.slot(&key, ttl, now), load)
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
        self.get_or_load(
            |inner, ttl, now| inner.all_stream_jsons.slot(&key, ttl, now),
            load,
        )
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
        self.get_or_load(
            |inner, ttl, now| inner.stream_dates.slot(&key, ttl, now),
            load,
        )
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
        let key = (StreamKey::new(stream, tenant), path.to_owned());
        self.get_or_load(|inner, ttl, now| inner.manifests.slot(&key, ttl, now), load)
            .await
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
        let key = (StreamKey::new(stream, tenant), path.to_owned());
        let (slot, evicted) = {
            let mut inner = self.inner.lock().unwrap();
            inner.manifests.slot(&key, self.ttl, Instant::now())
        };
        drop(evicted);
        let lease = if slot.cell.get().is_none() {
            slot.batch_sem
                .clone()
                .try_acquire_owned()
                .ok()
                .filter(|_| slot.cell.get().is_none())
                .map(|permit| ManifestBatchLease {
                    slot: slot.clone(),
                    _permit: permit,
                })
        } else {
            None
        };
        Some((ManifestSlot(slot), lease))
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
        let key = (StreamKey::new(stream, tenant), path.to_owned());
        let inner = self.inner.lock().unwrap();
        let slot = inner.manifests.slots.get(&key)?;
        let (filled, value) = slot.cell.get()?;
        (Instant::now().duration_since(*filled) < self.ttl).then(|| value.clone())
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
        self.get_or_load(|inner, ttl, now| inner.listings.slot(&key, ttl, now), load)
            .await
    }

    /// The stream's metadata changed on this node: drop its format, stream
    /// JSONs, cached dates, and manifests. The tenant listing is dropped too
    /// when it might not contain the stream (stream creation) or is still loading.
    pub fn invalidate_stream(&self, stream: &str, tenant: &Option<String>) {
        let key = StreamKey::new(stream, tenant);
        let (old_format, old_jsons, old_dates, old_manifests, old_listing) = {
            let mut inner = self.inner.lock().unwrap();
            let old_format = inner.formats.slots.remove(&key);
            let old_jsons = inner.all_stream_jsons.slots.remove(&key);
            let old_dates = inner.stream_dates.slots.remove(&key);
            let manifest_keys: Vec<_> = inner
                .manifests
                .slots
                .keys()
                .filter(|(owner, _)| *owner == key)
                .cloned()
                .collect();
            let mut old_manifests = Vec::with_capacity(manifest_keys.len());
            for manifest_key in manifest_keys {
                if let Some(slot) = inner.manifests.slots.remove(&manifest_key) {
                    old_manifests.push(slot);
                }
            }
            let listed = inner
                .listings
                .slots
                .get(&key.tenant)
                .and_then(|slot| slot.cell.get())
                .is_some_and(|(_, names)| names.contains(stream));
            let old_listing = if !listed {
                inner.listings.slots.remove(&key.tenant)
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
        let old_listing = self
            .inner
            .lock()
            .unwrap()
            .listings
            .slots
            .remove(&tenant_key(tenant));
        drop(old_listing);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    type R<T> = Result<T, String>;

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

    #[test]
    fn slot_map_is_bounded() {
        let mut map = SlotMap::<usize, ()>::new(4);
        let ttl = Duration::from_secs(60);
        let now = Instant::now();
        for key in 0..10 {
            let (slot, _evicted) = map.slot(&key, ttl, now);
            slot.cell.set((now, Arc::new(()))).unwrap();
            assert!(map.slots.len() <= 4);
        }
        // Expired entries are evicted before live ones.
        let later = now + ttl;
        let mut map = SlotMap::<usize, ()>::new(2);
        let (slot0, _) = map.slot(&0, ttl, now);
        slot0.cell.set((now, Arc::new(()))).unwrap();
        let (slot1, _) = map.slot(&1, ttl, later);
        slot1.cell.set((later, Arc::new(()))).unwrap();
        let (_slot2, evicted) = map.slot(&2, ttl, later);
        assert_eq!(evicted.len(), 1);
        assert!(map.slots.contains_key(&1) && map.slots.contains_key(&2));
        assert!(!map.slots.contains_key(&0));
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

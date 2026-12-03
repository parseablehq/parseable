//! Retain decoded manifests across Tier 1 misses. A lookup only supplies a
//! candidate: each caller must validate it against the authoritative backend.
use std::{
    collections::{BTreeMap, HashMap},
    fmt::Debug,
    hash::{Hash, Hasher},
    sync::{Arc, LazyLock, Weak},
};

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::Mutex as AsyncMutex;

use super::{
    MetastoreError,
    metadata_cache::{Evicted, StreamKey},
};
use crate::catalog::manifest::{Manifest, decode_manifest_blocking};

const DEFAULT_BYTES: usize = 128 * 1024 * 1024;
const MAX_ENTRIES: usize = 4096;

pub static DECODED_MANIFEST_CACHE: LazyLock<DecodedManifestCache> = LazyLock::new(|| {
    let budget = std::env::var("P_DECODED_MANIFEST_CACHE_BYTES")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(DEFAULT_BYTES);
    DecodedManifestCache::new(budget)
});

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ManifestValidator {
    #[cfg(unix)]
    LocalFs {
        dev: u64,
        ino: u64,
        size: u64,
        mtime: (i64, i64),
        ctime: (i64, i64),
        digest: [u8; 32],
    },
    CloudEtag(String),
    PostgresVersion(i64),
}

// Keep the allocation identity unique even if a metastore is dropped and
// recreated with the same paths, tenant and version sequence.
#[derive(Clone)]
pub(crate) struct Scope(Weak<dyn Debug + Send + Sync>);
impl Scope {
    pub(crate) fn new(owner: Arc<dyn Debug + Send + Sync>) -> Self {
        Self(Arc::downgrade(&owner))
    }
}
impl PartialEq for Scope {
    fn eq(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }
}
impl Eq for Scope {}
impl Hash for Scope {
    fn hash<H: Hasher>(&self, h: &mut H) {
        self.0.as_ptr().cast::<()>().hash(h);
    }
}

#[derive(Hash, Eq, PartialEq)]
struct Key {
    scope: Scope,
    stream: StreamKey,
    path: String,
}

#[derive(Clone)]
struct Value {
    validator: ManifestValidator,
    manifest: Arc<Manifest>,
    bytes: usize,
}

#[derive(Default)]
struct Slot {
    access: u64,
    published: u64,
    decode: Arc<AsyncMutex<()>>,
    value: Option<Value>,
}

#[derive(Default)]
struct State {
    slots: HashMap<Arc<Key>, Slot>,
    lru: BTreeMap<u64, Arc<Key>>,
    clock: u64,
    bytes: usize,
}

impl State {
    fn touch(&mut self, key: &Arc<Key>) -> &mut Slot {
        self.clock += 1;
        let slot = self.slots.entry(key.clone()).or_default();
        self.lru.remove(&slot.access);
        slot.access = self.clock;
        self.lru.insert(slot.access, key.clone());
        slot
    }

    fn remove(&mut self, key: &Key) -> Option<Value> {
        let slot = self.slots.remove(key)?;
        self.lru.remove(&slot.access);
        if let Some(value) = &slot.value {
            self.bytes -= value.bytes;
        }
        slot.value
    }

    fn evict_oldest(&mut self) -> Option<Value> {
        let (_, key) = self.lru.first_key_value()?;
        self.remove(&key.clone())
    }
}

pub struct DecodedManifestCache {
    budget: usize,
    state: Mutex<State>,
}

impl DecodedManifestCache {
    fn new(budget: usize) -> Self {
        Self {
            budget,
            state: Mutex::default(),
        }
    }

    pub(crate) fn lookup(
        &self,
        scope: &Scope,
        stream: &str,
        tenant: &Option<String>,
        path: &str,
    ) -> Lookup<'_> {
        let key = Arc::new(Key {
            scope: scope.clone(),
            stream: StreamKey::new(stream, tenant),
            path: path.to_owned(),
        });
        let mut state = self.state.lock();
        let mut evicted = None;
        let slot = if self.budget == 0 {
            None
        } else {
            if state.slots.len() == MAX_ENTRIES && !state.slots.contains_key(&key) {
                evicted = state.evict_oldest();
            }
            Some(state.touch(&key))
        };
        let read = Lookup {
            cache: self,
            key,
            request: slot.as_ref().map_or(0, |s| s.access),
            decode: slot.as_ref().map(|s| s.decode.clone()),
            candidate: slot.and_then(|s| s.value.clone()),
        };
        drop(state);
        drop(evicted);
        read
    }

    pub(super) fn invalidate_stream(&self, stream: &StreamKey) {
        let mut state = self.state.lock();
        let keys: Vec<_> = state
            .slots
            .keys()
            .filter(|key| &key.stream == stream)
            .cloned()
            .collect();
        let removed: Vec<_> = keys.iter().filter_map(|key| state.remove(key)).collect();
        drop(state);
        drop(removed);
    }

    pub(super) fn invalidate_tenant(&self, tenant: &Option<String>) {
        let mut state = self.state.lock();
        let keys: Vec<_> = state
            .slots
            .keys()
            .filter(|key| &key.stream.tenant == tenant)
            .cloned()
            .collect();
        let removed: Vec<_> = keys.iter().filter_map(|key| state.remove(key)).collect();
        drop(state);
        drop(removed);
    }

    /// Drop resident values and detach in-flight loads from future lookups.
    pub fn evict_under_pressure(&self) -> Evicted {
        let state = std::mem::take(&mut *self.state.lock());
        Evicted {
            entries: state.slots.values().filter(|s| s.value.is_some()).count(),
            bytes: state.bytes,
        }
    }
}

pub(crate) struct Lookup<'a> {
    cache: &'a DecodedManifestCache,
    key: Arc<Key>,
    request: u64,
    decode: Option<Arc<AsyncMutex<()>>>,
    candidate: Option<Value>,
}

impl Lookup<'_> {
    pub(crate) fn validator(&self) -> Option<&ManifestValidator> {
        self.candidate.as_ref().map(|v| &v.validator)
    }

    pub(crate) fn validated(&self, validator: &ManifestValidator) -> Option<Arc<Manifest>> {
        self.candidate
            .as_ref()
            .filter(|v| &v.validator == validator)
            .map(|v| v.manifest.clone())
    }

    fn slot<'a>(&self, state: &'a mut State) -> Option<&'a mut Slot> {
        let gate = self.decode.as_ref()?;
        state
            .slots
            .get_mut(&self.key)
            .filter(|slot| Arc::ptr_eq(&slot.decode, gate))
    }

    pub(crate) fn forget(&self) {
        let mut state = self.cache.state.lock();
        if self
            .slot(&mut state)
            .is_some_and(|slot| slot.published <= self.request)
        {
            let removed = state.remove(&self.key);
            drop(state);
            drop(removed);
        }
    }

    async fn decode_cloud(
        &self,
        object: crate::storage::object_storage::VersionedMetadata,
    ) -> Result<Arc<Manifest>, MetastoreError> {
        let validator = object
            .version
            .e_tag
            .filter(|e| !e.is_empty() && !e.starts_with("W/"))
            .map(ManifestValidator::CloudEtag);
        self.decode(validator, object.bytes).await
    }

    pub(crate) async fn decode(
        &self,
        validator: Option<ManifestValidator>,
        body: Bytes,
    ) -> Result<Arc<Manifest>, MetastoreError> {
        let (Some(gate), Some(validator)) = (&self.decode, validator) else {
            self.forget();
            return Ok(Arc::new(decode_manifest_blocking(body).await?));
        };
        if let Some(hit) = self.validated(&validator) {
            return Ok(hit);
        }
        let _guard = gate.lock().await;
        if let Some(value) = self
            .slot(&mut self.cache.state.lock())
            .and_then(|slot| slot.value.as_ref())
            && value.validator == validator
        {
            return Ok(value.manifest.clone());
        }
        let manifest = Arc::new(decode_manifest_blocking(body).await?);
        let bytes = manifest.memory_size();
        let mut removed = Vec::new();
        let mut state = self.cache.state.lock();
        // A slower earlier request still gets its own snapshot, but must not
        // replace a later reader's validated value in the cache.
        if let Some(slot) = self.slot(&mut state)
            && slot.published <= self.request
        {
            slot.published = self.request;
            if let Some(old) = slot.value.take() {
                state.bytes -= old.bytes;
                removed.push(old);
            }
            if bytes <= self.cache.budget {
                state.touch(&self.key).value = Some(Value {
                    validator,
                    manifest: manifest.clone(),
                    bytes,
                });
                state.bytes += bytes;
                while state.bytes > self.cache.budget {
                    removed.extend(state.evict_oldest());
                }
            }
        }
        drop(state);
        Ok(manifest)
    }
}

use crate::storage::{ObjectStorage, ObjectStorageError, object_storage::ConditionalMetadataError};
use relative_path::RelativePath;

pub(crate) async fn read_object_manifest(
    storage: &Arc<dyn ObjectStorage>,
    stream: &str,
    tenant: &Option<String>,
    path: &RelativePath,
) -> Result<Option<Arc<Manifest>>, MetastoreError> {
    let scope = Scope::new(storage.clone());
    let cache = &*DECODED_MANIFEST_CACHE;
    // Disabled caches use the provider's normal read, including its handling
    // of legacy path spellings and its instrumentation.
    if cache.budget != 0 {
        #[cfg(unix)]
        if let Some(file) = local_manifest_path(storage.as_ref(), path) {
            // Snapshot paths can resolve to "//root/file" while relative keys
            // resolve to "/root/file". Native components remove repeated separators.
            let key: std::path::PathBuf = file.components().collect();
            let lookup = cache.lookup(&scope, stream, tenant, &key.to_string_lossy());
            return read_local_manifest(&lookup, file, tenant).await;
        }
        if storage.store_url().scheme() != "file" {
            let lookup = cache.lookup(&scope, stream, tenant, path.as_str());
            // Bind the body and its strong ETag to the same GET response.
            match storage.get_metadata_versioned(path, tenant).await {
                Ok(Some(object)) => {
                    record_manifest_get(tenant, Some(object.bytes.len() as u64));
                    return Ok(Some(lookup.decode_cloud(object).await?));
                }
                Ok(None) => {
                    lookup.forget();
                    record_manifest_get(tenant, None);
                    return Ok(None);
                }
                Err(ConditionalMetadataError::Unsupported(_)) => lookup.forget(),
                Err(ConditionalMetadataError::Storage(e)) => return Err(e.into()),
                Err(ConditionalMetadataError::Conflict) => {
                    return Err(ObjectStorageError::Custom(
                        "manifest versioned GET conflicted".into(),
                    )
                    .into());
                }
            }
        }
    }
    match storage.get_object(path, tenant).await {
        Ok(body) => Ok(Some(Arc::new(decode_manifest_blocking(body).await?))),
        Err(ObjectStorageError::NoSuchKey(_)) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn record_manifest_get(tenant: &Option<String>, bytes: Option<u64>) {
    use crate::metrics::{
        increment_bytes_scanned_in_object_store_calls_by_date,
        increment_files_scanned_in_object_store_calls_by_date,
        increment_object_store_calls_by_date,
    };
    let date = chrono::Utc::now().date_naive().to_string();
    let tenant = tenant
        .as_deref()
        .unwrap_or(crate::parseable::DEFAULT_TENANT);
    increment_object_store_calls_by_date("GET", &date, tenant);
    if let Some(bytes) = bytes {
        increment_files_scanned_in_object_store_calls_by_date("GET", 1, &date, tenant);
        increment_bytes_scanned_in_object_store_calls_by_date("GET", bytes, &date, tenant);
    }
}

#[cfg(unix)]
fn local_manifest_path(
    storage: &dyn ObjectStorage,
    path: &RelativePath,
) -> Option<std::path::PathBuf> {
    let local = (storage as &dyn std::any::Any).downcast_ref::<crate::storage::LocalFS>()?;
    let root = local.path_in_root(RelativePath::new(""));
    // LocalFS::get_object accepts both relative document keys and the legacy
    // root-prefixed paths recorded by snapshots (without a leading slash).
    let root = root.to_str()?;
    Some(
        if root.len() > 1
            && root
                .get(1..)
                .is_some_and(|suffix| path.as_str().contains(suffix))
        {
            path.to_path("/")
        } else {
            local.path_in_root(path)
        },
    )
}

#[cfg(unix)]
fn local_validator(meta: &std::fs::Metadata, bytes: &[u8]) -> Option<ManifestValidator> {
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::MetadataExt;
    (meta.is_file() && meta.nlink() == 1).then(|| ManifestValidator::LocalFs {
        dev: meta.dev(),
        ino: meta.ino(),
        size: meta.len(),
        mtime: (meta.mtime(), meta.mtime_nsec()),
        ctime: (meta.ctime(), meta.ctime_nsec()),
        // A remote writer may overwrite a sole-owner inode in place on a
        // coarse-clock filesystem. The fingerprint must distinguish its bytes.
        digest: Sha256::digest(bytes).into(),
    })
}

#[cfg(unix)]
async fn read_local_manifest(
    lookup: &Lookup<'_>,
    file: std::path::PathBuf,
    tenant: &Option<String>,
) -> Result<Option<Arc<Manifest>>, MetastoreError> {
    use std::{fs, io::Read};
    let result = tokio::task::spawn_blocking(move || -> std::io::Result<_> {
        let mut fd = fs::File::open(file)?;
        let mut bytes = Vec::new();
        fd.read_to_end(&mut bytes)?;
        let validator = local_validator(&fd.metadata()?, &bytes);
        Ok((validator, Bytes::from(bytes)))
    })
    .await
    .map_err(ObjectStorageError::from)?;
    match result {
        Ok((validator, bytes)) => {
            let date = chrono::Utc::now().date_naive().to_string();
            let tenant = tenant
                .as_deref()
                .unwrap_or(crate::parseable::DEFAULT_TENANT);
            crate::metrics::increment_files_scanned_in_object_store_calls_by_date(
                "GET", 1, &date, tenant,
            );
            crate::metrics::increment_object_store_calls_by_date("GET", &date, tenant);
            Ok(Some(lookup.decode(validator, bytes).await?))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            lookup.forget();
            Ok(None)
        }
        Err(e) => Err(ObjectStorageError::from(e).into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compressed(version: &str) -> Bytes {
        let json = serde_json::to_vec(&Manifest {
            version: version.into(),
            ..Manifest::default()
        })
        .unwrap();
        zstd::stream::encode_all(json.as_slice(), 1).unwrap().into()
    }

    fn scope() -> Scope {
        Scope::new(Arc::new(()))
    }

    #[tokio::test]
    async fn hits_require_the_same_path_scope_tenant_and_backend_validator() {
        let cache = DecodedManifestCache::new(DEFAULT_BYTES);
        let scope = scope();
        let first = ManifestValidator::CloudEtag("a".into());
        let load = || cache.lookup(&scope, "logs", &None, "m");
        let m = load()
            .decode(Some(first.clone()), compressed("original"))
            .await
            .unwrap();
        let hit = load()
            .decode(
                Some(first.clone()),
                Bytes::from_static(b"must never decode"),
            )
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&m, &hit));
        let other = ManifestValidator::CloudEtag("b".into());
        let new = load()
            .decode(Some(other.clone()), compressed("changed"))
            .await
            .unwrap();
        assert_eq!(new.version, "changed");
        assert!(load().validated(&first).is_none());
        assert!(Arc::ptr_eq(&new, &load().validated(&other).unwrap()));
        for candidate in [
            cache.lookup(&Scope::new(Arc::new(())), "logs", &None, "m"),
            cache.lookup(&scope, "logs", &Some("acme".into()), "m"),
            cache.lookup(&scope, "logs", &None, "other"),
        ] {
            assert!(candidate.validator().is_none());
        }
        assert!(
            load()
                .decode(Some(ManifestValidator::PostgresVersion(1)), Bytes::new())
                .await
                .is_err()
        );
        assert!(load().validated(&other).is_some());
    }

    #[tokio::test]
    async fn cloud_get_reuses_only_strong_etags_and_observes_external_writes() {
        use crate::storage::object_storage::get_cloud_metadata;
        use object_store::ObjectStoreExt;
        let store = object_store::memory::InMemory::new();
        let path = object_store::path::Path::from("m");
        let cache = DecodedManifestCache::new(DEFAULT_BYTES);
        let scope = scope();
        let lookup = || cache.lookup(&scope, "s", &None, "m");
        let get = || get_cloud_metadata(&store, RelativePath::new("m"));
        store.put(&path, compressed("old").into()).await.unwrap();
        let first = lookup()
            .decode_cloud(get().await.unwrap().unwrap())
            .await
            .unwrap();
        let hit = lookup()
            .decode_cloud(get().await.unwrap().unwrap())
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first, &hit));
        store.put(&path, compressed("new").into()).await.unwrap();
        let fresh = lookup()
            .decode_cloud(get().await.unwrap().unwrap())
            .await
            .unwrap();
        assert_eq!(fresh.version, "new");
        for tag in [None, Some("W/\"etag\"".into())] {
            let mut response = get().await.unwrap().unwrap();
            response.version.e_tag = tag;
            let uncached = lookup().decode_cloud(response).await.unwrap();
            assert!(!Arc::ptr_eq(&fresh, &uncached));
            assert!(lookup().validator().is_none());
        }
        store.delete(&path).await.unwrap();
        assert!(get().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn byte_budget_evicts_the_least_recently_used_and_rejects_oversized_values() {
        let body = compressed("a");
        let weight = decode_manifest_blocking(body.clone())
            .await
            .unwrap()
            .memory_size();
        let cache = DecodedManifestCache::new(weight * 2);
        let scope = scope();
        let read = |p| cache.lookup(&scope, "logs", &None, p);
        let v = ManifestValidator::PostgresVersion(7);
        for p in ["one", "two", "one", "three"] {
            read(p).decode(Some(v.clone()), body.clone()).await.unwrap();
        }
        assert!(read("one").validated(&v).is_some());
        assert!(read("two").validator().is_none());
        assert!(read("three").validated(&v).is_some());
        read("huge")
            .decode(Some(v.clone()), compressed(&"x".repeat(weight * 4)))
            .await
            .unwrap();
        assert!(read("huge").validator().is_none());
        assert_eq!(
            cache.evict_under_pressure(),
            Evicted {
                bytes: weight * 2,
                entries: 2
            }
        );
    }

    #[tokio::test]
    async fn zero_bytes_disables_admission_and_unvalidated_reads_always_decode() {
        for budget in [0, DEFAULT_BYTES] {
            let cache = DecodedManifestCache::new(budget);
            let scope = scope();
            let read = || cache.lookup(&scope, "s", &None, "p");
            let validator = (budget == 0).then_some(ManifestValidator::PostgresVersion(1));
            let m = read()
                .decode(validator.clone(), compressed("v1"))
                .await
                .unwrap();
            let next = read().decode(validator, compressed("v2")).await.unwrap();
            assert_eq!(m.version, "v1");
            assert_eq!(next.version, "v2");
            assert!(read().validator().is_none());
            assert_eq!(cache.evict_under_pressure(), Evicted::default());
        }
    }

    #[tokio::test]
    async fn concurrent_cold_reads_share_one_decode_per_version() {
        let cache = DecodedManifestCache::new(DEFAULT_BYTES);
        let scope = scope();
        let read = || cache.lookup(&scope, "logs", &None, "m");
        for generation in 1..=2 {
            let v = ManifestValidator::PostgresVersion(generation);
            let body = compressed(&generation.to_string());
            let reads: Vec<_> = (0..16).map(|_| read()).collect();
            let results = futures::future::join_all(
                reads
                    .iter()
                    .map(|r| r.decode(Some(v.clone()), body.clone())),
            )
            .await;
            let values: Vec<_> = results.into_iter().collect::<Result<_, _>>().unwrap();
            assert_eq!(values[0].version, generation.to_string());
            assert!(values.iter().all(|m| Arc::ptr_eq(m, &values[0])));
        }
    }

    #[tokio::test]
    async fn invalidation_and_pressure_detach_inflight_reads() {
        let cache = DecodedManifestCache::new(DEFAULT_BYTES);
        let scope = scope();
        let read = || cache.lookup(&scope, "logs", &None, "m");
        let v = ManifestValidator::PostgresVersion(3);
        let stale = read();
        cache.invalidate_stream(&StreamKey::new("logs", &None));
        stale
            .decode(Some(v.clone()), compressed("stale"))
            .await
            .unwrap();
        assert!(read().validator().is_none());
        let active = read()
            .decode(Some(v.clone()), compressed("fresh"))
            .await
            .unwrap();
        let in_flight = read();
        let evicted = cache.evict_under_pressure();
        assert_eq!(evicted.entries, 1);
        assert_eq!(evicted.bytes, active.memory_size());
        assert!(Arc::ptr_eq(&in_flight.validated(&v).unwrap(), &active));
        in_flight
            .decode(
                Some(ManifestValidator::PostgresVersion(4)),
                compressed("later"),
            )
            .await
            .unwrap();
        assert!(read().validator().is_none());
        assert_eq!(cache.evict_under_pressure(), Evicted::default());
    }

    #[tokio::test]
    async fn late_reads_cannot_displace_a_newer_decoded_version() {
        let cache = DecodedManifestCache::new(DEFAULT_BYTES);
        let scope = scope();
        let read = || cache.lookup(&scope, "logs", &None, "m");
        let slow = read();
        let new = ManifestValidator::PostgresVersion(2);
        let current = read()
            .decode(Some(new.clone()), compressed("current"))
            .await
            .unwrap();
        let older = slow
            .decode(
                Some(ManifestValidator::PostgresVersion(1)),
                compressed("old"),
            )
            .await
            .unwrap();
        assert_eq!(older.version, "old");
        slow.forget();
        assert!(Arc::ptr_eq(&read().validated(&new).unwrap(), &current));
    }

    #[tokio::test]
    async fn tier_one_shared_slots_reuse_the_tier_two_allocation() {
        let cache = DecodedManifestCache::new(DEFAULT_BYTES);
        let scope = scope();
        let m = cache
            .lookup(&scope, "s", &None, "p")
            .decode(Some(ManifestValidator::PostgresVersion(1)), compressed("v"))
            .await
            .unwrap();
        let tier_one = crate::metastore::metadata_cache::MetadataCache::new(
            std::time::Duration::from_secs(60),
        );
        let (slot, batch) = tier_one.reserve_manifest_slot("s", &None, "p").unwrap();
        batch.unwrap().fulfill_shared(Some(m.clone()));
        let hit = slot
            .get_or_load_shared(|| async { Err::<Option<Arc<Manifest>>, _>("unexpected load") })
            .await
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&hit, &m));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_reads_revalidate_rename_mtime_in_place_updates_and_deletion() {
        use crate::metastore::{
            metastore_traits::Metastore, metastores::object_store_metastore::ObjectStoreMetastore,
        };
        let root = tempfile::tempdir().unwrap();
        let store = ObjectStoreMetastore {
            storage: Arc::new(crate::storage::LocalFS::new(root.path().to_owned())),
        };
        let path = root.path().join("m");
        let now = chrono::Utc::now();
        let read = || {
            store.get_manifest_shared(
                "decoded-cache-local-revalidation",
                now,
                now,
                Some("m".into()),
                &None,
            )
        };
        std::fs::write(&path, compressed("a")).unwrap();
        let same_metadata = std::fs::metadata(&path).unwrap();
        assert_ne!(
            local_validator(&same_metadata, b"a"),
            local_validator(&same_metadata, b"b")
        );
        let m = read().await.unwrap().unwrap();
        let absolute = path.to_str().unwrap().trim_start_matches('/').to_owned();
        let hit = store
            .get_manifest_shared(
                "decoded-cache-local-revalidation",
                now,
                now,
                Some(absolute),
                &None,
            )
            .await
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&m, &hit));
        let modified = std::fs::metadata(&path).unwrap().modified().unwrap()
            - std::time::Duration::from_secs(2);
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(modified)
            .unwrap();
        assert!(!Arc::ptr_eq(&m, &read().await.unwrap().unwrap()));
        let replacement = root.path().join("replacement");
        std::fs::write(&replacement, compressed("b")).unwrap();
        std::fs::rename(&replacement, &path).unwrap();
        assert_eq!(read().await.unwrap().unwrap().version, "b");
        std::fs::write(&path, compressed("c")).unwrap();
        assert_eq!(read().await.unwrap().unwrap().version, "c");
        std::fs::hard_link(&path, &replacement).unwrap();
        let one = read().await.unwrap().unwrap();
        assert!(!Arc::ptr_eq(&one, &read().await.unwrap().unwrap()));
        std::fs::write(&replacement, compressed("d")).unwrap();
        assert_eq!(read().await.unwrap().unwrap().version, "d");
        std::fs::remove_file(&path).unwrap();
        assert!(read().await.unwrap().is_none());
    }
}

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

//! Validated small-file bodies. Each request validates before serving
//! bytes, so remote overwrites and deletes are visible without a TTL. Cache
//! scope identifies the configured provider across per-query runtime instances.
use bytes::Bytes;
use datafusion::{
    datasource::{
        listing::PartitionedFile,
        physical_plan::parquet::{DefaultParquetFileReaderFactory, ParquetFileReaderFactory},
    },
    physical_plan::metrics::ExecutionPlanMetricsSet,
};
use futures_util::{FutureExt, future::BoxFuture};
use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt, path::Path};
use parquet::{
    arrow::{arrow_reader::ArrowReaderOptions, async_reader::AsyncFileReader},
    errors::{ParquetError, Result},
    file::metadata::{ParquetMetaData, ParquetMetaDataReader},
};
use std::{
    collections::HashMap,
    ops::Range,
    sync::{
        Arc, LazyLock, Mutex, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
};

const MAX_FILE: u64 = 256 * 1024;
#[cfg(test)]
const MAX_BYTES: usize = 64 * 1024 * 1024;
const MAX_ENTRIES: usize = 4096;
#[derive(Debug, Clone)]
struct Entry {
    scope: usize,
    path: Path,
    etag: String,
    bytes: Bytes,
}
type Key = (usize, Path);
#[derive(Debug)]
struct Node {
    entry: Entry,
    prev: Option<Key>,
    next: Option<Key>,
}
#[derive(Debug, Default)]
struct Cache {
    entries: HashMap<Key, Node>,
    first: Option<Key>,
    last: Option<Key>,
    bytes: usize,
}
impl Cache {
    fn remove(&mut self, scope: usize, path: &Path) -> Option<Entry> {
        let node = self.entries.remove(&(scope, path.clone()))?;
        if let Some(prev) = &node.prev {
            self.entries.get_mut(prev).unwrap().next = node.next.clone();
        } else {
            self.first = node.next.clone();
        }
        if let Some(next) = &node.next {
            self.entries.get_mut(next).unwrap().prev = node.prev.clone();
        } else {
            self.last = node.prev.clone();
        }
        self.bytes -= node.entry.bytes.len();
        Some(node.entry)
    }
    fn insert(&mut self, entry: Entry, budget: usize) {
        self.remove(entry.scope, &entry.path);
        if entry.bytes.len() > budget {
            return;
        }
        while self.bytes + entry.bytes.len() > budget || self.entries.len() >= MAX_ENTRIES {
            let (scope, path) = self.first.clone().expect("nonempty cache");
            self.remove(scope, &path);
        }
        let key = (entry.scope, entry.path.clone());
        if let Some(last) = &self.last {
            self.entries.get_mut(last).unwrap().next = Some(key.clone());
        } else {
            self.first = Some(key.clone());
        }
        self.bytes += entry.bytes.len();
        self.entries.insert(
            key.clone(),
            Node {
                entry,
                prev: self.last.take(),
                next: None,
            },
        );
        self.last = Some(key);
    }
    fn clear(&mut self) -> usize {
        let freed = self.bytes;
        self.entries.clear();
        self.first = None;
        self.last = None;
        self.bytes = 0;
        freed
    }
}
static CACHE: LazyLock<Mutex<Cache>> = LazyLock::new(Mutex::default);

/// Evicts all resident small-file cache entries under memory pressure and
/// returns the number of cached bytes released.
pub(crate) fn clear_cache() -> usize {
    CACHE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clear()
}

#[cfg(test)]
async fn load(
    cache: &Mutex<Cache>,
    scope: usize,
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    namespace: &str,
    budget: usize,
) -> object_store::Result<(u64, Option<Bytes>)> {
    load_trusting(cache, scope, store, path, namespace, budget, None).await
}

/// With `trusted_size`, a resident body of exactly that size is served without
/// a conditional GET: manifest-listed Parquet data files are write-once, so
/// the size recorded at publication identifies the cached body. Any other
/// size falls back to revalidation.
async fn load_trusting(
    cache: &Mutex<Cache>,
    scope: usize,
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    namespace: &str,
    budget: usize,
    trusted_size: Option<u64>,
) -> object_store::Result<(u64, Option<Bytes>)> {
    tracing::trace!(scope, path = %path, "CACHE_LOAD");
    let key = Path::from(format!("{namespace}{}", path.as_ref()));
    // Keep a private reference during validation; eviction cannot lose the body
    // needed for a 304. Do not hold the cache lock across network I/O.
    let old = {
        let mut cache = cache.lock().unwrap();
        let old = cache.remove(scope, &key);
        if let Some(entry) = old.clone() {
            cache.insert(entry, budget);
        }
        old
    };
    if let (Some(size), Some(entry)) = (trusted_size, &old)
        && entry.bytes.len() as u64 == size
    {
        return Ok((size, Some(entry.bytes.clone())));
    }
    let response = store
        .get_opts(
            path,
            GetOptions {
                if_none_match: old.as_ref().map(|e| e.etag.clone()),
                range: Some(GetRange::Bounded(0..MAX_FILE + 1)),
                ..Default::default()
            },
        )
        .await;
    match response {
        Err(object_store::Error::NotModified { .. }) if old.is_some() => {
            let bytes = old.unwrap().bytes;
            Ok((bytes.len() as u64, Some(bytes)))
        }
        Ok(response) => {
            let size = response.meta.size;
            let etag = response.meta.e_tag.clone();
            if size > MAX_FILE {
                cache.lock().unwrap().remove(scope, &key);
                return Ok((size, None));
            }
            let bytes = match response.bytes().await {
                Ok(bytes) => bytes,
                Err(error) => {
                    cache.lock().unwrap().remove(scope, &key);
                    return Err(error);
                }
            };
            let mut cache = cache.lock().unwrap();
            cache.remove(scope, &key);
            if let Some(etag) = etag.filter(|tag| !tag.starts_with("W/")) {
                cache.insert(
                    Entry {
                        scope,
                        path: key.clone(),
                        etag,
                        bytes: bytes.clone(),
                    },
                    budget,
                );
            }
            Ok((size, Some(bytes)))
        }
        Err(error) if non_partial(&error) => {
            cache.lock().unwrap().remove(scope, &key);
            // HEAD obtains the current size without trusting a stale manifest.
            match store.head(path).await {
                Ok(meta) => Ok((meta.size, None)),
                Err(_) => Err(error),
            }
        }
        Err(error) => {
            cache.lock().unwrap().remove(scope, &key);
            Err(error)
        }
    }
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
type Loaded = std::result::Result<(u64, Option<Bytes>), Arc<object_store::Error>>;
#[derive(Debug)]
pub(super) struct RequestView {
    files: Mutex<HashMap<Key, Arc<tokio::sync::OnceCell<Loaded>>>>,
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
/// record `predicted` bytes in total.
fn reservation(files: usize, predicted: u128) -> usize {
    let largest = files.saturating_mul(MAX_FILE as usize);
    let predicted = usize::try_from(predicted)
        .unwrap_or(usize::MAX)
        .saturating_add(RESERVATION_SLACK);
    largest.min(predicted)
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
            admission: Mutex::default(),
            trust_immutable,
            capacity,
        }
    }

    fn admit(&self, files: HashMap<Key, u64>, budget: usize) -> bool {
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
        let reserve = reservation(new.len(), new_predicted);
        if !self.capacity.try_reserve(reserve) {
            return false;
        }
        admission.predicted = predicted;
        admission.reserved += reserve;
        admission.files.extend(new);
        true
    }

    /// Whether the loaded body of `key`, of `bytes` bytes, may stay in this
    /// view until the request ends.
    ///
    /// The body of an admitted file counts against the view's reservation.
    /// Should the bodies outgrow what their manifests promised, the rest is
    /// reserved here; a body there is no room for is not kept, and its reader
    /// reads the object itself, as it does one that is too large to hold.
    fn retain(&self, key: &Key, bytes: usize) -> bool {
        let mut admission = self
            .admission
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // Readers exist only for the files of an admitted scan. A body loaded
        // without one (as tests do) was never promised any capacity.
        if !admission.files.contains_key(key) {
            return true;
        }
        admission.hold(bytes, |missing| self.capacity.try_reserve(missing))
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
    load_planned(view, scope, store, path, namespace, budget, 0).await
}

async fn load_planned(
    view: &RequestView,
    scope: usize,
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    namespace: &str,
    budget: usize,
    planned_size: u64,
) -> object_store::Result<(u64, Option<Bytes>)> {
    let key = (scope, Path::from(format!("{namespace}{}", path.as_ref())));
    let cell = view
        .files
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entry(key.clone())
        .or_default()
        .clone();
    let trusted_size = view.trust_immutable.then_some(planned_size);
    cell.get_or_init(|| async {
        match load_trusting(&CACHE, scope, store, path, namespace, budget, trusted_size).await {
            Ok((size, Some(bytes))) => {
                if view.retain(&key, bytes.len()) {
                    Ok((size, Some(bytes)))
                } else {
                    // Fail closed rather than falling back to unpinned path reads
                    // that could mix footer and page bytes across versions.
                    Err(Arc::new(object_store::Error::Generic {
                        store: "small_file_cache",
                        source: format!(
                            "small file {path} ({} bytes) exceeded request view reservation budget",
                            bytes.len()
                        )
                        .into(),
                    }))
                }
            }
            Ok((size, None)) => Ok((size, None)),
            Err(err) => Err(Arc::new(err)),
        }
    })
    .await
    .clone()
    .map_err(shared_error)
}

pub(super) fn install(
    plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    store: Arc<dyn ObjectStore>,
    scope: usize,
    budget: usize,
    enabled: bool,
    view: Arc<RequestView>,
) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
    if !enabled || budget == 0 {
        return Ok(plan);
    }
    use datafusion::datasource::{
        physical_plan::{FileScanConfigBuilder, ParquetSource},
        source::DataSourceExec,
    };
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
    if !view.admit(files, budget) {
        return Ok(plan);
    }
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
                scope,
                namespace,
                budget,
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

#[derive(Debug)]
pub(super) struct SmallFileReaderFactory {
    view: Arc<RequestView>,
    scope: usize,
    namespace: String,
    budget: usize,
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
        let fallback = self
            .fallback
            .create_reader(partition, file.clone(), hint, metrics)?;
        let file_metrics = datafusion::datasource::physical_plan::ParquetFileMetrics::new(
            partition,
            file.object_meta.location.as_ref(),
            metrics,
        );
        Ok(Box::new(Reader {
            file_metrics,
            hint,
            view: self.view.clone(),
            store: self.store.clone(),
            scope: self.scope,
            namespace: self.namespace.clone(),
            budget: self.budget,
            planned_size: file.object_meta.size,
            file,
            partition,
            metrics: metrics.clone(),
            fallback,
            factory: self.fallback.clone(),
            initialized: false,
            bytes: None,
        }))
    }
}
struct Reader {
    planned_size: u64,
    hint: Option<usize>,
    view: Arc<RequestView>,
    file_metrics: datafusion::datasource::physical_plan::ParquetFileMetrics,
    scope: usize,
    namespace: String,
    budget: usize,
    factory: Arc<dyn ParquetFileReaderFactory>,
    store: Arc<dyn ObjectStore>,
    file: PartitionedFile,
    partition: usize,
    metrics: ExecutionPlanMetricsSet,
    fallback: Box<dyn AsyncFileReader + Send>,
    initialized: bool,
    bytes: Option<Bytes>,
}
impl Drop for Reader {
    fn drop(&mut self) {
        // The view may be this reader's last reference. Release private body
        // ownership before its reservation can be returned by RequestView::drop.
        self.bytes = None;
    }
}
impl Reader {
    async fn init(&mut self) -> Result<()> {
        if !self.initialized {
            if self.planned_size > MAX_FILE {
                self.initialized = true;
                return Ok(());
            }
            let (size, bytes) = load_planned(
                &self.view,
                self.scope,
                &self.store,
                &self.file.object_meta.location,
                &self.namespace,
                self.budget,
                self.planned_size,
            )
            .await
            .map_err(|e| ParquetError::External(Box::new(e)))?;
            if self.file.range.is_some() && size > self.planned_size {
                return Err(ParquetError::General(
                    "Stale manifest: ranged parquet file grew beyond planned size".into(),
                ));
            }
            if bytes.is_none() {
                self.file.object_meta.size = size;
                self.fallback = self
                    .factory
                    .create_reader(self.partition, self.file.clone(), self.hint, &self.metrics)
                    .map_err(|e| ParquetError::External(Box::new(e)))?;
            }
            self.bytes = bytes;
            self.initialized = true;
        }
        Ok(())
    }
}
impl AsyncFileReader for Reader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes>> {
        async move {
            self.init().await?;
            if let Some(bytes) = &self.bytes {
                if range.start > range.end || range.end > bytes.len() as u64 {
                    return Err(ParquetError::General("Invalid parquet byte range".into()));
                }
                self.file_metrics
                    .bytes_scanned
                    .add((range.end - range.start) as usize);
                Ok(bytes.slice(range.start as usize..range.end as usize))
            } else {
                self.fallback.get_bytes(range).await
            }
        }
        .boxed()
    }
    fn get_byte_ranges(&mut self, ranges: Vec<Range<u64>>) -> BoxFuture<'_, Result<Vec<Bytes>>> {
        async move {
            self.init().await?;
            if self.bytes.is_none() {
                return self.fallback.get_byte_ranges(ranges).await;
            }
            let mut out = Vec::with_capacity(ranges.len());
            for range in ranges {
                out.push(self.get_bytes(range).await?);
            }
            Ok(out)
        }
        .boxed()
    }
    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>>> {
        async move {
            self.init().await?;
            if self.bytes.is_none() {
                match self.fallback.get_metadata(options).await {
                    Ok(metadata) => return Ok(metadata),
                    Err(error) => {
                        // A formerly large object may have shrunk while the
                        // manifest still describes its old footer position.
                        let current = match self.store.head(&self.file.object_meta.location).await {
                            Ok(current) => current,
                            Err(_) => return Err(error),
                        };
                        if current.size == self.file.object_meta.size
                            || (self.file.range.is_some() && current.size > self.planned_size)
                        {
                            return Err(error);
                        }
                        self.file.object_meta = current;
                        self.fallback = self
                            .factory
                            .create_reader(
                                self.partition,
                                self.file.clone(),
                                self.hint,
                                &self.metrics,
                            )
                            .map_err(|e| ParquetError::External(Box::new(e)))?;
                        self.initialized = false;
                        self.init().await?;
                    }
                }
            }
            if let Some(bytes) = &self.bytes {
                let size = bytes.len() as u64;
                let mut reader = std::io::Cursor::new(bytes.clone());
                Ok(Arc::new(
                    ParquetMetaDataReader::new()
                        .with_arrow_reader_options(options)
                        .load_and_finish(&mut reader, size)
                        .await?,
                ))
            } else {
                self.fallback.get_metadata(options).await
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
        let cache = Mutex::new(Cache::default());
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
        assert_eq!(cache.lock().unwrap().entries.len(), 1);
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
        assert!(cache.lock().unwrap().entries.is_empty());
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
        assert!(cache.lock().unwrap().remove(1, &path).is_none());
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

        // A body loaded for no admitted file was never promised capacity.
        assert!(view.retain(&key("unplanned"), MAX));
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
        let mut cache = Cache::default();
        let entry = |name: &str, len| Entry {
            scope: 1,
            path: Path::from(name),
            etag: "v1".into(),
            bytes: Bytes::from(vec![0; len]),
        };
        cache.insert(entry("a", 3), 5);
        cache.insert(entry("b", 3), 5);
        assert!(cache.remove(1, &Path::from("a")).is_none());
        assert_eq!(cache.bytes, 3);
        cache.insert(entry("b", 2), 5);
        assert_eq!(cache.bytes, 2);
        cache.insert(entry("huge", 6), 5);
        assert_eq!(cache.bytes, 2);
        for i in 0..MAX_ENTRIES + 1 {
            cache.insert(entry(&i.to_string(), 0), 5);
        }
        assert_eq!(cache.entries.len(), MAX_ENTRIES);
        assert!(cache.remove(1, &Path::from("0")).is_none());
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
        let cache = Mutex::new(Cache::default());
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
        assert_eq!(first.1.unwrap(), "old");
        let hit = load_trusting(&cache, 1, &store, &path, "", MAX_BYTES, Some(3))
            .await
            .unwrap();
        assert_eq!(hit, (3, Some(Bytes::from_static(b"old"))));
        assert_eq!(window.delta().get_requests, 1, "trusted hit is local");
        // A manifest that records a different size revalidates and refreshes.
        store
            .put(&path, Bytes::from_static(b"longer").into())
            .await
            .unwrap();
        let changed = load_trusting(&cache, 1, &store, &path, "", MAX_BYTES, Some(6))
            .await
            .unwrap();
        assert_eq!(changed.1.unwrap(), "longer");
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
                    let mut cache = CACHE.lock().unwrap();
                    for file in &files {
                        cache.remove(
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
        assert!(!CACHE.lock().unwrap().entries.contains_key(&(
            12345,
            Path::from("s3://cache-measurement/mutations/data.parquet")
        )));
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

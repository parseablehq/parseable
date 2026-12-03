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

use std::{collections::HashSet, ops::Bound, sync::Arc};

use arrow_schema::{Schema, SchemaRef};
use chrono::TimeDelta;
use datafusion::{
    catalog::Session,
    common::Statistics,
    config::TableParquetOptions,
    datasource::{
        file_format::{
            FileFormat, FileMeta, file_compression_type::FileCompressionType,
            parquet::ParquetFormat,
        },
        listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl},
        physical_plan::{FileScanConfig, FileSource},
        table_schema::TableSchema,
    },
    error::DataFusionError,
    physical_expr::LexOrdering,
    physical_plan::ExecutionPlan,
};
use futures_util::{StreamExt, TryStreamExt};
use itertools::Itertools;
use object_store::{ObjectMeta, ObjectStore};

use crate::{
    OBJECT_STORE_DATA_GRANULARITY, metastore::metadata_cache::MetadataCache,
    storage::ObjectStorage, utils::time::TimeRange,
};

use super::PartialTimeFilter;

const LEGACY_LISTING_CONCURRENCY: usize = 16;

// Listing Table Builder for querying old data
#[derive(Debug, Default)]
pub struct ListingTableBuilder {
    stream: String,
    listing: Vec<String>,
    parquet_options: Option<TableParquetOptions>,
}

impl ListingTableBuilder {
    pub fn new(stream: String) -> Self {
        Self {
            stream,
            ..Self::default()
        }
    }

    pub fn with_parquet_options(mut self, options: TableParquetOptions) -> Self {
        self.parquet_options = Some(options);
        self
    }

    #[cfg(test)]
    pub async fn populate_via_listing(
        self,
        storage: Arc<dyn ObjectStorage>,
        time_filters: &[PartialTimeFilter],
    ) -> Result<Self, DataFusionError> {
        self.populate_via_listing_with_cache(storage, time_filters, None)
            .await
    }

    pub async fn populate_via_listing_with_cache(
        self,
        storage: Arc<dyn ObjectStorage>,
        time_filters: &[PartialTimeFilter],
        cache: Option<&MetadataCache>,
    ) -> Result<Self, DataFusionError> {
        // Extract the widest lower bound: minimum timestamp, preferring Included (`false`)
        // over Excluded (`true`) at equal timestamps.
        let start_bound = time_filters
            .iter()
            .filter_map(|filter| match filter {
                PartialTimeFilter::Low(Bound::Included(ts)) => Some((*ts, false)),
                PartialTimeFilter::Low(Bound::Excluded(ts)) => Some((*ts, true)),
                _ => None,
            })
            .min();

        // Extract the widest upper bound: maximum timestamp, preferring Included (`true`)
        // over Excluded (`false`) at equal timestamps.
        let end_bound = time_filters
            .iter()
            .filter_map(|filter| match filter {
                PartialTimeFilter::High(Bound::Included(ts)) => Some((*ts, true)),
                PartialTimeFilter::High(Bound::Excluded(ts)) => Some((*ts, false)),
                _ => None,
            })
            .max();

        let Some(((start_ts, start_excluded), (end_ts, end_included))) = start_bound.zip(end_bound)
        else {
            return Err(DataFusionError::NotImplemented(
                "The time predicate is not supported because of possibly querying older data."
                    .to_string(),
            ));
        };

        let effective_start = if start_excluded {
            let Some(next) = start_ts.checked_add_signed(TimeDelta::nanoseconds(1)) else {
                return Ok(Self {
                    listing: Vec::new(),
                    ..self
                });
            };
            next
        } else {
            start_ts
        };

        // Check emptiness before converting to `TimeRange`'s half-open `[start, end_exclusive)`
        // convention so an inclusive `NaiveDateTime::MAX` upper bound does not collide with
        // `effective_start == NaiveDateTime::MAX` when saturated.
        let is_empty = if end_included {
            effective_start > end_ts
        } else {
            effective_start >= end_ts
        };
        if is_empty {
            return Ok(Self {
                listing: Vec::new(),
                ..self
            });
        }

        // `TimeRange::generate_prefixes` uses a half-open `[start, end)` convention: pass an
        // excluded upper bound through directly and advance an included upper bound by 1ns.
        // If `end_ts` is at `NaiveDateTime::MAX` (23:59:59.999999999), saturating preserves its
        // non-zero sub-minute component so `generate_prefixes` still includes minute 59.
        let end_exclusive = if end_included {
            end_ts
                .checked_add_signed(TimeDelta::nanoseconds(1))
                .unwrap_or(chrono::NaiveDateTime::MAX)
        } else {
            end_ts
        };

        // Generate prefixes for the given half-open `[effective_start, end_exclusive)` range.
        let prefixes = TimeRange::new(effective_start.and_utc(), end_exclusive.and_utc())
            .generate_prefixes(OBJECT_STORE_DATA_GRANULARITY);

        if prefixes.is_empty() {
            return Ok(Self {
                listing: Vec::new(),
                ..self
            });
        }

        // Pre-filter generated prefixes against existing `date=YYYY-MM-DD` directories so
        // missing historical dates do not fan out into dozens of empty LIST requests.
        // Tenant is always `None` here to match legacy data layout and `list_dirs_relative`.
        let dates = match cache {
            Some(cache) => {
                cache
                    .stream_dates(&self.stream, &None, || async {
                        storage
                            .list_dates(&self.stream, &None)
                            .await
                            .map_err(|e| DataFusionError::External(Box::new(e)))
                    })
                    .await?
            }
            None => Arc::new(
                storage
                    .list_dates(&self.stream, &None)
                    .await
                    .map_err(|e| DataFusionError::External(Box::new(e)))?,
            ),
        };

        let existing_dates: HashSet<&str> = dates.iter().map(|d| d.trim_matches('/')).collect();

        // Build surviving prefixes as relative paths.
        let prefixes: Vec<_> = prefixes
            .into_iter()
            .filter(|prefix| {
                prefix
                    .split('/')
                    .next()
                    .is_some_and(|date_segment| existing_dates.contains(date_segment))
            })
            .map(|prefix| {
                relative_path::RelativePathBuf::from(format!("{}/{}", self.stream, prefix))
            })
            .collect();

        if prefixes.is_empty() {
            return Ok(Self {
                listing: Vec::new(),
                ..self
            });
        }

        // List remaining legacy prefixes with bounded concurrency and flatten results.
        let listing = futures_util::stream::iter(prefixes)
            .map(|prefix| {
                let storage = storage.clone();
                async move {
                    // None because no new data will be created using this method
                    let dirs = storage
                        .list_dirs_relative(&prefix, &None)
                        .await
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    let mut entries: Vec<String> = dirs
                        .into_iter()
                        .map(|p| prefix.join(p).to_string())
                        .collect();

                    // Legacy sub-hour layouts store `.parquet` leaf files directly
                    // under `minute=MM/` with no deeper subdirectories.
                    let is_minute_prefix = prefix
                        .as_str()
                        .trim_end_matches('/')
                        .rsplit('/')
                        .next()
                        .is_some_and(|segment| segment.starts_with("minute="));
                    if is_minute_prefix {
                        let parquet_files = storage
                            .list_parquet_files_relative(&prefix, &None)
                            .await
                            .map_err(|e| DataFusionError::External(Box::new(e)))?;
                        entries.extend(
                            parquet_files
                                .into_iter()
                                .map(|f| prefix.join(f).to_string()),
                        );
                    }

                    Ok::<_, DataFusionError>(entries)
                }
            })
            .buffered(LEGACY_LISTING_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .flatten()
            .sorted()
            .rev()
            .collect_vec();

        Ok(Self { listing, ..self })
    }

    pub fn build(
        self,
        schema: Arc<Schema>,
        map: impl Fn(Vec<String>) -> Vec<ListingTableUrl>,
    ) -> Result<Option<Arc<ListingTable>>, DataFusionError> {
        if self.listing.is_empty() {
            return Ok(None);
        }

        let parquet_format = match self.parquet_options {
            Some(options) => ParquetFormat::default().with_options(options),
            None => ParquetFormat::default(),
        }
        .with_enable_pruning(true);
        let file_format = UnorderedParquetFormat(parquet_format);
        let listing_options =
            ListingOptions::new(Arc::new(file_format)).with_file_extension(".parquet");
        let config = ListingTableConfig::new_with_multi_paths(map(self.listing))
            .with_listing_options(listing_options)
            .with_schema(schema);
        let listing_table = ListingTable::try_new(config)?;

        Ok(Some(Arc::new(listing_table)))
    }
}

/// Parquet format for listed files that never infers an ordering.
///
/// With statistics collection on, `ListingTable` takes each file's ordering from its first row
/// group's footer `sorting_columns` and advertises the ordering the files share. Parseable's
/// writer declares time-descending order without sorting (see `parquet_scan_plan`), so trusting
/// that claim lets DataFusion drop a sort or stop a TopK scan early and return the wrong rows.
/// Statistics are still read for pruning.
#[derive(Debug)]
struct UnorderedParquetFormat(ParquetFormat);

#[async_trait::async_trait]
impl FileFormat for UnorderedParquetFormat {
    fn get_ext(&self) -> String {
        self.0.get_ext()
    }

    fn get_ext_with_compression(
        &self,
        file_compression_type: &FileCompressionType,
    ) -> Result<String, DataFusionError> {
        self.0.get_ext_with_compression(file_compression_type)
    }

    fn compression_type(&self) -> Option<FileCompressionType> {
        self.0.compression_type()
    }

    async fn infer_schema(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        objects: &[ObjectMeta],
    ) -> Result<SchemaRef, DataFusionError> {
        self.0.infer_schema(state, store, objects).await
    }

    async fn infer_stats(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<Statistics, DataFusionError> {
        self.0.infer_stats(state, store, table_schema, object).await
    }

    async fn infer_ordering(
        &self,
        _state: &dyn Session,
        _store: &Arc<dyn ObjectStore>,
        _table_schema: SchemaRef,
        _object: &ObjectMeta,
    ) -> Result<Option<LexOrdering>, DataFusionError> {
        Ok(None)
    }

    // `ParquetFormat` overrides this to return the footer ordering along with the statistics.
    async fn infer_stats_and_ordering(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<FileMeta, DataFusionError> {
        self.infer_stats(state, store, table_schema, object)
            .await
            .map(FileMeta::new)
    }

    async fn create_physical_plan(
        &self,
        state: &dyn Session,
        conf: FileScanConfig,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        self.0.create_physical_plan(state, conf).await
    }

    fn file_source(&self, table_schema: TableSchema) -> Arc<dyn FileSource> {
        self.0.file_source(table_schema)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        path::{Path, PathBuf},
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use bytes::Bytes;
    use chrono::{NaiveDate, NaiveDateTime};
    use object_store::{ListResult, ObjectMeta, buffered::BufReader};
    use relative_path::{RelativePath, RelativePathBuf};
    use tempfile::TempDir;

    use super::*;
    use crate::{
        parseable::LogStream,
        storage::{LocalFS, ObjectStorageError},
    };

    #[derive(Debug)]
    struct RecordingStorage {
        inner: Arc<dyn ObjectStorage>,
        override_dates: Option<Vec<String>>,
        list_dates_delay: Duration,
        list_dates_calls: AtomicUsize,
        list_dirs_relative_calls: Mutex<Vec<String>>,
    }

    impl RecordingStorage {
        fn wrapping(inner: Arc<dyn ObjectStorage>) -> Arc<Self> {
            Arc::new(Self {
                inner,
                override_dates: None,
                list_dates_delay: Duration::ZERO,
                list_dates_calls: AtomicUsize::new(0),
                list_dirs_relative_calls: Mutex::new(Vec::new()),
            })
        }

        fn with_override_dates(
            inner: Arc<dyn ObjectStorage>,
            dates: Vec<String>,
            delay: Duration,
        ) -> Arc<Self> {
            Arc::new(Self {
                inner,
                override_dates: Some(dates),
                list_dates_delay: delay,
                list_dates_calls: AtomicUsize::new(0),
                list_dirs_relative_calls: Mutex::new(Vec::new()),
            })
        }

        fn list_dates_count(&self) -> usize {
            self.list_dates_calls.load(Ordering::SeqCst)
        }

        fn list_dirs_relative_prefixes(&self) -> Vec<String> {
            self.list_dirs_relative_calls.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl ObjectStorage for RecordingStorage {
        async fn get_buffered_reader(
            &self,
            path: &RelativePath,
            tenant_id: &Option<String>,
        ) -> Result<BufReader, ObjectStorageError> {
            self.inner.get_buffered_reader(path, tenant_id).await
        }

        async fn head(
            &self,
            path: &RelativePath,
            tenant_id: &Option<String>,
        ) -> Result<ObjectMeta, ObjectStorageError> {
            self.inner.head(path, tenant_id).await
        }

        async fn parallel_chunked_download(
            &self,
            path: &RelativePath,
            tenant_id: &Option<String>,
            write_path: PathBuf,
        ) -> Result<(), ObjectStorageError> {
            self.inner
                .parallel_chunked_download(path, tenant_id, write_path)
                .await
        }

        async fn get_object(
            &self,
            path: &RelativePath,
            tenant_id: &Option<String>,
        ) -> Result<Bytes, ObjectStorageError> {
            self.inner.get_object(path, tenant_id).await
        }

        async fn get_object_ranged(
            &self,
            path: &RelativePath,
            tenant_id: &Option<String>,
        ) -> Result<Bytes, ObjectStorageError> {
            self.inner.get_object_ranged(path, tenant_id).await
        }

        async fn get_objects(
            &self,
            base_path: Option<&RelativePath>,
            filter_fun: Box<dyn Fn(String) -> bool + Send>,
            tenant_id: &Option<String>,
        ) -> Result<Vec<Bytes>, ObjectStorageError> {
            self.inner
                .get_objects(base_path, filter_fun, tenant_id)
                .await
        }

        async fn upload_multipart(
            &self,
            key: &RelativePath,
            path: &Path,
            tenant_id: &Option<String>,
        ) -> Result<(), ObjectStorageError> {
            self.inner.upload_multipart(key, path, tenant_id).await
        }

        async fn put_object(
            &self,
            path: &RelativePath,
            resource: Bytes,
            tenant_id: &Option<String>,
        ) -> Result<(), ObjectStorageError> {
            self.inner.put_object(path, resource, tenant_id).await
        }

        async fn delete_prefix(
            &self,
            path: &RelativePath,
            tenant_id: &Option<String>,
        ) -> Result<(), ObjectStorageError> {
            self.inner.delete_prefix(path, tenant_id).await
        }

        async fn check(&self, tenant_id: &Option<String>) -> Result<(), ObjectStorageError> {
            self.inner.check(tenant_id).await
        }

        async fn delete_stream(
            &self,
            stream_name: &str,
            tenant_id: &Option<String>,
        ) -> Result<(), ObjectStorageError> {
            self.inner.delete_stream(stream_name, tenant_id).await
        }

        async fn list_streams(&self) -> Result<HashSet<LogStream>, ObjectStorageError> {
            self.inner.list_streams().await
        }

        async fn list_old_streams(&self) -> Result<HashSet<LogStream>, ObjectStorageError> {
            self.inner.list_old_streams().await
        }

        async fn list_dirs(
            &self,
            tenant_id: &Option<String>,
        ) -> Result<Vec<String>, ObjectStorageError> {
            self.inner.list_dirs(tenant_id).await
        }

        async fn list_dirs_relative(
            &self,
            relative_path: &RelativePath,
            tenant_id: &Option<String>,
        ) -> Result<Vec<String>, ObjectStorageError> {
            self.list_dirs_relative_calls
                .lock()
                .unwrap()
                .push(relative_path.to_string());
            self.inner
                .list_dirs_relative(relative_path, tenant_id)
                .await
        }

        async fn list_parquet_files_relative(
            &self,
            relative_path: &RelativePath,
            tenant_id: &Option<String>,
        ) -> Result<Vec<String>, ObjectStorageError> {
            self.inner
                .list_parquet_files_relative(relative_path, tenant_id)
                .await
        }

        async fn list_dates(
            &self,
            stream_name: &str,
            tenant_id: &Option<String>,
        ) -> Result<Vec<String>, ObjectStorageError> {
            self.list_dates_calls.fetch_add(1, Ordering::SeqCst);
            if !self.list_dates_delay.is_zero() {
                tokio::time::sleep(self.list_dates_delay).await;
            }
            if let Some(dates) = &self.override_dates {
                return Ok(dates.clone());
            }
            self.inner.list_dates(stream_name, tenant_id).await
        }

        async fn list_hours(
            &self,
            stream_name: &str,
            date: &str,
            tenant_id: &Option<String>,
        ) -> Result<Vec<String>, ObjectStorageError> {
            self.inner.list_hours(stream_name, date, tenant_id).await
        }

        async fn list_minutes(
            &self,
            stream_name: &str,
            date: &str,
            hour: &str,
            tenant_id: &Option<String>,
        ) -> Result<Vec<String>, ObjectStorageError> {
            self.inner
                .list_minutes(stream_name, date, hour, tenant_id)
                .await
        }

        async fn upload_file(
            &self,
            key: &str,
            path: &Path,
            tenant_id: &Option<String>,
        ) -> Result<(), ObjectStorageError> {
            self.inner.upload_file(key, path, tenant_id).await
        }

        async fn delete_object(
            &self,
            path: &RelativePath,
            tenant_id: &Option<String>,
        ) -> Result<(), ObjectStorageError> {
            self.inner.delete_object(path, tenant_id).await
        }

        async fn get_ingestor_meta_file_paths(
            &self,
            tenant_id: &Option<String>,
        ) -> Result<Vec<RelativePathBuf>, ObjectStorageError> {
            self.inner.get_ingestor_meta_file_paths(tenant_id).await
        }

        async fn try_delete_node_meta(
            &self,
            node_filename: String,
            tenant_id: &Option<String>,
        ) -> Result<(), ObjectStorageError> {
            self.inner
                .try_delete_node_meta(node_filename, tenant_id)
                .await
        }

        fn query_prefixes(&self, prefixes: Vec<String>) -> Vec<ListingTableUrl> {
            self.inner.query_prefixes(prefixes)
        }

        fn absolute_url(&self, prefix: &RelativePath) -> object_store::path::Path {
            self.inner.absolute_url(prefix)
        }

        fn store_url(&self) -> url::Url {
            self.inner.store_url()
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<object_store::path::Path>,
        ) -> Result<ListResult, ObjectStorageError> {
            self.inner.list_with_delimiter(prefix).await
        }

        fn get_bucket_name(&self) -> String {
            self.inner.get_bucket_name()
        }
    }

    fn dt(y: i32, m: u32, d: u32, hh: u32, mm: u32, ss: u32) -> chrono::NaiveDateTime {
        NaiveDate::from_ymd_opt(y, m, d)
            .unwrap()
            .and_hms_opt(hh, mm, ss)
            .unwrap()
    }

    #[tokio::test]
    async fn excluded_upper_bound_does_not_probe_boundary_date() {
        let dir = TempDir::new().unwrap();
        let stream_dir = dir.path().join("logs");
        std::fs::create_dir_all(stream_dir.join("date=2026-11-29/hour=00/minute=00")).unwrap();
        let inner: Arc<dyn ObjectStorage> = Arc::new(LocalFS::new(dir.path().to_path_buf()));
        let storage = RecordingStorage::wrapping(inner);

        let filters = [
            PartialTimeFilter::Low(Bound::Included(dt(2026, 11, 28, 23, 59, 0))),
            PartialTimeFilter::High(Bound::Excluded(dt(2026, 11, 29, 0, 0, 0))),
        ];

        let builder = ListingTableBuilder::new("logs".to_owned())
            .populate_via_listing(storage.clone(), &filters)
            .await
            .unwrap();

        assert!(builder.listing.is_empty());
        assert_eq!(storage.list_dates_count(), 1);
        assert!(storage.list_dirs_relative_prefixes().is_empty());
    }

    #[tokio::test]
    async fn empty_and_inverted_bounds_make_zero_storage_calls() {
        let dir = TempDir::new().unwrap();
        let inner: Arc<dyn ObjectStorage> = Arc::new(LocalFS::new(dir.path().to_path_buf()));
        let t = dt(2026, 11, 29, 0, 0, 0);
        let earlier = dt(2026, 11, 28, 0, 0, 0);

        let cases = [
            vec![
                PartialTimeFilter::Low(Bound::Included(t)),
                PartialTimeFilter::High(Bound::Excluded(t)),
            ],
            vec![
                PartialTimeFilter::Low(Bound::Excluded(t)),
                PartialTimeFilter::High(Bound::Included(t)),
            ],
            vec![
                PartialTimeFilter::Low(Bound::Excluded(t)),
                PartialTimeFilter::High(Bound::Excluded(t)),
            ],
            vec![
                PartialTimeFilter::Low(Bound::Included(t)),
                PartialTimeFilter::High(Bound::Included(earlier)),
            ],
        ];

        for filters in cases {
            let storage = RecordingStorage::wrapping(inner.clone());
            let builder = ListingTableBuilder::new("logs".to_owned())
                .populate_via_listing(storage.clone(), &filters)
                .await
                .unwrap();

            assert!(builder.listing.is_empty(), "filters: {filters:?}");
            assert_eq!(storage.list_dates_count(), 0, "filters: {filters:?}");
            assert!(
                storage.list_dirs_relative_prefixes().is_empty(),
                "filters: {filters:?}"
            );
        }
    }

    #[tokio::test]
    async fn equal_timestamp_prefers_included_over_excluded() {
        let dir = TempDir::new().unwrap();
        let stream_dir = dir.path().join("logs");
        std::fs::create_dir_all(stream_dir.join("date=2026-11-28/hour=12/minute=00")).unwrap();
        let inner: Arc<dyn ObjectStorage> = Arc::new(LocalFS::new(dir.path().to_path_buf()));
        let storage = RecordingStorage::wrapping(inner);

        // Both Included and Excluded at the same max timestamp: Included wins, so
        // 2026-11-28 12:00:01 (Included) is not reduced below 12:00:01 and the minute
        // prefix is listed rather than treating the range as empty.
        let ts = dt(2026, 11, 28, 12, 0, 1);
        let filters = [
            PartialTimeFilter::Low(Bound::Excluded(ts)),
            PartialTimeFilter::Low(Bound::Included(ts)),
            PartialTimeFilter::High(Bound::Excluded(ts)),
            PartialTimeFilter::High(Bound::Included(ts)),
        ];

        let builder = ListingTableBuilder::new("logs".to_owned())
            .populate_via_listing(storage.clone(), &filters)
            .await
            .unwrap();

        assert_eq!(storage.list_dates_count(), 1);
        assert_eq!(
            storage.list_dirs_relative_prefixes(),
            vec!["logs/date=2026-11-28/hour=12/minute=00/"]
        );
        // No subdirectories exist beneath minute=00, so listing stays empty while proving
        // the range was not discarded as empty.
        assert!(builder.listing.is_empty());
    }

    #[tokio::test]
    async fn missing_historical_dates_make_one_list_dates_and_zero_list_dirs_relative() {
        let dir = TempDir::new().unwrap();
        let inner: Arc<dyn ObjectStorage> = Arc::new(LocalFS::new(dir.path().to_path_buf()));
        // Include a trailing slash to verify `.trim_matches('/')` normalization.
        let storage = RecordingStorage::with_override_dates(
            inner,
            vec!["date=2026-11-29/".to_owned()],
            Duration::ZERO,
        );

        let filters = [
            PartialTimeFilter::Low(Bound::Included(dt(2026, 11, 27, 4, 28, 0))),
            PartialTimeFilter::High(Bound::Excluded(dt(2026, 11, 29, 0, 0, 0))),
        ];

        let builder = ListingTableBuilder::new("logs".to_owned())
            .populate_via_listing(storage.clone(), &filters)
            .await
            .unwrap();

        assert!(builder.listing.is_empty());
        assert_eq!(storage.list_dates_count(), 1);
        assert!(storage.list_dirs_relative_prefixes().is_empty());
    }

    #[tokio::test]
    async fn genuine_legacy_date_is_listed_and_returned_accurately() {
        let dir = TempDir::new().unwrap();
        let stream_dir = dir.path().join("logs");
        std::fs::create_dir_all(stream_dir.join("date=2026-11-28/hour=05/minute=10")).unwrap();
        std::fs::create_dir_all(stream_dir.join("date=2026-11-28/hour=19/minute=00")).unwrap();
        std::fs::create_dir_all(stream_dir.join("date=2026-11-29/hour=00/minute=00")).unwrap();

        let inner: Arc<dyn ObjectStorage> = Arc::new(LocalFS::new(dir.path().to_path_buf()));
        let storage = RecordingStorage::wrapping(inner);

        // Query covers 2026-11-27 (missing) and 2026-11-28 (exists), excluding 2026-11-29.
        let filters = [
            PartialTimeFilter::Low(Bound::Included(dt(2026, 11, 27, 4, 28, 0))),
            PartialTimeFilter::High(Bound::Excluded(dt(2026, 11, 29, 0, 0, 0))),
        ];

        let builder = ListingTableBuilder::new("logs".to_owned())
            .populate_via_listing(storage.clone(), &filters)
            .await
            .unwrap();

        assert_eq!(storage.list_dates_count(), 1);
        // Only the existing full-day `date=2026-11-28/` prefix is probed; neither the 51
        // prefixes for missing `2026-11-27` nor the excluded `2026-11-29` are touched.
        assert_eq!(
            storage.list_dirs_relative_prefixes(),
            vec!["logs/date=2026-11-28/"]
        );
        assert_eq!(
            builder.listing,
            vec![
                "logs/date=2026-11-28/hour=19".to_owned(),
                "logs/date=2026-11-28/hour=05".to_owned(),
            ]
        );
    }

    #[tokio::test]
    async fn cached_listing_coalesces_concurrent_queries_and_invalidates() {
        let dir = TempDir::new().unwrap();
        let inner: Arc<dyn ObjectStorage> = Arc::new(LocalFS::new(dir.path().to_path_buf()));
        let storage = RecordingStorage::with_override_dates(
            inner,
            vec!["date=2026-11-29".to_owned()],
            Duration::from_millis(20),
        );
        let cache = Arc::new(MetadataCache::new(Duration::from_secs(60)));
        let filters = vec![
            PartialTimeFilter::Low(Bound::Included(dt(2026, 11, 27, 4, 28, 0))),
            PartialTimeFilter::High(Bound::Excluded(dt(2026, 11, 29, 0, 0, 0))),
        ];

        let tasks = (0..8).map(|_| {
            let storage = storage.clone();
            let cache = cache.clone();
            let filters = filters.clone();
            tokio::spawn(async move {
                ListingTableBuilder::new("logs".to_owned())
                    .populate_via_listing_with_cache(storage, &filters, Some(&cache))
                    .await
                    .unwrap()
            })
        });

        for task in tasks {
            assert!(task.await.unwrap().listing.is_empty());
        }
        assert_eq!(storage.list_dates_count(), 1);
        assert!(storage.list_dirs_relative_prefixes().is_empty());

        cache.invalidate_stream("logs", &None);
        ListingTableBuilder::new("logs".to_owned())
            .populate_via_listing_with_cache(storage.clone(), &filters, Some(&cache))
            .await
            .unwrap();
        assert_eq!(storage.list_dates_count(), 2);
    }

    #[tokio::test]
    async fn inclusive_upper_bound_on_exact_minute_includes_boundary_minute() {
        let dir = TempDir::new().unwrap();
        let stream_dir = dir.path().join("logs");
        std::fs::create_dir_all(stream_dir.join("date=2026-11-28/hour=12/minute=00/data")).unwrap();
        std::fs::create_dir_all(stream_dir.join("date=2026-11-28/hour=12/minute=01/data")).unwrap();
        let inner: Arc<dyn ObjectStorage> = Arc::new(LocalFS::new(dir.path().to_path_buf()));

        // `12:00:00 <= ts <= 12:01:00` must list both `minute=00` and `minute=01`.
        let inclusive_storage = RecordingStorage::wrapping(inner.clone());
        let inclusive_filters = [
            PartialTimeFilter::Low(Bound::Included(dt(2026, 11, 28, 12, 0, 0))),
            PartialTimeFilter::High(Bound::Included(dt(2026, 11, 28, 12, 1, 0))),
        ];
        let inclusive_builder = ListingTableBuilder::new("logs".to_owned())
            .populate_via_listing(inclusive_storage.clone(), &inclusive_filters)
            .await
            .unwrap();

        assert_eq!(
            inclusive_storage.list_dirs_relative_prefixes(),
            vec![
                "logs/date=2026-11-28/hour=12/minute=00/",
                "logs/date=2026-11-28/hour=12/minute=01/",
            ]
        );
        assert_eq!(
            inclusive_builder.listing,
            vec![
                "logs/date=2026-11-28/hour=12/minute=01/data".to_owned(),
                "logs/date=2026-11-28/hour=12/minute=00/data".to_owned(),
            ]
        );

        // Contrast with `12:00:00 <= ts < 12:01:00`, which must list only `minute=00`.
        let exclusive_storage = RecordingStorage::wrapping(inner);
        let exclusive_filters = [
            PartialTimeFilter::Low(Bound::Included(dt(2026, 11, 28, 12, 0, 0))),
            PartialTimeFilter::High(Bound::Excluded(dt(2026, 11, 28, 12, 1, 0))),
        ];
        let exclusive_builder = ListingTableBuilder::new("logs".to_owned())
            .populate_via_listing(exclusive_storage.clone(), &exclusive_filters)
            .await
            .unwrap();

        assert_eq!(
            exclusive_storage.list_dirs_relative_prefixes(),
            vec!["logs/date=2026-11-28/hour=12/minute=00/"]
        );
        assert_eq!(
            exclusive_builder.listing,
            vec!["logs/date=2026-11-28/hour=12/minute=00/data".to_owned()]
        );
    }

    #[tokio::test]
    async fn closed_single_point_on_exact_minute_lists_that_minute() {
        let dir = TempDir::new().unwrap();
        let stream_dir = dir.path().join("logs");
        std::fs::create_dir_all(stream_dir.join("date=2026-11-28/hour=12/minute=01/data")).unwrap();
        let inner: Arc<dyn ObjectStorage> = Arc::new(LocalFS::new(dir.path().to_path_buf()));
        let storage = RecordingStorage::wrapping(inner);

        let ts = dt(2026, 11, 28, 12, 1, 0);
        let filters = [
            PartialTimeFilter::Low(Bound::Included(ts)),
            PartialTimeFilter::High(Bound::Included(ts)),
        ];

        let builder = ListingTableBuilder::new("logs".to_owned())
            .populate_via_listing(storage.clone(), &filters)
            .await
            .unwrap();

        assert_eq!(storage.list_dates_count(), 1);
        assert_eq!(
            storage.list_dirs_relative_prefixes(),
            vec!["logs/date=2026-11-28/hour=12/minute=01/"]
        );
        assert_eq!(
            builder.listing,
            vec!["logs/date=2026-11-28/hour=12/minute=01/data".to_owned()]
        );
    }

    #[tokio::test]
    async fn inclusive_upper_bound_at_naive_datetime_max_handles_overflow() {
        let dir = TempDir::new().unwrap();
        let inner: Arc<dyn ObjectStorage> = Arc::new(LocalFS::new(dir.path().to_path_buf()));
        let max_date = NaiveDate::MAX;
        let max_date_dir = format!("date={max_date}");

        // Closed single point at `NaiveDateTime::MAX` must not overflow or drop the final minute.
        let single_point_storage = RecordingStorage::with_override_dates(
            inner.clone(),
            vec![max_date_dir.clone()],
            Duration::ZERO,
        );
        let single_point_filters = [
            PartialTimeFilter::Low(Bound::Included(NaiveDateTime::MAX)),
            PartialTimeFilter::High(Bound::Included(NaiveDateTime::MAX)),
        ];
        ListingTableBuilder::new("logs".to_owned())
            .populate_via_listing(single_point_storage.clone(), &single_point_filters)
            .await
            .unwrap();
        assert_eq!(single_point_storage.list_dates_count(), 1);
        assert_eq!(
            single_point_storage.list_dirs_relative_prefixes(),
            vec![format!("logs/{max_date_dir}/hour=23/minute=59/")]
        );

        // Multi-minute range ending at `NaiveDateTime::MAX` includes both `minute=58` and `minute=59`.
        let range_storage = RecordingStorage::with_override_dates(
            inner.clone(),
            vec![max_date_dir.clone()],
            Duration::ZERO,
        );
        let range_filters = [
            PartialTimeFilter::Low(Bound::Included(max_date.and_hms_opt(23, 58, 0).unwrap())),
            PartialTimeFilter::High(Bound::Included(NaiveDateTime::MAX)),
        ];
        ListingTableBuilder::new("logs".to_owned())
            .populate_via_listing(range_storage.clone(), &range_filters)
            .await
            .unwrap();
        assert_eq!(range_storage.list_dates_count(), 1);
        assert_eq!(
            range_storage.list_dirs_relative_prefixes(),
            vec![
                format!("logs/{max_date_dir}/hour=23/minute=58/"),
                format!("logs/{max_date_dir}/hour=23/minute=59/"),
            ]
        );

        // `ts > NaiveDateTime::MAX` is empty and makes zero storage calls.
        let empty_storage =
            RecordingStorage::with_override_dates(inner, vec![max_date_dir], Duration::ZERO);
        let empty_filters = [
            PartialTimeFilter::Low(Bound::Excluded(NaiveDateTime::MAX)),
            PartialTimeFilter::High(Bound::Included(NaiveDateTime::MAX)),
        ];
        let builder = ListingTableBuilder::new("logs".to_owned())
            .populate_via_listing(empty_storage.clone(), &empty_filters)
            .await
            .unwrap();
        assert!(builder.listing.is_empty());
        assert_eq!(empty_storage.list_dates_count(), 0);
        assert!(empty_storage.list_dirs_relative_prefixes().is_empty());
    }

    #[tokio::test]
    async fn sub_hour_minute_prefix_lists_and_scans_leaf_parquet_files_on_localfs() {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use datafusion::prelude::SessionContext;
        use parquet::arrow::ArrowWriter;

        let dir = TempDir::new().unwrap();
        let minute_dir = dir.path().join("logs/date=2026-11-28/hour=12/minute=05");
        std::fs::create_dir_all(&minute_dir).unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![7, 8, 9]))],
        )
        .unwrap();
        let pq_path = minute_dir.join("leaf.parquet");
        let file = std::fs::File::create(&pq_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let storage: Arc<dyn ObjectStorage> = Arc::new(LocalFS::new(dir.path().to_path_buf()));
        let filters = [
            PartialTimeFilter::Low(Bound::Included(dt(2026, 11, 28, 12, 5, 0))),
            PartialTimeFilter::High(Bound::Excluded(dt(2026, 11, 28, 12, 6, 0))),
        ];

        let builder = ListingTableBuilder::new("logs".to_owned())
            .populate_via_listing(storage.clone(), &filters)
            .await
            .unwrap();
        assert_eq!(
            builder.listing,
            vec!["logs/date=2026-11-28/hour=12/minute=05/leaf.parquet".to_owned()]
        );

        let table = builder
            .build(Arc::clone(&schema), |prefixes| {
                storage.query_prefixes(prefixes)
            })
            .unwrap()
            .expect("leaf parquet under minute=05 must produce a ListingTable");

        let ctx = SessionContext::new();
        ctx.register_table("logs", table).unwrap();
        let batches = ctx
            .sql("SELECT id FROM logs ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let ids: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
                    .flatten()
            })
            .collect();
        assert_eq!(ids, vec![7, 8, 9]);
    }
}

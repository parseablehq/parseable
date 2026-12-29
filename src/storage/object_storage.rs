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

use crate::catalog::{self, snapshot::Snapshot};
use crate::event::format::LogSource;
use crate::event::format::LogSourceEntry;
use crate::handlers::DatasetTag;
use crate::handlers::http::fetch_schema;
use crate::handlers::http::modal::ingest_server::INGESTOR_EXPECT;
use crate::handlers::http::modal::ingest_server::INGESTOR_META;
use crate::handlers::http::users::{FILTER_DIR, USERS_ROOT_DIR};
use crate::metrics::increment_parquets_stored_by_date;
use crate::metrics::increment_parquets_stored_size_by_date;
use crate::metrics::{EVENTS_STORAGE_SIZE_DATE, LIFETIME_EVENTS_STORAGE_SIZE, STORAGE_SIZE};
use crate::option::Mode;
use crate::parseable::DEFAULT_TENANT;
use crate::parseable::data_format::DataFormat;
use crate::parseable::{LogStream, PARSEABLE, Stream, StreamNotFound, UPLOADED_FILE_EXTENSION};
use crate::stats;
use crate::stats::FullStats;
use crate::storage::SETTINGS_ROOT_DIRECTORY;
use crate::storage::TARGETS_ROOT_DIRECTORY;
use crate::storage::field_stats::DATASET_STATS_STREAM_NAME;
use crate::storage::field_stats::calculate_field_stats;
use crate::storage::field_stats::extract_datetime_from_parquet_path_regex;
use crate::sync::{ACTIVE_OBJECT_STORE_SYNC_FILES, FLUSH_AND_CONVERT_RUNTIME};
use crate::utils::arrow::schema_without_empty_structs;
use arrow_schema::Schema;
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use dashmap::mapref::entry::Entry;
use dashmap::{DashMap, DashSet};
use datafusion::{datasource::listing::ListingTableUrl, execution::runtime_env::RuntimeEnvBuilder};
use itertools::Itertools;
use object_store::ListResult;
use object_store::ObjectMeta;
use object_store::buffered::BufReader;
use once_cell::sync::{Lazy, OnceCell};
use rayon::prelude::*;
use relative_path::RelativePath;
use relative_path::RelativePathBuf;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Debug;
use std::fs::{File, remove_file, rename};
use std::num::NonZeroU32;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;
use std::time::Instant;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::{Instrument, error, info, info_span, warn};
use ulid::Ulid;

/// Staged Parquet files that were uploaded successfully but could not be
/// removed locally. These paths remain excluded from upload selection until a
/// later cleanup attempt removes the local file.
static UPLOADED_STAGED_FILES_PENDING_CLEANUP: Lazy<DashSet<PathBuf>> = Lazy::new(DashSet::new);

/// Global limits keep standalone ingest + query workloads inside process FD budget.
/// A per-stream upload limit multiplied concurrency by number of streams.
static OBJECT_STORE_UPLOAD_SLOTS: Lazy<Arc<Semaphore>> = Lazy::new(|| {
    Arc::new(Semaphore::new(concurrency_limit(
        "P_MAX_CONCURRENT_OBJECT_STORE_UPLOADS",
        100,
    )))
});
static OBJECT_STORE_STREAM_SYNC_SLOTS: Lazy<Arc<Semaphore>> = Lazy::new(|| {
    Arc::new(Semaphore::new(concurrency_limit(
        "P_MAX_CONCURRENT_STREAM_SYNCS",
        16,
    )))
});

fn concurrency_limit(variable: &str, default: usize) -> usize {
    std::env::var(variable)
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

/// Claims a staged Parquet for upload unless its remote upload has already
/// succeeded and only local deletion remains pending.
fn claim_staged_file_for_upload(path: PathBuf) -> Option<PathBuf> {
    if UPLOADED_STAGED_FILES_PENDING_CLEANUP.contains(&path) {
        return None;
    }

    match ACTIVE_OBJECT_STORE_SYNC_FILES.entry(path.clone()) {
        Entry::Vacant(entry) => {
            entry.insert(Instant::now());
            // Close the race where deletion fails after the first pending
            // check but before this active claim is acquired.
            if UPLOADED_STAGED_FILES_PENDING_CLEANUP.contains(&path) {
                ACTIVE_OBJECT_STORE_SYNC_FILES.remove(&path);
                None
            } else {
                Some(path)
            }
        }
        Entry::Occupied(_) => None,
    }
}

use super::{
    ALERTS_ROOT_DIRECTORY, MANIFEST_FILE, ObjectStorageError, ObjectStoreFormat,
    PARSEABLE_METADATA_FILE_NAME, PARSEABLE_ROOT_DIRECTORY, SCHEMA_FILE_NAME,
    STREAM_METADATA_FILE_NAME, STREAM_ROOT_DIRECTORY, TOMBSTONE_MARKER_FILE_NAME,
    TOMBSTONE_ROOT_DIRECTORY, retention::Retention,
};

/// Context for upload operations containing stream information
pub(crate) struct UploadContext {
    stream: Arc<Stream>,
    custom_partition: Option<String>,
    schema: Arc<Schema>,
}

impl UploadContext {
    fn new(stream: Arc<Stream>) -> Self {
        let custom_partition = stream.get_custom_partition();
        let schema = stream.get_schema();

        Self {
            stream,
            custom_partition,
            schema,
        }
    }
}

/// Result of a single file upload operation
pub(crate) struct UploadResult {
    file_path: std::path::PathBuf,
    manifest_file: Option<catalog::manifest::File>,
}

struct UploadedParquetFile {
    file_path: std::path::PathBuf,
    manifest_file: catalog::manifest::File,
}

/// Handles the upload of a single parquet file
#[tracing::instrument(
    name = "object_store.upload_single_parquet",
    skip(store),
    fields(stream = %stream_name, tenant = ?tenant_id, path = %path.display(), key = %stream_relative_path)
)]
async fn upload_single_parquet_file(
    store: Arc<dyn ObjectStorage>,
    data_format: Arc<dyn DataFormat>,
    path: std::path::PathBuf,
    stream_relative_path: String,
    stream_name: String,
    tenant_id: Option<String>,
) -> Result<UploadResult, (PathBuf, ObjectStorageError)> {
    let filename = path
        .file_name()
        .expect("only parquet files are returned by iterator")
        .to_str()
        .expect("filename is valid string");

    // Get the local file size for validation
    let local_file_size = path
        .metadata()
        .map_err(|e| {
            (
                path.clone(),
                ObjectStorageError::Custom(format!("Failed to get local file metadata: {e}")),
            )
        })?
        .len();

    // Upload the file
    store
        .upload_multipart(
            &RelativePathBuf::from(&stream_relative_path),
            &path,
            &tenant_id,
        )
        .await
        .map_err(|e| {
            error!("Failed to upload file {filename:?} to {stream_relative_path}: {e}");
            (
                path.clone(),
                ObjectStorageError::Custom(format!("Failed to upload {filename}: {e}")),
            )
        })?;

    // Validate the uploaded file size matches local file
    let upload_is_valid = validate_uploaded_parquet_file(
        &store,
        &stream_relative_path,
        local_file_size,
        &stream_name,
        &tenant_id,
    )
    .await
    .map_err(|e| (path.clone(), e))?;

    if !upload_is_valid {
        // Upload validation failed, clean up the uploaded file and return error
        let _ = store
            .delete_object(&RelativePathBuf::from(&stream_relative_path), &tenant_id)
            .await;
        error!("Upload size validation failed for file {filename:?}, deleted from object storage");
        return Ok(UploadResult {
            file_path: path,
            manifest_file: None, // Preserve staging file for retry; no manifest created
        });
    }

    // Update storage metrics
    update_storage_metrics(
        &path,
        &stream_name,
        filename,
        tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
    )
    .map_err(|e| (path.clone(), e))?;

    // Create manifest entry
    let absolute_path = store
        .absolute_url(RelativePath::from_path(&stream_relative_path).expect("valid relative path"))
        .to_string();

    let manifest = data_format
        .manifest_file(absolute_path, &path)
        .map_err(|e| (path.clone(), ObjectStorageError::from(e)))?;

    Ok(UploadResult {
        file_path: path,
        manifest_file: Some(manifest),
    })
}

/// Updates storage-related metrics for an uploaded file
fn update_storage_metrics(
    path: &std::path::Path,
    stream_name: &str,
    filename: &str,
    tenant_id: &str,
) -> Result<(), ObjectStorageError> {
    let mut file_date_part = filename.split('.').collect::<Vec<&str>>()[0];
    file_date_part = file_date_part.split('=').collect::<Vec<&str>>()[1];
    let compressed_size = path
        .metadata()
        .map(|m| m.len())
        .map_err(|e| ObjectStorageError::Custom(format!("metadata failed for {filename}: {e}")))?;
    let storage_format =
        crate::stats::storage_format_label(stream_name, &Some(tenant_id.to_string()));
    STORAGE_SIZE
        .with_label_values(&["data", stream_name, storage_format, tenant_id])
        .add(compressed_size as i64);
    EVENTS_STORAGE_SIZE_DATE
        .with_label_values(&[
            "data",
            stream_name,
            storage_format,
            file_date_part,
            tenant_id,
        ])
        .inc_by(compressed_size);
    LIFETIME_EVENTS_STORAGE_SIZE
        .with_label_values(&["data", stream_name, storage_format, tenant_id])
        .add(compressed_size as i64);

    // billing metrics for data file storage
    increment_parquets_stored_by_date(file_date_part, storage_format, tenant_id);
    increment_parquets_stored_size_by_date(
        compressed_size,
        file_date_part,
        storage_format,
        tenant_id,
    );

    Ok(())
}

/// Calculates field statistics if enabled and conditions are met
async fn calculate_stats_if_enabled(
    stream_name: &str,
    path: &std::path::Path,
    schema: &Arc<Schema>,
    tenant_id: Option<String>,
    data_format: Arc<dyn DataFormat>,
) {
    if stream_name != DATASET_STATS_STREAM_NAME {
        let max_field_statistics = PARSEABLE.options.max_field_statistics;
        if let Err(err) = calculate_field_stats(
            stream_name,
            path,
            schema,
            max_field_statistics,
            &tenant_id,
            data_format,
        )
        .await
        {
            tracing::trace!(
                "Error calculating field stats for stream {}: {}",
                stream_name,
                err
            );
        }
    }
}

/// Validates that a parquet file uploaded to object storage matches the staging file size
#[tracing::instrument(
    name = "object_store.validate_uploaded_parquet",
    skip(store),
    fields(stream = %stream_name, tenant = ?tenant_id, key = %stream_relative_path, expected_size)
)]
async fn validate_uploaded_parquet_file(
    store: &Arc<dyn ObjectStorage>,
    stream_relative_path: &str,
    expected_size: u64,
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<bool, ObjectStorageError> {
    // Verify the file exists and has the expected size
    match store
        .head(&RelativePathBuf::from(stream_relative_path), tenant_id)
        .await
    {
        Ok(metadata) => {
            if metadata.size != expected_size {
                warn!(
                    "Uploaded file size mismatch for stream {}: expected {}, got {}",
                    stream_name, expected_size, metadata.size
                );
                Ok(false)
            } else {
                tracing::trace!(
                    "Uploaded parquet file size validated successfully for stream {}, size: {}",
                    stream_name,
                    expected_size
                );
                Ok(true)
            }
        }
        Err(e) => {
            error!(
                "Failed to get metadata for uploaded file in stream {}: {e}",
                stream_name
            );
            Ok(false)
        }
    }
}

pub trait ObjectStorageProvider: std::fmt::Debug + Send + Sync {
    fn get_datafusion_runtime(&self) -> RuntimeEnvBuilder;
    fn construct_client(&self) -> Arc<dyn ObjectStorage>;
    fn get_object_store(&self) -> Arc<dyn ObjectStorage> {
        static STORE: OnceCell<Arc<dyn ObjectStorage>> = OnceCell::new();

        STORE.get_or_init(|| self.construct_client()).clone()
    }
    fn get_endpoint(&self) -> String;
    fn name(&self) -> &'static str;
}

#[async_trait]
pub trait ObjectStorage: Debug + Send + Sync + 'static {
    async fn get_buffered_reader(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<BufReader, ObjectStorageError>;
    async fn head(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<ObjectMeta, ObjectStorageError>;
    async fn parallel_chunked_download(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
        write_path: PathBuf,
    ) -> Result<(), ObjectStorageError>;
    async fn get_object(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<Bytes, ObjectStorageError>;
    /// Fetch an object as concurrent bounded byte ranges instead of one stream.
    ///
    /// Intended for the few objects that are large enough (hundreds of MB) that
    /// a single response body is likely to be severed mid transfer. For
    /// everything else prefer [`ObjectStorage::get_object`]; ranging a small
    /// object buys nothing and only widens the set of response shapes involved.
    async fn get_object_ranged(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<Bytes, ObjectStorageError>;
    // TODO: make the filter function optional as we may want to get all objects
    async fn get_objects(
        &self,
        base_path: Option<&RelativePath>,
        filter_fun: Box<dyn Fn(String) -> bool + Send>,
        tenant_id: &Option<String>,
    ) -> Result<Vec<Bytes>, ObjectStorageError>;
    async fn upload_multipart(
        &self,
        key: &RelativePath,
        path: &Path,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError>;
    async fn put_object(
        &self,
        path: &RelativePath,
        resource: Bytes,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError>;
    async fn delete_prefix(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError>;
    async fn check(&self, tenant_id: &Option<String>) -> Result<(), ObjectStorageError>;
    async fn delete_stream(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError>;
    async fn list_streams(&self) -> Result<HashSet<LogStream>, ObjectStorageError>;
    async fn list_old_streams(&self) -> Result<HashSet<LogStream>, ObjectStorageError>;
    async fn list_dirs(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError>;
    async fn list_dirs_relative(
        &self,
        relative_path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError>;

    async fn list_dates(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError>;
    /// Lists the immediate “hour=” partition directories under the given date.
    /// Only immediate child entries named `hour=HH` should be returned (no trailing slash).
    /// `HH` must be zero-padded two-digit numerals (`"hour=00"` through `"hour=23"`).
    async fn list_hours(
        &self,
        stream_name: &str,
        date: &str,
        tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError>;

    /// Lists the immediate “minute=” partition directories under the given date/hour.
    /// Only immediate child entries named `minute=MM` should be returned (no trailing slash).
    /// `MM` must be zero-padded two-digit numerals (`"minute=00"` through `"minute=59"`).
    async fn list_minutes(
        &self,
        stream_name: &str,
        date: &str,
        hour: &str,
        tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError>;
    // async fn list_manifest_files(
    //     &self,
    //     stream_name: &str,
    // ) -> Result<BTreeMap<String, Vec<String>>, ObjectStorageError>;
    async fn upload_file(
        &self,
        key: &str,
        path: &Path,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError>;
    async fn delete_object(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError>;
    async fn get_ingestor_meta_file_paths(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<Vec<RelativePathBuf>, ObjectStorageError>;
    async fn try_delete_node_meta(
        &self,
        node_filename: String,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError>;
    /// Returns the amount of time taken by the `ObjectStore` to perform a get
    /// call.
    async fn get_latency(&self, tenant_id: &Option<String>) -> Duration {
        // It's Ok to `unwrap` here. The hardcoded value will always Result in
        // an `Ok`.
        let path = parseable_json_path();
        let start = Instant::now();
        let _ = self.get_object(&path, tenant_id).await;
        start.elapsed()
    }

    fn query_prefixes(&self, prefixes: Vec<String>) -> Vec<ListingTableUrl>;
    fn absolute_url(&self, prefix: &RelativePath) -> object_store::path::Path;
    fn store_url(&self) -> url::Url;

    async fn list_with_delimiter(
        &self,
        prefix: Option<object_store::path::Path>,
    ) -> Result<ListResult, ObjectStorageError>;

    async fn create_stream(
        &self,
        stream_name: &str,
        meta: ObjectStoreFormat,
        schema: Arc<Schema>,
        tenant_id: &Option<String>,
    ) -> Result<String, ObjectStorageError> {
        let s: Schema = schema.as_ref().clone();
        PARSEABLE
            .metastore
            .put_schema(s.clone(), stream_name, tenant_id)
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

        PARSEABLE
            .metastore
            .put_stream_json(&meta, stream_name, tenant_id)
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

        Ok(meta.created_at)
    }

    async fn update_time_partition_limit_in_stream(
        &self,
        stream_name: &str,
        time_partition_limit: NonZeroU32,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let mut format: ObjectStoreFormat = serde_json::from_slice(
            &PARSEABLE
                .metastore
                .get_stream_json(stream_name, false, tenant_id, false)
                .await
                .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?,
        )?;
        format.time_partition_limit = Some(time_partition_limit.to_string());
        PARSEABLE
            .metastore
            .put_stream_json(&format, stream_name, tenant_id)
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

        Ok(())
    }

    async fn update_custom_partition_in_stream(
        &self,
        stream_name: &str,
        custom_partition: Option<&String>,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let mut format: ObjectStoreFormat = serde_json::from_slice(
            &PARSEABLE
                .metastore
                .get_stream_json(stream_name, false, tenant_id, false)
                .await
                .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?,
        )?;
        format.custom_partition = custom_partition.cloned();
        PARSEABLE
            .metastore
            .put_stream_json(&format, stream_name, tenant_id)
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

        Ok(())
    }

    async fn update_log_source_in_stream(
        &self,
        stream_name: &str,
        log_source: &[LogSourceEntry],
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let mut format: ObjectStoreFormat = serde_json::from_slice(
            &PARSEABLE
                .metastore
                .get_stream_json(stream_name, false, tenant_id, false)
                .await
                .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?,
        )?;
        format.log_source = log_source.to_owned();
        PARSEABLE
            .metastore
            .put_stream_json(&format, stream_name, tenant_id)
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

        Ok(())
    }

    async fn update_dataset_tags_and_labels_in_stream(
        &self,
        stream_name: &str,
        tags: &[DatasetTag],
        labels: &[String],
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let mut format: ObjectStoreFormat = serde_json::from_slice(
            &PARSEABLE
                .metastore
                .get_stream_json(stream_name, false, tenant_id, false)
                .await
                .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?,
        )?;
        format.dataset_tags = tags.to_owned();
        format.dataset_labels = labels.to_owned();
        PARSEABLE
            .metastore
            .put_stream_json(&format, stream_name, tenant_id)
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

        Ok(())
    }

    /// Updates the first event timestamp in the object store for the specified stream.
    ///
    /// This function retrieves the current object-store format for the given stream,
    /// updates the `first_event_at` field with the provided timestamp, and then
    /// stores the updated format back in the object store.
    ///
    /// # Arguments
    ///
    /// * `stream_name` - The name of the stream to update.
    /// * `first_event` - The timestamp of the first event to set.
    ///
    /// # Returns
    ///
    /// * `Result<(), ObjectStorageError>` - Returns `Ok(())` if the update is successful,
    ///   or an `ObjectStorageError` if an error occurs.
    ///
    /// # Examples
    /// ```ignore
    /// ```rust
    /// let result = object_store.update_first_event_in_stream("my_stream", "2023-01-01T00:00:00Z").await;
    /// assert!(result.is_ok());
    /// ```
    async fn update_first_event_in_stream(
        &self,
        stream_name: &str,
        first_event: &str,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let mut format: ObjectStoreFormat = serde_json::from_slice(
            &PARSEABLE
                .metastore
                .get_stream_json(stream_name, false, tenant_id, false)
                .await
                .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?,
        )?;
        format.first_event_at = Some(first_event.to_string());
        PARSEABLE
            .metastore
            .put_stream_json(&format, stream_name, tenant_id)
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

        Ok(())
    }

    async fn put_stats(
        &self,
        stream_name: &str,
        stats: &FullStats,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let mut stream_metadata: ObjectStoreFormat = serde_json::from_slice(
            &PARSEABLE
                .metastore
                .get_stream_json(stream_name, false, tenant_id, false)
                .await
                .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?,
        )?;

        stream_metadata.stats = *stats;

        Ok(PARSEABLE
            .metastore
            .put_stream_json(&stream_metadata, stream_name, tenant_id)
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?)
    }

    async fn put_retention(
        &self,
        stream_name: &str,
        retention: &Retention,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let mut stream_metadata: ObjectStoreFormat = serde_json::from_slice(
            &PARSEABLE
                .metastore
                .get_stream_json(stream_name, false, tenant_id, false)
                .await
                .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?,
        )?;
        stream_metadata.retention = Some(retention.clone());

        Ok(PARSEABLE
            .metastore
            .put_stream_json(&stream_metadata, stream_name, tenant_id)
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?)
    }

    async fn upsert_stream_metadata(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<ObjectStoreFormat, ObjectStorageError> {
        let stream_metadata = match PARSEABLE
            .metastore
            .get_stream_json(stream_name, false, tenant_id, false)
            .await
        {
            Ok(data) => data,
            Err(_) => {
                // get the base stream metadata
                let bytes = PARSEABLE
                    .metastore
                    .get_stream_json(stream_name, true, tenant_id, false)
                    .await
                    .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

                let mut config = serde_json::from_slice::<ObjectStoreFormat>(&bytes)
                    .expect("parseable config is valid json");

                if PARSEABLE.options.mode == Mode::Ingest {
                    config.stats = FullStats::default();
                    config.snapshot.manifest_list = vec![];
                }

                PARSEABLE
                    .metastore
                    .put_stream_json(&config, stream_name, tenant_id)
                    .await
                    .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

                bytes
            }
        };

        Ok(serde_json::from_slice(&stream_metadata).expect("parseable config is valid json"))
    }

    async fn put_snapshot(
        &self,
        stream: &str,
        snapshot: Snapshot,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let mut stream_meta = self.upsert_stream_metadata(stream, tenant_id).await?;
        stream_meta.snapshot = snapshot;
        Ok(PARSEABLE
            .metastore
            .put_stream_json(&stream_meta, stream, tenant_id)
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?)
    }

    ///create stream from querier stream.json from storage
    async fn create_stream_from_querier(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<Bytes, ObjectStorageError> {
        if let Ok(querier_stream_json_bytes) = PARSEABLE
            .metastore
            .get_stream_json(stream_name, true, tenant_id, false)
            .await
        {
            let querier_stream_metadata =
                serde_json::from_slice::<ObjectStoreFormat>(&querier_stream_json_bytes)?;
            let stream_metadata = ObjectStoreFormat {
                stats: FullStats::default(),
                snapshot: Snapshot::default(),
                ..querier_stream_metadata
            };
            let stream_metadata_bytes: Bytes = serde_json::to_vec(&stream_metadata)?.into();
            PARSEABLE
                .metastore
                .put_stream_json(&stream_metadata, stream_name, tenant_id)
                .await
                .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;
            return Ok(stream_metadata_bytes);
        }

        Ok(Bytes::new())
    }

    ///create stream from ingestor stream.json from storage
    async fn create_stream_from_ingestor(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<Bytes, ObjectStorageError> {
        // create only when stream name not found in memory
        if PARSEABLE.get_stream(stream_name, tenant_id).is_ok() {
            let stream_metadata_bytes = PARSEABLE
                .metastore
                .get_stream_json(stream_name, false, tenant_id, false)
                .await
                .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;
            return Ok(stream_metadata_bytes);
        }
        let mut all_log_sources: Vec<LogSourceEntry> = Vec::new();

        if let Some(stream_metadata_obs) = PARSEABLE
            .metastore
            .get_all_stream_jsons(stream_name, Some(Mode::Ingest), tenant_id, false)
            .await
            .into_iter()
            .next()
            && !stream_metadata_obs.is_empty()
        {
            for stream_metadata_bytes in stream_metadata_obs.iter() {
                let stream_ob_metadata =
                    serde_json::from_slice::<ObjectStoreFormat>(stream_metadata_bytes)?;
                all_log_sources.extend(stream_ob_metadata.log_source.clone());
            }

            // Merge log sources
            let mut merged_log_sources: Vec<LogSourceEntry> = Vec::new();
            let mut log_source_map: HashMap<LogSource, HashSet<String>> = HashMap::new();

            for log_source_entry in all_log_sources {
                let log_source_format = log_source_entry.log_source_format;
                let fields = log_source_entry.fields;

                log_source_map
                    .entry(log_source_format)
                    .or_default()
                    .extend(fields);
            }

            for (log_source_format, fields) in log_source_map {
                merged_log_sources.push(LogSourceEntry {
                    log_source_format,
                    fields: fields.into_iter().collect(),
                });
            }

            let stream_ob_metadata =
                serde_json::from_slice::<ObjectStoreFormat>(&stream_metadata_obs[0])?;
            let stream_metadata = ObjectStoreFormat {
                stats: FullStats::default(),
                snapshot: Snapshot::default(),
                log_source: merged_log_sources,
                dataset_tags: stream_metadata_obs
                    .iter()
                    .filter_map(|bytes| serde_json::from_slice::<ObjectStoreFormat>(bytes).ok())
                    .flat_map(|meta| meta.dataset_tags)
                    .unique()
                    .collect(),
                dataset_labels: stream_metadata_obs
                    .iter()
                    .filter_map(|bytes| serde_json::from_slice::<ObjectStoreFormat>(bytes).ok())
                    .flat_map(|meta| meta.dataset_labels)
                    .unique()
                    .collect(),
                ..stream_ob_metadata
            };

            let stream_metadata_bytes: Bytes = serde_json::to_vec(&stream_metadata)?.into();
            PARSEABLE
                .metastore
                .put_stream_json(&stream_metadata, stream_name, tenant_id)
                .await
                .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

            return Ok(stream_metadata_bytes);
        }
        Ok(Bytes::new())
    }

    /// create schema from storage
    async fn create_schema_from_metastore(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<Bytes, ObjectStorageError> {
        // On the schema authority, serialise this writer of the stream-level `.schema`
        // with resolutions, and make the authority re-read it afterwards.
        let _authority_guard = if matches!(
            PARSEABLE.options.mode,
            Mode::All | Mode::Query | Mode::Prism
        ) {
            Some(
                crate::schema_registry::authority::SCHEMA_AUTHORITY
                    .lock_and_invalidate(tenant_id, stream_name)
                    .await,
            )
        } else {
            None
        };

        // The stream may have been deleted while this reload waited for the
        // authority lock. Do not recreate its schema after deletion.
        // stream_exists treats a tombstoned stream as absent.
        if !PARSEABLE
            .metastore
            .stream_exists(stream_name, tenant_id)
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?
        {
            return Err(StreamNotFound(stream_name.to_owned()).into());
        }

        let schema = fetch_schema(stream_name, tenant_id).await?;
        let schema_bytes = Bytes::from(serde_json::to_vec(&schema)?);
        // convert to bytes
        PARSEABLE
            .metastore
            .put_schema(schema, stream_name, tenant_id)
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;
        Ok(schema_bytes)
    }

    async fn get_log_source_from_storage(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<Vec<LogSourceEntry>, ObjectStorageError> {
        let mut all_log_sources: Vec<LogSourceEntry> = Vec::new();
        let stream_metas = PARSEABLE
            .metastore
            .get_all_stream_jsons(stream_name, None, tenant_id, false)
            .await;
        if let Ok(stream_metas) = stream_metas {
            for stream_meta in stream_metas.iter() {
                if let Ok(stream_meta) = serde_json::from_slice::<ObjectStoreFormat>(stream_meta) {
                    // fetch unique log sources and their fields
                    all_log_sources.extend(stream_meta.log_source.clone());
                }
            }
        }

        //merge fields of same log source
        let mut merged_log_sources: Vec<LogSourceEntry> = Vec::new();
        let mut log_source_map: HashMap<LogSource, HashSet<String>> = HashMap::new();
        for log_source_entry in all_log_sources {
            let log_source_format = log_source_entry.log_source_format;
            let fields = log_source_entry.fields;

            log_source_map
                .entry(log_source_format)
                .or_default()
                .extend(fields);
        }

        for (log_source_format, fields) in log_source_map {
            merged_log_sources.push(LogSourceEntry {
                log_source_format,
                fields: fields.into_iter().collect(),
            });
        }
        Ok(merged_log_sources)
    }

    /// Retrieves both the first and latest event timestamps from storage for the specified stream.
    /// Uses directory structure traversal instead of downloading manifest files for better performance.
    ///
    /// This optimized implementation avoids downloading potentially large manifest files by leveraging
    /// the hierarchical directory structure (date=YYYY-MM-DD/hour=HH/minute=MM/) to derive timestamps.
    /// It performs efficient list operations to find the min/max date, hour, and minute combinations,
    /// then constructs the actual timestamps from this directory information.
    ///
    /// # Arguments
    ///
    /// * `stream_name` - The name of the stream
    ///
    /// # Returns
    ///
    /// * `Result<(Option<String>, Option<String>), ObjectStorageError>` - Returns tuple of
    ///   (first_event_at, latest_event_at). Each can be None if no timestamps are found.
    async fn get_first_and_latest_event_from_storage(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<(Option<String>, Option<String>), ObjectStorageError> {
        // Get all available dates for the stream
        let dates = self.list_dates(stream_name, tenant_id).await?;
        if dates.is_empty() {
            return Ok((None, None));
        }

        // Parse and sort dates to find min and max
        let mut parsed_dates: Vec<_> = dates
            .iter()
            .filter_map(|date_str| {
                // Extract date from "date=YYYY-MM-DD" format
                if let Some(date_part) = date_str.strip_prefix("date=") {
                    chrono::NaiveDate::parse_from_str(date_part, "%Y-%m-%d")
                        .ok()
                        .map(|date| (date, date_str))
                } else {
                    None
                }
            })
            .collect();

        if parsed_dates.is_empty() {
            return Ok((None, None));
        }

        parsed_dates.sort_by_key(|(date, _)| *date);
        let min_date = &parsed_dates[0].1;
        let max_date = &parsed_dates[parsed_dates.len() - 1].1;

        // Extract timestamps for min and max dates concurrently; independent reads, no shared state
        let (first_timestamp, latest_timestamp) = tokio::try_join!(
            self.extract_timestamp_for_date(stream_name, min_date, true, tenant_id),
            self.extract_timestamp_for_date(stream_name, max_date, false, tenant_id)
        )?;

        let first_event_at = first_timestamp.map(|ts| ts.to_rfc3339());
        let latest_event_at = latest_timestamp.map(|ts| ts.to_rfc3339());

        Ok((first_event_at, latest_event_at))
    }

    /// Extract timestamp for a specific date by traversing the hour/minute structure
    async fn extract_timestamp_for_date(
        &self,
        stream_name: &str,
        date: &str,
        find_min: bool,
        tenant_id: &Option<String>,
    ) -> Result<Option<DateTime<Utc>>, ObjectStorageError> {
        // Get all hours for this date
        let hours = self.list_hours(stream_name, date, tenant_id).await?;
        if hours.is_empty() {
            return Ok(None);
        }

        // Find min/max hour and corresponding string without collecting all values
        let (target_hour_value, target_hour_str) = hours
            .iter()
            .filter_map(|hour_str| {
                hour_str.strip_prefix("hour=").and_then(|hour_part| {
                    hour_part.parse::<u32>().ok().map(|hour| (hour, hour_str))
                })
            })
            .reduce(|acc, curr| {
                if find_min {
                    if curr.0 < acc.0 { curr } else { acc }
                } else if curr.0 > acc.0 {
                    curr
                } else {
                    acc
                }
            })
            .ok_or_else(|| ObjectStorageError::Custom("No valid hours found".to_string()))?;

        // Get all minutes for the target hour
        let minutes = self
            .list_minutes(stream_name, date, target_hour_str, tenant_id)
            .await?;
        if minutes.is_empty() {
            return Ok(None);
        }

        // Find min/max minute directly without collecting all values
        let target_minute = minutes
            .iter()
            .filter_map(|minute_str| {
                minute_str
                    .strip_prefix("minute=")
                    .and_then(|minute_part| minute_part.parse::<u32>().ok())
            })
            .reduce(|acc, curr| {
                if find_min {
                    if curr < acc { curr } else { acc }
                } else if curr > acc {
                    curr
                } else {
                    acc
                }
            })
            .ok_or_else(|| ObjectStorageError::Custom("No valid minutes found".to_string()))?;

        // Extract date components and construct timestamp
        if let Some(date_part) = date.strip_prefix("date=")
            && let Ok(parsed_date) = chrono::NaiveDate::parse_from_str(date_part, "%Y-%m-%d")
        {
            // Create timestamp from date, hour, and minute with seconds hardcoded to 00
            let naive_datetime = parsed_date
                .and_hms_opt(target_hour_value, target_minute, 0)
                .unwrap_or_else(|| parsed_date.and_hms_opt(0, 0, 0).unwrap());

            return Ok(Some(DateTime::from_naive_utc_and_offset(
                naive_datetime,
                Utc,
            )));
        }

        Ok(None)
    }

    // pick a better name
    fn get_bucket_name(&self) -> String;

    #[tracing::instrument(
        name = "object_store.upload_files_from_staging",
        skip(self),
        fields(stream = %stream_name, tenant = ?tenant_id),
        err
    )]
    async fn upload_files_from_staging(
        &self,
        stream_name: &str,
        tenant_id: Option<String>,
    ) -> Result<(), ObjectStorageError> {
        if !PARSEABLE.options.staging_dir().exists() {
            return Ok(());
        }

        info!("Starting object_store_sync for stream- {stream_name}");

        let stream = PARSEABLE.get_stream(stream_name, &tenant_id)?;
        let upload_context = UploadContext::new(stream);

        // Process parquet files concurrently and collect results
        let mut uploaded_files =
            process_parquet_files(&upload_context, stream_name, tenant_id.clone()).await?;

        // Update snapshot with collected manifest files
        update_snapshot_with_manifests(stream_name, &uploaded_files, &tenant_id).await?;

        {
            let _paths = upload_context.stream.staging_paths.lock();
            rename_uploaded_staged_files(&mut uploaded_files);
        }

        // Calculate stats after snapshot update so uploads are visible before stats work starts.
        calculate_stats_for_uploaded_files(
            &uploaded_files,
            stream_name,
            &upload_context,
            &tenant_id,
        )
        .await;

        if !uploaded_files.is_empty() {
            let _cleanup = upload_context.stream.upload_cleanup.write().await;
            cleanup_uploaded_staged_files(uploaded_files).await;
        }

        // Process schema files
        process_schema_files(&upload_context, stream_name, &tenant_id).await?;

        Ok(())
    }
}

/// Processes parquet files concurrently and returns stats status and manifest files
#[tracing::instrument(
    name = "object_store.process_parquet_files",
    skip(upload_context),
    fields(
        stream = %stream_name,
        tenant = ?tenant_id,
        parquet_count = tracing::field::Empty,
        total_size_bytes = tracing::field::Empty,
        smallest_date = tracing::field::Empty,
        largest_date = tracing::field::Empty,
    )
)]
async fn process_parquet_files(
    upload_context: &UploadContext,
    stream_name: &str,
    tenant_id: Option<String>,
) -> Result<Vec<UploadedParquetFile>, ObjectStorageError> {
    if !UPLOADED_STAGED_FILES_PENDING_CLEANUP.is_empty() {
        let _cleanup = upload_context.stream.upload_cleanup.write().await;
        retry_pending_staged_file_cleanup(&upload_context.stream.data_path);
    }

    let mut join_set = JoinSet::new();
    let object_store = PARSEABLE.storage().get_object_store();

    // collect all parquet files to upload
    let parquet_paths: Vec<PathBuf> = upload_context
        .stream
        .data_files()
        .into_par_iter()
        .filter_map(claim_staged_file_for_upload)
        .collect();

    let mut total_size: u64 = 0;
    let mut min_dt: Option<chrono::DateTime<Utc>> = None;
    let mut max_dt: Option<chrono::DateTime<Utc>> = None;
    for path in &parquet_paths {
        if let Ok(meta) = path.metadata() {
            total_size = total_size.saturating_add(meta.len());
        }
        if let Ok(dt) = extract_datetime_from_parquet_path_regex(path) {
            min_dt = Some(min_dt.map_or(dt, |cur| cur.min(dt)));
            max_dt = Some(max_dt.map_or(dt, |cur| cur.max(dt)));
        }
    }
    let span = tracing::Span::current();
    span.record("parquet_count", parquet_paths.len());
    span.record("total_size_bytes", total_size);
    if let Some(dt) = min_dt {
        span.record("smallest_date", tracing::field::display(dt));
    }
    if let Some(dt) = max_dt {
        span.record("largest_date", tracing::field::display(dt));
    }
    // Spawn upload tasks for each parquet file
    for path in parquet_paths {
        spawn_parquet_upload_task(
            &mut join_set,
            OBJECT_STORE_UPLOAD_SLOTS.clone(),
            object_store.clone(),
            upload_context,
            stream_name,
            path,
            tenant_id.clone(),
        )
        .await;
    }

    // Collect results from all upload tasks
    collect_upload_results(join_set).await
}

/// Spawns an individual parquet file upload task
async fn spawn_parquet_upload_task(
    join_set: &mut JoinSet<Result<UploadResult, (PathBuf, ObjectStorageError)>>,
    semaphore: Arc<tokio::sync::Semaphore>,
    store: Arc<dyn ObjectStorage>,
    upload_context: &UploadContext,
    stream_name: &str,
    path: std::path::PathBuf,
    tenant_id: Option<String>,
) {
    // Unknown formats keep their files staged until the format is registered.
    let data_format = match upload_context.stream.data_format() {
        Ok(data_format) => data_format,
        Err(err) => {
            error!(
                "Skipping upload of {} for {stream_name}: {err}",
                path.display()
            );
            return;
        }
    };
    let filename = path
        .file_name()
        .expect("only parquet files are returned by iterator")
        .to_str()
        .expect("filename is valid string");

    let stream_relative_path = stream_relative_path(
        stream_name,
        filename,
        &upload_context.custom_partition,
        &tenant_id,
    );

    let stream_name = stream_name.to_string();
    let handle = FLUSH_AND_CONVERT_RUNTIME.handle();
    join_set.spawn_on(
        async move {
            let _permit = semaphore.acquire().await.expect("semaphore is not closed");

            upload_single_parquet_file(
                store,
                data_format,
                path,
                stream_relative_path,
                stream_name,
                tenant_id,
            )
            .await
        },
        handle,
    );
}

/// Collects results from all upload tasks
async fn collect_upload_results(
    mut join_set: JoinSet<Result<UploadResult, (PathBuf, ObjectStorageError)>>,
) -> Result<Vec<UploadedParquetFile>, ObjectStorageError> {
    let mut uploaded_files = Vec::new();

    while let Some(result) = join_set.join_next().await {
        match result {
            Ok(Ok(upload_result)) => {
                if let Some(manifest_file) = upload_result.manifest_file {
                    uploaded_files.push(UploadedParquetFile {
                        file_path: upload_result.file_path,
                        manifest_file,
                    });
                } else {
                    // File failed in upload size validation, preserve staging file for retry
                    error!(
                        "Parquet file upload size validation failed for {:?}, preserving in staging for retry",
                        upload_result.file_path
                    );
                    ACTIVE_OBJECT_STORE_SYNC_FILES.remove(&upload_result.file_path);
                }
            }
            Ok(Err((path, e))) => {
                error!("Error uploading parquet file: {e}");
                ACTIVE_OBJECT_STORE_SYNC_FILES.remove(&path);
                return Err(e);
            }
            Err(e) => {
                error!("Task panicked: {e}");
                return Err(ObjectStorageError::UnhandledError(Box::new(e)));
            }
        }
    }

    Ok(uploaded_files)
}

/// Updates snapshot with collected manifest files
async fn update_snapshot_with_manifests(
    stream_name: &str,
    uploaded_files: &[UploadedParquetFile],
    tenant_id: &Option<String>,
) -> Result<(), ObjectStorageError> {
    let manifest_files: Vec<_> = uploaded_files
        .iter()
        .map(|uploaded_file| uploaded_file.manifest_file.clone())
        .collect();

    if !manifest_files.is_empty() {
        catalog::update_snapshot(stream_name, manifest_files, tenant_id).await?;
    }
    Ok(())
}

/// Renames files that are in the manifest so staging scans and uploads skip them.
/// A file that cannot be renamed keeps its name until it is deleted.
fn rename_uploaded_staged_files(uploaded_files: &mut [UploadedParquetFile]) {
    for uploaded_file in uploaded_files {
        let mut hidden_path = uploaded_file.file_path.clone();
        hidden_path.add_extension(UPLOADED_FILE_EXTENSION);
        match rename(&uploaded_file.file_path, &hidden_path) {
            Ok(()) => {
                ACTIVE_OBJECT_STORE_SYNC_FILES.remove(&uploaded_file.file_path);
                uploaded_file.file_path = hidden_path;
            }
            Err(err) => warn!(
                "Failed to rename uploaded staged file {}: {err}",
                uploaded_file.file_path.display()
            ),
        }
    }
}

async fn calculate_stats_for_uploaded_files(
    uploaded_files: &[UploadedParquetFile],
    stream_name: &str,
    upload_context: &UploadContext,
    tenant_id: &Option<String>,
) {
    if !PARSEABLE.options.collect_dataset_stats {
        return;
    }

    let data_format = match upload_context.stream.data_format() {
        Ok(data_format) => data_format,
        Err(err) => {
            warn!("Skipping field stats for stream {stream_name}: {err}");
            return;
        }
    };

    let mut join_set = JoinSet::new();
    let handle = FLUSH_AND_CONVERT_RUNTIME.handle();

    for uploaded_file in uploaded_files {
        let stream_name = stream_name.to_string();
        let path = uploaded_file.file_path.clone();
        let schema = upload_context.schema.clone();
        let tenant_id = tenant_id.clone();
        let data_format = data_format.clone();

        join_set.spawn_on(
            async move {
                calculate_stats_if_enabled(&stream_name, &path, &schema, tenant_id, data_format)
                    .await;
            },
            handle,
        );
    }

    while let Some(result) = join_set.join_next().await {
        if let Err(err) = result {
            warn!("Field stats task join failed after parquet upload: {err}");
        }
    }
}

/// Removes a file after a successful upload. A failed deletion moves the path
/// from the expiring active-upload claims into the non-expiring cleanup-pending
/// set, keeping it out of subsequent upload selections.
fn remove_uploaded_staged_file(path: PathBuf) {
    match remove_file(&path) {
        Ok(()) => {
            UPLOADED_STAGED_FILES_PENDING_CLEANUP.remove(&path);
            ACTIVE_OBJECT_STORE_SYNC_FILES.remove(&path);
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            UPLOADED_STAGED_FILES_PENDING_CLEANUP.remove(&path);
            ACTIVE_OBJECT_STORE_SYNC_FILES.remove(&path);
        }
        Err(err) => {
            // Insert into the non-expiring set before releasing the active
            // claim, so upload selection never sees this path as unclaimed.
            UPLOADED_STAGED_FILES_PENDING_CLEANUP.insert(path.clone());
            ACTIVE_OBJECT_STORE_SYNC_FILES.remove(&path);
            warn!(
                "Failed to remove uploaded staged file {}; retaining it for deletion retry: {err}",
                path.display()
            );
        }
    }
}

/// Retries local deletion for files whose remote upload already succeeded.
fn retry_pending_staged_file_cleanup(root: &std::path::Path) {
    UPLOADED_STAGED_FILES_PENDING_CLEANUP
        .iter()
        .filter(|entry| entry.key().parent() == Some(root))
        .map(|entry| entry.key().clone())
        .collect::<Vec<_>>()
        .into_par_iter()
        .for_each(remove_uploaded_staged_file);
}

async fn cleanup_uploaded_staged_files(uploaded_files: Vec<UploadedParquetFile>) {
    uploaded_files
        .into_par_iter()
        .map(|uploaded_parquet_file| uploaded_parquet_file.file_path)
        .for_each(remove_uploaded_staged_file);

    // Use monotonic time so cleanup is immune to system clock adjustments.
    let now = Instant::now();
    ACTIVE_OBJECT_STORE_SYNC_FILES.retain(|_, tracked_instant| {
        now.duration_since(*tracked_instant) < Duration::from_secs(300)
    });
}

/// Processes schema files
async fn process_schema_files(
    upload_context: &UploadContext,
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<(), ObjectStorageError> {
    for path in upload_context.stream.schema_files() {
        let file = File::open(&path)?;
        let schema: Schema = serde_json::from_reader(file)?;
        commit_schema_to_storage(stream_name, schema, tenant_id).await?;

        if let Err(e) = remove_file(path) {
            warn!("Failed to remove staged file: {e}");
        }
    }
    Ok(())
}

/// Builds the stream relative path for a file
fn stream_relative_path(
    stream_name: &str,
    filename: &str,
    custom_partition: &Option<String>,
    tenant_id: &Option<String>,
) -> String {
    let mut file_suffix = str::replacen(filename, ".", "/", 3);

    if let Some(custom_partition_fields) = custom_partition {
        let custom_partition_list = custom_partition_fields.split(',').collect::<Vec<&str>>();
        file_suffix = str::replacen(filename, ".", "/", 3 + custom_partition_list.len());
    }
    if let Some(tenant) = tenant_id
        && !tenant.eq(DEFAULT_TENANT)
    {
        format!("{tenant}/{stream_name}/{file_suffix}")
    } else {
        format!("{stream_name}/{file_suffix}")
    }
}

/// The manifest path of a staged data file once uploaded, as
/// `upload_single_parquet_file` records it. A `.uploaded` suffix is ignored.
pub fn staged_file_manifest_path(
    stream_name: &str,
    file: &Path,
    custom_partition: &Option<String>,
    tenant_id: &Option<String>,
) -> Option<String> {
    let file = if file
        .extension()
        .is_some_and(|ext| ext == UPLOADED_FILE_EXTENSION)
    {
        file.with_extension("")
    } else {
        file.to_path_buf()
    };
    let filename = file.file_name()?.to_str()?;
    let relative = stream_relative_path(stream_name, filename, custom_partition, tenant_id);
    let relative = RelativePath::from_path(&relative).ok()?;
    Some(
        PARSEABLE
            .storage()
            .get_object_store()
            .absolute_url(relative)
            .to_string(),
    )
}

/// Dedupes concurrent background deletion jobs for the same (tenant, stream)
/// so a repeat DELETE request, or a restart-triggered resume racing a job
/// already spawned before the restart, can't run `delete_stream` twice
/// concurrently against the same prefix. Mirrors `ACTIVE_OBJECT_STORE_SYNC_FILES`
/// in `sync.rs`. Deliberately has no time-based expiry (unlike that sibling
/// map): a large stream's real delete can legitimately run for many minutes,
/// and an expiry short enough to be useful would risk starting a duplicate
/// job while the original is still healthily in progress. See
/// `StreamDeletionGuard` for how an entry is still guaranteed to be cleared.
pub static ACTIVE_STREAM_DELETIONS: Lazy<DashMap<(Option<String>, String), Instant>> =
    Lazy::new(DashMap::new);

static STREAM_DELETION_OWNER_OVERRIDE: AtomicU8 = AtomicU8::new(0);

pub fn set_stream_deletion_owner(is_owner: bool) {
    STREAM_DELETION_OWNER_OVERRIDE.store(if is_owner { 1 } else { 2 }, Ordering::Relaxed);
}

pub(crate) fn is_stream_deletion_owner() -> bool {
    match STREAM_DELETION_OWNER_OVERRIDE.load(Ordering::Relaxed) {
        1 => true,
        2 => false,
        _ => matches!(
            PARSEABLE.options.mode,
            Mode::Query | Mode::Prism | Mode::All
        ),
    }
}

/// RAII guard that removes a stream's entry from `ACTIVE_STREAM_DELETIONS` on
/// drop, including on an unexpected panic inside the deletion task -- so a
/// single bad run can't wedge all future retries for that stream by leaving
/// its dedup entry stuck forever.
struct StreamDeletionGuard(Option<(Option<String>, String)>);

impl StreamDeletionGuard {
    fn claim(key: (Option<String>, String)) -> Option<Self> {
        match ACTIVE_STREAM_DELETIONS.entry(key.clone()) {
            Entry::Occupied(_) => None,
            Entry::Vacant(entry) => {
                entry.insert(Instant::now());
                Some(Self(Some(key)))
            }
        }
    }
}

impl Drop for StreamDeletionGuard {
    fn drop(&mut self) {
        if let Some(key) = self.0.take() {
            ACTIVE_STREAM_DELETIONS.remove(&key);
        }
    }
}

/// Deletes a stream's data in the background and clears its tombstone once
/// done, so the synchronous DELETE handler can respond before a TB-scale
/// prefix delete completes. Safe to call more than once for the same
/// stream: a job already in flight is skipped rather than duplicated.
pub fn spawn_stream_deletion(stream_name: String, tenant_id: Option<String>) {
    if !is_stream_deletion_owner() {
        return;
    }

    spawn_claimed_stream_deletion((tenant_id.clone(), stream_name.clone()), async move {
        let storage = PARSEABLE.storage.get_object_store();
        let creation_lock = match PARSEABLE.options.mode {
            Mode::Query | Mode::Prism => {
                &crate::handlers::http::modal::query::querier_logstream::CREATE_STREAM_LOCK
            }
            _ => &crate::handlers::http::logstream::CREATE_STREAM_LOCK,
        };
        run_stream_deletion(
            storage.as_ref(),
            &PARSEABLE.streams,
            &PARSEABLE.options,
            creation_lock,
            &stream_name,
            &tenant_id,
        )
        .await;
    });
}

fn spawn_claimed_stream_deletion(
    key: (Option<String>, String),
    job: impl std::future::Future<Output = ()> + Send + 'static,
) -> Option<tokio::task::JoinHandle<()>> {
    let guard = StreamDeletionGuard::claim(key)?;
    // Capture the guard before spawning so cancellation before the first poll
    // releases the claim too.
    Some(tokio::spawn(async move {
        let _guard = guard;
        job.await;
    }))
}

// Explicit dependencies let regression tests run the production job without
// initializing the CLI-backed PARSEABLE singleton.
async fn run_stream_deletion(
    storage: &dyn ObjectStorage,
    streams: &crate::parseable::Streams,
    options: &crate::cli::Options,
    creation_lock: &'static tokio::sync::Mutex<()>,
    stream_name: &str,
    tenant_id: &Option<String>,
) {
    {
        let creation_guard = Arc::new(creation_lock.lock().await);

        match is_tombstoned(storage, stream_name, tenant_id).await {
            Ok(true) => {}
            Ok(false) => return,
            Err(err) => {
                warn!("failed to check deletion tombstone for {stream_name}: {err}");
                return;
            }
        }

        let stream = streams
            .read()
            .expect("stream map lock poisoned")
            .get(tenant_id.as_deref().unwrap_or(DEFAULT_TENANT))
            .and_then(|streams| streams.get(stream_name))
            .cloned();
        let cleanup: Result<(), crate::parseable::StagingError> = match stream {
            Some(stream) => {
                stream.mark_deleting();
                stream.remove_staging(tenant_id, &creation_guard).await
            }
            None => {
                // Recovery may have no resident Stream to clean through.
                let path = options.local_stream_data_path(stream_name, tenant_id);
                let creation_guard = Arc::clone(&creation_guard);
                let cleanup = tokio::task::spawn_blocking(move || {
                    let _creation_guard = creation_guard;
                    std::fs::remove_dir_all(path)
                })
                .await
                .map_err(std::io::Error::other)
                .and_then(|result| result);
                match cleanup {
                    Ok(()) => Ok(()),
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
                    Err(err) => Err(err.into()),
                }
            }
        };

        if let Err(err) = cleanup {
            warn!(
                "failed to clean staging for deleting stream {stream_name}: \
                 {err}; retaining tombstone for retry"
            );
            return;
        }
    }
    // Wait for schema resolutions of this stream in flight, and keep new ones out until its
    // files are gone: one that already passed its deletion check would otherwise write
    // `.schema` back after the prefix is removed. Held to the end of this function.
    let _resolutions = crate::schema_registry::authority::SCHEMA_AUTHORITY
        .lock_and_invalidate(tenant_id, stream_name)
        .await;
    match storage.delete_stream(stream_name, tenant_id).await {
        Ok(()) => {
            // Evict and reset stats before clearing the tombstone: once the
            // marker is gone, a replacement can be created under this name.
            streams.delete_if_still_deleting(stream_name, tenant_id);
            // The authority's cached registry belongs to the deleted stream; a stream
            // recreated under this name must start from an empty registry.
            crate::schema_registry::authority::SCHEMA_AUTHORITY
                .forget_stream(tenant_id, stream_name);
            if let Err(e) =
                stats::delete_stats_for_mode(options.mode, stream_name, "json", tenant_id)
            {
                warn!("failed to clear stats for deleted stream {stream_name}: {e:?}");
            }
            if let Err(e) = storage
                .delete_object(&tombstone_path(stream_name, tenant_id), tenant_id)
                .await
            {
                warn!(
                    "background deletion of {stream_name} finished but failed to clear its tombstone: {e}"
                );
            }
        }
        Err(e) => error!(
            "background deletion failed for {stream_name}: {e}. tombstone left in place, retried on next restart or repeat DELETE"
        ),
    }
}

pub(crate) async fn evict_deleted_query_stream(
    object_store: &dyn ObjectStorage,
    streams: &crate::parseable::Streams,
    creation_lock: &tokio::sync::Mutex<()>,
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<(), ObjectStorageError> {
    let _creation_guard = creation_lock.lock().await;
    if !is_tombstoned(object_store, stream_name, tenant_id).await? {
        streams.delete_if_still_deleting(stream_name, tenant_id);
    }
    Ok(())
}

// Extracted out of sync_all_streams to keep its own cyclomatic complexity
// down -- this owns just the "this node already knows the stream is
// deleting" branch. It received the DELETE handler's `for_each_live_node`
// push directly, or it's the owning node itself resuming its own in-flight
// job after a restart. A node that missed the fan-out push entirely (e.g. it
// was down or transiently unreachable at that exact moment) never gets
// is_deleting()=true set in the first place, so it never reaches this
// function at all -- that case is instead caught by
// spawn_tombstone_directory_reconciliation, which doesn't depend on the flag
// already being set locally.
fn spawn_deleting_stream_reconciliation(
    joinset: &mut JoinSet<Result<(), ObjectStorageError>>,
    handle: &tokio::runtime::Handle,
    object_store: Arc<dyn ObjectStorage>,
    tenant_id: Option<String>,
    stream_name: String,
) {
    // Only the designated coordinator resumes physical deletion: Query in
    // OSS, Prism in Enterprise, or All in standalone mode.
    let is_deletion_owner = is_stream_deletion_owner();
    joinset.spawn_on(
        async move {
            match is_tombstoned(object_store.as_ref(), &stream_name, &tenant_id).await {
                Ok(true) => {
                    if is_deletion_owner {
                        spawn_stream_deletion(stream_name, tenant_id);
                    }
                }
                Ok(false) if PARSEABLE.options.mode == Mode::Ingest => {
                    let creation_guard = Arc::new(
                        crate::handlers::http::modal::ingest::ingestor_logstream::CREATE_STREAM_LOCK
                            .lock()
                            .await,
                    );

                    if let Ok(stream) = PARSEABLE.get_stream(&stream_name, &tenant_id)
                        && stream.is_deleting()
                    {
                        match stream.remove_staging(&tenant_id, &creation_guard).await {
                            Ok(()) => {
                                if let Err(err) = stats::delete_stats(&stream_name, "json", &tenant_id) {
                                    warn!("failed to clear stats for deleted stream {stream_name}: {err}");
                                }
                                PARSEABLE
                                    .streams
                                    .delete_if_still_deleting(&stream_name, &tenant_id);
                            }
                            Err(err) => {
                                warn!(
                                    "failed to clean staging for deleting stream \
                     {stream_name}, retrying next sync interval: {err}"
                                );
                            }
                        }
                    }
                }
                Ok(false) => {}
                Err(e) => error!("failed to check tombstone status for {stream_name}: {e}"),
            }
            Ok(())
        },
        handle,
    );
}

// Extracted out of sync_all_streams to keep its own cyclomatic complexity
// down -- this reconciles tombstones that the per-stream loop can't reach on
// its own, since it only acts on a stream whose local is_deleting() is
// already true:
//  - A resident stream that's still flagged false because this node never
//    ran mark_deleting() on it at all -- e.g. an ingestor that missed the
//    DELETE handler's `for_each_live_node` fan-out push (a transient
//    liveness-check failure at the wrong instant is enough), so it kept
//    accepting ingestion into an already-deleted stream indefinitely.
//    Flagging it here is just an in-memory update, so this runs on every
//    node type, not only the owner.
//  - A stream already gone from this node's memory entirely because its
//    owning deletion job already finished, but whose final tombstone-clear
//    call failed (e.g. a transient network error) -- only the owner should
//    retry the physical delete for this case.
// A single tombstone-directory LIST finds every candidate at once, rather
// than a HEAD per resident stream every interval.
fn spawn_tombstone_directory_reconciliation(
    joinset: &mut JoinSet<Result<(), ObjectStorageError>>,
    handle: &tokio::runtime::Handle,
    object_store: Arc<dyn ObjectStorage>,
    tenant_id: Option<String>,
) {
    let is_deletion_owner = is_stream_deletion_owner();
    joinset.spawn_on(
        async move {
            match list_tombstoned_streams(object_store.as_ref(), &tenant_id).await {
                Ok(stream_names) => {
                    for stream_name in stream_names {
                        reconcile_one_tombstoned_stream(
                            object_store.as_ref(),
                            &tenant_id,
                            stream_name,
                            is_deletion_owner,
                        )
                        .await;
                    }
                }
                Err(e) => error!(
                    "failed to list tombstoned streams while syncing tenant {tenant_id:?}: {e}"
                ),
            }
            Ok(())
        },
        handle,
    );
}

async fn reconcile_one_tombstoned_stream(
    object_store: &dyn ObjectStorage,
    tenant_id: &Option<String>,
    stream_name: String,
    is_deletion_owner: bool,
) {
    let creation_lock = match PARSEABLE.options.mode {
        Mode::Ingest => {
            &crate::handlers::http::modal::ingest::ingestor_logstream::CREATE_STREAM_LOCK
        }
        Mode::Query | Mode::Prism => {
            &crate::handlers::http::modal::query::querier_logstream::CREATE_STREAM_LOCK
        }
        _ => &crate::handlers::http::logstream::CREATE_STREAM_LOCK,
    };

    let creation_guard = Arc::new(creation_lock.lock().await);
    match PARSEABLE.get_stream(&stream_name, tenant_id) {
        Ok(stream) if !stream.is_deleting() => {
            // list_tombstoned_streams is a snapshot -- by the time we get
            // here, the original deletion this name was tombstoned for could
            // have already finished and the name been legitimately recreated
            // (its tombstone gone, so the recreate wasn't even blocked).
            // Re-check this one name live, right before acting, so a fresh
            // stream can't be flagged deleting based on stale snapshot data
            // with no tombstone left to ever clear it again.
            match is_tombstoned(object_store, &stream_name, tenant_id).await {
                Ok(true) => {
                    stream.mark_deleting();

                    if let Err(err) = stream.remove_staging(tenant_id, &creation_guard).await {
                        warn!(
                            "failed to remove local staging for deleting stream \
                            {stream_name}: {err}"
                        );
                    }
                }
                Ok(false) => {}
                // A real error here (as opposed to "no tombstone") is not
                // evidence the tombstone is gone -- folding it into Ok(false)
                // would leave a still-tombstoned stream unflagged and
                // accepting writes. Leave it be and retry on the next sync
                // interval instead.
                Err(e) => warn!(
                    "failed to re-check tombstone for {stream_name} during reconciliation, retrying next sync interval: {e}"
                ),
            }
        }
        // Already flagged: the per-stream loop above already owns
        // reconciling this one, nothing more to do here.
        Ok(_) => {}
        Err(_) if is_deletion_owner => {
            // delete_stream against an already-empty prefix is a cheap
            // no-op, so this only ever repeats the tombstone clear until it
            // succeeds -- safe to retry every interval.
            spawn_stream_deletion(stream_name, tenant_id.clone());
        }
        // Not resident on a non-owner (e.g. an ingestor that never loaded
        // this stream in the first place) -- nothing to reconcile.
        Err(_) => {}
    }
}

pub fn sync_all_streams(joinset: &mut JoinSet<Result<(), ObjectStorageError>>) {
    let object_store = PARSEABLE.storage().get_object_store();
    let tenants = if let Some(tenants) = PARSEABLE.list_tenants() {
        tenants.into_iter().map(Some).collect()
    } else {
        vec![None]
    };
    let handle = FLUSH_AND_CONVERT_RUNTIME.handle();
    for tenant_id in tenants {
        for stream_name in PARSEABLE.streams.list(&tenant_id) {
            if let Ok(stream) = PARSEABLE.get_stream(&stream_name, &tenant_id) {
                if stream.is_deleting() {
                    spawn_deleting_stream_reconciliation(
                        joinset,
                        handle,
                        object_store.clone(),
                        tenant_id.clone(),
                        stream_name.clone(),
                    );
                    continue;
                }
                if stream.data_files().is_empty() && stream.schema_files().is_empty() {
                    continue;
                }
            }
            let object_store = object_store.clone();
            let id = tenant_id.clone();
            let span = info_span!("stream_upload", stream_name = %stream_name);
            joinset.spawn_on(
                async move {
                    let _stream_sync_permit = OBJECT_STORE_STREAM_SYNC_SLOTS
                        .clone()
                        .acquire_owned()
                        .await
                        .expect("object store stream sync semaphore should remain open");
                    let start = Instant::now();
                    let result = object_store
                        .upload_files_from_staging(&stream_name, id)
                        .await;
                    if let Err(ref e) = result {
                        error!("Failed to upload files from staging for stream {stream_name}: {e}");
                    } else {
                        info!(
                            "Completed object_store_sync for stream- {stream_name} in {} ms",
                            start.elapsed().as_millis()
                        );
                    }
                    result
                }
                .instrument(span),
                handle,
            );
        }

        spawn_tombstone_directory_reconciliation(
            joinset,
            handle,
            object_store.clone(),
            tenant_id.clone(),
        );
    }
}

pub async fn commit_schema_to_storage(
    stream_name: &str,
    schema: Schema,
    tenant_id: &Option<String>,
) -> Result<(), ObjectStorageError> {
    let stream_schema = PARSEABLE
        .metastore
        .get_schema(stream_name, tenant_id)
        .await
        .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

    let schema = schema_without_empty_structs(&schema);
    let stored = schema_without_empty_structs(&serde_json::from_slice::<Schema>(&stream_schema)?);
    let new_schema =
        if PARSEABLE.options.mode == Mode::Ingest && PARSEABLE.options.schema_resolution {
            // This node's own file: a type resolved by the schema authority replaces the type
            // this node uploaded before the resolution.
            crate::schema_registry::merge_schemas_tolerant(stream_name, [schema, stored])
        } else {
            crate::schema_registry::merge_stored_schemas([schema, stored])
                .map_err(|e| ObjectStorageError::Custom(e.to_string()))?
        };

    PARSEABLE
        .metastore
        .put_schema(new_schema, stream_name, tenant_id)
        .await
        .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))
}

#[inline(always)]
pub fn to_bytes(any: &(impl ?Sized + serde::Serialize)) -> Bytes {
    serde_json::to_vec(any)
        .map(|any| any.into())
        .expect("serialize cannot fail")
}

pub fn schema_path(stream_name: &str, tenant_id: &Option<String>) -> RelativePathBuf {
    let tenant = tenant_id.as_deref().unwrap_or("");
    if PARSEABLE.options.mode == Mode::Ingest {
        let id = INGESTOR_META
            .get()
            .unwrap_or_else(|| panic!("{}", INGESTOR_EXPECT))
            .get_node_id();
        let file_name = format!(".ingestor.{id}{SCHEMA_FILE_NAME}");

        RelativePathBuf::from_iter([tenant, stream_name, STREAM_ROOT_DIRECTORY, &file_name])
    } else {
        RelativePathBuf::from_iter([tenant, stream_name, STREAM_ROOT_DIRECTORY, SCHEMA_FILE_NAME])
    }
}

#[inline(always)]
pub fn stream_json_path(stream_name: &str, tenant_id: &Option<String>) -> RelativePathBuf {
    let tenant = tenant_id.as_deref().unwrap_or("");
    if PARSEABLE.options.mode == Mode::Ingest {
        let id = INGESTOR_META
            .get()
            .unwrap_or_else(|| panic!("{}", INGESTOR_EXPECT))
            .get_node_id();
        let file_name = format!(".ingestor.{id}{STREAM_METADATA_FILE_NAME}",);
        RelativePathBuf::from_iter([tenant, stream_name, STREAM_ROOT_DIRECTORY, &file_name])
    } else {
        RelativePathBuf::from_iter([
            tenant,
            stream_name,
            STREAM_ROOT_DIRECTORY,
            STREAM_METADATA_FILE_NAME,
        ])
    }
}

/// Path to a stream's deletion marker. Deliberately lives under
/// `TOMBSTONE_ROOT_DIRECTORY`, outside the `{tenant}/{stream_name}` prefix
/// that a bulk stream delete walks, so a mid-deletion crash can never lose
/// the marker before the deletion it records has actually finished.
///
/// The marker is nested one level under `{stream_name}/`, not stored as a
/// bare key named after the stream: `list_dirs_relative` (used to discover
/// tombstoned streams on restart) only surfaces child directories on every
/// backend, so `{stream_name}` must itself resolve to a directory for that
/// scan to find it.
#[inline(always)]
pub fn tombstone_path(stream_name: &str, tenant_id: &Option<String>) -> RelativePathBuf {
    let tenant = tenant_id.as_deref().unwrap_or("");
    RelativePathBuf::from_iter([
        TOMBSTONE_ROOT_DIRECTORY,
        tenant,
        stream_name,
        TOMBSTONE_MARKER_FILE_NAME,
    ])
}

/// Whether a stream has a deletion marker present, i.e. a deletion was
/// started (possibly by a node that has since crashed or restarted) and has
/// not yet completed.
pub async fn is_tombstoned(
    storage: &(impl ObjectStorage + ?Sized),
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<bool, ObjectStorageError> {
    match storage
        .head(&tombstone_path(stream_name, tenant_id), tenant_id)
        .await
    {
        Ok(_) => Ok(true),
        // NoSuchKey is the object-store backends' not-found; LocalFS instead
        // surfaces a plain io::Error, so both must be treated as "absent"
        // here (see ObjectStoreMetastore::is_missing_optional_dir for the
        // same not-found reconciliation across backends).
        Err(ObjectStorageError::NoSuchKey(_)) => Ok(false),
        Err(ObjectStorageError::IoError(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            Ok(false)
        }
        Err(e) => Err(e),
    }
}

/// Whether `stream_name` exists in storage: its `.stream` directory holds a
/// `stream.json` and it has no deletion marker. Gives the same answer as
/// `list_streams(..).contains(stream_name)` with a fixed number of calls,
/// instead of one listing per stream in the tenant.
///
/// The deletion marker is checked after the listing, not before: a deletion
/// that starts while the listing runs must still make the stream absent, or
/// a lazy reload could resurrect it with `deleting: false`.
pub async fn stream_exists_in_storage(
    storage: &(impl ObjectStorage + ?Sized),
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<bool, ObjectStorageError> {
    // LocalFS does not implement list_with_delimiter
    let has_metadata = if PARSEABLE.storage.name() == "drive" {
        storage.list_streams().await?.contains(stream_name)
    } else {
        let stream_dir = match tenant_id {
            Some(tenant) => object_store::path::Path::from_iter([
                tenant.as_str(),
                stream_name,
                STREAM_ROOT_DIRECTORY,
            ]),
            None => object_store::path::Path::from_iter([stream_name, STREAM_ROOT_DIRECTORY]),
        };
        let resp = storage.list_with_delimiter(Some(stream_dir)).await?;
        resp.objects.iter().any(|object| {
            object
                .location
                .filename()
                .is_some_and(|name| name.ends_with("stream.json"))
        })
    };
    Ok(has_metadata && !is_tombstoned(storage, stream_name, tenant_id).await?)
}

/// Stream names with a deletion marker for the given tenant, discovered by
/// listing `TOMBSTONE_ROOT_DIRECTORY` rather than checking one name at a
/// time. Used to resume deletions left unfinished by a crashed or restarted
/// node, since a tombstoned stream whose `.stream.json` is already gone
/// would otherwise never surface via `list_streams`. See `is_tombstoned` for
/// the equivalent single-name check.
///
/// `list_dirs_relative` only proves a directory exists under the tombstone
/// root, not that it actually holds a `.tombstone` marker (e.g. a partial or
/// interrupted write could leave an empty one behind) -- each candidate is
/// re-checked with `is_tombstoned` before being returned, so a directory
/// without a real marker is silently skipped rather than misreported.
pub async fn list_tombstoned_streams(
    storage: &(impl ObjectStorage + ?Sized),
    tenant_id: &Option<String>,
) -> Result<Vec<String>, ObjectStorageError> {
    let tenant = tenant_id.as_deref().unwrap_or("");
    let root = RelativePathBuf::from_iter([TOMBSTONE_ROOT_DIRECTORY, tenant]);
    let candidates = storage.list_dirs_relative(&root, tenant_id).await?;

    let mut confirmed = Vec::with_capacity(candidates.len());
    for stream_name in candidates {
        if is_tombstoned(storage, &stream_name, tenant_id).await? {
            confirmed.push(stream_name);
        }
    }
    Ok(confirmed)
}

/// if filter_id is an empty str it should not append it to the rel path
#[inline(always)]
pub fn filter_path(
    user_id: &str,
    stream_name: &str,
    filter_file_name: &str,
    tenant_id: &Option<String>,
) -> RelativePathBuf {
    let root = tenant_id.as_deref().unwrap_or("");
    RelativePathBuf::from_iter([
        root,
        USERS_ROOT_DIR,
        user_id,
        FILTER_DIR,
        stream_name,
        filter_file_name,
    ])
}

/// path will be ".parseable/.parsable.json"
#[inline(always)]
pub fn parseable_json_path() -> RelativePathBuf {
    RelativePathBuf::from_iter([PARSEABLE_ROOT_DIRECTORY, PARSEABLE_METADATA_FILE_NAME])
}

/// TODO: Needs to be updated for distributed mode
#[inline(always)]
pub fn alert_json_path(alert_id: Ulid, tenant_id: &Option<String>) -> RelativePathBuf {
    if let Some(tenant_id) = tenant_id.as_ref() {
        RelativePathBuf::from_iter([
            tenant_id,
            ALERTS_ROOT_DIRECTORY,
            &format!("{alert_id}.json"),
        ])
    } else {
        RelativePathBuf::from_iter([ALERTS_ROOT_DIRECTORY, &format!("{alert_id}.json")])
    }
}

/// TODO: Needs to be updated for distributed mode
#[inline(always)]
pub fn target_json_path(target_id: &Ulid, tenant_id: &Option<String>) -> RelativePathBuf {
    let root = tenant_id.as_deref().unwrap_or("");
    RelativePathBuf::from_iter([
        root,
        SETTINGS_ROOT_DIRECTORY,
        TARGETS_ROOT_DIRECTORY,
        &format!("{target_id}.json"),
    ])
}

/// Constructs the path for storing outbound HTTP policy JSON files
/// Format: "<tenant>/settings/outbound_http_policy.json"
#[inline(always)]
pub fn outbound_http_policy_json_path(tenant_id: &Option<String>) -> RelativePathBuf {
    let root = tenant_id.as_deref().unwrap_or("");
    RelativePathBuf::from_iter([root, SETTINGS_ROOT_DIRECTORY, "outbound_http_policy.json"])
}

/// Constructs the path for storing alert state JSON files
/// Format: ".alerts/alert_state_{alert_id}.json"
#[inline(always)]
pub fn alert_state_json_path(alert_id: Ulid, tenant_id: &Option<String>) -> RelativePathBuf {
    let root = tenant_id.as_deref().unwrap_or("");
    RelativePathBuf::from_iter([
        root,
        ALERTS_ROOT_DIRECTORY,
        &format!("alert_state_{alert_id}.json"),
    ])
}

/// Constructs the path for storing MTTR history JSON file
/// Format: ".alerts/mttr.json"
#[inline(always)]
pub fn mttr_json_path(tenant_id: &Option<String>) -> RelativePathBuf {
    if let Some(tenant) = tenant_id.as_ref() {
        RelativePathBuf::from_iter([tenant, ALERTS_ROOT_DIRECTORY, "mttr.json"])
    } else {
        RelativePathBuf::from_iter([ALERTS_ROOT_DIRECTORY, "mttr.json"])
    }
}

#[inline(always)]
pub fn manifest_path(prefix: &str) -> RelativePathBuf {
    let hostname = hostname::get()
        .unwrap_or_else(|_| std::ffi::OsString::from(&Ulid::new().to_string()))
        .into_string()
        .unwrap_or_else(|_| Ulid::new().to_string())
        .matches(|c: char| c.is_alphanumeric() || c == '-' || c == '_')
        .collect::<String>();

    if PARSEABLE.options.mode == Mode::Ingest {
        let id = INGESTOR_META
            .get()
            .unwrap_or_else(|| panic!("{}", INGESTOR_EXPECT))
            .get_node_id();

        let manifest_file_name = format!("ingestor.{hostname}.{id}.{MANIFEST_FILE}");
        RelativePathBuf::from_iter([prefix, &manifest_file_name])
    } else {
        let manifest_file_name = format!("{hostname}.{MANIFEST_FILE}");
        RelativePathBuf::from_iter([prefix, &manifest_file_name])
    }
}

/// This node's own manifest file name (the final path segment), e.g. `host.manifest.json`
/// or `ingestor.host.id.manifest.json`. This is the identity used to decide manifest
/// ownership; compute it once and pass it to [`manifest_segment_matches`].
#[inline]
pub fn own_manifest_file_name() -> String {
    let own = manifest_path("").to_string();
    own.rsplit('/').next().unwrap_or_else(|| &own).to_string()
}

/// Whether a full manifest object path belongs to the writer identified by `file_name`.
///
/// Compares the FINAL path segment for exact equality. A substring (`contains`) or suffix
/// (`ends_with`) test would let one host claim another whose name is a suffix of its own —
/// e.g. `node.manifest.json` is contained in, and a suffix of, `prod-node.manifest.json` —
/// silently corrupting the wrong writer's manifest (issue #1739).
#[inline]
pub fn manifest_segment_matches(manifest_path_str: &str, file_name: &str) -> bool {
    manifest_path_str.rsplit('/').next() == Some(file_name)
}

#[cfg(test)]
mod staged_file_cleanup_tests {
    use super::{
        UPLOADED_STAGED_FILES_PENDING_CLEANUP, claim_staged_file_for_upload,
        remove_uploaded_staged_file, retry_pending_staged_file_cleanup,
    };
    use crate::sync::ACTIVE_OBJECT_STORE_SYNC_FILES;
    use std::{fs, time::Instant};
    use temp_dir::TempDir;

    #[test]
    fn deletion_failure_keeps_uploaded_file_out_of_upload_selection() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("uploaded.parquet");

        // A directory cannot be removed with remove_file, providing a
        // cross-platform deletion failure without changing permissions.
        fs::create_dir_all(&path).unwrap();
        ACTIVE_OBJECT_STORE_SYNC_FILES.insert(path.clone(), Instant::now());

        remove_uploaded_staged_file(path.clone());

        assert!(UPLOADED_STAGED_FILES_PENDING_CLEANUP.contains(&path));
        assert!(!ACTIVE_OBJECT_STORE_SYNC_FILES.contains_key(&path));
        assert!(claim_staged_file_for_upload(path.clone()).is_none());

        // Once deletion becomes possible, the retry clears the pending entry.
        fs::remove_dir(&path).unwrap();
        retry_pending_staged_file_cleanup(temp_dir.path());
        assert!(!UPLOADED_STAGED_FILES_PENDING_CLEANUP.contains(&path));
    }
}

#[cfg(test)]
mod tombstone_tests {
    use super::{ObjectStorage, is_tombstoned, list_tombstoned_streams, to_bytes, tombstone_path};
    use crate::storage::LocalFS;
    use temp_dir::TempDir;

    #[tokio::test]
    async fn no_marker_means_not_tombstoned() {
        let dir = TempDir::new().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());

        assert!(!is_tombstoned(&storage, "test_stream", &None).await.unwrap());
    }

    #[tokio::test]
    async fn marker_present_means_tombstoned() {
        let dir = TempDir::new().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());

        storage
            .put_object(&tombstone_path("test_stream", &None), to_bytes(&()), &None)
            .await
            .unwrap();

        assert!(is_tombstoned(&storage, "test_stream", &None).await.unwrap());
    }

    #[tokio::test]
    async fn no_markers_means_empty_discovery_list() {
        let dir = TempDir::new().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());

        assert!(
            list_tombstoned_streams(&storage, &None)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn marker_present_means_discoverable_by_listing() {
        let dir = TempDir::new().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());

        storage
            .put_object(&tombstone_path("test_stream", &None), to_bytes(&()), &None)
            .await
            .unwrap();

        let discovered = list_tombstoned_streams(&storage, &None).await.unwrap();
        assert_eq!(discovered, vec!["test_stream".to_string()]);
    }

    #[tokio::test]
    async fn directory_without_the_actual_marker_is_not_reported_as_tombstoned() {
        let dir = TempDir::new().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());

        // A directory can exist under the tombstone root without ever
        // containing the marker itself (e.g. an interrupted write) --
        // list_dirs_relative alone can't tell the difference, so
        // list_tombstoned_streams must re-verify via is_tombstoned.
        let sibling_path = tombstone_path("test_stream", &None)
            .parent()
            .unwrap()
            .join("not-the-marker");
        storage
            .put_object(&sibling_path, to_bytes(&()), &None)
            .await
            .unwrap();

        assert!(!is_tombstoned(&storage, "test_stream", &None).await.unwrap());
        assert!(
            list_tombstoned_streams(&storage, &None)
                .await
                .unwrap()
                .is_empty()
        );
    }
}

#[cfg(test)]
mod stream_deletion_tests {
    use super::*;
    use crate::{
        cli::Options,
        metadata::LogStreamMetadata,
        metrics::{EVENTS_INGESTED, LIFETIME_EVENTS_INGESTED},
        parseable::Streams,
        storage::{LocalFS, StreamType},
    };
    use std::{fs, sync::Barrier, sync::atomic::AtomicUsize};
    use temp_dir::TempDir;
    use tokio::{sync::Mutex, task::JoinHandle};

    struct DeletionFixture {
        _dir: TempDir,
        root: PathBuf,
        storage: Arc<LocalFS>,
        options: Arc<Options>,
        streams: Arc<Streams>,
        name: String,
    }

    impl DeletionFixture {
        async fn new() -> Self {
            let dir = TempDir::new().unwrap();
            let root = dir.path().join("storage");
            let storage = Arc::new(LocalFS::new(root.clone()));
            let fixture = Self {
                options: Arc::new(Options {
                    mode: Mode::All,
                    local_staging_path: dir.path().join("staging"),
                    ..Default::default()
                }),
                _dir: dir,
                root,
                storage,
                streams: Arc::new(Streams::default()),
                name: format!("deletion-{}", Ulid::new()),
            };
            fixture
                .storage
                .put_object(&tombstone_path(&fixture.name, &None), to_bytes(&()), &None)
                .await
                .unwrap();
            fs::create_dir_all(fixture.remote_data().parent().unwrap()).unwrap();
            fs::write(fixture.remote_data(), b"old remote data").unwrap();
            fs::create_dir_all(fixture.staging()).unwrap();
            fs::write(fixture.staging().join("old.parquet"), b"old staged data").unwrap();
            fixture
        }

        fn key(&self) -> (Option<String>, String) {
            (None, self.name.clone())
        }

        fn staging(&self) -> PathBuf {
            self.options.local_stream_data_path(&self.name, &None)
        }

        fn remote_data(&self) -> PathBuf {
            self.root.join(&self.name).join("data.parquet")
        }

        fn marker(&self) -> PathBuf {
            tombstone_path(&self.name, &None).to_path(&self.root)
        }

        fn insert_stream(&self) -> Arc<Stream> {
            self.streams.get_or_create(
                self.options.clone(),
                self.name.clone(),
                LogStreamMetadata::default(),
                None,
                &None,
            )
        }

        fn spawn(
            &self,
            lock: &'static Mutex<()>,
        ) -> (JoinHandle<()>, tokio::sync::oneshot::Receiver<()>) {
            let storage = self.storage.clone();
            let streams = self.streams.clone();
            let options = self.options.clone();
            let name = self.name.clone();
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let job = spawn_claimed_stream_deletion(self.key(), async move {
                let _ = started_tx.send(());
                run_stream_deletion(storage.as_ref(), &streams, &options, lock, &name, &None).await;
            })
            .expect("deletion should be claimable");
            (job, started_rx)
        }

        async fn run(&self, lock: &'static Mutex<()>) {
            let (job, _) = self.spawn(lock);
            finish(job).await;
            assert!(!ACTIVE_STREAM_DELETIONS.contains_key(&self.key()));
        }

        fn set_stats(&self, count: i64) {
            let labels = stats::event_labels(&self.name, "json", &None);
            EVENTS_INGESTED.with_label_values(&labels).set(count);
            LIFETIME_EVENTS_INGESTED
                .with_label_values(&labels)
                .set(count);
        }

        fn assert_stats(&self, count: i64) {
            let labels = stats::event_labels(&self.name, "json", &None);
            assert_eq!(EVENTS_INGESTED.with_label_values(&labels).get(), count);
            assert_eq!(
                LIFETIME_EVENTS_INGESTED.with_label_values(&labels).get(),
                count
            );
        }

        async fn assert_finished(&self) {
            assert!(!self.staging().exists());
            assert!(!self.remote_data().parent().unwrap().exists());
            assert!(!self.streams.contains(&self.name, &None));
            assert!(
                !is_tombstoned(self.storage.as_ref(), &self.name, &None)
                    .await
                    .unwrap()
            );
            assert!(!ACTIVE_STREAM_DELETIONS.contains_key(&self.key()));
        }
    }

    impl Drop for DeletionFixture {
        fn drop(&mut self) {
            stats::delete_stats_for_mode(Mode::All, &self.name, "json", &None).unwrap();
        }
    }

    async fn finish(job: JoinHandle<()>) {
        tokio::time::timeout(Duration::from_secs(5), job)
            .await
            .expect("deletion job timed out")
            .unwrap();
    }

    #[test]
    fn concurrent_claims_have_one_owner_and_release_for_retry() {
        let key = (None, format!("claim-{}", Ulid::new()));
        let barrier = Barrier::new(8);
        let owners = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    barrier.wait();
                    let guard = StreamDeletionGuard::claim(key.clone());
                    if guard.is_some() {
                        owners.fetch_add(1, Ordering::SeqCst);
                    }
                    // Nobody releases their claim until every contender tried.
                    barrier.wait();
                    drop(guard);
                });
            }
        });
        assert_eq!(owners.load(Ordering::SeqCst), 1);
        assert!(!ACTIVE_STREAM_DELETIONS.contains_key(&key));
        assert!(StreamDeletionGuard::claim(key).is_some());
    }

    #[test]
    fn claims_are_isolated_by_tenant() {
        let name = format!("claim-{}", Ulid::new());
        let first = StreamDeletionGuard::claim((Some("tenant-a".into()), name.clone())).unwrap();
        let second = StreamDeletionGuard::claim((Some("tenant-b".into()), name)).unwrap();
        drop((first, second));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancellation_before_first_poll_and_panic_release_claims() {
        let key = (None, format!("cancel-{}", Ulid::new()));
        let job = spawn_claimed_stream_deletion(key.clone(), async {
            panic!("cancelled job must never be polled");
        })
        .unwrap();
        job.abort();
        assert!(job.await.unwrap_err().is_cancelled());
        assert!(!ACTIVE_STREAM_DELETIONS.contains_key(&key));

        let job = spawn_claimed_stream_deletion(key.clone(), async {
            panic!("simulated deletion failure");
        })
        .unwrap();
        assert!(job.await.unwrap_err().is_panic());
        assert!(!ACTIVE_STREAM_DELETIONS.contains_key(&key));
        finish(spawn_claimed_stream_deletion(key, async {}).unwrap()).await;
    }

    #[tokio::test]
    async fn queued_stale_job_preserves_recreated_stream_and_files() {
        static LOCK: Mutex<()> = Mutex::const_new(());
        let fixture = DeletionFixture::new().await;
        let old = fixture.insert_stream();
        old.mark_deleting();
        let creation = LOCK.lock().await;
        let (job, started) = fixture.spawn(&LOCK);
        started.await.unwrap();
        assert!(
            spawn_claimed_stream_deletion(fixture.key(), async {
                panic!("duplicate job must not run");
            })
            .is_none()
        );

        // Finish the old deletion and recreate while the queued job waits.
        fs::remove_file(fixture.marker()).unwrap();
        fixture.streams.delete(&fixture.name, &None);
        let replacement = fixture.insert_stream();
        fs::write(fixture.remote_data(), b"replacement remote data").unwrap();
        fs::write(
            fixture.staging().join("old.parquet"),
            b"replacement staged data",
        )
        .unwrap();
        fixture.set_stats(42);
        drop(creation);
        finish(job).await;

        assert!(Arc::ptr_eq(&fixture.insert_stream(), &replacement));
        assert!(!replacement.is_deleting());
        assert_eq!(
            fs::read(fixture.remote_data()).unwrap(),
            b"replacement remote data"
        );
        assert_eq!(
            fs::read(fixture.staging().join("old.parquet")).unwrap(),
            b"replacement staged data"
        );
        fixture.assert_stats(42);
        assert!(!ACTIVE_STREAM_DELETIONS.contains_key(&fixture.key()));
    }

    #[tokio::test]
    async fn successful_job_finalizes_writers_cleans_files_stats_and_entry() {
        static LOCK: Mutex<()> = Mutex::const_new(());
        let fixture = DeletionFixture::new().await;
        let stream = fixture.insert_stream();
        let batch = arrow_array::RecordBatch::try_from_iter(vec![(
            "value",
            Arc::new(arrow_array::Int64Array::from(vec![1])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        stream
            .push(
                "schema",
                &batch,
                Utc::now().naive_utc(),
                &HashMap::new(),
                StreamType::UserDefined,
            )
            .unwrap();
        assert!(!stream.writer.lock().unwrap().disk.is_empty());
        fixture.set_stats(17);

        fixture.run(&LOCK).await;

        fixture.assert_finished().await;
        fixture.assert_stats(0);
        assert!(stream.is_deleting());
        assert!(stream.writer.lock().unwrap().disk.is_empty());
    }

    #[tokio::test]
    async fn staging_failure_retains_marker_and_remote_data_then_retries() {
        static LOCK: Mutex<()> = Mutex::const_new(());
        for resident in [true, false] {
            let fixture = DeletionFixture::new().await;
            let stream = resident.then(|| fixture.insert_stream());
            fs::remove_dir_all(fixture.staging()).unwrap();
            fs::write(fixture.staging(), b"not a directory").unwrap();
            fixture.set_stats(17);

            fixture.run(&LOCK).await;

            assert!(fixture.marker().exists());
            assert!(fixture.remote_data().exists());
            fixture.assert_stats(17);
            if let Some(stream) = stream {
                assert!(stream.is_deleting());
                assert!(fixture.streams.contains(&fixture.name, &None));
            }
            fs::remove_file(fixture.staging()).unwrap();
            fs::create_dir_all(fixture.staging()).unwrap();
            fs::write(fixture.staging().join("old.schema"), b"old schema").unwrap();
            fixture.run(&LOCK).await;
            fixture.assert_finished().await;
            fixture.assert_stats(0);
        }
    }

    #[tokio::test]
    async fn remote_delete_failure_retains_entry_and_marker_then_retries() {
        static LOCK: Mutex<()> = Mutex::const_new(());
        let fixture = DeletionFixture::new().await;
        let stream = fixture.insert_stream();
        let remote_dir = fixture.root.join(&fixture.name);
        fs::remove_dir_all(&remote_dir).unwrap();
        fs::write(&remote_dir, b"not a directory").unwrap();

        fixture.run(&LOCK).await;

        assert!(fixture.marker().exists());
        assert!(fixture.streams.contains(&fixture.name, &None));
        assert!(stream.is_deleting());
        fs::remove_file(remote_dir).unwrap();
        fixture.run(&LOCK).await;
        fixture.assert_finished().await;
    }

    #[tokio::test]
    async fn tombstone_clear_failure_can_retry_after_entry_was_evicted() {
        static LOCK: Mutex<()> = Mutex::const_new(());
        let fixture = DeletionFixture::new().await;
        fixture.insert_stream();
        fixture.set_stats(17);
        // LocalFS HEAD accepts a directory, but delete_object cannot unlink it.
        fs::remove_file(fixture.marker()).unwrap();
        fs::create_dir(fixture.marker()).unwrap();

        fixture.run(&LOCK).await;

        assert!(
            is_tombstoned(fixture.storage.as_ref(), &fixture.name, &None)
                .await
                .unwrap()
        );
        assert!(!fixture.streams.contains(&fixture.name, &None));
        assert!(!fixture.staging().exists());
        assert!(!fixture.remote_data().exists());
        fixture.assert_stats(0);
        fs::remove_dir(fixture.marker()).unwrap();
        fs::write(fixture.marker(), b"null").unwrap();
        fixture.run(&LOCK).await;
        fixture.assert_finished().await;
    }

    #[tokio::test]
    async fn tombstone_check_failure_does_not_start_cleanup() {
        static LOCK: Mutex<()> = Mutex::const_new(());
        let fixture = DeletionFixture::new().await;
        let stream = fixture.insert_stream();
        let marker_parent = fixture.marker().parent().unwrap().to_path_buf();
        fs::remove_dir_all(&marker_parent).unwrap();
        fs::write(marker_parent, b"not a directory").unwrap();
        assert!(
            is_tombstoned(fixture.storage.as_ref(), &fixture.name, &None)
                .await
                .is_err()
        );

        fixture.run(&LOCK).await;

        assert!(!stream.is_deleting());
        assert!(fixture.streams.contains(&fixture.name, &None));
        assert!(fixture.staging().join("old.parquet").exists());
        assert!(fixture.remote_data().exists());
    }
}

#[cfg(test)]
mod manifest_ownership_tests {
    use super::manifest_segment_matches;

    #[test]
    fn matches_own_manifest_exactly() {
        assert!(manifest_segment_matches(
            "stream/date=2026-08-13/node.manifest.json",
            "node.manifest.json"
        ));
        assert!(manifest_segment_matches(
            "tenant/stream/date=2026-08-13/ingestor.host.abc123.manifest.json",
            "ingestor.host.abc123.manifest.json"
        ));
    }

    #[test]
    fn rejects_hostname_that_is_a_suffix_of_another() {
        // The core of issue #1739: `node` must NOT claim `prod-node`'s manifest. A `contains`
        // or `ends_with` test would return true here and corrupt the wrong writer's data.
        let other = "stream/date=2026-08-13/prod-node.manifest.json";
        assert!(!manifest_segment_matches(other, "node.manifest.json"));
        // Guard the assumption that makes this a real bug, not a hypothetical one.
        assert!(other.contains("node.manifest.json"));
        assert!(other.ends_with("node.manifest.json"));
    }

    #[test]
    fn rejects_a_different_writer() {
        assert!(!manifest_segment_matches(
            "stream/date=2026-08-13/host-a.manifest.json",
            "host-b.manifest.json"
        ));
    }
}

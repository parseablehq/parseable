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
use crate::cli::{
    DEFAULT_MAX_CONCURRENT_OBJECT_STORE_UPLOADS, DEFAULT_MAX_CONCURRENT_STREAM_SYNCS,
};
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
use crate::parseable::{LogStream, PARSEABLE, Stream};
use crate::stats::FullStats;
use crate::storage::SETTINGS_ROOT_DIRECTORY;
use crate::storage::TARGETS_ROOT_DIRECTORY;
use crate::storage::field_stats::DATASET_STATS_STREAM_NAME;
use crate::storage::field_stats::calculate_field_stats;
use crate::storage::field_stats::extract_datetime_from_parquet_path_regex;
use crate::sync::{ACTIVE_OBJECT_STORE_SYNC_FILES, FLUSH_AND_CONVERT_RUNTIME, UploadClaim};
use arrow_schema::Schema;
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use dashmap::{DashSet, mapref::entry::Entry};
use datafusion::{datasource::listing::ListingTableUrl, execution::runtime_env::RuntimeEnvBuilder};
use futures::{StreamExt, TryStreamExt};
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
use std::fs::{File, remove_file};
use std::num::NonZeroU32;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tracing::{Instrument, error, info, info_span, warn};
use ulid::Ulid;

/// Staged Parquet files that were uploaded successfully but could not be
/// removed locally. These paths remain excluded from upload selection until a
/// later cleanup attempt removes the local file.
static UPLOADED_STAGED_FILES_PENDING_CLEANUP: Lazy<DashSet<PathBuf>> = Lazy::new(DashSet::new);

/// Process-wide budgets for syncing staged files to object storage, shared by
/// the periodic, startup and shutdown passes.
///
/// Permits are taken in this order, outermost first. A task only waits for a
/// permit that comes later in the list than those it holds, so the budgets
/// cannot deadlock with each other or with the semaphores that were here
/// before them:
///
/// 1. `OBJECT_STORE_SYNC_SLOT` in `sync.rs`, for a whole periodic or startup
///    pass. The shutdown pass does not take it.
/// 2. A stream-sync slot, for the upload phase of one stream's pass: its
///    uploads and the snapshot update that publishes them.
/// 3. For one file: a slot of its stream, then a process-wide upload slot,
///    then the memory its upload buffers, see [`UploadMemoryBudget`]. All
///    three are released when that upload ends, before the snapshot update.
///
/// Field stats and the schema commit run after the stream-sync slot has been
/// released, so `FIELD_STATS_CONCURRENCY_SEMAPHORE` is only ever awaited by a
/// task that holds none of the permits above, apart from the pass-wide slot
/// of step 1. Streams waiting for a slot are therefore never held up by
/// another stream's stats.
///
/// Every permit is owned by the future that took it, so a pass that is
/// dropped or aborted, as at shutdown, returns its permits.
#[derive(Clone)]
struct SyncLimits {
    /// `P_MAX_CONCURRENT_STREAM_SYNCS`
    stream_syncs: Arc<Semaphore>,
    /// `P_MAX_CONCURRENT_OBJECT_STORE_UPLOADS`
    uploads: Arc<Semaphore>,
    /// The number of permits `uploads` was created with.
    max_uploads: usize,
    /// `P_MAX_UPLOAD_MEMORY_BYTES`
    upload_memory: UploadMemoryBudget,
}

static SYNC_LIMITS: Lazy<SyncLimits> = Lazy::new(|| {
    SyncLimits::new(
        PARSEABLE.options.max_concurrent_stream_syncs,
        PARSEABLE.options.max_concurrent_object_store_uploads,
    )
});

impl SyncLimits {
    fn new(max_stream_syncs: usize, max_uploads: usize) -> Self {
        Self::with_upload_memory(max_stream_syncs, max_uploads, *MAX_UPLOAD_MEMORY_BYTES)
    }

    fn with_upload_memory(
        max_stream_syncs: usize,
        max_uploads: usize,
        max_upload_memory_bytes: u64,
    ) -> Self {
        // The command line rejects 0 and values a semaphore cannot hold. They
        // still reach here from `Options::default()`, which tests and
        // embedders build without parsing arguments; there 0 means "not set".
        let permits = |configured: usize, default: usize| {
            let wanted = if configured == 0 { default } else { configured };
            wanted.min(Semaphore::MAX_PERMITS)
        };
        let max_uploads = permits(max_uploads, DEFAULT_MAX_CONCURRENT_OBJECT_STORE_UPLOADS);
        Self {
            stream_syncs: Arc::new(Semaphore::new(permits(
                max_stream_syncs,
                DEFAULT_MAX_CONCURRENT_STREAM_SYNCS,
            ))),
            uploads: Arc::new(Semaphore::new(max_uploads)),
            max_uploads,
            upload_memory: UploadMemoryBudget::new(max_upload_memory_bytes),
        }
    }

    /// Runs the upload phase of one stream's sync pass in a stream-sync slot.
    async fn stream_sync<T>(&self, sync: impl std::future::Future<Output = T>) -> T {
        let _slot = self
            .stream_syncs
            .clone()
            .acquire_owned()
            .await
            .expect("stream sync semaphore is never closed");
        sync.await
    }

    /// The upload slots for the files of one stream's sync pass.
    ///
    /// A stream gets as many slots of its own as the process has in total.
    /// That is the largest number that keeps the queue fair: a stream never
    /// has more files holding or waiting for a process-wide slot than there
    /// are such slots, so a stream with a long backlog cannot put all of it
    /// ahead of another stream's file. A stream that holds every process-wide
    /// slot has nothing queued for them, and the next slot freed goes to
    /// whichever other stream is waiting. It is also the smallest number
    /// that lets a stream syncing alone use the whole configured budget.
    fn upload_slots(&self) -> UploadSlots {
        UploadSlots {
            stream: Arc::new(Semaphore::new(self.max_uploads)),
            process: self.uploads.clone(),
            payload: None,
        }
    }

    /// The upload slots for one stream's sync pass to a store that buffers
    /// the files it uploads as `buffering` describes. Each upload then also
    /// waits for that much of the upload memory budget. A store that buffers
    /// nothing gets the plain slots.
    fn upload_slots_for(&self, buffering: UploadBuffering) -> UploadSlots {
        let mut slots = self.upload_slots();
        if buffering != UploadBuffering::Unbuffered {
            slots.payload = Some(UploadPayload {
                budget: self.upload_memory.clone(),
                buffering,
            });
        }
        slots
    }
}

/// The budgets a file upload runs under, see [`SyncLimits`].
#[derive(Clone)]
struct UploadSlots {
    stream: Arc<Semaphore>,
    process: Arc<Semaphore>,
    /// Absent for a store whose uploads buffer nothing.
    payload: Option<UploadPayload>,
}

impl UploadSlots {
    /// Runs the upload of a claimed file once every budget has room for it.
    async fn upload<T, Fut>(self, claim: QueuedUpload, upload: impl FnOnce(PathBuf) -> Fut) -> T
    where
        Fut: std::future::Future<Output = T>,
    {
        // The stream's slot comes first: a file waiting for its own stream
        // must not occupy a place in the process-wide queue. Declared in
        // this order, the process-wide slot is released before it.
        let _stream_slot = self
            .stream
            .acquire_owned()
            .await
            .expect("stream upload semaphore is never closed");
        let _process_slot = self
            .process
            .acquire_owned()
            .await
            .expect("upload semaphore is never closed");
        // The memory comes last, so that a file waiting for a slot holds
        // none of it, and before the claim starts: a queued claim does not
        // expire, however long the uploads ahead of this one take.
        let _payload = match &self.payload {
            Some(payload) => payload.reserve(claim.path()).await,
            None => None,
        };
        upload(claim.start()).await
    }
}

/// How much of a staged file [`ObjectStorage::upload_multipart`] holds in
/// memory while it uploads the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UploadBuffering {
    /// Nothing that grows with the file: it is linked, or streamed in small
    /// chunks, as the local filesystem store does.
    Unbuffered,
    /// A file below `part_size`, and every file when `multipart` is off, is
    /// read whole for a single PUT. Any other file is sent one part at a
    /// time: `part_size` bytes, or more for a file that would otherwise take
    /// more than [`MAX_MULTIPART_PARTS`](super::s3::MAX_MULTIPART_PARTS) parts.
    Parts { part_size: u64, multipart: bool },
}

impl UploadBuffering {
    /// The most bytes of a `file_size`-byte file that are in memory at once.
    ///
    /// For a multipart upload that is the part size the upload really uses,
    /// raised as the object stores raise it for a file too large for
    /// [`MAX_MULTIPART_PARTS`](super::s3::MAX_MULTIPART_PARTS) parts of `part_size`, so that the reservation
    /// covers the buffer the upload allocates.
    fn payload_bytes(self, file_size: u64) -> u64 {
        match self {
            Self::Unbuffered => 0,
            Self::Parts {
                part_size,
                multipart: true,
            } => file_size.min(part_size_within_part_limit(file_size, part_size)),
            Self::Parts {
                multipart: false, ..
            } => file_size,
        }
    }
}

/// One permit of the upload memory budget. A permit stands for a kibibyte,
/// not a byte, so that budgets and files larger than `u32::MAX` bytes fit the
/// 32-bit count a semaphore hands out in one request.
const UPLOAD_MEMORY_PERMIT_BYTES: u64 = 1024;

/// `P_MAX_UPLOAD_MEMORY_BYTES` when it is not set.
const DEFAULT_MAX_UPLOAD_MEMORY_BYTES: u64 = 256 * 1024 * 1024;

const MAX_UPLOAD_MEMORY_ENV: &str = "P_MAX_UPLOAD_MEMORY_BYTES";

/// Read here, not from the command line options, like `P_VERIFY_UPLOAD_HEAD`.
static MAX_UPLOAD_MEMORY_BYTES: std::sync::LazyLock<u64> = std::sync::LazyLock::new(|| {
    parse_max_upload_memory_bytes(std::env::var(MAX_UPLOAD_MEMORY_ENV).ok().as_deref())
});

/// The process-wide upload memory budget in bytes, `P_MAX_UPLOAD_MEMORY_BYTES`.
pub(super) fn max_upload_memory_bytes() -> u64 {
    *MAX_UPLOAD_MEMORY_BYTES
}

/// The upload memory budget in bytes. Without a value it is the default. A
/// value that is not a positive number of bytes is reported and ignored: the
/// server is already running when this is first read, and uploading without
/// a bound would be the worst reading of a typo.
fn parse_max_upload_memory_bytes(value: Option<&str>) -> u64 {
    let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) else {
        return DEFAULT_MAX_UPLOAD_MEMORY_BYTES;
    };
    match value.parse::<u64>() {
        Ok(bytes) if bytes > 0 => bytes,
        _ => {
            warn!(
                "Ignoring {MAX_UPLOAD_MEMORY_ENV}={value:?}: expected a positive number of bytes. Using the default of {DEFAULT_MAX_UPLOAD_MEMORY_BYTES}"
            );
            DEFAULT_MAX_UPLOAD_MEMORY_BYTES
        }
    }
}

/// Process-wide cap on the bytes of staged files that uploads hold in memory
/// at the same time, `P_MAX_UPLOAD_MEMORY_BYTES`.
///
/// An object-store upload reads a small file whole and a large one a
/// multipart part at a time. The upload slots alone therefore allow
/// `P_MAX_CONCURRENT_OBJECT_STORE_UPLOADS` buffers of `P_MULTIPART_MIN_SIZE`
/// bytes at once, 2.5 GiB at the defaults. Each upload reserves what it will
/// buffer here first, and waits while the budget is spent.
///
/// Reservations are granted in the order they were asked for, so a large one
/// is not overtaken for ever by small ones. One that asks for more than the
/// whole budget, such as a large file when multipart is off, is granted all
/// of it: that upload then runs with no other buffer beside it, which is the
/// most this can do for a file that has to be in memory whole.
#[derive(Clone)]
struct UploadMemoryBudget {
    permits: Arc<Semaphore>,
    /// The number of permits `permits` was created with.
    capacity: u32,
}

impl UploadMemoryBudget {
    fn new(max_bytes: u64) -> Self {
        // At least one permit, so that every reservation can be granted, and
        // no more than a semaphore holds or hands out in one request.
        let capacity = max_bytes
            .div_ceil(UPLOAD_MEMORY_PERMIT_BYTES)
            .clamp(1, u64::from(u32::MAX))
            .min(Semaphore::MAX_PERMITS as u64) as u32;
        Self {
            permits: Arc::new(Semaphore::new(capacity as usize)),
            capacity,
        }
    }

    /// Waits until `bytes` of the budget are free and takes them until the
    /// returned permit is dropped. Nothing is taken for no bytes.
    async fn reserve(&self, bytes: u64) -> Option<OwnedSemaphorePermit> {
        if bytes == 0 {
            return None;
        }
        let permits = bytes
            .div_ceil(UPLOAD_MEMORY_PERMIT_BYTES)
            .min(u64::from(self.capacity)) as u32;
        Some(
            self.permits
                .clone()
                .acquire_many_owned(permits)
                .await
                .expect("upload memory semaphore is never closed"),
        )
    }
}

/// What the uploads of one sync pass reserve from the upload memory budget.
#[derive(Clone)]
struct UploadPayload {
    budget: UploadMemoryBudget,
    buffering: UploadBuffering,
}

impl UploadPayload {
    /// Reserves what uploading `staged` will buffer. A file that cannot be
    /// measured reserves nothing: its upload fails on that same error.
    async fn reserve(&self, staged: &Path) -> Option<OwnedSemaphorePermit> {
        // The staging directory is local, and one `stat` costs less than a
        // round trip to the blocking pool.
        let file_size = staged.metadata().ok()?.len();
        self.budget
            .reserve(self.buffering.payload_bytes(file_size))
            .await
    }
}

/// How long after its upload began a claim is taken to have been leaked.
const STALE_UPLOAD_CLAIM_AGE: Duration = Duration::from_secs(300);

/// A staged Parquet file claimed by a sync pass and not uploading yet.
///
/// While this exists the claim cannot expire, so the file can wait for an
/// upload slot for any length of time without another pass picking it up.
/// Dropping it without starting the upload, as an aborted or failed pass
/// does, releases the claim at once.
struct QueuedUpload {
    path: PathBuf,
    queued: bool,
}

impl QueuedUpload {
    fn path(&self) -> &Path {
        &self.path
    }

    /// Marks the upload as begun. From here the claim is released by the
    /// code that handles the upload's result, or after
    /// [`STALE_UPLOAD_CLAIM_AGE`] if that code never runs.
    fn start(mut self) -> PathBuf {
        self.queued = false;
        let path = std::mem::take(&mut self.path);
        ACTIVE_OBJECT_STORE_SYNC_FILES.insert(path.clone(), UploadClaim::Started(Instant::now()));
        path
    }
}

impl Drop for QueuedUpload {
    fn drop(&mut self) {
        if self.queued {
            ACTIVE_OBJECT_STORE_SYNC_FILES
                .remove_if(&self.path, |_, claim| *claim == UploadClaim::Queued);
        }
    }
}

/// The files a pass has uploaded and published, until it removes them from
/// staging.
///
/// Field stats run between publication and that removal and can queue for a
/// long time. The claims stop ageing here, so that no other pass can upload a
/// file that is already in the snapshot. A pass that is dropped before it
/// removes its files leaves them to the pending-cleanup retry, which deletes
/// them from staging without uploading them.
struct PublishedFiles(Vec<UploadedParquetFile>);

impl PublishedFiles {
    fn new(files: Vec<UploadedParquetFile>) -> Self {
        for file in &files {
            ACTIVE_OBJECT_STORE_SYNC_FILES.insert(file.file_path.clone(), UploadClaim::Published);
        }
        Self(files)
    }

    fn files(&self) -> &[UploadedParquetFile] {
        &self.0
    }

    /// Hands the files to the cleanup that removes them from staging.
    fn into_files(mut self) -> Vec<UploadedParquetFile> {
        std::mem::take(&mut self.0)
    }
}

impl Drop for PublishedFiles {
    fn drop(&mut self) {
        for file in &self.0 {
            // Pending first, so upload selection never sees the path unclaimed.
            UPLOADED_STAGED_FILES_PENDING_CLEANUP.insert(file.file_path.clone());
            ACTIVE_OBJECT_STORE_SYNC_FILES
                .remove_if(&file.file_path, |_, claim| *claim == UploadClaim::Published);
        }
    }
}

/// Claims a staged Parquet for upload unless another pass has claimed it, or
/// its remote upload has already succeeded and only local deletion remains
/// pending.
fn claim_staged_file_for_upload(path: PathBuf) -> Option<QueuedUpload> {
    if UPLOADED_STAGED_FILES_PENDING_CLEANUP.contains(&path) {
        return None;
    }

    match ACTIVE_OBJECT_STORE_SYNC_FILES.entry(path.clone()) {
        Entry::Vacant(entry) => {
            entry.insert(UploadClaim::Queued);
            // Close the race where deletion fails after the first pending
            // check but before this active claim is acquired.
            if UPLOADED_STAGED_FILES_PENDING_CLEANUP.contains(&path) {
                ACTIVE_OBJECT_STORE_SYNC_FILES.remove(&path);
                None
            } else {
                Some(QueuedUpload { path, queued: true })
            }
        }
        Entry::Occupied(_) => None,
    }
}

/// Drops the claims of uploads that began more than
/// [`STALE_UPLOAD_CLAIM_AGE`] before `now`. Claims still waiting for an
/// upload slot and claims of published files are kept: the pass that holds
/// them settles them, also when it is dropped.
fn expire_stale_upload_claims(now: Instant) {
    ACTIVE_OBJECT_STORE_SYNC_FILES.retain(|_, claim| !is_stale_upload_claim(claim, now));
}

fn is_stale_upload_claim(claim: &UploadClaim, now: Instant) -> bool {
    match claim {
        UploadClaim::Queued | UploadClaim::Published => false,
        UploadClaim::Started(since) => now.duration_since(*since) >= STALE_UPLOAD_CLAIM_AGE,
    }
}

use super::{
    ALERTS_ROOT_DIRECTORY, MANIFEST_FILE, ObjectStorageError, ObjectStoreFormat,
    PARSEABLE_METADATA_FILE_NAME, PARSEABLE_ROOT_DIRECTORY, SCHEMA_FILE_NAME,
    STREAM_METADATA_FILE_NAME, STREAM_ROOT_DIRECTORY, TOMBSTONE_MARKER_FILE_NAME,
    TOMBSTONE_ROOT_DIRECTORY, retention::Retention, s3::part_size_within_part_limit,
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

static VERIFY_UPLOAD_HEAD: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| {
    let verify = parse_verify_upload_head(std::env::var("P_VERIFY_UPLOAD_HEAD").ok().as_deref());
    if !verify {
        warn!(
            "P_VERIFY_UPLOAD_HEAD is off: uploaded Parquet files are published without checking the size the object store reports for them"
        );
    }
    verify
});

/// Whether an uploaded Parquet file's remote size is checked before the file
/// is published. As upstream does unconditionally, it is, unless
/// `P_VERIFY_UPLOAD_HEAD` explicitly says otherwise: anything but a
/// recognised "off" keeps the check.
fn parse_verify_upload_head(value: Option<&str>) -> bool {
    !value.is_some_and(|v| {
        let trimmed = v.trim();
        ["false", "0", "no", "off"]
            .iter()
            .any(|off| trimmed.eq_ignore_ascii_case(off))
    })
}

fn should_verify_upload_head() -> bool {
    *VERIFY_UPLOAD_HEAD
}

/// Handles the upload of a single parquet file
#[tracing::instrument(
    name = "object_store.upload_single_parquet",
    skip(store),
    fields(stream = %stream_name, tenant = ?tenant_id, path = %path.display(), key = %stream_relative_path)
)]
async fn upload_single_parquet_file(
    store: Arc<dyn ObjectStorage>,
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

    // Get the local file size once asynchronously for metrics, manifest, and the HEAD check
    let local_file_size = tokio::fs::metadata(&path)
        .await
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

    // Before the object is published in the manifest and its staged source is
    // deleted, check that the store reports it with the size of the staged
    // file, as upstream does. A truncated or failed upload is then retried
    // from staging instead of being recorded. On by default; an operator can
    // opt out with P_VERIFY_UPLOAD_HEAD=false.
    if should_verify_upload_head() {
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
            error!(
                "Upload size validation failed for file {filename:?}, deleted from object storage"
            );
            return Ok(UploadResult {
                file_path: path,
                manifest_file: None, // Preserve staging file for retry; no manifest created
            });
        }
    }

    // Update storage metrics
    update_storage_metrics(
        local_file_size,
        &stream_name,
        filename,
        tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
    );

    // Create manifest entry from cached ParquetMetaData when available, otherwise
    // offload the synchronous Parquet file open + footer parse to the blocking pool.
    let absolute_path = store
        .absolute_url(RelativePath::from_path(&stream_relative_path).expect("valid relative path"))
        .to_string();

    let manifest = if let Some(metadata) = catalog::manifest::take_parquet_metadata(&path) {
        catalog::manifest::create_from_parquet_metadata(absolute_path, local_file_size, &metadata)
    } else {
        let path_for_manifest = path.clone();
        tokio::task::spawn_blocking(move || {
            catalog::create_from_parquet_file(absolute_path, &path_for_manifest)
        })
        .await
        .map_err(|e| {
            (
                path.clone(),
                ObjectStorageError::UnhandledError(Box::new(e)),
            )
        })?
        .map_err(|e| (path.clone(), ObjectStorageError::from(e)))?
    };

    Ok(UploadResult {
        file_path: path,
        manifest_file: Some(manifest),
    })
}

/// Updates storage-related metrics for an uploaded file
fn update_storage_metrics(
    compressed_size: u64,
    stream_name: &str,
    filename: &str,
    tenant_id: &str,
) {
    let mut file_date_part = filename.split('.').collect::<Vec<&str>>()[0];
    file_date_part = file_date_part.split('=').collect::<Vec<&str>>()[1];
    STORAGE_SIZE
        .with_label_values(&["data", stream_name, "parquet", tenant_id])
        .add(compressed_size as i64);
    EVENTS_STORAGE_SIZE_DATE
        .with_label_values(&["data", stream_name, "parquet", file_date_part, tenant_id])
        .inc_by(compressed_size);
    LIFETIME_EVENTS_STORAGE_SIZE
        .with_label_values(&["data", stream_name, "parquet", tenant_id])
        .add(compressed_size as i64);

    // billing metrics for parquet storage
    increment_parquets_stored_by_date(file_date_part, tenant_id);
    increment_parquets_stored_size_by_date(compressed_size, file_date_part, tenant_id);
}

/// Calculates field statistics if enabled and conditions are met
async fn calculate_stats_if_enabled(
    stream_name: &str,
    path: &std::path::Path,
    schema: &Arc<Schema>,
    tenant_id: Option<String>,
) {
    if stream_name != DATASET_STATS_STREAM_NAME {
        let max_field_statistics = PARSEABLE.options.max_field_statistics;
        if let Err(err) =
            calculate_field_stats(stream_name, path, schema, max_field_statistics, &tenant_id).await
        {
            warn!(
                "Error calculating field stats for stream {stream_name} (tenant {}) from parquet file {}: {err}",
                tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
                path.display()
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
            Err(e)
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

/// Opaque storage precondition. Preserve both fields when returning it to storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataVersion {
    pub e_tag: Option<String>,
    pub version: Option<String>,
}

#[derive(Debug, Clone)]
pub struct VersionedMetadata {
    pub bytes: Bytes,
    pub version: MetadataVersion,
}

#[derive(Debug, Clone)]
pub enum MetadataWriteCondition {
    Create,
    Update(MetadataVersion),
}

#[derive(Debug, thiserror::Error)]
pub enum ConditionalMetadataError {
    #[error("metadata changed or already exists")]
    Conflict,
    #[error("conditional metadata operation unsupported: {0}")]
    Unsupported(String),
    #[error(transparent)]
    Storage(#[from] ObjectStorageError),
}

impl From<object_store::Error> for ConditionalMetadataError {
    fn from(error: object_store::Error) -> Self {
        match error {
            object_store::Error::AlreadyExists { .. }
            | object_store::Error::Precondition { .. }
            | object_store::Error::NotModified { .. } => Self::Conflict,
            object_store::Error::NotImplemented { .. }
            | object_store::Error::NotSupported { .. } => Self::Unsupported(error.to_string()),
            error => Self::Storage(error.into()),
        }
    }
}

/// A single GET binds the returned bytes to their actual storage version.
pub(crate) async fn get_cloud_metadata(
    store: &dyn object_store::ObjectStore,
    path: &RelativePath,
) -> Result<Option<VersionedMetadata>, ConditionalMetadataError> {
    use object_store::ObjectStoreExt;
    let result = match store.get(&super::to_object_store_path(path)).await {
        Ok(result) => result,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let version = MetadataVersion {
        e_tag: result.meta.e_tag.clone(),
        version: result.meta.version.clone(),
    };
    if version.e_tag.is_none() && version.version.is_none() {
        return Err(ConditionalMetadataError::Unsupported(
            "storage did not return an object version".into(),
        ));
    }
    Ok(Some(VersionedMetadata {
        bytes: result
            .bytes()
            .await
            .map_err(ConditionalMetadataError::from)?,
        version,
    }))
}

pub(crate) async fn put_cloud_metadata(
    store: &dyn object_store::ObjectStore,
    path: &RelativePath,
    bytes: Bytes,
    condition: MetadataWriteCondition,
) -> Result<MetadataVersion, ConditionalMetadataError> {
    let mode = match condition {
        MetadataWriteCondition::Create => object_store::PutMode::Create,
        MetadataWriteCondition::Update(version) => {
            if version.e_tag.is_none() && version.version.is_none() {
                return Err(ConditionalMetadataError::Unsupported(
                    "empty update version".into(),
                ));
            }
            object_store::PutMode::Update(object_store::UpdateVersion {
                e_tag: version.e_tag,
                version: version.version,
            })
        }
    };
    // Never retry with an unconditional PUT if the provider rejects preconditions.
    let result = store
        .put_opts(
            &super::to_object_store_path(path),
            bytes.into(),
            mode.into(),
        )
        .await
        .map_err(|error| match error {
            object_store::Error::NotFound { .. } => ConditionalMetadataError::Conflict,
            error => error.into(),
        })?;
    if result.e_tag.is_none() && result.version.is_none() {
        return Err(ConditionalMetadataError::Unsupported(
            "committed write did not return an object version".into(),
        ));
    }
    Ok(MetadataVersion {
        e_tag: result.e_tag,
        version: result.version,
    })
}

#[async_trait]
pub trait ObjectStorage: std::any::Any + Debug + Send + Sync {
    /// Paths already contain the trusted tenant prefix; tenant_id is metrics context.
    async fn get_metadata_versioned(
        &self,
        _path: &RelativePath,
        _tenant_id: &Option<String>,
    ) -> Result<Option<VersionedMetadata>, ConditionalMetadataError> {
        Err(ConditionalMetadataError::Unsupported(
            "versioned GET".into(),
        ))
    }

    async fn put_metadata_conditional(
        &self,
        _path: &RelativePath,
        _bytes: Bytes,
        _condition: MetadataWriteCondition,
        _tenant_id: &Option<String>,
    ) -> Result<MetadataVersion, ConditionalMetadataError> {
        Err(ConditionalMetadataError::Unsupported(
            "conditional PUT".into(),
        ))
    }

    /// object_store 0.13 has no conditional DELETE. Use a conditional tombstone
    /// PUT on cloud stores rather than an unsafe check-then-delete sequence.
    async fn delete_metadata_conditional(
        &self,
        _path: &RelativePath,
        _version: MetadataVersion,
        _tenant_id: &Option<String>,
    ) -> Result<(), ConditionalMetadataError> {
        Err(ConditionalMetadataError::Unsupported(
            "conditional DELETE; use a conditional tombstone PUT".into(),
        ))
    }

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
    /// List only this stream's metadata, accepting ingestor-only streams too.
    async fn stream_exists(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<bool, ObjectStorageError> {
        let prefix = stream_metadata_prefix(stream_name, tenant_id);
        let listing = self.list_with_delimiter(Some(prefix)).await?;
        record_metadata_listing(listing.objects.len(), tenant_id);
        Ok(has_stream_metadata(&listing.objects))
    }

    /// Read each schema once, retaining filenames to compare the published
    /// schema with the union without another GET of the canonical object.
    async fn schema_objects(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<Vec<(String, Bytes)>, ObjectStorageError> {
        let listing = self
            .list_with_delimiter(Some(stream_metadata_prefix(stream_name, tenant_id)))
            .await?;
        record_metadata_listing(listing.objects.len(), tenant_id);
        let requests = listing.objects.into_iter().filter_map(|object| {
            let name = object.location.filename()?.to_owned();
            if !name.contains(".schema") {
                return None;
            }
            Some(async move {
                let path = RelativePathBuf::from(object.location.as_ref());
                self.get_object(&path, tenant_id)
                    .await
                    .map(|bytes| (name, bytes))
            })
        });
        futures::stream::iter(requests)
            .buffered(super::GET_OBJECTS_CONCURRENCY)
            .try_collect()
            .await
    }

    async fn upload_multipart(
        &self,
        key: &RelativePath,
        path: &Path,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError>;
    /// How [`ObjectStorage::upload_multipart`] buffers the file it uploads,
    /// for the upload memory budget. The default is what the object stores
    /// do: one multipart part at a time, or the whole file for a single PUT.
    fn upload_buffering(&self) -> UploadBuffering {
        UploadBuffering::Parts {
            part_size: PARSEABLE.options.min_multipart_size,
            multipart: PARSEABLE.options.enable_multipart,
        }
    }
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
    /// Lists immediate `.parquet` leaf files directly beneath `relative_path`.
    /// Used by legacy sub-hour `minute=MM/` listing where Parquet files live
    /// directly under the minute directory with no further subdirectories.
    async fn list_parquet_files_relative(
        &self,
        relative_path: &RelativePath,
        _tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError> {
        let prefix = object_store::path::Path::from(relative_path.as_str());
        let listing = self.list_with_delimiter(Some(prefix.clone())).await?;
        Ok(immediate_parquet_files(&prefix, &listing.objects))
    }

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

    async fn check_migration_guard(&self) -> Result<(), ObjectStorageError> {
        // ObjectStorage is object safe; use its primitives directly here.
        for key in [
            crate::metastore::metastores::migration::BUSY,
            crate::metastore::metastores::migration::PAIR,
        ] {
            match self.get_object(RelativePath::new(key), &None).await {
                Ok(ref id)
                    if key.ends_with("postgres-metastore-id")
                        && std::env::var("P_ALLOW_PAIRED_BUCKET")
                            .is_ok_and(|v| v.as_bytes() == id.as_ref()) => {}
                Ok(_) => {
                    return Err(ObjectStorageError::Custom(format!(
                        "bucket has {key}: PostgreSQL pairing or offline migration; complete export before object-store startup (P_ALLOW_PAIRED_BUCKET=<pairing-id> overrides pairing only)"
                    )));
                }
                Err(ObjectStorageError::NoSuchKey(_)) => {}
                Err(ObjectStorageError::IoError(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                }
                Err(e) => {
                    return Err(ObjectStorageError::Custom(format!(
                        "cannot probe migration marker {key}: {e}; retry after restoring bucket access"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Raw inventory for offline document migration; retains keys, never bodies.
    async fn metadata_inventory(
        &self,
    ) -> Result<Vec<(String, chrono::DateTime<chrono::Utc>)>, ObjectStorageError> {
        let mut pending = vec![None];
        let mut keys = Vec::new();
        use futures::{StreamExt, TryStreamExt};
        while !pending.is_empty() {
            let round = std::mem::take(&mut pending);
            let listings: Vec<_> = futures::stream::iter(round)
                .map(|prefix| async move {
                    let listing = self.list_with_delimiter(prefix.clone()).await?;
                    let mut children = Vec::new();
                    let mut found = Vec::new();
                    for prefix in listing.common_prefixes {
                        if prefix.parts().any(|c| {
                            c.as_ref().starts_with("hour=") || c.as_ref().starts_with("minute=")
                        }) {
                            continue;
                        }
                        if prefix.filename().is_some_and(|p| p.starts_with('.')) {
                            found.extend(self.metadata_hidden_prefix(prefix).await?);
                        } else {
                            children.push(Some(prefix));
                        }
                    }
                    for object in listing.objects.into_iter().filter(|o| {
                        !o.location.as_ref().ends_with(".parquet")
                            && !is_delimiter_listing_marker(prefix.as_ref(), o)
                    }) {
                        found.push((
                            decode_metadata_key(object.location.as_ref())?,
                            object.last_modified,
                        ));
                    }
                    Ok::<_, ObjectStorageError>((children, found))
                })
                .buffer_unordered(16)
                .try_collect()
                .await?;
            for (children, found) in listings {
                pending.extend(children);
                keys.extend(found);
            }
        }
        keys.sort_by(|a, b| a.0.cmp(&b.0));
        keys.dedup_by(|a, b| a.0 == b.0);
        Ok(keys)
    }

    async fn metadata_hidden_prefix(
        &self,
        prefix: object_store::path::Path,
    ) -> Result<Vec<(String, chrono::DateTime<chrono::Utc>)>, ObjectStorageError> {
        let mut pending = vec![prefix];
        let mut keys = Vec::new();
        while let Some(prefix) = pending.pop() {
            let listing = self.list_with_delimiter(Some(prefix.clone())).await?;
            pending.extend(listing.common_prefixes);
            keys.extend(
                listing
                    .objects
                    .into_iter()
                    .filter(|o| !is_delimiter_listing_marker(Some(&prefix), o))
                    .map(|o| {
                        decode_metadata_key(o.location.as_ref()).map(|key| (key, o.last_modified))
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
        Ok(keys)
    }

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

    /// Syncs the staged files of a stream this node has registered. A name
    /// that is not registered is skipped: syncing never creates a stream.
    async fn upload_files_from_staging(
        &self,
        stream_name: &str,
        tenant_id: Option<String>,
    ) -> Result<(), ObjectStorageError> {
        if !PARSEABLE.options.staging_dir().exists() {
            return Ok(());
        }
        let Ok(stream) = PARSEABLE.get_stream(stream_name, &tenant_id) else {
            return Ok(());
        };
        // Uploads need an owned handle to the store, which `self` cannot
        // give; on a running server it is this same store.
        let storage = PARSEABLE.storage().get_object_store();
        sync_staged_stream(storage, stream, tenant_id, &SYNC_LIMITS)
            .await
            .map(|_| ())
    }
}

/// What a stream's sync pass did.
#[derive(Debug, PartialEq, Eq)]
enum StreamSync {
    Synced,
    /// The stream was deleted or replaced while its pass waited for a slot.
    Skipped,
}

/// How the upload phase of a stream's sync pass ended.
enum UploadPhase {
    /// Uploaded and published. Field stats, staging cleanup and the schema
    /// commit are still to do.
    Published {
        upload_context: UploadContext,
        uploaded_files: PublishedFiles,
    },
    /// The stream is being deleted: its staged files were retired and
    /// nothing is left to do.
    Retired,
    /// `stream` is no longer the stream registered under its name.
    Unregistered,
}

/// Syncs the staged files of `stream`, the instance its caller selected, to
/// `storage`.
///
/// Only the upload phase runs in a stream-sync slot. Field stats have their
/// own, much smaller budget, and holding the slot through them would make
/// streams that are waiting to upload wait for other streams' stats.
#[tracing::instrument(
    name = "object_store.upload_files_from_staging",
    skip(storage, stream, limits),
    fields(stream = %stream.stream_name, tenant = ?tenant_id),
    err
)]
async fn sync_staged_stream(
    storage: Arc<dyn ObjectStorage>,
    stream: Arc<Stream>,
    tenant_id: Option<String>,
    limits: &SyncLimits,
) -> Result<StreamSync, ObjectStorageError> {
    let stream_name = stream.stream_name.clone();
    let phase = limits
        .stream_sync(upload_staged_parquet(&storage, stream, &tenant_id, limits))
        .await?;
    let (upload_context, uploaded_files) = match phase {
        UploadPhase::Published {
            upload_context,
            uploaded_files,
        } => (upload_context, uploaded_files),
        UploadPhase::Retired => return Ok(StreamSync::Synced),
        UploadPhase::Unregistered => return Ok(StreamSync::Skipped),
    };

    // Calculate stats after snapshot update so uploads are visible before stats work starts.
    calculate_stats_for_uploaded_files(
        uploaded_files.files(),
        &stream_name,
        &upload_context,
        &tenant_id,
    )
    .await;

    cleanup_uploaded_staged_files(uploaded_files.into_files()).await;

    // Process schema files
    process_schema_files(&upload_context, &stream_name, &tenant_id).await?;

    Ok(StreamSync::Synced)
}

/// Whether `stream` is still the instance registered under its name.
fn is_registered(stream: &Arc<Stream>, tenant_id: &Option<String>) -> bool {
    PARSEABLE
        .get_stream(&stream.stream_name, tenant_id)
        .is_ok_and(|registered| Arc::ptr_eq(&registered, stream))
}

/// The upload phase of a stream's sync pass: uploads its staged Parquet files
/// and publishes them in the snapshot. Runs in a stream-sync slot.
async fn upload_staged_parquet(
    storage: &Arc<dyn ObjectStorage>,
    stream: Arc<Stream>,
    tenant_id: &Option<String>,
    limits: &SyncLimits,
) -> Result<UploadPhase, ObjectStorageError> {
    // The pass may have waited a long time for its slot. A stream deleted in
    // the meantime must not be brought back by its own sync, and a stream
    // created again under the same name is synced by its own pass.
    if !is_registered(&stream, tenant_id) {
        info!(
            "Skipping object_store_sync for stream- {}: it was deleted or replaced while waiting",
            stream.stream_name
        );
        return Ok(UploadPhase::Unregistered);
    }

    let stream_name = stream.stream_name.clone();
    let stream_name = stream_name.as_str();
    info!("Starting object_store_sync for stream- {stream_name}");

    let upload_context = UploadContext::new(stream);
    if PARSEABLE.options.postgres.enabled()
        && PARSEABLE
            .metastore
            .is_stream_deleting(stream_name, tenant_id)
            .await
            .map_err(|e| ObjectStorageError::Custom(e.to_string()))?
    {
        for path in upload_context.stream.parquet_files() {
            let filename = path.file_name().unwrap().to_string_lossy();
            let key = stream_relative_path(
                stream_name,
                &filename,
                &upload_context.custom_partition,
                tenant_id,
            );
            compensate_uploaded_parquet(&**storage, &key, tenant_id).await?;
            remove_uploaded_staged_file(path);
        }
        for path in upload_context.stream.schema_files() {
            remove_uploaded_staged_file(path);
        }
        return Ok(UploadPhase::Retired);
    }

    // Process parquet files concurrently and collect results
    let uploaded_files = process_parquet_files(
        &upload_context,
        stream_name,
        tenant_id.clone(),
        storage.clone(),
        limits,
    )
    .await?;

    // Update snapshot with collected manifest files
    if let Err(e) = update_snapshot_with_manifests(stream_name, &uploaded_files, tenant_id).await {
        if PARSEABLE.options.postgres.enabled()
            && e.http_status() == actix_web::http::StatusCode::CONFLICT
        {
            // The marker can land between upload and manifest publication.
            // Compensate every upload in this batch, including partially
            // published manifests, before retiring its local staging files.
            for file in &uploaded_files {
                let filename = file.file_path.file_name().unwrap().to_string_lossy();
                let key = stream_relative_path(
                    stream_name,
                    &filename,
                    &upload_context.custom_partition,
                    tenant_id,
                );
                match compensate_uploaded_parquet(&**storage, &key, tenant_id).await {
                    Ok(()) | Err(ObjectStorageError::NoSuchKey(_)) => {}
                    Err(cleanup) => {
                        for pending in &uploaded_files {
                            ACTIVE_OBJECT_STORE_SYNC_FILES.remove(&pending.file_path);
                        }
                        return Err(cleanup);
                    }
                }
            }
            cleanup_uploaded_staged_files(uploaded_files).await;
            for path in upload_context.stream.schema_files() {
                remove_uploaded_staged_file(path);
            }
            return Ok(UploadPhase::Retired);
        }
        return Err(e);
    }

    Ok(UploadPhase::Published {
        upload_context,
        uploaded_files: PublishedFiles::new(uploaded_files),
    })
}

// Data-only compensation for an upload rejected by the metastore deletion guard.
async fn compensate_uploaded_parquet(
    storage: &(impl ObjectStorage + ?Sized),
    key: &str,
    tenant: &Option<String>,
) -> Result<(), ObjectStorageError> {
    if !key.ends_with(".parquet") {
        return Err(ObjectStorageError::Custom(
            "upload compensation requires parquet key".into(),
        ));
    }
    match storage.delete_object(RelativePath::new(key), tenant).await {
        Ok(()) | Err(ObjectStorageError::NoSuchKey(_)) => Ok(()),
        Err(ObjectStorageError::IoError(e)) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

/// Processes parquet files concurrently and returns stats status and manifest files
#[tracing::instrument(
    name = "object_store.process_parquet_files",
    skip(upload_context, object_store, limits),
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
    object_store: Arc<dyn ObjectStorage>,
    limits: &SyncLimits,
) -> Result<Vec<UploadedParquetFile>, ObjectStorageError> {
    retry_pending_staged_file_cleanup();

    let upload_slots = limits.upload_slots_for(object_store.upload_buffering());
    let mut join_set = JoinSet::new();

    // collect all parquet files to upload
    let parquet_files = upload_context.stream.parquet_files();
    let claims: Vec<QueuedUpload> = if parquet_files.len() >= 64 {
        parquet_files
            .into_par_iter()
            .filter_map(claim_staged_file_for_upload)
            .collect()
    } else {
        parquet_files
            .into_iter()
            .filter_map(claim_staged_file_for_upload)
            .collect()
    };

    let postgres = PARSEABLE.options.postgres.enabled();
    let retirement_paths: Vec<PathBuf> = if postgres {
        claims
            .iter()
            .map(|claim| claim.path().to_path_buf())
            .collect()
    } else {
        Vec::new()
    };

    let mut total_size: u64 = 0;
    let mut min_dt: Option<chrono::DateTime<Utc>> = None;
    let mut max_dt: Option<chrono::DateTime<Utc>> = None;
    for path in claims.iter().map(QueuedUpload::path) {
        if let Ok(meta) = path.metadata() {
            total_size = total_size.saturating_add(meta.len());
        }
        if let Ok(dt) = extract_datetime_from_parquet_path_regex(path) {
            min_dt = Some(min_dt.map_or(dt, |cur| cur.min(dt)));
            max_dt = Some(max_dt.map_or(dt, |cur| cur.max(dt)));
        }
    }
    let span = tracing::Span::current();
    span.record("parquet_count", claims.len());
    span.record("total_size_bytes", total_size);
    if let Some(dt) = min_dt {
        span.record("smallest_date", tracing::field::display(dt));
    }
    if let Some(dt) = max_dt {
        span.record("largest_date", tracing::field::display(dt));
    }
    // Spawn upload tasks for each parquet file
    for claim in claims {
        spawn_parquet_upload_task(
            &mut join_set,
            upload_slots.clone(),
            object_store.clone(),
            upload_context,
            stream_name,
            claim,
            tenant_id.clone(),
        )
        .await;
    }

    // Collect results from all upload tasks
    let result = collect_upload_results(join_set, postgres).await;
    if result.is_err() && postgres {
        // All tasks have settled, so no successful sibling upload can publish
        // after compensation. Keep staging retryable if deletion is unconfirmed.
        for path in &retirement_paths {
            ACTIVE_OBJECT_STORE_SYNC_FILES.remove(path);
        }
        if PARSEABLE
            .metastore
            .is_stream_deleting(stream_name, &tenant_id)
            .await
            .is_ok_and(|pending| pending)
        {
            for path in retirement_paths {
                let filename = path.file_name().unwrap().to_string_lossy();
                let key = stream_relative_path(
                    stream_name,
                    &filename,
                    &upload_context.custom_partition,
                    &tenant_id,
                );
                compensate_uploaded_parquet(object_store.as_ref(), &key, &tenant_id).await?;
                remove_uploaded_staged_file(path);
            }
            for path in upload_context.stream.schema_files() {
                remove_uploaded_staged_file(path);
            }
            return Ok(Vec::new());
        }
    }
    result
}

/// Spawns an individual parquet file upload task
async fn spawn_parquet_upload_task(
    join_set: &mut JoinSet<Result<UploadResult, (PathBuf, ObjectStorageError)>>,
    upload_slots: UploadSlots,
    store: Arc<dyn ObjectStorage>,
    upload_context: &UploadContext,
    stream_name: &str,
    claim: QueuedUpload,
    tenant_id: Option<String>,
) {
    let filename = claim
        .path()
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
        upload_slots.upload(claim, move |path| async move {
            upload_single_parquet_file(store, path, stream_relative_path, stream_name, tenant_id)
                .await
        }),
        handle,
    );
}

/// Collects results from all upload tasks
async fn collect_upload_results(
    mut join_set: JoinSet<Result<UploadResult, (PathBuf, ObjectStorageError)>>,
    drain_on_error: bool,
) -> Result<Vec<UploadedParquetFile>, ObjectStorageError> {
    let mut uploaded_files = Vec::new();
    let mut failure = None;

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
                if !drain_on_error {
                    return Err(e);
                }
                if failure.is_none() {
                    failure = Some(e);
                }
            }
            Err(e) => {
                error!("Task panicked: {e}");
                let error = ObjectStorageError::UnhandledError(Box::new(e));
                if !drain_on_error {
                    return Err(error);
                }
                if failure.is_none() {
                    failure = Some(error);
                }
            }
        }
    }

    match failure {
        Some(error) => Err(error),
        None => Ok(uploaded_files),
    }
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

/// Bounds concurrent post-upload field stats tasks across streams so burst flushes
/// cannot launch unbounded simultaneous 32K-row Parquet decoders and spike RSS.
static FIELD_STATS_CONCURRENCY_SEMAPHORE: std::sync::LazyLock<Arc<tokio::sync::Semaphore>> =
    std::sync::LazyLock::new(|| {
        let permits = std::thread::available_parallelism()
            .map(|n| (n.get() / 2).clamp(2, 8))
            .unwrap_or(4);
        Arc::new(tokio::sync::Semaphore::new(permits))
    });

async fn calculate_stats_for_uploaded_files(
    uploaded_files: &[UploadedParquetFile],
    stream_name: &str,
    upload_context: &UploadContext,
    tenant_id: &Option<String>,
) {
    if !PARSEABLE.options.collect_dataset_stats {
        return;
    }

    let mut join_set = JoinSet::new();
    let handle = FLUSH_AND_CONVERT_RUNTIME.handle();

    for uploaded_file in uploaded_files {
        let stream_name = stream_name.to_string();
        let path = uploaded_file.file_path.clone();
        let schema = upload_context.schema.clone();
        let tenant_id = tenant_id.clone();
        let semaphore = FIELD_STATS_CONCURRENCY_SEMAPHORE.clone();

        join_set.spawn_on(
            async move {
                let _permit = semaphore
                    .acquire_owned()
                    .await
                    .expect("field stats concurrency semaphore is never closed");
                calculate_stats_if_enabled(&stream_name, &path, &schema, tenant_id).await;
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
    catalog::manifest::evict_parquet_metadata(&path);
    crate::storage::field_stats::evict_staged_field_stats(&path);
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
fn retry_pending_staged_file_cleanup() {
    let pending: Vec<_> = UPLOADED_STAGED_FILES_PENDING_CLEANUP
        .iter()
        .map(|entry| entry.key().clone())
        .collect();
    if pending.len() >= 64 {
        pending
            .into_par_iter()
            .for_each(remove_uploaded_staged_file);
    } else {
        pending.into_iter().for_each(remove_uploaded_staged_file);
    }
}

async fn cleanup_uploaded_staged_files(uploaded_files: Vec<UploadedParquetFile>) {
    if uploaded_files.len() >= 64 {
        uploaded_files
            .into_par_iter()
            .map(|uploaded_parquet_file| uploaded_parquet_file.file_path)
            .for_each(remove_uploaded_staged_file);
    } else {
        uploaded_files
            .into_iter()
            .map(|uploaded_parquet_file| uploaded_parquet_file.file_path)
            .for_each(remove_uploaded_staged_file);
    }

    // Use monotonic time so cleanup is immune to system clock adjustments.
    expire_stale_upload_claims(Instant::now());
}

/// Processes schema files
async fn process_schema_files(
    upload_context: &UploadContext,
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<(), ObjectStorageError> {
    process_schema_files_with(&upload_context.stream, |schema| {
        commit_schema_to_storage(stream_name, schema, tenant_id)
    })
    .await
}

async fn process_schema_files_with<F, Fut>(
    stream: &Stream,
    commit: F,
) -> Result<(), ObjectStorageError>
where
    F: Fn(Schema) -> Fut,
    Fut: std::future::Future<Output = Result<(), ObjectStorageError>>,
{
    for path in stream.schema_files() {
        let file = File::open(&path)?;
        let schema: Schema = serde_json::from_reader(file)?;
        commit(schema).await?;

        if let Err(e) = remove_file(path) {
            warn!("Failed to remove staged file: {e}");
        }
    }
    Ok(())
}

/// Builds the stream relative path for a file
pub(crate) fn stream_relative_path(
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

/// Builds the path of a stream's parquet data directory, or of a partition
/// directory inside it such as `date=…` or `hour=…`. A tenant other than the
/// default keeps its data under `{tenant}/`, as [`stream_relative_path`]
/// uploads it. Stream metadata and manifests use their own path helpers.
pub(crate) fn stream_data_path(
    stream_name: &str,
    partitions: &[&str],
    tenant_id: &Option<String>,
) -> RelativePathBuf {
    let tenant = tenant_id
        .as_deref()
        .filter(|tenant| *tenant != DEFAULT_TENANT);
    RelativePathBuf::from_iter(
        tenant
            .into_iter()
            .chain([stream_name])
            .chain(partitions.iter().copied()),
    )
}

/// The listing prefix for the children of [`stream_data_path`]: the object
/// store path to list, and its encoded form with a trailing `/`. Object store
/// paths percent-encode characters such as non-ASCII letters, so listed
/// children must be stripped of the encoded prefix, not of the raw path.
pub(crate) fn stream_data_listing_prefix(
    stream_name: &str,
    partitions: &[&str],
    tenant_id: &Option<String>,
) -> (object_store::path::Path, String) {
    let path = object_store::path::Path::from(
        stream_data_path(stream_name, partitions, tenant_id).as_str(),
    );
    let prefix = format!("{path}/");
    (path, prefix)
}

/// Single-pass check for whether a stream's staging directory contains any
/// `.parquet` or `.schema` files without opening Parquet footers or scanning
/// the directory twice.
fn has_staged_upload_files(data_path: &Path) -> bool {
    let Ok(dir) = std::fs::read_dir(data_path) else {
        return false;
    };
    for entry in dir.flatten() {
        if entry.file_type().is_ok_and(|ft| ft.is_dir()) {
            continue;
        }
        let file_name = entry.file_name();
        if Path::new(&file_name)
            .extension()
            .is_some_and(|ext| ext == "parquet")
            || file_name
                .to_str()
                .is_some_and(|name| name.ends_with(".schema"))
        {
            return true;
        }
    }
    false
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
            // The pass syncs this instance and no other. A stream that is
            // deleted before its turn comes is skipped, never created again.
            let Ok(stream) = PARSEABLE.get_stream(&stream_name, &tenant_id) else {
                continue;
            };
            if !has_staged_upload_files(&stream.data_path) {
                continue;
            }
            let object_store = object_store.clone();
            let id = tenant_id.clone();
            let span = info_span!("stream_upload", stream_name = %stream_name);
            joinset.spawn_on(
                async move {
                    let start = Instant::now();
                    let result = sync_staged_stream(object_store, stream, id, &SYNC_LIMITS).await;
                    match &result {
                        Err(e) => {
                            error!(
                                "Failed to upload files from staging for stream {stream_name}: {e}"
                            );
                        }
                        Ok(StreamSync::Synced) => info!(
                            "Completed object_store_sync for stream- {stream_name} in {} ms",
                            start.elapsed().as_millis()
                        ),
                        Ok(StreamSync::Skipped) => {}
                    }
                    result.map(|_| ())
                }
                .instrument(span),
                handle,
            );
        }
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

    let new_schema = Schema::try_merge(vec![
        schema,
        serde_json::from_slice::<Schema>(&stream_schema)?,
    ])
    .map_err(|e| ObjectStorageError::Custom(e.to_string()))?;

    let stream = PARSEABLE.get_stream(stream_name, tenant_id).ok();
    persist_schema_and_update_memory(stream.as_deref(), &new_schema, async {
        PARSEABLE
            .metastore
            .put_schema(new_schema.clone(), stream_name, tenant_id)
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))
    })
    .await
}

/// Update memory only after a successful upload, including schemas recovered
/// from staging after a crash. A failed upload leaves the staged file
/// retryable. A failed memory merge does not: the schema is already stored,
/// and a conflict would fail identically on every retry, so it is logged like
/// the per-query merge this replaces.
async fn persist_schema_and_update_memory(
    stream: Option<&Stream>,
    schema: &Schema,
    persist: impl std::future::Future<Output = Result<(), ObjectStorageError>>,
) -> Result<(), ObjectStorageError> {
    persist.await?;
    if let Some(stream) = stream
        && let Err(e) = crate::event::commit_schema_to_metadata(&stream.metadata, schema)
    {
        warn!(
            stream = stream.stream_name,
            "Stored staged schema but could not merge it into memory: {e}"
        );
    }
    Ok(())
}

#[inline(always)]
pub fn to_bytes(any: &(impl ?Sized + serde::Serialize)) -> Bytes {
    serde_json::to_vec(any)
        .map(|any| any.into())
        .expect("serialize cannot fail")
}

fn has_stream_metadata(objects: &[ObjectMeta]) -> bool {
    objects.iter().any(|object| {
        object
            .location
            .filename()
            .is_some_and(|name| name.ends_with("stream.json"))
    })
}

/// Count a stream-metadata listing in the per-tenant usage counters, as the
/// `get_objects` listing it replaces on the query path did.
pub(crate) fn record_metadata_listing(files_scanned: usize, tenant_id: &Option<String>) {
    let date = Utc::now().date_naive().to_string();
    let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
    crate::metrics::increment_files_scanned_in_object_store_calls_by_date(
        "LIST",
        files_scanned as u64,
        &date,
        tenant,
    );
    crate::metrics::increment_object_store_calls_by_date("LIST", &date, tenant);
}

fn stream_metadata_prefix(
    stream_name: &str,
    tenant_id: &Option<String>,
) -> object_store::path::Path {
    object_store::path::Path::from_iter([
        tenant_id
            .as_deref()
            .filter(|t| !t.is_empty() && *t != crate::parseable::DEFAULT_TENANT)
            .unwrap_or(""),
        stream_name,
        STREAM_ROOT_DIRECTORY,
    ])
}

pub fn schema_path(stream_name: &str, tenant_id: &Option<String>) -> RelativePathBuf {
    let tenant = tenant_id
        .as_deref()
        .filter(|t| !t.is_empty() && *t != crate::parseable::DEFAULT_TENANT)
        .unwrap_or("");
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
    let tenant = tenant_id
        .as_deref()
        .filter(|t| !t.is_empty() && *t != crate::parseable::DEFAULT_TENANT)
        .unwrap_or("");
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
    let tenant = tenant_id
        .as_deref()
        .filter(|t| !t.is_empty() && *t != crate::parseable::DEFAULT_TENANT)
        .unwrap_or("");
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
    let tenant = tenant_id
        .as_deref()
        .filter(|t| !t.is_empty() && *t != crate::parseable::DEFAULT_TENANT)
        .unwrap_or("");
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
    let root = tenant_id
        .as_deref()
        .filter(|t| !t.is_empty() && *t != crate::parseable::DEFAULT_TENANT)
        .unwrap_or("");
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
    if let Some(tenant_id) = tenant_id
        .as_ref()
        .filter(|t| !t.is_empty() && t.as_str() != crate::parseable::DEFAULT_TENANT)
    {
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
    let root = tenant_id
        .as_deref()
        .filter(|t| !t.is_empty() && *t != crate::parseable::DEFAULT_TENANT)
        .unwrap_or("");
    RelativePathBuf::from_iter([
        root,
        SETTINGS_ROOT_DIRECTORY,
        TARGETS_ROOT_DIRECTORY,
        &format!("{target_id}.json"),
    ])
}

/// Constructs the path for storing outbound HTTP policy JSON files
/// Extracts only immediate child directory names beneath `prefix` from
/// `ListResult::common_prefixes`, never leaking ancestor path segments.
pub(crate) fn immediate_child_dirs(
    prefix: &object_store::path::Path,
    common_prefixes: &[object_store::path::Path],
) -> Vec<String> {
    let prefix_parts: Vec<_> = prefix.parts().collect();
    let mut seen = HashSet::new();
    let mut dirs = Vec::new();
    for path in common_prefixes {
        let mut parts = path.parts();
        if !prefix_parts
            .iter()
            .all(|expected| parts.next().as_ref() == Some(expected))
        {
            continue;
        }
        if let Some(child) = parts.next() {
            let name = child.as_ref().to_string();
            if !name.is_empty() && seen.insert(name.clone()) {
                dirs.push(name);
            }
        }
    }
    dirs
}

/// Extracts immediate `.parquet` leaf filenames directly beneath `prefix` from
/// `ListResult::objects`.
pub(crate) fn immediate_parquet_files(
    prefix: &object_store::path::Path,
    objects: &[object_store::ObjectMeta],
) -> Vec<String> {
    let prefix_parts: Vec<_> = prefix.parts().collect();
    let mut seen = HashSet::new();
    let mut files = Vec::new();
    for obj in objects {
        let mut parts = obj.location.parts();
        if !prefix_parts
            .iter()
            .all(|expected| parts.next().as_ref() == Some(expected))
        {
            continue;
        }
        if let Some(file) = parts.next()
            && parts.next().is_none()
        {
            let name = file.as_ref();
            if name.ends_with(".parquet") && seen.insert(name.to_owned()) {
                files.push(name.to_owned());
            }
        }
    }
    files
}

/// Format: "<tenant>/settings/outbound_http_policy.json"
#[inline(always)]
pub fn outbound_http_policy_json_path(tenant_id: &Option<String>) -> RelativePathBuf {
    let root = tenant_id
        .as_deref()
        .filter(|t| !t.is_empty() && *t != crate::parseable::DEFAULT_TENANT)
        .unwrap_or("");
    RelativePathBuf::from_iter([root, SETTINGS_ROOT_DIRECTORY, "outbound_http_policy.json"])
}

/// Constructs the path for storing alert state JSON files
/// Format: ".alerts/alert_state_{alert_id}.json"
#[inline(always)]
pub fn alert_state_json_path(alert_id: Ulid, tenant_id: &Option<String>) -> RelativePathBuf {
    let root = tenant_id
        .as_deref()
        .filter(|t| !t.is_empty() && *t != crate::parseable::DEFAULT_TENANT)
        .unwrap_or("");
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
    if let Some(tenant) = tenant_id
        .as_ref()
        .filter(|t| !t.is_empty() && t.as_str() != crate::parseable::DEFAULT_TENANT)
    {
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
mod stream_data_path_tests {
    use super::{stream_data_listing_prefix, stream_data_path, stream_relative_path};
    use crate::parseable::DEFAULT_TENANT;

    #[test]
    fn default_tenant_data_is_at_the_root() {
        // `Some("")` is what some metastore callers pass for the default tenant.
        for tenant in [None, Some(DEFAULT_TENANT.to_owned()), Some(String::new())] {
            assert_eq!(stream_data_path("app", &[], &tenant).as_str(), "app");
            assert_eq!(
                stream_data_path("app", &["date=2026-01-02"], &tenant).as_str(),
                "app/date=2026-01-02"
            );
        }
    }

    #[test]
    fn other_tenants_data_is_under_the_tenant() {
        let tenant = Some("acme".to_owned());
        assert_eq!(stream_data_path("app", &[], &tenant).as_str(), "acme/app");
        assert_eq!(
            stream_data_path("app", &["date=2026-01-02", "hour=03"], &tenant).as_str(),
            "acme/app/date=2026-01-02/hour=03"
        );
    }

    #[test]
    fn listed_children_strip_to_their_names_for_any_stream_name() {
        // Uploads and listings go through `object_store::path::Path`, which
        // percent-encodes non-ASCII stream names such as `café`.
        for (stream, tenant, stored) in [
            ("app", None, "app/"),
            ("app", Some("acme".to_owned()), "acme/app/"),
            ("café", None, "caf%C3%A9/"),
            ("café", Some("acme".to_owned()), "acme/caf%C3%A9/"),
        ] {
            let (path, prefix) = stream_data_listing_prefix(stream, &[], &tenant);
            assert_eq!(prefix, stored);
            assert_eq!(format!("{path}/"), stored);
            let uploaded = stream_relative_path(
                stream,
                "date=2026-01-02.hour=03.minute=04.host.data.parquet",
                &None,
                &tenant,
            );
            // A delimited listing returns the directory under the prefix.
            let listed = object_store::path::Path::from(uploaded.as_str())
                .parts()
                .take(path.parts().count() + 1)
                .collect::<object_store::path::Path>();
            assert_eq!(
                listed.as_ref().strip_prefix(&prefix),
                Some("date=2026-01-02"),
                "{listed} under {prefix}"
            );
        }
    }

    #[test]
    fn matches_where_parquet_files_are_uploaded() {
        let filename = "date=2026-01-02.hour=03.minute=04.host.data.parquet";
        for tenant in [
            None,
            Some(DEFAULT_TENANT.to_owned()),
            Some("acme".to_owned()),
        ] {
            let file = stream_relative_path("app", filename, &None, &tenant);
            let date_dir = stream_data_path("app", &["date=2026-01-02"], &tenant);
            assert!(
                file.starts_with(&format!("{date_dir}/")),
                "{file} is not under {date_dir}"
            );
        }
    }
}

#[cfg(test)]
mod sync_limit_tests {
    use super::*;
    use crate::storage::s3::MAX_MULTIPART_PARTS;
    use crate::{cli::Options, metadata::LogStreamMetadata, storage::LocalFS};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Counts how many pieces of work are running, and the most that ever
    /// ran at once.
    #[derive(Default)]
    struct InFlight {
        now: AtomicUsize,
        peak: AtomicUsize,
    }

    struct Running(Arc<InFlight>);

    impl InFlight {
        fn enter(self: &Arc<Self>) -> Running {
            let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(now, Ordering::SeqCst);
            Running(self.clone())
        }
    }

    impl Drop for Running {
        fn drop(&mut self) {
            self.0.now.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// A claim on a file name that only the calling test uses.
    fn claim() -> QueuedUpload {
        let path = std::env::temp_dir().join(format!("sync-limit-test-{}.parquet", Ulid::new()));
        claim_staged_file_for_upload(path).expect("a new path is not claimed")
    }

    fn claim_on(path: &Path) -> Option<UploadClaim> {
        ACTIVE_OBJECT_STORE_SYNC_FILES.get(path).map(|claim| *claim)
    }

    /// What the code handling an upload's result does with its claim.
    fn release(path: &Path) {
        ACTIVE_OBJECT_STORE_SYNC_FILES.remove(path);
    }

    /// Lets every spawned task run until it has to wait for something.
    async fn settle() {
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
    }

    fn fail_upload() {
        panic!("upload failed");
    }

    /// A stream that stages under `staging`, as the server would create it.
    fn staged_stream(staging: &Path, name: &str) -> Arc<Stream> {
        let options = Options {
            local_staging_path: staging.to_path_buf(),
            ..Options::default()
        };
        Stream::new(
            Arc::new(options),
            name,
            LogStreamMetadata::default(),
            None,
            &None,
        )
    }

    fn new_stream_name() -> String {
        format!("synclimit{}", Ulid::new()).to_lowercase()
    }

    /// Stages a Parquet file that the uploader accepts.
    fn stage_parquet(stream: &Stream, minute: usize) -> PathBuf {
        use arrow_array::{Int64Array, RecordBatch};
        use arrow_schema::{DataType, Field};

        std::fs::create_dir_all(&stream.data_path).unwrap();
        let path = stream.data_path.join(format!(
            "date=2026-01-01.hour=00.minute={minute:02}.host.data.parquet"
        ));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(File::create(&path).unwrap(), schema, None)
                .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        path
    }

    fn parquet_files_under(directory: &Path) -> usize {
        let Ok(entries) = std::fs::read_dir(directory) else {
            return 0;
        };
        entries
            .flatten()
            .map(|entry| {
                let path = entry.path();
                if path.is_dir() {
                    parquet_files_under(&path)
                } else {
                    usize::from(path.extension().is_some_and(|ext| ext == "parquet"))
                }
            })
            .sum()
    }

    fn register(stream: &Arc<Stream>) {
        PARSEABLE
            .streams
            .write()
            .unwrap()
            .entry(DEFAULT_TENANT.to_owned())
            .or_default()
            .insert(stream.stream_name.clone(), stream.clone());
    }

    /// Many streams with several staged files each, synced the way
    /// `sync_staged_stream` and `process_parquet_files` sync them: one task
    /// per stream in a stream-sync slot, one task per file in the upload slots.
    #[tokio::test]
    async fn stream_syncs_and_uploads_never_exceed_their_process_wide_caps() {
        const STREAMS: usize = 8;
        const FILES_PER_STREAM: usize = 6;
        const MAX_STREAM_SYNCS: usize = 3;
        const MAX_UPLOADS: usize = 2;

        let limits = SyncLimits::new(MAX_STREAM_SYNCS, MAX_UPLOADS);
        let syncing = Arc::new(InFlight::default());
        let uploading = Arc::new(InFlight::default());
        let uploaded = Arc::new(AtomicUsize::new(0));

        let mut passes = JoinSet::new();
        for _ in 0..STREAMS {
            let limits = limits.clone();
            let syncing = syncing.clone();
            let uploading = uploading.clone();
            let uploaded = uploaded.clone();
            passes.spawn(async move {
                limits
                    .stream_sync(async {
                        let _syncing = syncing.enter();
                        let upload_slots = limits.upload_slots();
                        let mut files = JoinSet::new();
                        for _ in 0..FILES_PER_STREAM {
                            let uploading = uploading.clone();
                            let uploaded = uploaded.clone();
                            files.spawn(upload_slots.clone().upload(
                                claim(),
                                move |path| async move {
                                    let _uploading = uploading.enter();
                                    tokio::time::sleep(Duration::from_millis(2)).await;
                                    uploaded.fetch_add(1, Ordering::SeqCst);
                                    release(&path);
                                },
                            ));
                        }
                        while let Some(file) = files.join_next().await {
                            file.unwrap();
                        }
                    })
                    .await
            });
        }
        tokio::time::timeout(Duration::from_secs(60), async {
            while let Some(pass) = passes.join_next().await {
                pass.unwrap();
            }
        })
        .await
        .expect("the sync passes must not deadlock");

        assert_eq!(
            uploaded.load(Ordering::SeqCst),
            STREAMS * FILES_PER_STREAM,
            "every file is uploaded"
        );
        // Each cap is reached, so the work did overlap, and never exceeded.
        assert_eq!(syncing.peak.load(Ordering::SeqCst), MAX_STREAM_SYNCS);
        assert_eq!(uploading.peak.load(Ordering::SeqCst), MAX_UPLOADS);
        // Every permit is back.
        assert_eq!(limits.stream_syncs.available_permits(), MAX_STREAM_SYNCS);
        assert_eq!(limits.uploads.available_permits(), MAX_UPLOADS);
    }

    /// Both streams get their slots from `upload_slots`, as in production.
    /// If a stream had more slots of its own than the process has in total,
    /// the backlogged stream would queue its other eighteen files for the
    /// process-wide slots ahead of the other stream's file.
    #[tokio::test]
    async fn backlogged_stream_does_not_hold_up_another_streams_upload() {
        const BACKLOG: usize = 20;
        const MAX_UPLOADS: usize = 2;

        let limits = SyncLimits::new(4, MAX_UPLOADS);
        let backlogged = limits.upload_slots();
        let other = limits.upload_slots();
        // An upload of the backlogged stream ends when the test lets it.
        let finish = Arc::new(Semaphore::new(0));
        let order = Arc::new(Mutex::new(Vec::new()));

        let mut uploads = JoinSet::new();
        for _ in 0..BACKLOG {
            let finish = finish.clone();
            let order = order.clone();
            uploads.spawn(backlogged.clone().upload(claim(), move |path| async move {
                finish.acquire().await.unwrap().forget();
                order.lock().unwrap().push("backlogged");
                release(&path);
            }));
        }
        settle().await;
        assert_eq!(limits.uploads.available_permits(), 0);

        let late = order.clone();
        uploads.spawn(other.upload(claim(), move |path| async move {
            late.lock().unwrap().push("other");
            release(&path);
        }));
        settle().await;
        finish.add_permits(BACKLOG);
        while let Some(upload) = uploads.join_next().await {
            upload.unwrap();
        }

        let order = order.lock().unwrap();
        assert_eq!(order.len(), BACKLOG + 1);
        let position = order.iter().position(|stream| *stream == "other").unwrap();
        // Only the uploads that were running when the other file arrived
        // may finish before it.
        assert!(position <= MAX_UPLOADS, "uploaded at position {position}");
    }

    #[test]
    fn unset_limits_use_the_defaults_and_huge_limits_are_clamped() {
        let limits = SyncLimits::new(0, 0);
        assert_eq!(
            limits.stream_syncs.available_permits(),
            DEFAULT_MAX_CONCURRENT_STREAM_SYNCS
        );
        assert_eq!(
            limits.uploads.available_permits(),
            DEFAULT_MAX_CONCURRENT_OBJECT_STORE_UPLOADS
        );

        let limits = SyncLimits::new(usize::MAX, usize::MAX);
        assert_eq!(
            limits.stream_syncs.available_permits(),
            Semaphore::MAX_PERMITS
        );
        assert_eq!(limits.uploads.available_permits(), Semaphore::MAX_PERMITS);
    }

    #[test]
    fn a_stream_gets_as_many_upload_slots_as_the_process() {
        for max_uploads in [1, 7, 100, 250] {
            let limits = SyncLimits::new(1, max_uploads);
            let slots = limits.upload_slots();
            assert_eq!(slots.stream.available_permits(), max_uploads);
            assert_eq!(slots.process.available_permits(), max_uploads);
        }
    }

    #[tokio::test]
    async fn aborted_and_panicked_work_returns_its_permits_and_queued_claims() {
        let limits = SyncLimits::new(1, 1);
        let slots = limits.upload_slots();
        let queued = claim();
        let queued_path = queued.path().to_path_buf();

        let mut work = JoinSet::new();
        work.spawn(slots.clone().upload(claim(), |path| async move {
            release(&path);
            std::future::pending::<()>().await
        }));
        work.spawn(slots.clone().upload(queued, |path| async move {
            release(&path);
        }));
        for _ in 0..2 {
            let limits = limits.clone();
            work.spawn(async move { limits.stream_sync(std::future::pending::<()>()).await });
        }
        settle().await;
        assert_eq!(limits.uploads.available_permits(), 0);
        assert_eq!(limits.stream_syncs.available_permits(), 0);
        assert_eq!(claim_on(&queued_path), Some(UploadClaim::Queued));

        // What dropping a pass does to its tasks.
        work.shutdown().await;
        assert_eq!(limits.uploads.available_permits(), 1);
        assert_eq!(limits.stream_syncs.available_permits(), 1);
        assert_eq!(slots.stream.available_permits(), 1);
        assert_eq!(claim_on(&queued_path), None);

        let panicked = tokio::spawn(slots.clone().upload(claim(), |path| async move {
            release(&path);
            fail_upload();
        }))
        .await
        .unwrap_err();
        assert!(panicked.is_panic());
        assert_eq!(limits.uploads.available_permits(), 1);
        assert_eq!(slots.stream.available_permits(), 1);
    }

    /// A file can wait for an upload slot for longer than a leaked claim is
    /// kept. Its claim has to outlast that wait, or a pass running at the
    /// same time (shutdown sync does) uploads the file a second time.
    #[tokio::test]
    async fn claim_of_a_queued_file_does_not_expire() {
        let limits = SyncLimits::new(1, 1);
        // Another stream's upload holds the only slot.
        let busy = limits.uploads.clone().acquire_owned().await.unwrap();
        let queued = claim();
        let path = queued.path().to_path_buf();
        let first_pass = tokio::spawn(
            limits
                .upload_slots()
                .upload(queued, |path| async move { path }),
        );
        settle().await;

        // However late another stream's cleanup looks at the claim, it is
        // not stale, and a second pass cannot take the file.
        let much_later = Instant::now() + 10 * STALE_UPLOAD_CLAIM_AGE;
        let waiting = claim_on(&path).expect("the queued file stays claimed");
        assert_eq!(waiting, UploadClaim::Queued);
        assert!(!is_stale_upload_claim(&waiting, much_later));
        expire_stale_upload_claims(Instant::now());
        assert!(claim_staged_file_for_upload(path.clone()).is_none());
        assert!(!first_pass.is_finished());

        // The slot frees up and the upload starts. The claim stays with the
        // first pass, and its age counts from now, not from when it queued.
        let before_start = Instant::now();
        drop(busy);
        assert_eq!(first_pass.await.unwrap(), path);
        let Some(UploadClaim::Started(since)) = claim_on(&path) else {
            panic!("the uploaded file stays claimed until its result is handled");
        };
        assert!(since >= before_start);
        assert!(claim_staged_file_for_upload(path.clone()).is_none());

        // A claim whose pass failed after the upload began is still dropped
        // after five minutes, as before.
        let started = UploadClaim::Started(since);
        assert!(!is_stale_upload_claim(
            &started,
            since + STALE_UPLOAD_CLAIM_AGE - Duration::from_secs(1)
        ));
        assert!(is_stale_upload_claim(
            &started,
            since + STALE_UPLOAD_CLAIM_AGE
        ));

        // A pass dropped before its file's turn releases the claim at once.
        release(&path);
        let requeued = claim_staged_file_for_upload(path.clone()).expect("released above");
        assert_eq!(claim_on(&path), Some(UploadClaim::Queued));
        drop(requeued);
        assert_eq!(claim_on(&path), None);
    }

    /// The production upload path, with real staged files and a real store:
    /// nothing is uploaded while the process-wide slots are taken.
    #[tokio::test]
    async fn staged_files_are_not_uploaded_without_a_process_wide_slot() {
        crate::parseable::install_default_test_parseable();
        let dir = tempfile::tempdir().unwrap();
        let remote = dir.path().join("remote");
        std::fs::create_dir_all(&remote).unwrap();
        let object_store: Arc<dyn ObjectStorage> = Arc::new(LocalFS::new(remote.clone()));
        let stream = staged_stream(&dir.path().join("staging"), &new_stream_name());
        let staged: Vec<PathBuf> = (0..3)
            .map(|minute| stage_parquet(&stream, minute))
            .collect();
        let stream_name = stream.stream_name.clone();
        let upload_context = UploadContext::new(stream.clone());

        let limits = SyncLimits::new(1, 1);
        // Another stream's upload holds the only slot.
        let busy = limits.uploads.clone().acquire_owned().await.unwrap();
        let mut pass = std::pin::pin!(process_parquet_files(
            &upload_context,
            &stream_name,
            None,
            object_store.clone(),
            &limits,
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(300), &mut pass)
                .await
                .is_err(),
            "the pass must wait for an upload slot"
        );
        assert_eq!(parquet_files_under(&remote), 0);
        // The files are claimed while they wait, so a pass running at the
        // same time finds nothing to upload.
        for path in &staged {
            assert_eq!(claim_on(path), Some(UploadClaim::Queued));
        }
        assert!(
            stream
                .parquet_files()
                .into_iter()
                .filter_map(claim_staged_file_for_upload)
                .next()
                .is_none()
        );

        drop(busy);
        let uploaded = pass.await.unwrap();
        assert_eq!(uploaded.len(), staged.len());
        assert_eq!(parquet_files_under(&remote), staged.len());
        assert_eq!(limits.uploads.available_permits(), 1);
        for path in &staged {
            assert!(matches!(claim_on(path), Some(UploadClaim::Started(_))));
            release(path);
        }
    }

    /// The production stream pass: it waits for a stream-sync slot, and when
    /// its turn comes it syncs only the stream instance it was started for.
    #[tokio::test]
    async fn queued_sync_skips_a_stream_deleted_or_replaced_while_it_waited() {
        crate::parseable::install_default_test_parseable();
        let dir = tempfile::tempdir().unwrap();
        let staging = dir.path().join("staging");
        let remote = dir.path().join("remote");
        std::fs::create_dir_all(&remote).unwrap();
        let storage: Arc<dyn ObjectStorage> = Arc::new(LocalFS::new(remote.clone()));
        let limits = SyncLimits::new(1, 1);

        for replaced in [false, true] {
            let name = new_stream_name();
            let stream = staged_stream(&staging, &name);
            let staged = stage_parquet(&stream, 0);
            register(&stream);

            // Another stream's sync holds the only slot.
            let busy = limits.stream_syncs.clone().acquire_owned().await.unwrap();
            let mut pass = std::pin::pin!(sync_staged_stream(
                storage.clone(),
                stream.clone(),
                None,
                &limits
            ));
            assert!(
                tokio::time::timeout(Duration::from_millis(100), &mut pass)
                    .await
                    .is_err(),
                "the pass must wait for a stream-sync slot"
            );

            PARSEABLE.streams.delete(&name, &None);
            let replacement = replaced.then(|| {
                let replacement = staged_stream(&staging, &name);
                register(&replacement);
                replacement
            });

            drop(busy);
            assert_eq!(pass.await.unwrap(), StreamSync::Skipped);
            match &replacement {
                Some(replacement) => assert!(Arc::ptr_eq(
                    &PARSEABLE.get_stream(&name, &None).unwrap(),
                    replacement
                )),
                None => assert!(
                    PARSEABLE.get_stream(&name, &None).is_err(),
                    "the deleted stream must not be created again"
                ),
            }
            assert!(staged.exists());
            assert_eq!(claim_on(&staged), None);
            assert_eq!(parquet_files_under(&remote), 0);
            PARSEABLE.streams.delete(&name, &None);
        }

        // A stream that is still registered is uploaded, and to the store the
        // pass was given, which is what makes the zero counts above mean
        // something. The shared test server holds no descriptor for this
        // stream, so the pass then fails at publication.
        let stream = staged_stream(&staging, &new_stream_name());
        let staged = stage_parquet(&stream, 0);
        register(&stream);
        let unpublished = sync_staged_stream(storage.clone(), stream.clone(), None, &limits).await;
        PARSEABLE.streams.delete(&stream.stream_name, &None);
        assert_eq!(parquet_files_under(&remote), 1);
        assert!(unpublished.is_err());
        assert!(staged.exists());
        release(&staged);

        // With nothing staged, a registered stream's pass completes.
        let stream = staged_stream(&staging, &new_stream_name());
        register(&stream);
        let synced = sync_staged_stream(storage.clone(), stream.clone(), None, &limits).await;
        PARSEABLE.streams.delete(&stream.stream_name, &None);
        assert_eq!(synced.unwrap(), StreamSync::Synced);
        assert_eq!(limits.stream_syncs.available_permits(), 1);
    }

    /// Field stats run between publication and the removal of the staged
    /// file, and can queue for longer than a leaked claim is kept. A pass
    /// running at the same time (shutdown sync does) must not upload a file
    /// that is already in the snapshot.
    #[tokio::test]
    async fn published_file_is_not_uploaded_again_while_it_waits_for_stats() {
        let dir = tempfile::tempdir().unwrap();
        let stream = staged_stream(dir.path(), &new_stream_name());
        let publish = |minute: usize| {
            let staged = stage_parquet(&stream, minute);
            let manifest_file =
                catalog::create_from_parquet_file("remote-key".to_owned(), &staged).unwrap();
            let file_path = claim_staged_file_for_upload(staged.clone())
                .expect("a new file is not claimed")
                .start();
            let published = PublishedFiles::new(vec![UploadedParquetFile {
                file_path,
                manifest_file,
            }]);
            (staged, published)
        };

        // Published, and now waiting for field stats. However late another
        // stream's cleanup looks at the claim it is not stale, and a second
        // pass cannot take the file.
        let (staged, published) = publish(0);
        let claim = claim_on(&staged).expect("the published file stays claimed");
        assert_eq!(claim, UploadClaim::Published);
        assert!(!is_stale_upload_claim(
            &claim,
            Instant::now() + 10 * STALE_UPLOAD_CLAIM_AGE
        ));
        expire_stale_upload_claims(Instant::now());
        assert!(claim_staged_file_for_upload(staged.clone()).is_none());

        // The pass finishes: the staged file and its claim are gone.
        cleanup_uploaded_staged_files(published.into_files()).await;
        assert!(!staged.exists());
        assert_eq!(claim_on(&staged), None);
        assert!(!UPLOADED_STAGED_FILES_PENDING_CLEANUP.contains(&staged));

        // A pass dropped before it removed its file leaves it to the pending
        // cleanup, which keeps it out of upload selection until it has been
        // deleted. Another test's pass may run that cleanup first, so read
        // the pending entry before looking for the file.
        let (staged, published) = publish(1);
        drop(published);
        assert_eq!(claim_on(&staged), None);
        let pending = UPLOADED_STAGED_FILES_PENDING_CLEANUP.contains(&staged);
        assert!(pending || !staged.exists());
        retry_pending_staged_file_cleanup();
        assert!(!staged.exists());
        assert!(!UPLOADED_STAGED_FILES_PENDING_CLEANUP.contains(&staged));
    }

    const KIB: u64 = UPLOAD_MEMORY_PERMIT_BYTES;
    const MIB: u64 = 1024 * 1024;

    fn free_upload_memory(budget: &UploadMemoryBudget) -> u64 {
        budget.permits.available_permits() as u64 * KIB
    }

    #[test]
    fn upload_memory_defaults_to_256_mib_and_ignores_unusable_values() {
        assert_eq!(DEFAULT_MAX_UPLOAD_MEMORY_BYTES, 256 * MIB);
        for unset in [None, Some(""), Some("   ")] {
            assert_eq!(
                parse_max_upload_memory_bytes(unset),
                DEFAULT_MAX_UPLOAD_MEMORY_BYTES
            );
        }
        for unusable in ["0", "-1", "256MiB", "1.5", "lots"] {
            assert_eq!(
                parse_max_upload_memory_bytes(Some(unusable)),
                DEFAULT_MAX_UPLOAD_MEMORY_BYTES,
                "{unusable:?}"
            );
        }
        assert_eq!(parse_max_upload_memory_bytes(Some("1048576")), MIB);
        assert_eq!(
            parse_max_upload_memory_bytes(Some(" 8589934592 ")),
            8 * 1024 * MIB
        );
        // What the process gets when the variable is not set.
        assert_eq!(
            free_upload_memory(&UploadMemoryBudget::new(DEFAULT_MAX_UPLOAD_MEMORY_BYTES)),
            256 * MIB
        );
    }

    #[test]
    fn upload_memory_budget_always_has_a_permit_and_fits_a_semaphore() {
        assert_eq!(UploadMemoryBudget::new(0).capacity, 1);
        assert_eq!(UploadMemoryBudget::new(1).capacity, 1);
        assert_eq!(UploadMemoryBudget::new(KIB + 1).capacity, 2);
        // More than `u32::MAX` bytes, which a permit per byte could not hold.
        assert_eq!(
            UploadMemoryBudget::new(8 * 1024 * MIB).capacity,
            8 * 1024 * 1024
        );
        let largest = UploadMemoryBudget::new(u64::MAX);
        assert!(largest.capacity as usize <= Semaphore::MAX_PERMITS);
        assert_eq!(
            largest.permits.available_permits(),
            largest.capacity as usize
        );
    }

    #[test]
    fn an_upload_buffers_one_part_or_the_whole_file() {
        let parts = UploadBuffering::Parts {
            part_size: 25 * MIB,
            multipart: true,
        };
        assert_eq!(parts.payload_bytes(0), 0);
        // Below the multipart threshold the whole file is one PUT.
        assert_eq!(parts.payload_bytes(MIB), MIB);
        assert_eq!(parts.payload_bytes(25 * MIB), 25 * MIB);
        // From there on it is one part at a time ...
        assert_eq!(parts.payload_bytes(10 * 1024 * MIB), 25 * MIB);
        // ... of the configured size up to 10,000 parts' worth ...
        let largest_at_base = MAX_MULTIPART_PARTS * 25 * MIB;
        assert_eq!(parts.payload_bytes(largest_at_base), 25 * MIB);
        // ... and of the part size the upload raises it to past that, which
        // is what the upload then buffers.
        assert_eq!(parts.payload_bytes(largest_at_base + 1), 25 * MIB + 1);
        let half_tib = 512 * 1024 * MIB;
        assert_eq!(
            parts.payload_bytes(half_tib),
            half_tib.div_ceil(MAX_MULTIPART_PARTS)
        );
        assert!(parts.payload_bytes(half_tib) > 25 * MIB);
        // Matches the part size the S3 backend uploads with.
        for file_size in [25 * MIB, largest_at_base, largest_at_base + 1, half_tib] {
            assert_eq!(
                parts.payload_bytes(file_size),
                crate::storage::s3::multipart_part_size(
                    file_size,
                    25 * MIB,
                    crate::storage::s3::S3_MULTIPART_LIMITS
                )
                .unwrap()
            );
        }
        // No part size is accepted, but none must not divide by zero either.
        let unsized_parts = UploadBuffering::Parts {
            part_size: 0,
            multipart: true,
        };
        assert_eq!(unsized_parts.payload_bytes(0), 0);
        assert_eq!(unsized_parts.payload_bytes(20_000), 2);
        assert_eq!(
            unsized_parts.payload_bytes(u64::MAX),
            u64::MAX.div_ceil(MAX_MULTIPART_PARTS)
        );
        // With multipart off every file is one PUT.
        let single_put = UploadBuffering::Parts {
            part_size: 25 * MIB,
            multipart: false,
        };
        assert_eq!(single_put.payload_bytes(10 * 1024 * MIB), 10 * 1024 * MIB);
        assert_eq!(UploadBuffering::Unbuffered.payload_bytes(u64::MAX), 0);

        // The local filesystem store links or streams, and buffers nothing,
        // so its uploads are not given a payload to reserve.
        let dir = tempfile::tempdir().unwrap();
        let local = LocalFS::new(dir.path().to_path_buf());
        assert_eq!(local.upload_buffering(), UploadBuffering::Unbuffered);
        let limits = SyncLimits::with_upload_memory(1, 1, MIB);
        assert!(
            limits
                .upload_slots_for(local.upload_buffering())
                .payload
                .is_none()
        );
        assert!(limits.upload_slots_for(parts).payload.is_some());
    }

    /// Without the budget a hundred uploads, each holding a 25 MiB part,
    /// would buffer 2.5 GiB at once.
    #[tokio::test]
    async fn concurrent_reservations_never_exceed_the_upload_memory_budget() {
        const UPLOADS: usize = 100;
        const PART: u64 = 25 * MIB;
        const BUDGET: u64 = 64 * MIB;

        let budget = UploadMemoryBudget::new(BUDGET);
        let reserved = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let peak = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let mut uploads = JoinSet::new();
        for _ in 0..UPLOADS {
            let budget = budget.clone();
            let reserved = reserved.clone();
            let peak = peak.clone();
            uploads.spawn(async move {
                let _payload = budget.reserve(PART).await;
                let now = reserved.fetch_add(PART, Ordering::SeqCst) + PART;
                peak.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(1)).await;
                reserved.fetch_sub(PART, Ordering::SeqCst);
            });
        }
        tokio::time::timeout(Duration::from_secs(60), async {
            while let Some(upload) = uploads.join_next().await {
                upload.unwrap();
            }
        })
        .await
        .expect("every reservation is granted in its turn");

        // Two parts fit the budget and a third does not.
        assert_eq!(peak.load(Ordering::SeqCst), 2 * PART);
        assert_eq!(free_upload_memory(&budget), BUDGET);
    }

    /// A part raised past the configured size for a very large file can be
    /// larger than the whole budget. The object stores refuse such an upload
    /// before buffering a part, but its reservation, taken first, must not
    /// wait for ever: it is granted the whole budget once the uploads ahead
    /// of it are done, and the uploads behind it wait until it is released.
    #[tokio::test]
    async fn a_raised_part_larger_than_the_budget_takes_all_of_it() {
        const BUDGET: u64 = 256 * MIB;
        let buffering = UploadBuffering::Parts {
            part_size: 16 * MIB,
            multipart: true,
        };
        let budget = UploadMemoryBudget::new(BUDGET);
        let five_tib = 5 * 1024 * 1024 * MIB;
        let raised = buffering.payload_bytes(five_tib);
        assert_eq!(raised, five_tib.div_ceil(MAX_MULTIPART_PARTS));
        assert!(raised > BUDGET);

        let ahead = budget.reserve(buffering.payload_bytes(64 * MIB)).await;
        assert_eq!(free_upload_memory(&budget), BUDGET - 16 * MIB);
        let large = tokio::spawn({
            let budget = budget.clone();
            async move { budget.reserve(raised).await }
        });
        settle().await;
        assert!(!large.is_finished(), "waits for the upload ahead of it");
        drop(ahead);
        let large = tokio::time::timeout(Duration::from_secs(5), large)
            .await
            .expect("an oversized reservation is granted the whole budget")
            .unwrap();
        assert_eq!(free_upload_memory(&budget), 0);

        let behind = tokio::spawn({
            let budget = budget.clone();
            async move { budget.reserve(16 * MIB).await }
        });
        settle().await;
        assert!(!behind.is_finished(), "nothing buffers beside it");
        drop(large);
        let behind = tokio::time::timeout(Duration::from_secs(5), behind)
            .await
            .expect("the budget is free again")
            .unwrap();
        drop(behind);
        assert_eq!(free_upload_memory(&budget), BUDGET);
    }

    #[tokio::test]
    async fn upload_memory_is_returned_on_drop_error_cancellation_and_panic() {
        let budget = UploadMemoryBudget::new(4 * KIB);

        let held = budget.reserve(3 * KIB).await;
        assert_eq!(free_upload_memory(&budget), KIB);
        drop(held);
        assert_eq!(free_upload_memory(&budget), 4 * KIB);

        // An upload that fails returns what it reserved.
        let failed: Result<(), ObjectStorageError> = async {
            let _payload = budget.reserve(4 * KIB).await;
            Err(ObjectStorageError::Custom("upload failed".into()))
        }
        .await;
        assert!(failed.is_err());
        assert_eq!(free_upload_memory(&budget), 4 * KIB);

        // So does one that is cancelled, whether it was still waiting ...
        let held = budget.reserve(4 * KIB).await;
        let waiting = tokio::spawn({
            let budget = budget.clone();
            async move {
                let _payload = budget.reserve(2 * KIB).await;
                std::future::pending::<()>().await
            }
        });
        settle().await;
        assert!(!waiting.is_finished());
        waiting.abort();
        assert!(waiting.await.unwrap_err().is_cancelled());
        drop(held);
        assert_eq!(free_upload_memory(&budget), 4 * KIB);

        // ... or already uploading.
        let uploading = tokio::spawn({
            let budget = budget.clone();
            async move {
                let _payload = budget.reserve(2 * KIB).await;
                std::future::pending::<()>().await
            }
        });
        settle().await;
        assert_eq!(free_upload_memory(&budget), 2 * KIB);
        uploading.abort();
        assert!(uploading.await.unwrap_err().is_cancelled());
        assert_eq!(free_upload_memory(&budget), 4 * KIB);

        // And one that panics.
        let panicked = tokio::spawn({
            let budget = budget.clone();
            async move {
                let _payload = budget.reserve(KIB).await;
                fail_upload();
            }
        })
        .await
        .unwrap_err();
        assert!(panicked.is_panic());
        assert_eq!(free_upload_memory(&budget), 4 * KIB);
    }

    #[tokio::test]
    async fn reservation_beyond_the_budget_takes_all_of_it_and_an_empty_one_takes_nothing() {
        let budget = UploadMemoryBudget::new(8 * KIB);

        // With multipart off a file can be larger than the whole budget. It
        // must not be left waiting for memory that can never be free.
        let whole = tokio::time::timeout(Duration::from_secs(30), budget.reserve(1024 * MIB))
            .await
            .expect("a reservation is capped at the budget");
        assert_eq!(free_upload_memory(&budget), 0);
        // It then runs alone: not one more byte is buffered beside it.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), budget.reserve(1))
                .await
                .is_err()
        );
        drop(whole);
        assert_eq!(free_upload_memory(&budget), 8 * KIB);

        // An empty file buffers nothing. Any other takes whole permits.
        assert!(budget.reserve(0).await.is_none());
        let byte = budget.reserve(1).await;
        assert_eq!(free_upload_memory(&budget), 7 * KIB);
        drop(byte);
        let more = budget.reserve(KIB + 1).await;
        assert_eq!(free_upload_memory(&budget), 6 * KIB);
        drop(more);
        assert_eq!(free_upload_memory(&budget), 8 * KIB);
    }

    /// Waiting for upload memory takes as long as the uploads ahead do. The
    /// file waits with its claim still queued, which does not expire, so no
    /// other pass can pick the file up and upload it a second time.
    #[tokio::test]
    async fn file_waits_for_upload_memory_with_its_claim_still_queued() {
        let dir = tempfile::tempdir().unwrap();
        // Room for one 3 KiB part at a time.
        let limits = SyncLimits::with_upload_memory(4, 4, 4 * KIB);
        let slots = limits.upload_slots_for(UploadBuffering::Parts {
            part_size: 3 * KIB,
            multipart: true,
        });
        // An upload ends when the test lets it.
        let finish = Arc::new(Semaphore::new(0));
        let mut uploads = JoinSet::new();
        let mut staged = Vec::new();
        for name in ["first.parquet", "second.parquet"] {
            let path = dir.path().join(name);
            std::fs::write(&path, vec![0u8; 8 * 1024]).unwrap();
            let claim = claim_staged_file_for_upload(path.clone()).expect("a new file");
            let finish = finish.clone();
            uploads.spawn(slots.clone().upload(claim, move |path| async move {
                finish.acquire().await.unwrap().forget();
                release(&path);
            }));
            staged.push(path);
        }
        let started = |staged: &[PathBuf]| {
            staged
                .iter()
                .filter(|path| matches!(claim_on(path), Some(UploadClaim::Started(_))))
                .count()
        };
        let queued = |staged: &[PathBuf]| {
            staged
                .iter()
                .filter(|path| claim_on(path) == Some(UploadClaim::Queued))
                .count()
        };
        settle().await;

        // Both files have their upload slots. Only one has the memory, and
        // only that one has begun: what is left of the budget, which the
        // semaphore may already have set aside for the file that waits, is
        // not enough for a second part.
        assert_eq!(limits.uploads.available_permits(), 2);
        assert!(free_upload_memory(&limits.upload_memory) < 3 * KIB);
        assert_eq!((started(&staged), queued(&staged)), (1, 1));
        let waiting = staged
            .iter()
            .find(|path| claim_on(path) == Some(UploadClaim::Queued))
            .expect("one file is waiting")
            .clone();
        assert!(!is_stale_upload_claim(
            &UploadClaim::Queued,
            Instant::now() + 10 * STALE_UPLOAD_CLAIM_AGE
        ));
        assert!(claim_staged_file_for_upload(waiting).is_none());

        // The first upload ends and its memory goes to the file that waited.
        finish.add_permits(1);
        settle().await;
        assert_eq!((started(&staged), queued(&staged)), (1, 0));
        assert_eq!(free_upload_memory(&limits.upload_memory), KIB);

        finish.add_permits(1);
        while let Some(upload) = uploads.join_next().await {
            upload.unwrap();
        }
        assert_eq!(free_upload_memory(&limits.upload_memory), 4 * KIB);
        assert_eq!(limits.uploads.available_permits(), 4);
    }

    /// The local filesystem store links a staged file instead of buffering
    /// it, so its uploads go ahead with the upload memory budget spent.
    #[tokio::test]
    async fn local_store_uploads_do_not_wait_for_upload_memory() {
        crate::parseable::install_default_test_parseable();
        let dir = tempfile::tempdir().unwrap();
        let remote = dir.path().join("remote");
        std::fs::create_dir_all(&remote).unwrap();
        let object_store: Arc<dyn ObjectStorage> = Arc::new(LocalFS::new(remote.clone()));
        let stream = staged_stream(&dir.path().join("staging"), &new_stream_name());
        let staged: Vec<PathBuf> = (0..3)
            .map(|minute| stage_parquet(&stream, minute))
            .collect();
        let stream_name = stream.stream_name.clone();
        let upload_context = UploadContext::new(stream.clone());

        let limits = SyncLimits::with_upload_memory(1, 2, KIB);
        // The buffering uploads of other streams hold the whole budget.
        let spent = limits.upload_memory.reserve(u64::MAX).await;
        assert_eq!(free_upload_memory(&limits.upload_memory), 0);

        let uploaded = tokio::time::timeout(
            Duration::from_secs(60),
            process_parquet_files(
                &upload_context,
                &stream_name,
                None,
                object_store.clone(),
                &limits,
            ),
        )
        .await
        .expect("a linked upload needs no upload memory")
        .unwrap();
        // Every file passed the size check that is on by default, too.
        assert_eq!(uploaded.len(), staged.len());
        assert_eq!(parquet_files_under(&remote), staged.len());

        drop(spent);
        assert_eq!(free_upload_memory(&limits.upload_memory), KIB);
        for path in &staged {
            release(path);
        }
    }
}

#[cfg(test)]
mod staged_file_cleanup_tests {
    use super::{
        UPLOADED_STAGED_FILES_PENDING_CLEANUP, claim_staged_file_for_upload,
        remove_uploaded_staged_file, retry_pending_staged_file_cleanup,
    };
    use crate::sync::{ACTIVE_OBJECT_STORE_SYNC_FILES, UploadClaim};
    use std::{fs, time::Instant};
    use temp_dir::TempDir;

    #[test]
    fn deletion_failure_keeps_uploaded_file_out_of_upload_selection() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("uploaded.parquet");

        // A directory cannot be removed with remove_file, providing a
        // cross-platform deletion failure without changing permissions.
        fs::create_dir_all(&path).unwrap();
        ACTIVE_OBJECT_STORE_SYNC_FILES.insert(path.clone(), UploadClaim::Started(Instant::now()));

        remove_uploaded_staged_file(path.clone());

        assert!(UPLOADED_STAGED_FILES_PENDING_CLEANUP.contains(&path));
        assert!(!ACTIVE_OBJECT_STORE_SYNC_FILES.contains_key(&path));
        assert!(claim_staged_file_for_upload(path.clone()).is_none());

        // Once deletion becomes possible, the retry clears the pending entry.
        fs::remove_dir(&path).unwrap();
        retry_pending_staged_file_cleanup();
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

#[cfg(test)]
mod conditional_cloud_metadata_tests {
    use super::*;
    use crate::storage::metrics_layer::MetricLayer;
    use object_store::{limit::LimitStore, memory::InMemory};

    #[tokio::test]
    async fn cloud_adapter_preserves_preconditions_through_storage_wrappers() {
        let store = MetricLayer::new(LimitStore::new(InMemory::new(), 8), "s3");
        let path = RelativePath::new("tenant/users/owner/dashboards/test.json");
        assert!(get_cloud_metadata(&store, path).await.unwrap().is_none());
        let initial = put_cloud_metadata(
            &store,
            path,
            Bytes::from_static(b"initial"),
            MetadataWriteCondition::Create,
        )
        .await
        .unwrap();
        assert!(matches!(
            put_cloud_metadata(
                &store,
                path,
                Bytes::from_static(b"duplicate"),
                MetadataWriteCondition::Create
            )
            .await,
            Err(ConditionalMetadataError::Conflict)
        ));
        let read = get_cloud_metadata(&store, path).await.unwrap().unwrap();
        assert_eq!(read.bytes, Bytes::from_static(b"initial"));
        assert_eq!(read.version, initial);
        let (first, second) = tokio::join!(
            put_cloud_metadata(
                &store,
                path,
                Bytes::from_static(b"first"),
                MetadataWriteCondition::Update(initial.clone())
            ),
            put_cloud_metadata(
                &store,
                path,
                Bytes::from_static(b"second"),
                MetadataWriteCondition::Update(initial)
            ),
        );
        assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
        assert!(matches!(
            if first.is_err() { first } else { second },
            Err(ConditionalMetadataError::Conflict)
        ));
        assert!(matches!(
            put_cloud_metadata(
                &store,
                path,
                Bytes::from_static(b"unguarded"),
                MetadataWriteCondition::Update(MetadataVersion {
                    e_tag: None,
                    version: None
                })
            )
            .await,
            Err(ConditionalMetadataError::Unsupported(_))
        ));
    }
}

#[cfg(test)]
mod query_reload_tests {
    use super::*;
    use crate::{cli::Options, metadata::LogStreamMetadata, storage::LocalFS};
    use arrow_schema::{DataType, Field};
    use object_store::{ObjectStore, ObjectStoreExt};

    #[tokio::test]
    async fn cold_lookup_accepts_ingestor_only_metadata_and_is_tenant_scoped() {
        let store = object_store::memory::InMemory::new();
        let path = object_store::path::Path::from("tenant/logs/.stream/.ingestor.node.stream.json");
        store
            .put(&path, Bytes::from_static(b"{}").into())
            .await
            .unwrap();
        store
            .put(
                &object_store::path::Path::from("tenant/other/.stream/.stream.json"),
                Bytes::from_static(b"{}").into(),
            )
            .await
            .unwrap();
        let prefix = stream_metadata_prefix("logs", &Some("tenant".to_owned()));
        assert_eq!(prefix.as_ref(), "tenant/logs/.stream");
        let listing = store.list_with_delimiter(Some(&prefix)).await.unwrap();
        assert_eq!(listing.objects.len(), 1);
        assert!(has_stream_metadata(&listing.objects));
        let prefix = stream_metadata_prefix("logs", &Some("other-tenant".to_owned()));
        assert!(!has_stream_metadata(
            &store
                .list_with_delimiter(Some(&prefix))
                .await
                .unwrap()
                .objects
        ));
        assert_eq!(
            stream_metadata_prefix("logs", &None).as_ref(),
            "logs/.stream"
        );
    }

    #[tokio::test]
    async fn localfs_cold_lookup_keeps_global_metadata_predicate() {
        let dir = tempfile::tempdir().unwrap();
        let storage = LocalFS::new(dir.path().to_owned());
        assert!(!storage.stream_exists("logs", &None).await.unwrap());
        storage
            .put_object(
                &RelativePathBuf::from("logs/.stream/.ingestor.node.stream.json"),
                Bytes::from_static(b"{}"),
                &None,
            )
            .await
            .unwrap();
        assert!(!storage.stream_exists("logs", &None).await.unwrap());
        storage
            .put_object(
                &RelativePathBuf::from("logs/.stream/.stream.json"),
                Bytes::from_static(b"{}"),
                &None,
            )
            .await
            .unwrap();
        assert!(storage.stream_exists("logs", &None).await.unwrap());
        assert!(storage.list_streams().await.unwrap().contains("logs"));
    }

    #[tokio::test]
    async fn staged_schema_upload_updates_memory_without_a_query() {
        let dir = tempfile::tempdir().unwrap();
        let storage = LocalFS::new(dir.path().join("remote"));
        let options = Options {
            local_staging_path: dir.path().join("staging"),
            ..Options::default()
        };
        let stream = Stream::new(
            Arc::new(options),
            "logs",
            LogStreamMetadata::default(),
            None,
            &None,
        );
        let schema = Schema::new(vec![Field::new("recovered", DataType::Utf8, true)]);
        stream.stage_schema_file(schema.clone()).unwrap();
        assert!(stream.get_schema().fields().is_empty());
        let path = RelativePathBuf::from("logs/.stream/.schema");
        process_schema_files_with(&stream, |schema| {
            let storage = &storage;
            let stream = &stream;
            let path = &path;
            async move {
                persist_schema_and_update_memory(
                    Some(stream),
                    &schema,
                    storage.put_object(path, to_bytes(&schema), &None),
                )
                .await
            }
        })
        .await
        .unwrap();
        assert_eq!(stream.get_schema().as_ref(), &schema);
        assert!(stream.schema_files().is_empty());
        assert_eq!(
            serde_json::from_slice::<Schema>(&storage.get_object(&path, &None).await.unwrap())
                .unwrap(),
            schema
        );
    }

    #[tokio::test]
    async fn conflicting_memory_merge_after_upload_does_not_wedge_staging() {
        let dir = tempfile::tempdir().unwrap();
        let options = Options {
            local_staging_path: dir.path().to_owned(),
            ..Options::default()
        };
        let stream = Stream::new(
            Arc::new(options),
            "logs",
            LogStreamMetadata::default(),
            None,
            &None,
        );
        let in_memory = Schema::new(vec![Field::new("value", DataType::Boolean, true)]);
        crate::event::commit_schema_to_metadata(&stream.metadata, &in_memory).unwrap();
        stream
            .stage_schema_file(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                true,
            )]))
            .unwrap();
        process_schema_files_with(&stream, |schema| {
            let stream = &stream;
            async move {
                persist_schema_and_update_memory(Some(stream), &schema, async { Ok(()) }).await
            }
        })
        .await
        .unwrap();
        // Stored successfully: the staged file is consumed, not retried forever.
        assert!(stream.schema_files().is_empty());
        assert_eq!(
            stream
                .get_schema()
                .field_with_name("value")
                .unwrap()
                .data_type(),
            &DataType::Boolean
        );
    }

    #[tokio::test]
    async fn failed_schema_upload_leaves_staging_and_memory_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let options = Options {
            local_staging_path: dir.path().to_owned(),
            ..Options::default()
        };
        let stream = Stream::new(
            Arc::new(options),
            "logs",
            LogStreamMetadata::default(),
            None,
            &None,
        );
        stream
            .stage_schema_file(Schema::new(vec![Field::new(
                "recovered",
                DataType::Utf8,
                true,
            )]))
            .unwrap();
        assert!(
            process_schema_files_with(&stream, |schema| {
                let stream = &stream;
                async move {
                    persist_schema_and_update_memory(Some(stream), &schema, async {
                        Err(ObjectStorageError::Custom("upload failed".to_owned()))
                    })
                    .await
                }
            })
            .await
            .is_err()
        );
        assert!(stream.get_schema().fields().is_empty());
        assert_eq!(stream.schema_files().len(), 1);
    }
}

/// A zero-byte "directory marker" (`dir/`) in a delimiter listing.
///
/// `object_store` strips the trailing `/` from listed keys. A delimiter listing of
/// `dir/` returns the raw key `dir/` as an object whose stripped location equals
/// the listing prefix; no other key can produce that location (a sibling object
/// `dir` is listed under the parent, next to the `dir/` common prefix). Only that
/// exact shape is a marker: zero-byte objects such as `logs/.stream/.schema`, or
/// `foo` alongside `foo/bar`, are real metadata.
pub(crate) fn is_delimiter_listing_marker(
    prefix: Option<&object_store::path::Path>,
    object: &object_store::ObjectMeta,
) -> bool {
    object.size == 0 && prefix.is_some_and(|p| p == &object.location)
}

/// Drops zero-byte directory markers from a recursive (delimiter-less) listing.
///
/// A recursive listing cannot distinguish the marker `dir/` from a zero-byte
/// object `dir`, because `object_store` strips the trailing `/`. `exists` probes
/// the exact stripped key (a HEAD): a marker has no object at that key, a real
/// zero-byte object does. Non-empty objects are never probed. Output is sorted
/// and deduplicated (both `dir` and `dir/` list as `dir`).
///
/// `prefix` is the listing prefix. A recursive listing of `prefix` covers only
/// keys under `prefix/`, so an entry whose stripped location equals `prefix` can
/// only be the raw key `prefix/` — the marker of the listed directory itself —
/// and is always skipped. Probing it would be wrong: when a sibling object
/// `prefix` exists the HEAD succeeds, and the marker's timestamp would shadow
/// the real object's in the caller's deduplicated inventory.
pub(crate) async fn drop_recursive_listing_markers<F, Fut>(
    prefix: &object_store::path::Path,
    objects: Vec<object_store::ObjectMeta>,
    exists: F,
) -> Result<Vec<(String, chrono::DateTime<chrono::Utc>)>, ObjectStorageError>
where
    F: Fn(object_store::path::Path) -> Fut,
    Fut: std::future::Future<Output = Result<bool, ObjectStorageError>>,
{
    let mut keys = Vec::with_capacity(objects.len());
    for object in objects {
        if &object.location == prefix {
            continue;
        }
        if object.size == 0 && !exists(object.location.clone()).await? {
            continue;
        }
        keys.push((
            decode_metadata_key(object.location.as_ref())?,
            object.last_modified,
        ));
    }
    keys.sort_by(|a, b| a.0.cmp(&b.0));
    keys.dedup_by(|a, b| a.0 == b.0);
    Ok(keys)
}

/// Decode exactly one object_store path encoding layer.
pub(crate) fn decode_metadata_key(key: &str) -> Result<String, ObjectStorageError> {
    let bytes = key.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let digits = bytes
                .get(i + 1..i + 3)
                .and_then(|d| std::str::from_utf8(d).ok())
                .and_then(|d| u8::from_str_radix(d, 16).ok())
                .ok_or_else(|| {
                    ObjectStorageError::Custom("invalid percent-encoded metadata key".into())
                })?;
            out.push(digits);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out)
        .map_err(|e| ObjectStorageError::Custom(format!("invalid UTF-8 metadata key: {e}")))
}

#[cfg(test)]
mod metadata_key_decode_tests {
    use super::*;
    #[tokio::test]
    async fn postgres_batches_settle_sibling_uploads_before_error_cleanup() {
        for drain in [false, true] {
            let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let flag = completed.clone();
            let mut uploads = JoinSet::new();
            uploads.spawn(async {
                Err((
                    PathBuf::from("failed.parquet"),
                    ObjectStorageError::Custom("upload failed".into()),
                ))
            });
            uploads.spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(UploadResult {
                    file_path: PathBuf::from("sibling.parquet"),
                    manifest_file: None,
                })
            });
            assert!(collect_upload_results(uploads, drain).await.is_err());
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert_eq!(completed.load(std::sync::atomic::Ordering::SeqCst), drain);
        }
    }
    #[tokio::test]
    async fn compensation_removes_only_parquet_and_tolerates_missing_objects() {
        let dir = tempfile::tempdir().unwrap();
        let storage = crate::storage::LocalFS::new(dir.path().to_owned());
        let key = "logs/date=2026-01-01/file.parquet";
        storage
            .put_object(RelativePath::new(key), Bytes::from_static(b"data"), &None)
            .await
            .unwrap();
        compensate_uploaded_parquet(&storage, key, &None)
            .await
            .unwrap();
        compensate_uploaded_parquet(&storage, key, &None)
            .await
            .unwrap();
        assert!(
            storage
                .get_object(RelativePath::new(key), &None)
                .await
                .is_err()
        );
        assert!(
            compensate_uploaded_parquet(&storage, "logs/.stream/.stream.json", &None)
                .await
                .is_err()
        );
    }
    #[test]
    fn invalid_encoded_keys_never_panic() {
        assert!(decode_metadata_key("%FF").is_err());
        assert!(decode_metadata_key("%é").is_err());
        assert_eq!(decode_metadata_key("caf%C3%A9").unwrap(), "café");
    }

    #[test]
    fn verify_upload_head_defaults_true_and_only_an_explicit_off_disables_it() {
        // Unset is the upstream behaviour: every upload is checked.
        assert!(parse_verify_upload_head(None));
        for on in [
            "",
            "  ",
            "true",
            "TRUE",
            " 1 ",
            "yes",
            "on",
            "anything else",
        ] {
            assert!(parse_verify_upload_head(Some(on)), "{on:?} keeps the check");
        }
        for off in ["false", "FALSE", " False ", "0", " 0 ", "no", "Off"] {
            assert!(!parse_verify_upload_head(Some(off)), "{off:?} opts out");
        }
    }

    /// The check that is on by default again: an uploaded object is accepted
    /// only if the store reports exactly the staged file's size.
    #[tokio::test]
    async fn upload_validation_accepts_only_the_staged_size() {
        let dir = tempfile::tempdir().unwrap();
        let store: Arc<dyn ObjectStorage> =
            Arc::new(crate::storage::LocalFS::new(dir.path().to_owned()));
        let key = "logs/date=2026-01-01/hour=00/minute=00/file.parquet";
        store
            .put_object(RelativePath::new(key), Bytes::from_static(b"12345"), &None)
            .await
            .unwrap();
        let validate = |key: &'static str, expected_size: u64| {
            let store = store.clone();
            async move {
                validate_uploaded_parquet_file(&store, key, expected_size, "logs", &None)
                    .await
                    .unwrap()
            }
        };
        assert!(validate(key, 5).await);
        // A short upload or one that grew fails validation with Ok(false).
        assert!(!validate(key, 6).await);
        assert!(!validate(key, 4).await);
        // A missing object or transient HEAD error propagates Err so callers
        // retain staging and retry rather than deleting a potentially valid key.
        assert!(
            validate_uploaded_parquet_file(
                &store,
                "logs/date=2026-01-01/hour=00/minute=00/missing.parquet",
                5,
                "logs",
                &None,
            )
            .await
            .is_err()
        );
    }

    #[test]
    fn has_staged_upload_files_single_pass() {
        let dir = tempfile::tempdir().unwrap();
        assert!(!has_staged_upload_files(&dir.path().join("missing")));
        assert!(!has_staged_upload_files(dir.path()));

        std::fs::write(dir.path().join("batch.arrows"), b"arrow").unwrap();
        assert!(!has_staged_upload_files(dir.path()));

        let schema_path = dir.path().join(".schema");
        std::fs::write(&schema_path, b"{}").unwrap();
        assert!(has_staged_upload_files(dir.path()));

        std::fs::remove_file(&schema_path).unwrap();
        assert!(!has_staged_upload_files(dir.path()));

        std::fs::write(dir.path().join("part.parquet"), b"not-even-opened").unwrap();
        assert!(has_staged_upload_files(dir.path()));
    }
}

#[cfg(test)]
mod directory_marker_tests {
    use super::{drop_recursive_listing_markers, is_delimiter_listing_marker};
    use object_store::{ObjectMeta, path::Path};
    use std::collections::BTreeMap;

    /// Raw S3 keys (trailing `/` preserved) and their sizes.
    fn bucket() -> BTreeMap<&'static str, u64> {
        BTreeMap::from([
            ("logs/.stream/.schema", 0),
            ("logs/.stream/.stream.json", 2),
            ("foo", 0),
            ("foo/bar", 2),
            (".users/alice/empty/", 0),
            (".users/alice/filters/one.json", 2),
            (".users/", 0),
        ])
    }

    fn meta(raw: &str, size: u64) -> ObjectMeta {
        ObjectMeta {
            // object_store strips the trailing `/` exactly as Path::parse does here.
            location: Path::parse(raw).unwrap(),
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size,
            e_tag: None,
            version: None,
        }
    }

    /// ListObjectsV2 without a delimiter, as object_store reports it.
    fn recursive(prefix: &str) -> Vec<ObjectMeta> {
        let prefix = format!("{prefix}/");
        bucket()
            .into_iter()
            .filter(|(raw, _)| raw.starts_with(&prefix))
            .map(|(raw, size)| meta(raw, size))
            .collect()
    }

    /// ListObjectsV2 with delimiter `/`: (objects, common prefixes).
    fn delimited(prefix: Option<&str>) -> (Vec<ObjectMeta>, Vec<Path>) {
        let prefix = prefix.map(|p| format!("{p}/")).unwrap_or_default();
        let mut objects = Vec::new();
        let mut common = std::collections::BTreeSet::new();
        for (raw, size) in bucket() {
            let Some(rest) = raw.strip_prefix(prefix.as_str()) else {
                continue;
            };
            match rest.find('/') {
                Some(i) => {
                    common.insert(Path::parse(&raw[..prefix.len() + i]).unwrap());
                }
                None => objects.push(meta(raw, size)),
            }
        }
        (objects, common.into_iter().collect())
    }

    /// HEAD on the stripped key: true only when that exact raw key exists.
    async fn head(path: Path) -> Result<bool, super::ObjectStorageError> {
        Ok(bucket().contains_key(path.as_ref()))
    }

    #[tokio::test]
    async fn recursive_listing_preserves_zero_byte_metadata_and_drops_lone_marker() {
        let stream: Vec<_> =
            drop_recursive_listing_markers(&Path::from("logs"), recursive("logs"), head)
                .await
                .unwrap()
                .into_iter()
                .map(|(k, _)| k)
                .collect();
        assert_eq!(
            stream,
            ["logs/.stream/.schema", "logs/.stream/.stream.json"],
            "zero-byte schema must reach validation"
        );
        let users: Vec<_> =
            drop_recursive_listing_markers(&Path::from(".users"), recursive(".users"), head)
                .await
                .unwrap()
                .into_iter()
                .map(|(k, _)| k)
                .collect();
        assert_eq!(users, [".users/alice/filters/one.json"]);
        let foo: Vec<_> = drop_recursive_listing_markers(
            &Path::from(""),
            vec![meta("foo", 0), meta("foo/bar", 2)],
            head,
        )
        .await
        .unwrap()
        .into_iter()
        .map(|(k, _)| k)
        .collect();
        assert_eq!(foo, ["foo", "foo/bar"]);
    }

    /// `logs/.schema` (real) and zero-byte `logs/.schema/` (marker) both exist.
    /// The hidden-prefix walk of `logs/.schema` must not report the marker, or
    /// its timestamp would shadow the real schema's after deduplication.
    #[tokio::test]
    async fn recursive_listing_skips_own_prefix_marker_next_to_sibling_object() {
        let at = |secs| chrono::DateTime::from_timestamp(secs, 0).unwrap();
        let schema_at = at(2_000);
        let raw: BTreeMap<&str, (u64, i64)> = BTreeMap::from([
            ("logs/.schema", (10, 2_000)),
            ("logs/.schema/", (0, 1_000)),
            ("logs/.schema/inner.json", (2, 1_500)),
        ]);
        let obj = |key: &str, (size, secs): (u64, i64)| ObjectMeta {
            last_modified: at(secs),
            ..meta(key, size)
        };
        let prefix = Path::from("logs/.schema");
        let listed: Vec<_> = raw
            .iter()
            .filter(|(k, _)| k.starts_with("logs/.schema/"))
            .map(|(k, v)| obj(k, *v))
            .collect();
        let exists = |path: Path| {
            let found = raw.contains_key(path.as_ref());
            async move { Ok(found) }
        };
        let hidden = drop_recursive_listing_markers(&prefix, listed, exists)
            .await
            .unwrap();
        assert_eq!(
            hidden,
            [("logs/.schema/inner.json".to_owned(), at(1_500))],
            "the listed prefix's own marker must be skipped"
        );

        // Inventory order: hidden-prefix keys first, then the parent's objects;
        // after a stable sort + dedup the real object's timestamp must survive.
        let mut keys = hidden;
        keys.push(("logs/.schema".to_owned(), schema_at));
        keys.sort_by(|a, b| a.0.cmp(&b.0));
        keys.dedup_by(|a, b| a.0 == b.0);
        let schema = keys.iter().find(|(k, _)| k == "logs/.schema").unwrap();
        assert_eq!(schema.1, schema_at);
    }

    #[tokio::test]
    async fn probe_errors_propagate() {
        let result =
            drop_recursive_listing_markers(&Path::from(""), vec![meta("foo", 0)], |_| async {
                Err(super::ObjectStorageError::Custom("boom".into()))
            })
            .await;
        assert!(result.is_err());
    }

    #[test]
    fn delimiter_listing_marker_is_only_the_listed_prefix_itself() {
        // Zero-byte `foo` next to the `foo/` common prefix is a real object.
        let (objects, common) = delimited(None);
        assert!(common.contains(&Path::from("foo")));
        let foo = objects
            .iter()
            .find(|o| o.location.as_ref() == "foo")
            .unwrap();
        assert!(!is_delimiter_listing_marker(None, foo));
        // Zero-byte `.schema` under `logs/.stream/` is a real object.
        let prefix = Path::from("logs/.stream");
        let (objects, _) = delimited(Some(prefix.as_ref()));
        let schema = objects
            .iter()
            .find(|o| o.location.as_ref() == "logs/.stream/.schema")
            .unwrap();
        assert!(!is_delimiter_listing_marker(Some(&prefix), schema));
        // The lone marker `.users/alice/empty/` lists as the prefix itself.
        let prefix = Path::from(".users/alice/empty");
        let (objects, common) = delimited(Some(prefix.as_ref()));
        assert!(common.is_empty());
        assert_eq!(objects.len(), 1);
        assert!(is_delimiter_listing_marker(Some(&prefix), &objects[0]));
    }

    #[test]
    fn immediate_child_dirs_and_parquet_files_never_leak_ancestor_segments() {
        use super::{immediate_child_dirs, immediate_parquet_files};
        let prefix = Path::from("logs/date=2026-11-28/hour=12");
        let common_prefixes = vec![
            Path::from("logs/date=2026-11-28/hour=12/minute=00"),
            Path::from("logs/date=2026-11-28/hour=12/minute=01"),
            Path::from("logs/date=2026-11-28/hour=12/minute=01"),
            Path::from("other/date=2026-11-28/hour=12/minute=99"),
        ];
        assert_eq!(
            immediate_child_dirs(&prefix, &common_prefixes),
            vec!["minute=00".to_owned(), "minute=01".to_owned()]
        );

        // Root listing returns only top-level directory names.
        let root = Path::from("");
        let root_prefixes = vec![Path::from("acme"), Path::from("logs")];
        assert_eq!(
            immediate_child_dirs(&root, &root_prefixes),
            vec!["acme".to_owned(), "logs".to_owned()]
        );

        // Immediate parquet files exclude non-parquet files and deeper nested files.
        let minute_prefix = Path::from("logs/date=2026-11-28/hour=12/minute=05");
        let make_meta = |loc: &str| object_store::ObjectMeta {
            location: Path::from(loc),
            last_modified: chrono::Utc::now(),
            size: 128,
            e_tag: None,
            version: None,
        };
        let objects = vec![
            make_meta("logs/date=2026-11-28/hour=12/minute=05/a.parquet"),
            make_meta("logs/date=2026-11-28/hour=12/minute=05/b.parquet"),
            make_meta("logs/date=2026-11-28/hour=12/minute=05/manifest.json"),
            make_meta("logs/date=2026-11-28/hour=12/minute=05/sub/nested.parquet"),
        ];
        assert_eq!(
            immediate_parquet_files(&minute_prefix, &objects),
            vec!["a.parquet".to_owned(), "b.parquet".to_owned()]
        );
    }
}

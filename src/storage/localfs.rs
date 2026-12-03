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
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, RwLock},
};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use datafusion::{datasource::listing::ListingTableUrl, execution::runtime_env::RuntimeEnvBuilder};
use fs_extra::file::CopyOptions;
use futures::{TryStreamExt, stream::FuturesUnordered};
use object_store::{ListResult, ObjectMeta, buffered::BufReader};
use relative_path::{RelativePath, RelativePathBuf};
use tokio::{
    fs::{self, DirEntry, OpenOptions},
    io::AsyncReadExt,
};
use tokio_stream::wrappers::ReadDirStream;

use crate::{
    handlers::http::users::USERS_ROOT_DIR,
    metrics::{
        increment_files_scanned_in_object_store_calls_by_date, increment_object_store_calls_by_date,
    },
    option::validation,
    parseable::{DEFAULT_TENANT, LogStream},
    storage::SETTINGS_ROOT_DIRECTORY,
};

use super::object_storage::{
    ConditionalMetadataError, MetadataVersion, MetadataWriteCondition, UploadBuffering,
    VersionedMetadata,
};

use super::{
    ALERTS_ROOT_DIRECTORY, CORRELATIONS_ROOT_DIRECTORY, KEYSTONE_ROOT_DIRECTORY, ObjectStorage,
    ObjectStorageError, ObjectStorageProvider, PARSEABLE_ROOT_DIRECTORY, STREAM_METADATA_FILE_NAME,
    STREAM_ROOT_DIRECTORY, TARGETS_ROOT_DIRECTORY, TOMBSTONE_ROOT_DIRECTORY,
};

#[derive(Debug, Clone, clap::Args)]
#[command(
    name = "Local filesystem config",
    about = "Start Parseable with a drive as storage",
    help_template = "\
{about-section}
{all-args}
"
)]
pub struct FSConfig {
    #[arg(
        env = "P_FS_DIR",
        value_name = "filesystem path",
        default_value = "./data",
        value_parser = validation::canonicalize_path
    )]
    pub root: PathBuf,
}

impl ObjectStorageProvider for FSConfig {
    fn name(&self) -> &'static str {
        "drive"
    }

    fn get_datafusion_runtime(&self) -> RuntimeEnvBuilder {
        RuntimeEnvBuilder::new()
    }

    fn construct_client(&self) -> Arc<dyn ObjectStorage> {
        Arc::new(LocalFS::new(self.root.clone()))
    }

    fn get_endpoint(&self) -> String {
        self.root.to_str().unwrap().to_string()
    }
}

type LocalCacheInvalidator = Arc<dyn Fn(&Path, bool) + Send + Sync + 'static>;

static LOCAL_CACHE_INVALIDATORS: LazyLock<RwLock<Vec<LocalCacheInvalidator>>> =
    LazyLock::new(|| RwLock::new(Vec::new()));

impl FSConfig {
    /// Registers a synchronous invalidation callback invoked whenever `LocalFS`
    /// publishes, overwrites, or deletes a file (`is_prefix = false`) or a
    /// directory prefix (`is_prefix = true`).
    pub(crate) fn register_local_cache_invalidator<F>(hook: F)
    where
        F: Fn(&Path, bool) + Send + Sync + 'static,
    {
        let mut hooks = LOCAL_CACHE_INVALIDATORS
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        hooks.push(Arc::new(hook));
    }
}

struct InvalidateOnDrop<'a> {
    path: &'a Path,
    is_prefix: bool,
}

impl Drop for InvalidateOnDrop<'_> {
    fn drop(&mut self) {
        notify_local_cache_invalidated(self.path, self.is_prefix);
    }
}

fn notify_local_cache_invalidated(path: &Path, is_prefix: bool) {
    let hooks = {
        let guard = LOCAL_CACHE_INVALIDATORS
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.is_empty() {
            return;
        }
        guard.clone()
    };
    for hook in hooks {
        hook(path, is_prefix);
    }
}

const METADATA_LOCK_DIRECTORY: &str = ".parseable-metadata-locks";

/// Directories at the root of a local store that are not streams. They hold
/// metadata and have no stream descriptor, and a stream listing fails on any
/// other directory without one. A directory that the server starts writing
/// at the root has to be added here.
const NOT_STREAM_DIRECTORIES: [&str; 11] = [
    METADATA_LOCK_DIRECTORY,
    "lost+found",
    DEFAULT_TENANT,
    PARSEABLE_ROOT_DIRECTORY,
    USERS_ROOT_DIR,
    ALERTS_ROOT_DIRECTORY,
    SETTINGS_ROOT_DIRECTORY,
    TARGETS_ROOT_DIRECTORY,
    KEYSTONE_ROOT_DIRECTORY,
    CORRELATIONS_ROOT_DIRECTORY,
    TOMBSTONE_ROOT_DIRECTORY,
];

fn is_upload_temp(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with(UPLOAD_TEMP_PREFIX))
}

fn is_dashboard_metadata(path: &RelativePath) -> bool {
    let normalized = path.normalize();
    let parts = normalized.as_str().split('/').collect::<Vec<_>>();
    let Some(users) = parts.iter().position(|part| *part == USERS_ROOT_DIR) else {
        return false;
    };
    matches!(
        parts.get(users + 1),
        Some(&".dashboard-locations" | &".dashboard-titles")
    ) || parts.get(users + 2) == Some(&"dashboards")
}

#[derive(Debug)]
pub struct LocalFS {
    // absolute path of the data directory
    root: PathBuf,
}

impl LocalFS {
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    /// Resolves legacy manifest paths stored as root-prefixed relative strings
    /// (e.g. `tmp/data/logs/date=.../manifest.json` for `self.root = /tmp/data`).
    /// Uses normalized component-wise prefix matching (`strip_prefix`) and
    /// refuses parent traversal so a stream whose name merely contains the root
    /// name as a substring (e.g. `metadata` under `/data`) can never resolve
    /// outside `self.root`.
    #[cfg(not(windows))]
    fn rooted_manifest_fallback_path(&self, path: &RelativePath) -> Option<PathBuf> {
        if self.root == Path::new("/") {
            return None;
        }
        let mut normalized = PathBuf::new();
        for comp in path.components() {
            match comp {
                relative_path::Component::Normal(part) => normalized.push(part),
                relative_path::Component::CurDir => {}
                relative_path::Component::ParentDir => return None,
            }
        }
        let candidate = if self.root.is_absolute() {
            PathBuf::from("/").join(&normalized)
        } else {
            normalized
        };
        let relative = candidate.strip_prefix(&self.root).ok()?;
        if relative.as_os_str().is_empty() {
            return None;
        }
        Some(self.root.join(relative))
    }

    pub fn path_in_root(&self, path: &RelativePath) -> PathBuf {
        path.to_path(&self.root)
    }

    fn checked_metadata_path(&self, path: &RelativePath) -> Result<PathBuf, ObjectStorageError> {
        if path.as_str().starts_with('/')
            || path
                .components()
                .any(|part| matches!(part, relative_path::Component::ParentDir))
        {
            return Err(ObjectStorageError::PathTraversal {
                attempted: self.path_in_root(path),
                root: self.root.clone(),
            });
        }
        Ok(self.path_in_root(path))
    }

    pub(crate) fn metadata_lock_path(&self, path: &RelativePath) -> PathBuf {
        use sha2::{Digest, Sha256};
        let normalized = path.normalize();
        self.root.join(METADATA_LOCK_DIRECTORY).join(format!(
            "{}.lock",
            hex::encode(Sha256::digest(normalized.as_str().as_bytes()))
        ))
    }

    /// Stable private lock files coordinate independent instances/processes.
    /// Never unlink them: replacing a lock inode permits two writers.
    async fn metadata_with_lock<T: Send + 'static>(
        &self,
        path: &RelativePath,
        operation: impl FnOnce(&Path, &mut std::fs::File) -> Result<T, ConditionalMetadataError>
        + Send
        + 'static,
    ) -> Result<T, ConditionalMetadataError> {
        self.metadata_with_lock_mode(path, true, move |path, lock| {
            operation(path, lock.expect("exclusive metadata lock"))
        })
        .await
    }

    async fn metadata_with_lock_mode<T: Send + 'static>(
        &self,
        path: &RelativePath,
        exclusive: bool,
        operation: impl FnOnce(&Path, Option<&mut std::fs::File>) -> Result<T, ConditionalMetadataError>
        + Send
        + 'static,
    ) -> Result<T, ConditionalMetadataError> {
        let lock_path = self.metadata_lock_path(path);
        let path = self.checked_metadata_path(path)?;
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || {
            let parent = path
                .parent()
                .ok_or_else(|| ObjectStorageError::Custom("metadata path has no parent".into()))?;
            if exclusive {
                std::fs::create_dir_all(parent).map_err(ObjectStorageError::from)?;
                std::fs::create_dir_all(lock_path.parent().expect("private lock directory"))
                    .map_err(ObjectStorageError::from)?;
            }
            let mut options = std::fs::OpenOptions::new();
            options.read(true);
            if exclusive {
                options.create(true).truncate(false).write(true);
            }
            let mut lock = match options.open(&lock_path) {
                Ok(lock) => lock,
                Err(error) if !exclusive && error.kind() == std::io::ErrorKind::NotFound => {
                    return operation(&path, None);
                }
                Err(error) => return Err(ObjectStorageError::from(error).into()),
            };
            if exclusive {
                lock.lock().map_err(ObjectStorageError::from)?;
                if read_metadata_generation(&mut lock)? == [0; 16] {
                    // Persist both entries BEFORE the first nonzero generation.
                    // Another opener may have created them without syncing. A
                    // valid nonzero generation proves this initialization ran.
                    sync_metadata_parent(&lock_path)?;
                    sync_metadata_parent(lock_path.parent().expect("private lock directory"))?;
                }
                // create_dir_all above, or a concurrent opener, may have just
                // created any directory up to root without syncing its entry.
                // Neither an existing parent nor a nonzero generation proves
                // durability (prefix deletes keep locks), so sync the chain
                // under the lock before acknowledging. The parent itself is
                // synced by the mutation.
                for directory in parent
                    .ancestors()
                    .skip(1)
                    .take_while(|directory| directory.starts_with(&root))
                {
                    sync_directory(directory)?;
                }
            } else {
                lock.lock_shared().map_err(ObjectStorageError::from)?;
            }
            // The lock is released even if operation returns an error or panics.
            operation(&path, Some(&mut lock))
        })
        .await
        .map_err(ObjectStorageError::from)?
    }

    async fn upload_multipart_with_link<L>(
        &self,
        key: &RelativePath,
        path: &Path,
        tenant_id: &Option<String>,
        link: L,
    ) -> Result<(), ObjectStorageError>
    where
        L: FnOnce(&Path, &Path) -> std::io::Result<()> + Send + 'static,
    {
        if is_immutable_parquet_key(key) {
            let to_path = self.path_in_root(key);
            match hard_link_into_new_file_with(&self.root, path, &to_path, link).await? {
                HardLinkResult::Linked => {}
                // Whatever kept the staged file from being linked, it is
                // streamed once into a private file that an atomic rename
                // publishes. A new destination and one that is replaced take
                // the same single copy, also when the destination appears
                // while that copy runs, and no step holds the file in memory.
                HardLinkResult::Copy(source) => {
                    atomic_replace_parquet_from_file(&self.root, source, &to_path).await?
                }
            }
            notify_local_cache_invalidated(&to_path, false);
            record_local_put_metrics(tenant_id);
            return Ok(());
        }
        let mut file = if !is_dashboard_metadata(key) {
            let source = OpenOptions::new().read(true).open(path).await?;
            let to_path = self.path_in_root(key);
            match copy_into_new_file(source, &to_path).await? {
                None => {
                    notify_local_cache_invalidated(&to_path, false);
                    sync_ancestors_of_published_object(self.root.clone(), to_path).await?;
                    record_local_put_metrics(tenant_id);
                    return Ok(());
                }
                Some(source) => source,
            }
        } else {
            OpenOptions::new().read(true).open(path).await?
        };
        // Only metadata gets here: a dashboard document, which is written
        // under its generation lock, or another non-Parquet object whose name
        // is taken or could not be published. Those are read whole so that
        // `put_object` can decide how each is committed, after any error from
        // reading the source. A Parquet file, the only large object the
        // server uploads, never is.
        let mut data = Vec::new();
        file.read_to_end(&mut data).await?;
        self.put_object(key, data.into(), tenant_id).await
    }
}

fn is_immutable_parquet_key(key: &RelativePath) -> bool {
    !is_dashboard_metadata(key)
        && key
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"))
}

fn record_local_put_metrics(tenant_id: &Option<String>) {
    let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
    increment_files_scanned_in_object_store_calls_by_date(
        "PUT",
        1,
        &Utc::now().date_naive().to_string(),
        tenant_str,
    );
    increment_object_store_calls_by_date("PUT", &Utc::now().date_naive().to_string(), tenant_str);
}

#[async_trait]
impl ObjectStorage for LocalFS {
    async fn parallel_chunked_download(
        &self,
        path: &RelativePath,
        _tenant_id: &Option<String>,
        write_path: PathBuf,
    ) -> Result<(), ObjectStorageError> {
        let src = self.path_in_root(path);
        let partial = super::partial_path(&write_path)?;
        if let Some(parent) = partial.parent() {
            fs::create_dir_all(parent).await?;
        }
        match fs::copy(&src, &partial).await {
            Ok(_) => {
                fs::rename(&partial, &write_path).await?;
                Ok(())
            }
            Err(e) => {
                let _ = fs::remove_file(&partial).await;
                Err(e.into())
            }
        }
    }

    async fn upload_multipart(
        &self,
        key: &RelativePath,
        path: &Path,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        self.upload_multipart_with_link(key, path, tenant_id, |src, dst| {
            std::fs::hard_link(src, dst)
        })
        .await
    }

    /// A staged Parquet file is hard-linked into the store, or streamed in
    /// small chunks where it cannot be: its upload never holds the file in
    /// memory, and so takes nothing from the upload memory budget.
    fn upload_buffering(&self) -> UploadBuffering {
        UploadBuffering::Unbuffered
    }

    async fn get_buffered_reader(
        &self,
        _path: &RelativePath,
        _tenant_id: &Option<String>,
    ) -> Result<BufReader, ObjectStorageError> {
        Err(ObjectStorageError::UnhandledError(Box::new(
            std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "Buffered reader not implemented for LocalFS yet",
            ),
        )))
    }

    async fn head(
        &self,
        path: &RelativePath,
        _tenant_id: &Option<String>,
    ) -> Result<ObjectMeta, ObjectStorageError> {
        let file_path = self.path_in_root(path);

        // Check if file exists and get metadata
        match fs::metadata(&file_path).await {
            Ok(metadata) => {
                // Convert the relative path to object store path format
                let location = object_store::path::Path::from(path.as_str());

                // Create ObjectMeta with file information
                let object_meta = ObjectMeta {
                    location,
                    last_modified: metadata
                        .modified()
                        .map_err(ObjectStorageError::IoError)?
                        .into(),
                    size: metadata.len(),
                    e_tag: None,
                    version: None,
                };

                Ok(object_meta)
            }
            Err(e) => Err(ObjectStorageError::IoError(e)),
        }
    }

    async fn get_metadata_versioned(
        &self,
        path: &RelativePath,
        _tenant_id: &Option<String>,
    ) -> Result<Option<VersionedMetadata>, ConditionalMetadataError> {
        // Reads never create locks. Without one, pin generation zero before
        // reading content: a concurrent first writer durably rotates away from
        // zero before mutation, so this read can only cause a false conflict.
        self.metadata_with_lock_mode(path, false, read_local_metadata)
            .await
    }

    async fn put_metadata_conditional(
        &self,
        path: &RelativePath,
        bytes: Bytes,
        condition: MetadataWriteCondition,
        _tenant_id: &Option<String>,
    ) -> Result<MetadataVersion, ConditionalMetadataError> {
        self.metadata_with_lock(path, move |path, lock| {
            let current = read_local_metadata(path, Some(lock))?;
            match condition {
                MetadataWriteCondition::Create if current.is_some() => {
                    return Err(ConditionalMetadataError::Conflict);
                }
                MetadataWriteCondition::Update(expected)
                    if current.as_ref().map(|entry| &entry.version) != Some(&expected) =>
                {
                    return Err(ConditionalMetadataError::Conflict);
                }
                _ => {}
            }
            rotate_metadata_generation(lock)?;
            atomic_metadata_write(path, &bytes)?;
            Ok(read_local_metadata(path, Some(lock))?
                .expect("just wrote metadata under exclusive lock")
                .version)
        })
        .await
    }

    async fn delete_metadata_conditional(
        &self,
        path: &RelativePath,
        version: MetadataVersion,
        _tenant_id: &Option<String>,
    ) -> Result<(), ConditionalMetadataError> {
        self.metadata_with_lock(path, move |path, lock| {
            if read_local_metadata(path, Some(lock))?
                .as_ref()
                .map(|entry| &entry.version)
                != Some(&version)
            {
                return Err(ConditionalMetadataError::Conflict);
            }
            rotate_metadata_generation(lock)?;
            std::fs::remove_file(path).map_err(ObjectStorageError::from)?;
            sync_metadata_parent(path)?;
            Ok(())
        })
        .await
    }

    async fn get_object(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<Bytes, ObjectStorageError> {
        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);

        // `get_manifest()` can pass a snapshot manifest path that already
        // contains `self.root` (without the leading `/` on Unix, or with drive
        // letter on Windows). Always try `self.path_in_root(path)` first, and on
        // Unix fall back only when the normalized path has `self.root` as an
        // exact component prefix.
        #[cfg(windows)]
        let file_result = {
            let file_path = path.to_path("");
            fs::read(file_path).await
        };
        #[cfg(not(windows))]
        let file_result = {
            let primary = self.path_in_root(path);
            match fs::read(&primary).await {
                Ok(bytes) => Ok(bytes),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    if let Some(rooted) = self.rooted_manifest_fallback_path(path) {
                        fs::read(rooted).await
                    } else {
                        Err(err)
                    }
                }
                Err(err) => Err(err),
            }
        };
        let res: Result<Bytes, ObjectStorageError> = match file_result {
            Ok(x) => {
                // Record single file accessed successfully
                increment_files_scanned_in_object_store_calls_by_date(
                    "GET",
                    1,
                    &Utc::now().date_naive().to_string(),
                    tenant_str,
                );
                increment_object_store_calls_by_date(
                    "GET",
                    &Utc::now().date_naive().to_string(),
                    tenant_str,
                );
                Ok(x.into())
            }
            Err(e) => {
                if e.kind() == std::io::ErrorKind::NotFound {
                    Err(ObjectStorageError::NoSuchKey(path.to_string()))
                } else {
                    Err(ObjectStorageError::UnhandledError(Box::new(e)))
                }
            }
        };

        res
    }

    /// Local reads have no response body to be severed, so ranging buys
    /// nothing here.
    async fn get_object_ranged(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<Bytes, ObjectStorageError> {
        self.get_object(path, tenant_id).await
    }

    async fn get_ingestor_meta_file_paths(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<Vec<RelativePathBuf>, ObjectStorageError> {
        let mut path_arr = vec![];
        let mut files_scanned = 0u64;
        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);

        let entries_result = fs::read_dir(&self.root).await;
        let mut entries = match entries_result {
            Ok(entries) => entries,
            Err(err) => {
                return Err(err.into());
            }
        };

        while let Some(entry) = entries.next_entry().await? {
            if is_upload_temp(&entry.path()) {
                continue;
            }
            files_scanned += 1;
            let flag = entry
                .path()
                .file_name()
                .unwrap_or_default()
                .to_str()
                .unwrap_or_default()
                .contains("ingestor");

            if flag {
                path_arr.push(
                    RelativePathBuf::from_path(entry.path().file_name().unwrap())
                        .map_err(ObjectStorageError::PathError)?,
                );
            }
        }

        // Record total files scanned
        increment_files_scanned_in_object_store_calls_by_date(
            "LIST",
            files_scanned,
            &Utc::now().date_naive().to_string(),
            tenant_str,
        );
        increment_object_store_calls_by_date(
            "LIST",
            &Utc::now().date_naive().to_string(),
            tenant_str,
        );
        Ok(path_arr)
    }

    async fn stream_exists(
        &self,
        stream_name: &str,
        _tenant_id: &Option<String>,
    ) -> Result<bool, ObjectStorageError> {
        // LocalFS has no tenants and list_streams accepts only the global
        // metadata file; avoid its unsupported list_with_delimiter operation.
        Ok(fs::try_exists(
            self.root
                .join(stream_name)
                .join(STREAM_ROOT_DIRECTORY)
                .join(STREAM_METADATA_FILE_NAME),
        )
        .await?)
    }

    async fn schema_objects(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<Vec<(String, Bytes)>, ObjectStorageError> {
        let prefix = RelativePathBuf::from_iter([
            tenant_id
                .as_deref()
                .filter(|t| !t.is_empty() && *t != crate::parseable::DEFAULT_TENANT)
                .unwrap_or(""),
            stream_name,
            STREAM_ROOT_DIRECTORY,
        ]);
        let mut entries = fs::read_dir(prefix.to_path(&self.root)).await?;
        let mut schemas = Vec::new();
        let mut files_scanned = 0;
        while let Some(entry) = entries.next_entry().await? {
            files_scanned += 1;
            let name = entry.file_name().to_string_lossy().into_owned();
            if !is_upload_temp(&entry.path()) && name.contains(".schema") {
                let bytes = self.get_object(&prefix.join(&name), tenant_id).await?;
                schemas.push((name, bytes));
            }
        }
        super::object_storage::record_metadata_listing(files_scanned, tenant_id);
        Ok(schemas)
    }

    /// currently it is not using the starts_with_pattern
    async fn get_objects(
        &self,
        base_path: Option<&RelativePath>,
        filter_func: Box<dyn Fn(String) -> bool + std::marker::Send + 'static>,
        tenant_id: &Option<String>,
    ) -> Result<Vec<Bytes>, ObjectStorageError> {
        let prefix = if let Some(path) = base_path {
            path.to_path(&self.root)
        } else {
            self.root.clone()
        };
        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);

        let entries_result = fs::read_dir(&prefix).await;
        let mut entries = match entries_result {
            Ok(entries) => entries,
            Err(err) => {
                return Err(err.into());
            }
        };

        let mut res = Vec::new();
        let mut files_scanned = 0;
        while let Some(entry) = entries.next_entry().await? {
            if is_upload_temp(&entry.path()) {
                continue;
            }
            let path = entry
                .path()
                .file_name()
                .ok_or(ObjectStorageError::NoSuchKey(
                    "Dir Entry suggests no file present".to_string(),
                ))?
                .to_str()
                .expect("file name is parseable to str")
                .to_owned();

            files_scanned += 1;
            let ingestor_file = filter_func(path);

            if !ingestor_file {
                continue;
            }

            let file_result = fs::read(entry.path()).await;
            match file_result {
                Ok(file) => {
                    // Record total files scanned
                    increment_files_scanned_in_object_store_calls_by_date(
                        "GET",
                        1,
                        &Utc::now().date_naive().to_string(),
                        tenant_str,
                    );
                    increment_object_store_calls_by_date(
                        "GET",
                        &Utc::now().date_naive().to_string(),
                        tenant_str,
                    );
                    res.push(file.into());
                }
                Err(err) => {
                    return Err(err.into());
                }
            }
        }

        increment_files_scanned_in_object_store_calls_by_date(
            "LIST",
            files_scanned as u64,
            &Utc::now().date_naive().to_string(),
            tenant_str,
        );
        increment_object_store_calls_by_date(
            "LIST",
            &Utc::now().date_naive().to_string(),
            tenant_str,
        );

        Ok(res)
    }

    async fn put_object(
        &self,
        path: &RelativePath,
        resource: Bytes,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let invalidation_path = self.path_in_root(path);
        let res = if is_dashboard_metadata(path) {
            self.metadata_with_lock(path, move |path, lock| {
                rotate_metadata_generation(lock)?;
                atomic_metadata_write(path, &resource)?;
                Ok(())
            })
            .await
            .map_err(local_metadata_error)
        } else if is_immutable_parquet_key(path) {
            let path = invalidation_path.clone();
            let root = self.root.clone();
            tokio::task::spawn_blocking(move || atomic_parquet_write(&root, &path, &resource))
                .await
                .map_err(ObjectStorageError::from)?
        } else {
            // `manifest.json`, `.stream.json`, `.schema` and the like. A
            // truncating write in place would leave an empty or partial
            // object behind if the process died in the middle of it.
            let path = invalidation_path.clone();
            let root = self.root.clone();
            tokio::task::spawn_blocking(move || put_plain_object(&root, &path, &resource))
                .await
                .map_err(ObjectStorageError::from)?
        };
        if res.is_ok() {
            notify_local_cache_invalidated(&invalidation_path, false);
            // Record single file written successfully
            increment_files_scanned_in_object_store_calls_by_date(
                "PUT",
                1,
                &Utc::now().date_naive().to_string(),
                tenant_str,
            );
            increment_object_store_calls_by_date(
                "PUT",
                &Utc::now().date_naive().to_string(),
                tenant_str,
            );
        }

        res
    }

    async fn delete_prefix(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let path = self.path_in_root(path);
        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let _invalidate = InvalidateOnDrop {
            path: &path,
            is_prefix: true,
        };

        let result = tokio::fs::remove_dir_all(&path).await;
        if result.is_ok() {
            increment_object_store_calls_by_date(
                "DELETE",
                &Utc::now().date_naive().to_string(),
                tenant_str,
            );
        }
        result?;
        Ok(())
    }

    async fn delete_object(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        if path
            .components()
            .any(|component| matches!(component, relative_path::Component::ParentDir))
        {
            return Err(ObjectStorageError::PathTraversal {
                attempted: path.to_path(&self.root),
                root: self.root.clone(),
            });
        }

        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let target_path = self.path_in_root(path);
        let _invalidate = InvalidateOnDrop {
            path: &target_path,
            is_prefix: false,
        };
        let result = if is_dashboard_metadata(path) {
            self.metadata_with_lock(path, |path, lock| {
                rotate_metadata_generation(lock)?;
                std::fs::remove_file(path).map_err(ObjectStorageError::from)?;
                sync_metadata_parent(path)?;
                Ok(())
            })
            .await
            .map_err(local_metadata_error)
        } else {
            tokio::fs::remove_file(&target_path)
                .await
                .map_err(ObjectStorageError::from)
        };
        if result.is_ok() {
            // Record single file deleted successfully
            increment_files_scanned_in_object_store_calls_by_date(
                "DELETE",
                1,
                &Utc::now().date_naive().to_string(),
                tenant_str,
            );
            increment_object_store_calls_by_date(
                "DELETE",
                &Utc::now().date_naive().to_string(),
                tenant_str,
            );
        }

        result?;
        Ok(())
    }

    async fn check(&self, tenant_id: &Option<String>) -> Result<(), ObjectStorageError> {
        let result = fs::create_dir_all(&self.root).await;
        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        if result.is_ok() {
            increment_object_store_calls_by_date(
                "HEAD",
                &Utc::now().date_naive().to_string(),
                tenant_str,
            );
        }

        result.map_err(|e| ObjectStorageError::UnhandledError(e.into()))
    }

    async fn delete_stream(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let path = self.root.join(stream_name);
        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let _invalidate = InvalidateOnDrop {
            path: &path,
            is_prefix: true,
        };

        let result = fs::remove_dir_all(&path).await;
        if result.is_ok() {
            increment_object_store_calls_by_date(
                "DELETE",
                &Utc::now().date_naive().to_string(),
                tenant_str,
            );
        }

        Ok(result?)
    }

    async fn try_delete_node_meta(
        &self,
        node_filename: String,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let path = self.root.join(node_filename);
        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);

        let result = fs::remove_file(path).await;
        if result.is_ok() {
            increment_object_store_calls_by_date(
                "DELETE",
                &Utc::now().date_naive().to_string(),
                tenant_str,
            );
        }

        Ok(result?)
    }

    async fn list_streams(&self) -> Result<HashSet<LogStream>, ObjectStorageError> {
        let ignore_dir = &NOT_STREAM_DIRECTORIES;

        let result = fs::read_dir(&self.root).await;
        let directories = match result {
            Ok(read_dir) => {
                increment_object_store_calls_by_date(
                    "LIST",
                    &Utc::now().date_naive().to_string(),
                    DEFAULT_TENANT,
                );
                ReadDirStream::new(read_dir)
            }
            Err(err) => {
                return Err(err.into());
            }
        };

        let entries: Vec<DirEntry> = directories.try_collect().await?;
        let entries = entries
            .into_iter()
            .map(|entry| dir_with_stream(entry, ignore_dir));

        let logstream_dirs: Vec<Option<String>> =
            FuturesUnordered::from_iter(entries).try_collect().await?;

        let logstreams = logstream_dirs.into_iter().flatten().collect();

        Ok(logstreams)
    }

    async fn list_old_streams(&self) -> Result<HashSet<LogStream>, ObjectStorageError> {
        let ignore_dir = &NOT_STREAM_DIRECTORIES;

        let result = fs::read_dir(&self.root).await;
        let directories = match result {
            Ok(read_dir) => {
                increment_object_store_calls_by_date(
                    "LIST",
                    &Utc::now().date_naive().to_string(),
                    DEFAULT_TENANT,
                );
                ReadDirStream::new(read_dir)
            }
            Err(err) => {
                return Err(err.into());
            }
        };

        let entries: Vec<DirEntry> = directories.try_collect().await?;
        let entries = entries
            .into_iter()
            .map(|entry| dir_with_old_stream(entry, ignore_dir));

        let logstream_dirs: Vec<Option<String>> =
            FuturesUnordered::from_iter(entries).try_collect().await?;

        let logstreams = logstream_dirs.into_iter().flatten().collect();

        Ok(logstreams)
    }

    async fn list_dirs(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError> {
        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let result = fs::read_dir(&self.root).await;
        let read_dir = match result {
            Ok(read_dir) => {
                increment_object_store_calls_by_date(
                    "LIST",
                    &Utc::now().date_naive().to_string(),
                    tenant_str,
                );
                read_dir
            }
            Err(err) => {
                if err.kind() == std::io::ErrorKind::NotFound {
                    return Ok(Vec::new());
                }

                return Err(err.into());
            }
        };

        let dirs = ReadDirStream::new(read_dir)
            .try_collect::<Vec<DirEntry>>()
            .await?
            .into_iter()
            .map(dir_name);

        let dirs = FuturesUnordered::from_iter(dirs)
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();

        Ok(dirs)
    }

    async fn list_dirs_relative(
        &self,
        relative_path: &RelativePath,
        _tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError> {
        let root = self.path_in_root(relative_path);

        let result = fs::read_dir(root).await;
        let read_dir = match result {
            Ok(read_dir) => read_dir,
            Err(err) => {
                if err.kind() == std::io::ErrorKind::NotFound {
                    return Ok(Vec::new());
                }

                return Err(err.into());
            }
        };

        let dirs = ReadDirStream::new(read_dir)
            .try_collect::<Vec<DirEntry>>()
            .await?
            .into_iter()
            .map(dir_name);

        let dirs = FuturesUnordered::from_iter(dirs)
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();

        Ok(dirs)
    }

    async fn list_parquet_files_relative(
        &self,
        relative_path: &RelativePath,
        _tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError> {
        let root = self.path_in_root(relative_path);

        let read_dir = match fs::read_dir(root).await {
            Ok(read_dir) => read_dir,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => return Err(err.into()),
        };

        let entries = ReadDirStream::new(read_dir)
            .try_collect::<Vec<DirEntry>>()
            .await?;
        let mut files = Vec::new();
        for entry in entries {
            let path = entry.path();
            if is_upload_temp(&path) || is_legacy_metadata_temp(&path) {
                continue;
            }
            if entry.file_type().await?.is_file()
                && let Some(name) = entry.file_name().to_str()
                && name.ends_with(".parquet")
            {
                files.push(name.to_owned());
            }
        }
        Ok(files)
    }

    async fn list_dates(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError> {
        let path = self.root.join(stream_name);
        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);

        let result = fs::read_dir(&path).await;
        let read_dir = match result {
            Ok(read_dir) => {
                increment_object_store_calls_by_date(
                    "LIST",
                    &Utc::now().date_naive().to_string(),
                    tenant_str,
                );
                read_dir
            }
            Err(err) => {
                if err.kind() == std::io::ErrorKind::NotFound {
                    return Ok(Vec::new());
                }

                return Err(err.into());
            }
        };

        let directories = ReadDirStream::new(read_dir);
        let entries: Vec<DirEntry> = directories.try_collect().await?;
        let entries = entries.into_iter().map(dir_name);
        let dates: Vec<_> = FuturesUnordered::from_iter(entries).try_collect().await?;

        Ok(dates.into_iter().flatten().collect())
    }

    async fn list_hours(
        &self,
        stream_name: &str,
        date: &str,
        _tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError> {
        let path = self.root.join(stream_name).join(date);
        let directories = ReadDirStream::new(fs::read_dir(&path).await?);
        let entries: Vec<DirEntry> = directories.try_collect().await?;
        let entries = entries.into_iter().map(dir_name);
        let hours: Vec<_> = FuturesUnordered::from_iter(entries).try_collect().await?;
        Ok(hours
            .into_iter()
            .flatten()
            .filter(|dir| dir.starts_with("hour="))
            .collect())
    }

    async fn list_minutes(
        &self,
        stream_name: &str,
        date: &str,
        hour: &str,
        _tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError> {
        let path = self.root.join(stream_name).join(date).join(hour);
        // Propagate any read_dir errors instead of swallowing them
        let directories = ReadDirStream::new(fs::read_dir(&path).await?);
        let entries: Vec<DirEntry> = directories.try_collect().await?;
        let entries = entries.into_iter().map(dir_name);
        let minutes: Vec<_> = FuturesUnordered::from_iter(entries).try_collect().await?;
        // Filter down to only the "minute=" prefixed directories
        Ok(minutes
            .into_iter()
            .flatten()
            .filter(|dir| dir.starts_with("minute="))
            .collect())
    }

    async fn upload_file(
        &self,
        key: &str,
        path: &Path,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let op = CopyOptions {
            overwrite: true,
            skip_exist: true,
            ..CopyOptions::default()
        };
        let to_path = self.root.join(key);

        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        if let Some(path) = to_path.parent() {
            fs::create_dir_all(path).await?;
        }

        let result = fs_extra::file::copy(path, &to_path, &op);
        notify_local_cache_invalidated(&to_path, false);
        match result {
            Ok(_) => {
                increment_object_store_calls_by_date(
                    "PUT",
                    &Utc::now().date_naive().to_string(),
                    tenant_str,
                );
                Ok(())
            }
            Err(err) => Err(err.into()),
        }
    }

    fn absolute_url(&self, prefix: &RelativePath) -> object_store::path::Path {
        object_store::path::Path::parse(
            format!("{}", self.root.join(prefix.as_str()).display())
                .trim_start_matches(std::path::MAIN_SEPARATOR),
        )
        .unwrap()
    }

    fn query_prefixes(&self, prefixes: Vec<String>) -> Vec<ListingTableUrl> {
        prefixes
            .into_iter()
            .filter_map(|prefix| {
                let path = self.root.join(prefix.trim_start_matches('/'));
                ListingTableUrl::parse(path.to_string_lossy()).ok()
            })
            .collect()
    }

    fn store_url(&self) -> url::Url {
        url::Url::parse("file:///").unwrap()
    }

    async fn metadata_inventory(
        &self,
    ) -> Result<Vec<(String, chrono::DateTime<chrono::Utc>)>, ObjectStorageError> {
        let mut dirs = vec![self.root.clone()];
        let mut keys = Vec::new();
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(dir)? {
                let entry = entry?;
                // A private file of a write in flight, or one a crash left
                // behind, is no object. It may also be gone before it can be
                // examined.
                if is_upload_temp(&entry.path()) || is_legacy_metadata_temp(&entry.path()) {
                    continue;
                }
                let meta = entry.metadata()?;
                if entry.file_type()?.is_symlink() {
                    continue;
                }
                if meta.is_dir() {
                    if !entry.file_name().to_string_lossy().starts_with("hour=")
                        && !entry.file_name().to_string_lossy().starts_with("minute=")
                    {
                        dirs.push(entry.path());
                    }
                } else if !entry.file_name().to_string_lossy().ends_with(".parquet") {
                    keys.push((
                        entry
                            .path()
                            .strip_prefix(&self.root)
                            .unwrap()
                            .to_string_lossy()
                            .into_owned(),
                        meta.modified()?.into(),
                    ));
                }
            }
        }
        keys.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(keys)
    }

    async fn list_with_delimiter(
        &self,
        _prefix: Option<object_store::path::Path>,
    ) -> Result<ListResult, ObjectStorageError> {
        Err(ObjectStorageError::UnhandledError(Box::new(
            std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "list_with_delimiter is not implemented for LocalFS",
            ),
        )))
    }

    fn get_bucket_name(&self) -> String {
        self.root
            .iter()
            .next_back()
            .expect("can be unwrapped without checking as the path is absolute")
            .to_str()
            .expect("valid unicode")
            .to_string()
    }
}

async fn dir_with_old_stream(
    entry: DirEntry,
    ignore_dirs: &[&str],
) -> Result<Option<String>, ObjectStorageError> {
    let dir_name = entry
        .path()
        .file_name()
        .expect("valid path")
        .to_str()
        .expect("valid unicode")
        .to_owned();

    if is_upload_temp(&entry.path()) || ignore_dirs.contains(&dir_name.as_str()) {
        return Ok(None);
    }

    if entry.file_type().await?.is_dir() {
        let path = entry.path();

        // even in ingest mode, we should only look for the global stream metadata file
        let stream_json_path = path.join(STREAM_METADATA_FILE_NAME);

        if stream_json_path.exists() {
            Ok(Some(dir_name))
        } else {
            let err: Box<dyn std::error::Error + Send + Sync + 'static> =
                format!("found {}", entry.path().display()).into();
            Err(ObjectStorageError::UnhandledError(err))
        }
    } else {
        Ok(None)
    }
}

async fn dir_with_stream(
    entry: DirEntry,
    ignore_dirs: &[&str],
) -> Result<Option<String>, ObjectStorageError> {
    let dir_name = entry
        .path()
        .file_name()
        .expect("valid path")
        .to_str()
        .expect("valid unicode")
        .to_owned();

    if is_upload_temp(&entry.path()) || ignore_dirs.contains(&dir_name.as_str()) {
        return Ok(None);
    }

    if entry.file_type().await?.is_dir() {
        let path = entry.path();

        // even in ingest mode, we should only look for the global stream metadata file
        let stream_json_path = path
            .join(STREAM_ROOT_DIRECTORY)
            .join(STREAM_METADATA_FILE_NAME);

        if stream_json_path.exists() {
            Ok(Some(dir_name))
        } else {
            let err: Box<dyn std::error::Error + Send + Sync + 'static> =
                format!("found {}", entry.path().display()).into();
            Err(ObjectStorageError::UnhandledError(err))
        }
    } else {
        Ok(None)
    }
}

async fn dir_name(entry: DirEntry) -> Result<Option<String>, ObjectStorageError> {
    if entry.file_name() == METADATA_LOCK_DIRECTORY || is_upload_temp(&entry.path()) {
        return Ok(None);
    }
    if entry.file_type().await?.is_dir() {
        let dir_name = entry
            .path()
            .file_name()
            .expect("valid path")
            .to_str()
            .expect("valid unicode")
            .to_owned();
        Ok(Some(dir_name))
    } else {
        Ok(None)
    }
}

// BEGIN localfs-copy helper (extracted verbatim by the standalone upload harness)

// Reserved for operation-owned copies. No object suffix (in particular .parquet)
// is retained, so query file discovery cannot mistake these for published data.
const UPLOAD_TEMP_PREFIX: &str = ".parseable-upload-";
const UPLOAD_COPY_BUFFER_SIZE: usize = 256 * 1024;

/// Copies the unread remainder of `source` to `dest` and returns its length.
///
/// On Linux `std::io::copy` between two files stays inside the kernel. It
/// uses `copy_file_range(2)`, which shares extents instead of copying them
/// where the filesystem can, `sendfile(2)` across filesystems, and a
/// read/write loop of its own only when neither works. Elsewhere it is just
/// that loop with a small buffer, so the file is streamed through a larger
/// one here.
fn copy_file_buffered(
    source: &mut std::fs::File,
    dest: &mut std::fs::File,
) -> std::io::Result<u64> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        std::io::copy(source, dest)
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    {
        copy_file_chunked(source, dest)
    }
}

/// The portable streaming copy: one 256 KiB buffer, whatever the file's size.
#[cfg(any(test, not(any(target_os = "linux", target_os = "android"))))]
fn copy_file_chunked(source: &mut std::fs::File, dest: &mut std::fs::File) -> std::io::Result<u64> {
    use std::io::{Read, Write};

    let mut buf = vec![0u8; UPLOAD_COPY_BUFFER_SIZE];
    let mut total = 0u64;
    loop {
        let read = match source.read(&mut buf) {
            Ok(0) => return Ok(total),
            Ok(read) => read,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        };
        dest.write_all(&buf[..read])?;
        total += read as u64;
    }
}

/// Streams a regular source into an operation-private, same-directory file and
/// publishes it with a no-replace hard link. Only the private name is cleaned up.
///
/// Existing destinations (including dangling symlinks), setup failures and failed
/// publication use the original buffered read + put_object path. If copying has
/// consumed the source, restore its initial position before returning it. Thus a
/// destination appearing during copying still gets buffered overwrite semantics
/// (including symlink, hard-link and mode behavior). put_object makes the
/// overwrite of a plain file atomic; one through a link is written in place.
/// Copy failures retain their original error and never unlink to_path.
///
/// Only non-Parquet objects are published this way. A `.parquet` object that
/// cannot be hard-linked goes through `atomic_replace_parquet_from_file`.
async fn copy_into_new_file(
    source: fs::File,
    to_path: &Path,
) -> Result<Option<fs::File>, ObjectStorageError> {
    copy_into_new_file_with(
        source,
        to_path,
        copy_file_buffered,
        |temp, final_path| std::fs::hard_link(temp, final_path),
        |_, _| {},
    )
    .await
}

// Hooks belong to a single invocation, including when its blocking task outlives
// the async waiter. Tests can schedule writers at real ownership boundaries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UploadCopyStage {
    TempCreated,
    CopyFailed,
    BeforePublish,
}

async fn copy_into_new_file_with<C, P, H>(
    source: fs::File,
    to_path: &Path,
    copy: C,
    publish: P,
    mut hook: H,
) -> Result<Option<fs::File>, ObjectStorageError>
where
    C: FnOnce(&mut std::fs::File, &mut std::fs::File) -> std::io::Result<u64> + Send + 'static,
    P: FnOnce(&Path, &Path) -> std::io::Result<()> + Send + 'static,
    H: FnMut(UploadCopyStage, &Path) + Send + 'static,
{
    let mut source = source.into_std().await;
    let to_path = to_path.to_path_buf();
    let copied = tokio::task::spawn_blocking(move || -> Result<_, ObjectStorageError> {
        use std::io::{Seek, SeekFrom};

        if !source.metadata().is_ok_and(|meta| meta.is_file()) {
            return Ok(Some(source));
        }
        // symlink_metadata also catches dangling symlinks. Any other lookup
        // error belongs to the buffered path, after it has read the source.
        match std::fs::symlink_metadata(&to_path) {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            _ => return Ok(Some(source)),
        }
        let Some(parent) = to_path.parent() else {
            return Ok(Some(source));
        };
        if std::fs::create_dir_all(parent).is_err() {
            // Preserve source-read-error priority over parent/setup errors.
            return Ok(Some(source));
        }
        let Ok(position) = source.stream_position() else {
            return Ok(Some(source));
        };
        let Ok(mut temp) = UploadTemp::create(parent, &to_path) else {
            return Ok(Some(source));
        };
        hook(UploadCopyStage::TempCreated, &temp.path);
        if let Err(err) = copy(&mut source, temp.file.as_mut().expect("open copy file")) {
            hook(UploadCopyStage::CopyFailed, &temp.path);
            // Drop closes and removes only this invocation's private name.
            return Err(err.into());
        }
        // Persist copied data before publishing so cross-device fallback has
        // the same crash durability as the hard-link and atomic-put paths.
        temp.file.as_mut().expect("open copy file").sync_all()?;
        // Close before linking/cleanup, including on platforms with restrictive
        // file-sharing rules.
        drop(temp.file.take());
        hook(UploadCopyStage::BeforePublish, &temp.path);
        if publish(&temp.path, &to_path).is_err() {
            // hard_link does not replace a concurrent destination. Unsupported
            // publication also falls back. A failed rewind must fail the upload,
            // never hand an EOF-positioned source to the buffered writer.
            source.seek(SeekFrom::Start(position))?;
            return Ok(Some(source));
        }
        // The new name is durable only once its directory is. A failed sync
        // is reported, never taken for an object that a crash could drop.
        sync_upload_parent_directory(parent)?;
        Ok(None)
    })
    .await??;
    Ok(copied.map(fs::File::from_std))
}

struct UploadTemp {
    path: PathBuf,
    file: Option<std::fs::File>,
}

impl UploadTemp {
    const COLLISION_ATTEMPTS: usize = 16;

    fn create(parent: &Path, final_path: &Path) -> std::io::Result<Self> {
        Self::create_with_name(parent, final_path, || {
            format!("{UPLOAD_TEMP_PREFIX}{}.tmp", uuid::Uuid::new_v4())
        })
    }

    fn create_with_name(
        parent: &Path,
        final_path: &Path,
        mut name: impl FnMut() -> String,
    ) -> std::io::Result<Self> {
        for _ in 0..Self::COLLISION_ATTEMPTS {
            let path = parent.join(name());
            // Even an accidental random-name match must not make the public
            // name operation-owned. Such a match consumes one bounded attempt.
            if path == final_path {
                continue;
            }
            // Default creation mode is 0666 & umask, just like fs::write. The
            // tempfile crate's restrictive mode would change the object mode.
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
            {
                Ok(file) => {
                    return Ok(Self {
                        path,
                        file: Some(file),
                    });
                }
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err),
            }
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "upload temporary name collision limit reached",
        ))
    }
}

impl Drop for UploadTemp {
    fn drop(&mut self) {
        drop(self.file.take());
        // Best effort, also during unwinding. A crash or failed unlink may leave
        // private residue, excluded from listings; never remove a public name.
        let _ = std::fs::remove_file(&self.path);
    }
}

// END localfs-copy helper

enum HardLinkResult {
    Linked,
    /// The staged file could not be linked and is copied instead.
    Copy(fs::File),
}

enum HardLinkBlockingOutcome {
    Linked,
    Copy(std::fs::File),
}

/// Zero-copy fast path for publishing an immutable regular file into a new
/// destination on the same filesystem via `hard_link`.
///
/// - A source that cannot be opened fails here, before any destination
///   directory is created.
/// - A destination that already is this very file is the retry of an upload
///   that went through: its directory entries are synced again and nothing is
///   copied.
/// - Everything else that keeps the file from being linked hands the open
///   source back, to be streamed by [`atomic_replace_parquet_from_file`]: a
///   source that is not a regular file or is reached through a symlink, a
///   destination that exists or appears concurrently, a parent that cannot be
///   created, and any `hard_link` failure such as cross-device `EXDEV`,
///   `Unsupported` or `PermissionDenied`.
/// - On success the destination's directory entries are synced up to the
///   store root, so the new name is durable before callers unlink `src_path`.
async fn hard_link_into_new_file_with<L>(
    root: &Path,
    src_path: &Path,
    to_path: &Path,
    link: L,
) -> Result<HardLinkResult, ObjectStorageError>
where
    L: FnOnce(&Path, &Path) -> std::io::Result<()> + Send + 'static,
{
    let root = root.to_path_buf();
    let src_path = src_path.to_path_buf();
    let to_path = to_path.to_path_buf();
    let outcome = tokio::task::spawn_blocking(move || -> Result<_, ObjectStorageError> {
        let source = std::fs::OpenOptions::new().read(true).open(&src_path)?;
        let Ok(src_fd_meta) = source.metadata() else {
            return Ok(HardLinkBlockingOutcome::Copy(source));
        };
        if !src_fd_meta.is_file() {
            return Ok(HardLinkBlockingOutcome::Copy(source));
        }
        // symlink_metadata also catches dangling symlinks. A destination that
        // cannot be examined is left to the copy, which reports why after it
        // has read the source.
        match std::fs::symlink_metadata(&to_path) {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            #[cfg(unix)]
            Ok(dst_meta)
                if dst_meta.file_type().is_file() && same_unix_inode(&src_fd_meta, &dst_meta) =>
            {
                if let Some(parent) = to_path.parent().filter(|p| !p.as_os_str().is_empty()) {
                    sync_upload_directories(&root, parent)?;
                }
                drop(source);
                return Ok(HardLinkBlockingOutcome::Linked);
            }
            _ => return Ok(HardLinkBlockingOutcome::Copy(source)),
        }
        // Only hard-link when src_path itself is a regular file (not a symlink)
        // referring to the exact inode we opened; otherwise stream via copy.
        let Ok(src_path_meta) = std::fs::symlink_metadata(&src_path) else {
            return Ok(HardLinkBlockingOutcome::Copy(source));
        };
        if !src_path_meta.file_type().is_file() {
            return Ok(HardLinkBlockingOutcome::Copy(source));
        }
        #[cfg(unix)]
        if !same_unix_inode(&src_fd_meta, &src_path_meta) {
            return Ok(HardLinkBlockingOutcome::Copy(source));
        }
        let Some(parent) = to_path.parent().filter(|p| !p.as_os_str().is_empty()) else {
            return Ok(HardLinkBlockingOutcome::Copy(source));
        };
        if std::fs::create_dir_all(parent).is_err() {
            // The copy meets the same error and reports it, after any error
            // from reading the source.
            return Ok(HardLinkBlockingOutcome::Copy(source));
        }
        match link(&src_path, &to_path) {
            Ok(()) => {
                drop(source);
                notify_local_cache_invalidated(&to_path, false);
                sync_upload_directories(&root, parent)?;
                Ok(HardLinkBlockingOutcome::Linked)
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                #[cfg(unix)]
                if let Ok(dst_meta) = std::fs::symlink_metadata(&to_path)
                    && dst_meta.file_type().is_file()
                    && same_unix_inode(&src_fd_meta, &dst_meta)
                {
                    drop(source);
                    notify_local_cache_invalidated(&to_path, false);
                    sync_upload_directories(&root, parent)?;
                    return Ok(HardLinkBlockingOutcome::Linked);
                }
                Ok(HardLinkBlockingOutcome::Copy(source))
            }
            Err(err) => {
                if err.kind() == std::io::ErrorKind::CrossesDevices {
                    warn_cross_device_upload_once(&src_path, &to_path);
                }
                Ok(HardLinkBlockingOutcome::Copy(source))
            }
        }
    })
    .await??;

    Ok(match outcome {
        HardLinkBlockingOutcome::Linked => HardLinkResult::Linked,
        HardLinkBlockingOutcome::Copy(file) => HardLinkResult::Copy(fs::File::from_std(file)),
    })
}

#[cfg(unix)]
fn same_unix_inode(a: &std::fs::Metadata, b: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    a.dev() == b.dev() && a.ino() == b.ino()
}

/// Whether this is the first staged file the process finds on another
/// filesystem than its destination.
fn first_cross_device_upload() -> bool {
    static SEEN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    !SEEN.swap(true, std::sync::atomic::Ordering::Relaxed)
}

/// Says once per process that uploads are being copied instead of linked.
fn warn_cross_device_upload_once(src_path: &Path, to_path: &Path) {
    if first_cross_device_upload() {
        tracing::warn!(
            "Staged file {} is on a different filesystem than its destination {}, so uploads to the local store are copied instead of hard-linked. Placing the staging directory and the data directory on the same filesystem enables zero-copy hard-linking, which saves writing every Parquet file to disk a second time (about 100 bytes per ingested line).",
            src_path.display(),
            to_path.display()
        );
    }
}

/// Publishes an open source as a `.parquet` object when it could not be
/// hard-linked: one streamed copy into a private file in the destination's
/// directory, `sync_all`, an atomic `rename`, and a sync of the directory
/// entries up to the store root.
///
/// The rename serves a new destination and an existing one alike, so a
/// destination that appears while the copy runs costs no second copy. It
/// never writes into the inode it replaces, which may be hard-linked to a
/// staged file that a query lease still reads. Only one copy buffer is held
/// in memory, whatever the file's size and whichever step fails.
async fn atomic_replace_parquet_from_file(
    root: &Path,
    source: fs::File,
    to_path: &Path,
) -> Result<(), ObjectStorageError> {
    atomic_replace_parquet_from_file_with(root, source, to_path, copy_file_buffered).await
}

/// [`atomic_replace_parquet_from_file`] with the copy step injected, so that
/// tests can count copies and interleave other writers with one.
async fn atomic_replace_parquet_from_file_with<C>(
    root: &Path,
    source: fs::File,
    to_path: &Path,
    copy: C,
) -> Result<(), ObjectStorageError>
where
    C: FnOnce(&mut std::fs::File, &mut std::fs::File) -> std::io::Result<u64> + Send + 'static,
{
    let mut source = source.into_std().await;
    let root = root.to_path_buf();
    let to_path = to_path.to_path_buf();
    tokio::task::spawn_blocking(move || -> Result<(), ObjectStorageError> {
        use std::io::Seek;

        // A staged file is complete before it is uploaded, so what is left of
        // a regular source has a known length. Any other source ends where
        // it ends.
        let expected = match source.metadata() {
            Ok(metadata) if metadata.is_file() => {
                Some(metadata.len().saturating_sub(source.stream_position()?))
            }
            _ => None,
        };
        let (mut temp, copied) = copy_source_into_private_file(&mut source, &to_path, copy)?;
        if let Some(expected) = expected {
            verify_copied_length(copied, expected)?;
        }
        let private = temp.file.take().expect("open temp file");
        // Persist the data before it gets its public name, so that a crash
        // cannot leave the name on a file that is not all there.
        private.sync_all()?;
        // Close before renaming, including on platforms with restrictive
        // file-sharing rules.
        drop(private);
        std::fs::rename(&temp.path, &to_path)?;
        notify_local_cache_invalidated(&to_path, false);
        if let Some(parent) = to_path.parent() {
            sync_upload_directories(&root, parent)?;
        }
        Ok(())
    })
    .await?
}

/// Streams the unread remainder of `source` into a private file next to
/// `to_path`, and returns that file with the number of bytes it was given.
///
/// The first buffer is read before anything is created: a source that cannot
/// be read, a directory for one, fails on its own error and leaves no trace
/// in the store. If the private file then cannot be set up, the rest of the
/// source is still read through. An error from reading the source so keeps
/// its precedence over the set-up error, as it had when the whole file was
/// read into memory before the destination was looked at.
fn copy_source_into_private_file<C>(
    source: &mut std::fs::File,
    to_path: &Path,
    copy: C,
) -> Result<(UploadTemp, u64), ObjectStorageError>
where
    C: FnOnce(&mut std::fs::File, &mut std::fs::File) -> std::io::Result<u64>,
{
    use std::io::Write;

    let mut head = vec![0u8; UPLOAD_COPY_BUFFER_SIZE];
    let head_len = read_until_full(source, &mut head)?;
    let private = match to_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        Some(parent) => {
            std::fs::create_dir_all(parent).and_then(|()| UploadTemp::create(parent, to_path))
        }
        None => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "parquet object path has no parent directory",
        )),
    };
    let mut temp = match private {
        Ok(temp) => temp,
        Err(setup_error) => {
            while read_until_full(source, &mut head)? != 0 {}
            return Err(setup_error.into());
        }
    };
    let file = temp.file.as_mut().expect("open temp file");
    file.write_all(&head[..head_len])?;
    // A whole buffer is a multiple of every block size in use, so the kernel
    // can still share the extents of the remainder instead of copying them.
    drop(head);
    let copied = head_len as u64 + copy(source, file)?;
    Ok((temp, copied))
}

/// Fills `buf` from `source`, stopping short only at the end of the file.
fn read_until_full(source: &mut std::fs::File, buf: &mut [u8]) -> std::io::Result<usize> {
    use std::io::Read;

    let mut filled = 0;
    while filled < buf.len() {
        match source.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(read) => filled += read,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(filled)
}

/// A copy of any other length than its source had is not a copy of it: the
/// source was truncated or appended to while it was read. The object-store
/// uploads make the same check.
fn verify_copied_length(copied: u64, expected: u64) -> std::io::Result<()> {
    match copied.cmp(&expected) {
        std::cmp::Ordering::Equal => Ok(()),
        std::cmp::Ordering::Less => Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!("file ended after {copied} of {expected} bytes during upload"),
        )),
        std::cmp::Ordering::Greater => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("file grew beyond {expected} bytes during upload"),
        )),
    }
}

/// Writes an immutable `.parquet` object via a fresh private temporary file
/// and atomic rename, so overwriting a key never truncates or mutates an
/// existing inode in place (which may be hard-linked to a staging file held
/// open by a concurrent query lease).
fn atomic_parquet_write(root: &Path, path: &Path, bytes: &[u8]) -> Result<(), ObjectStorageError> {
    use std::io::Write;
    let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "parquet object path has no parent directory",
        )
        .into());
    };
    std::fs::create_dir_all(parent)?;
    let mut temp = UploadTemp::create(parent, path)?;
    {
        let file = temp.file.as_mut().expect("open temp file");
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    drop(temp.file.take());
    std::fs::rename(&temp.path, path)?;
    notify_local_cache_invalidated(path, false);
    sync_upload_directories(root, parent)?;
    Ok(())
}

/// Writes a non-Parquet object that is not dashboard metadata: a
/// `manifest.json`, `.stream.json`, `.schema`, an alert and the like.
///
/// The object is committed the way dashboard metadata is: a private file is
/// written and synced, renamed over the name, and the directory entries are
/// synced up to the store root. A crash so leaves the old object or the new
/// one, never an empty or partial one, and a concurrent reader never sees a
/// write in progress.
///
/// A name that only a write through it can serve keeps the write in place it
/// always had, see [`replace_plain_object`]. That write is synced as well.
fn put_plain_object(root: &Path, path: &Path, bytes: &[u8]) -> Result<(), ObjectStorageError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if !replace_plain_object(path, bytes)? {
        let res = write_plain_object_in_place(path, bytes);
        notify_local_cache_invalidated(path, false);
        res?;
    }
    match path.parent().filter(|p| !p.as_os_str().is_empty()) {
        Some(parent) => sync_upload_directories(root, parent),
        None => Ok(()),
    }
}

/// Commits `bytes` under `path` by renaming a synced private file over it,
/// and returns `true`. Returns `false`, with nothing changed, where the name
/// has to be written through instead to keep what it stands for:
///
/// - a symlink, which is followed to its target; a file with other hard
///   links, whose holders see the write; and anything that is not a regular
///   file, such as a directory, which fails as it always has;
/// - a file that belongs to another owner, which a replacement would hand to
///   this process;
/// - a directory in which no private file can be created.
///
/// A file this process may not write to is not replaced either. It fails
/// with the error that opening it for writing gives, although a rename over
/// it would have gone through. The replacement carries the mode of the file
/// it replaces.
fn replace_plain_object(path: &Path, bytes: &[u8]) -> Result<bool, ObjectStorageError> {
    use std::io::Write;

    let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) else {
        return Ok(false);
    };
    let replaced = match std::fs::symlink_metadata(path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => return Err(err.into()),
        Ok(existing) if is_sole_name_of_regular_file(&existing) => Some(existing),
        Ok(_) => return Ok(false),
    };
    let mut temp = match UploadTemp::create(parent, path) {
        Ok(temp) => temp,
        // Only fall back to in-place writes when the parent directory denies
        // creating a sibling temp file for an existing writable target; never
        // fall back on ENOSPC/I/O errors where `File::create` would truncate
        // the previous valid manifest.
        Err(err) if replaced.is_some() && err.kind() == std::io::ErrorKind::PermissionDenied => {
            return Ok(false);
        }
        Err(err) => return Err(err.into()),
    };
    let file = temp.file.as_mut().expect("open temp file");
    if let Some(existing) = &replaced {
        if !file
            .metadata()
            .is_ok_and(|private| has_owner_of_new_files(existing, &private))
        {
            warn_in_place_write_once(path);
            return Ok(false);
        }
        match std::fs::OpenOptions::new().write(true).open(path) {
            Ok(_) => {}
            // Deleted since it was examined: the name is simply new.
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
        // Apply restrictive/existing permissions before writing payload bytes.
        file.set_permissions(existing.permissions())?;
    }
    file.write_all(bytes)?;
    // Persist the data before it gets its public name, so that a crash
    // cannot leave the name on a file that is not all there.
    file.sync_all()?;
    // Close before renaming, including on platforms with restrictive
    // file-sharing rules.
    drop(temp.file.take());
    std::fs::rename(&temp.path, path)?;
    notify_local_cache_invalidated(path, false);
    Ok(true)
}

/// Whether `existing` is a regular file that has no other name. A symlink is
/// written through to its target, and a file with other hard links is shared
/// with whoever holds them: neither can be swapped for a new file.
fn is_sole_name_of_regular_file(existing: &std::fs::Metadata) -> bool {
    if !existing.file_type().is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        existing.nlink() == 1
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// Whether `existing` is owned the way `private`, a file this process has
/// just created beside it, is.
fn has_owner_of_new_files(existing: &std::fs::Metadata, private: &std::fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        existing.uid() == private.uid() && existing.gid() == private.gid()
    }
    #[cfg(not(unix))]
    {
        let _ = (existing, private);
        true
    }
}

/// Says once per process that an object of another owner is written in place.
fn warn_in_place_write_once(path: &Path) {
    static WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if !WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
        tracing::warn!(
            "{} belongs to another user or group than the files this server creates, so it is written in place, which is not atomic: a crash during the write can leave it incomplete. Give the data directory to the server's user to have such objects replaced atomically.",
            path.display()
        );
    }
}

/// The write a plain object always had: through the existing name, into
/// whatever it stands for. The data is synced before the write is
/// acknowledged; a device or pipe behind a link has nothing to sync.
fn write_plain_object_in_place(path: &Path, bytes: &[u8]) -> Result<(), ObjectStorageError> {
    use std::io::Write;

    let mut file = std::fs::File::create(path)?;
    file.write_all(bytes)?;
    match file.sync_all() {
        Err(err)
            if matches!(
                err.kind(),
                std::io::ErrorKind::InvalidInput | std::io::ErrorKind::Unsupported
            ) =>
        {
            Ok(())
        }
        synced => Ok(synced?),
    }
}

/// Makes an object just published in `directory` durable: syncs `directory`
/// for the object's own entry, then every directory above it within `root`
/// for the entries that lead to it.
fn sync_upload_directories(root: &Path, directory: &Path) -> Result<(), ObjectStorageError> {
    sync_upload_parent_directory(directory)?;
    sync_upload_ancestor_directories(root, directory)
}

/// Syncs each directory above `directory`, up to and including `root`. That
/// persists the entry of `directory` and of every directory on the way to it.
///
/// `create_dir_all` may have just created any of them, and so may another
/// upload that races this one into the same new partition. Finding a
/// directory in place therefore proves nothing about its entry, and the
/// whole chain is synced before an object is acknowledged, as it is for
/// dashboard metadata. Otherwise a crash could drop a `date=`, `hour=` or
/// `minute=` directory with every object in it, after the staged sources of
/// those objects were deleted.
fn sync_upload_ancestor_directories(
    root: &Path,
    directory: &Path,
) -> Result<(), ObjectStorageError> {
    for ancestor in directory
        .ancestors()
        .skip(1)
        .take_while(|ancestor| ancestor.starts_with(root))
    {
        sync_upload_parent_directory(ancestor)?;
    }
    Ok(())
}

/// [`sync_upload_ancestor_directories`] for an object whose own directory
/// has been synced by the helper that published it.
async fn sync_ancestors_of_published_object(
    root: PathBuf,
    object: PathBuf,
) -> Result<(), ObjectStorageError> {
    tokio::task::spawn_blocking(move || match object.parent() {
        Some(parent) => sync_upload_ancestor_directories(&root, parent),
        None => Ok(()),
    })
    .await?
}

fn is_legacy_metadata_temp(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with(".metadata-") && name.ends_with(".tmp"))
}

fn sync_upload_parent_directory(directory: &Path) -> Result<(), ObjectStorageError> {
    sync_directory(directory)
}

impl From<fs_extra::error::Error> for ObjectStorageError {
    fn from(e: fs_extra::error::Error) -> Self {
        ObjectStorageError::UnhandledError(Box::new(e))
    }
}

fn local_metadata_error(error: ConditionalMetadataError) -> ObjectStorageError {
    match error {
        ConditionalMetadataError::Storage(error) => error,
        error => ObjectStorageError::Custom(error.to_string()),
    }
}

// A fixed-size, checksummed record detects partial/torn generation writes. An
// empty lock is the pre-generation format; all nonempty invalid records fail
// closed. In particular, never repair corruption by reviving an older version.
const METADATA_GENERATION_MAGIC: &[u8; 8] = b"PFSVER1\n";
const METADATA_GENERATION_RECORD_LEN: usize = 8 + 16 + 32;

fn read_metadata_generation(lock: &mut std::fs::File) -> Result<[u8; 16], ObjectStorageError> {
    use sha2::{Digest, Sha256};
    use std::io::{Read, Seek, SeekFrom};
    lock.seek(SeekFrom::Start(0))?;
    let mut record = Vec::new();
    lock.take((METADATA_GENERATION_RECORD_LEN + 1) as u64)
        .read_to_end(&mut record)?;
    if record.is_empty() {
        return Ok([0; 16]);
    }
    if record.len() != METADATA_GENERATION_RECORD_LEN
        || &record[..8] != METADATA_GENERATION_MAGIC
        || Sha256::digest(&record[..24])[..] != record[24..]
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid LocalFS metadata generation record",
        )
        .into());
    }
    Ok(record[8..24].try_into().expect("checked generation length"))
}

fn rotate_metadata_generation(lock: &mut std::fs::File) -> Result<(), ObjectStorageError> {
    use sha2::{Digest, Sha256};
    use std::io::{Seek, SeekFrom, Write};
    // Validate before overwriting, including for unconditional legacy writers.
    read_metadata_generation(lock)?;
    let mut record = Vec::with_capacity(METADATA_GENERATION_RECORD_LEN);
    record.extend_from_slice(METADATA_GENERATION_MAGIC);
    record.extend_from_slice(uuid::Uuid::new_v4().as_bytes());
    record.extend_from_slice(&Sha256::digest(&record));
    lock.seek(SeekFrom::Start(0))?;
    // Never truncate: a crash must not turn an existing generation back into
    // the empty legacy format. A partial write fails its checksum on next use.
    lock.write_all(&record)?;
    // Persist BEFORE touching the object. A crash in between only causes a
    // false conflict, never acceptance of a stale precondition.
    lock.sync_all()?;
    Ok(())
}

fn read_local_metadata(
    path: &Path,
    lock: Option<&mut std::fs::File>,
) -> Result<Option<VersionedMetadata>, ConditionalMetadataError> {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    let generation = match lock {
        Some(lock) => read_metadata_generation(lock)?,
        None => [0; 16],
    };
    let mut file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(ObjectStorageError::from(error).into()),
    };
    let metadata = file.metadata().map_err(ObjectStorageError::from)?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(ObjectStorageError::from)?;
    // The durable generation prevents ABA even when bytes, inode and timestamps
    // all repeat. With an existing lock the caller holds it across both reads;
    // without one, generation zero cannot match a concurrent first mutation.
    let mut digest = Sha256::new();
    digest.update(generation);
    digest.update(&bytes);
    digest.update(format!("{:?}{:?}", metadata.modified(), metadata.created()).as_bytes());
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        digest.update(metadata.dev().to_le_bytes());
        digest.update(metadata.ino().to_le_bytes());
        digest.update(metadata.ctime().to_le_bytes());
        digest.update(metadata.ctime_nsec().to_le_bytes());
    }
    Ok(Some(VersionedMetadata {
        bytes: bytes.into(),
        version: MetadataVersion {
            e_tag: Some(hex::encode(digest.finalize())),
            version: None,
        },
    }))
}

fn sync_metadata_parent(path: &Path) -> Result<(), ObjectStorageError> {
    sync_directory(path.parent().expect("metadata parent"))
}

fn sync_directory(directory: &Path) -> Result<(), ObjectStorageError> {
    #[cfg(test)]
    conditional_metadata_tests::injected_directory_sync_failure(directory)?;
    #[cfg(unix)]
    std::fs::File::open(directory)?.sync_all()?;
    #[cfg(test)]
    conditional_metadata_tests::record_directory_sync(directory);
    Ok(())
}

fn atomic_metadata_write(path: &Path, bytes: &[u8]) -> Result<(), ObjectStorageError> {
    use std::io::Write;
    let parent = path
        .parent()
        .ok_or_else(|| ObjectStorageError::Custom("metadata path has no parent".into()))?;
    // The reserved private prefix keeps the file out of every listing, also
    // when a crash leaves it behind.
    let temporary = parent.join(format!("{UPLOAD_TEMP_PREFIX}{}.tmp", ulid::Ulid::new()));
    let result = (|| {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        std::fs::rename(&temporary, path)?;
        sync_metadata_parent(path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    result
}

#[cfg(test)]
mod metadata_directory_listing_tests {
    use super::*;

    /// The metadata directories at the root of a store have no stream
    /// descriptor. Both listings must skip them instead of failing on them:
    /// `.keystone` and `.users` are written by this version, `.targets` and
    /// `.correlations` by earlier layouts.
    #[tokio::test]
    async fn metadata_directories_are_not_streams() {
        let dir = tempfile::tempdir().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());
        for metadata_dir in [
            KEYSTONE_ROOT_DIRECTORY,
            TARGETS_ROOT_DIRECTORY,
            CORRELATIONS_ROOT_DIRECTORY,
            USERS_ROOT_DIR,
            ALERTS_ROOT_DIRECTORY,
            SETTINGS_ROOT_DIRECTORY,
            PARSEABLE_ROOT_DIRECTORY,
            TOMBSTONE_ROOT_DIRECTORY,
        ] {
            let path = dir.path().join(metadata_dir);
            std::fs::create_dir_all(&path).unwrap();
            std::fs::write(path.join("01JD0000000000000000000000.json"), b"{}").unwrap();
        }
        // One real stream, with its descriptor in both the current and the
        // old location, so both listings have something to return.
        let stream_dir = dir.path().join("logs");
        std::fs::create_dir_all(stream_dir.join(STREAM_ROOT_DIRECTORY)).unwrap();
        std::fs::write(
            stream_dir
                .join(STREAM_ROOT_DIRECTORY)
                .join(STREAM_METADATA_FILE_NAME),
            b"{}",
        )
        .unwrap();
        std::fs::write(stream_dir.join(STREAM_METADATA_FILE_NAME), b"{}").unwrap();

        let expected = HashSet::from(["logs".to_owned()]);
        assert_eq!(storage.list_streams().await.unwrap(), expected);
        assert_eq!(storage.list_old_streams().await.unwrap(), expected);
    }
}

#[cfg(test)]
mod conditional_metadata_tests {
    use super::*;
    use crate::metastore::{
        metastore_traits::Metastore, metastores::object_store_metastore::ObjectStoreMetastore,
    };

    static DIRECTORY_SYNCS: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());

    pub(super) fn record_directory_sync(directory: &Path) {
        DIRECTORY_SYNCS
            .lock()
            .unwrap()
            .push(directory.to_path_buf());
    }

    static FAILING_DIRECTORY_SYNCS: std::sync::Mutex<Vec<PathBuf>> =
        std::sync::Mutex::new(Vec::new());

    /// Makes every sync of `directory` fail for as long as the guard lives.
    pub(super) struct FailingDirectorySync(PathBuf);

    pub(super) fn fail_directory_syncs(directory: &Path) -> FailingDirectorySync {
        FAILING_DIRECTORY_SYNCS
            .lock()
            .unwrap()
            .push(directory.to_path_buf());
        FailingDirectorySync(directory.to_path_buf())
    }

    impl Drop for FailingDirectorySync {
        fn drop(&mut self) {
            let mut failing = FAILING_DIRECTORY_SYNCS.lock().unwrap();
            if let Some(index) = failing.iter().position(|directory| *directory == self.0) {
                failing.swap_remove(index);
            }
        }
    }

    pub(super) fn injected_directory_sync_failure(
        directory: &Path,
    ) -> Result<(), ObjectStorageError> {
        if FAILING_DIRECTORY_SYNCS
            .lock()
            .unwrap()
            .iter()
            .any(|failing| failing.as_path() == directory)
        {
            return Err(std::io::Error::other("injected directory sync failure").into());
        }
        Ok(())
    }

    fn take_directory_syncs_under(root: &Path) -> HashSet<PathBuf> {
        let mut syncs = DIRECTORY_SYNCS.lock().unwrap();
        let (taken, kept) = std::mem::take(&mut *syncs)
            .into_iter()
            .partition(|directory| directory.starts_with(root));
        *syncs = kept;
        taken.into_iter().collect()
    }

    fn service(root: &Path) -> Arc<ObjectStoreMetastore> {
        Arc::new(ObjectStoreMetastore {
            storage: Arc::new(LocalFS::new(root.to_path_buf())),
        })
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn independent_metastores_have_one_winner_for_create_and_update() {
        let directory = tempfile::tempdir().unwrap();
        let first = service(directory.path());
        let second = service(directory.path());
        let path = "tenant-a/users/owner/dashboards/shared.json";
        let tenant = Some("tenant-a".to_string());
        let (a, b) = tokio::join!(
            first.put_dashboard_conditional(
                path,
                Bytes::from_static(b"original"),
                MetadataWriteCondition::Create,
                &tenant
            ),
            second.put_dashboard_conditional(
                path,
                Bytes::from_static(b"original"),
                MetadataWriteCondition::Create,
                &tenant
            ),
        );
        assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
        assert!(matches!(
            if a.is_err() { a } else { b },
            Err(ConditionalMetadataError::Conflict)
        ));
        let original = first
            .get_dashboard_versioned(path, &tenant)
            .await
            .unwrap()
            .unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(24));
        let mut writes = tokio::task::JoinSet::new();
        for index in 0..24 {
            let current = if index % 2 == 0 {
                first.clone()
            } else {
                second.clone()
            };
            let version = original.version.clone();
            let barrier = barrier.clone();
            let tenant = tenant.clone();
            writes.spawn(async move {
                barrier.wait().await;
                current
                    .put_dashboard_conditional(
                        path,
                        Bytes::from(format!("winner-{index}")),
                        MetadataWriteCondition::Update(version),
                        &tenant,
                    )
                    .await
            });
        }
        let mut winners = 0;
        while let Some(result) = writes.join_next().await {
            match result.unwrap() {
                Ok(_) => winners += 1,
                Err(ConditionalMetadataError::Conflict) => {}
                Err(error) => panic!("unexpected storage error: {error}"),
            }
        }
        assert_eq!(winners, 1);
        let stored = second
            .get_dashboard_versioned(path, &tenant)
            .await
            .unwrap()
            .unwrap();
        assert!(stored.bytes.starts_with(b"winner-"));
        assert_ne!(stored.version, original.version);
        assert!(
            first
                .get_dashboard_versioned(
                    "tenant-b/users/owner/dashboards/shared.json",
                    &Some("tenant-b".into())
                )
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unrelated_dashboard_does_not_wait_for_held_object_lock() {
        let directory = tempfile::tempdir().unwrap();
        let first = Arc::new(LocalFS::new(directory.path().to_path_buf()));
        let second = LocalFS::new(directory.path().to_path_buf());
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let held = tokio::spawn(async move {
            first
                .metadata_with_lock(RelativePath::new("a.json"), move |_, _| {
                    ready_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok(())
                })
                .await
        });
        ready_rx.await.unwrap();
        let independent = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            second.put_metadata_conditional(
                RelativePath::new("b.json"),
                Bytes::from_static(b"different dashboard"),
                MetadataWriteCondition::Create,
                &None,
            ),
        )
        .await;
        release_tx.send(()).unwrap();
        held.await.unwrap().unwrap();
        independent
            .expect("another dashboard was blocked by a global lock")
            .unwrap();
    }

    #[tokio::test]
    async fn stale_delete_and_recreated_identical_content_do_not_reuse_version() {
        let directory = tempfile::tempdir().unwrap();
        let first = LocalFS::new(directory.path().to_path_buf());
        let second = LocalFS::new(directory.path().to_path_buf());
        let path = RelativePath::new(".users/owner/dashboards/dashboard.json");
        let bytes = Bytes::from_static(b"same content");
        let original = first
            .put_metadata_conditional(path, bytes.clone(), MetadataWriteCondition::Create, &None)
            .await
            .unwrap();
        // Legacy writes share the same lock and atomically replace the file.
        second
            .put_object(path, Bytes::from_static(b"legacy update"), &None)
            .await
            .unwrap();
        assert!(matches!(
            first
                .delete_metadata_conditional(path, original.clone(), &None)
                .await,
            Err(ConditionalMetadataError::Conflict)
        ));
        second.delete_object(path, &None).await.unwrap();
        let recreated = second
            .put_metadata_conditional(path, bytes, MetadataWriteCondition::Create, &None)
            .await
            .unwrap();
        assert_ne!(original, recreated);
        assert!(matches!(
            first
                .put_metadata_conditional(
                    path,
                    Bytes::from_static(b"stale"),
                    MetadataWriteCondition::Update(original),
                    &None
                )
                .await,
            Err(ConditionalMetadataError::Conflict)
        ));
        second
            .delete_metadata_conditional(path, recreated, &None)
            .await
            .unwrap();
        assert!(
            first
                .get_metadata_versioned(path, &None)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn tight_identical_recreates_always_reject_stale_update_and_delete() {
        let directory = tempfile::tempdir().unwrap();
        let first = LocalFS::new(directory.path().to_path_buf());
        let second = LocalFS::new(directory.path().to_path_buf());
        let path = RelativePath::new(".users/owner/dashboards/tight.json");
        let bytes = Bytes::from_static(b"identical");
        let mut versions = HashSet::new();
        for _ in 0..200 {
            let old = first
                .put_metadata_conditional(
                    path,
                    bytes.clone(),
                    MetadataWriteCondition::Create,
                    &None,
                )
                .await
                .unwrap();
            assert!(versions.insert(old.e_tag.clone()));
            first
                .delete_metadata_conditional(path, old.clone(), &None)
                .await
                .unwrap();
            let new = second
                .put_metadata_conditional(
                    path,
                    bytes.clone(),
                    MetadataWriteCondition::Create,
                    &None,
                )
                .await
                .unwrap();
            assert_ne!(old, new);
            assert!(versions.insert(new.e_tag.clone()));
            for _ in 0..2 {
                let read = first
                    .get_metadata_versioned(path, &None)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(read.bytes, bytes);
                assert_eq!(read.version, new);
            }
            assert!(matches!(
                first
                    .put_metadata_conditional(
                        path,
                        bytes.clone(),
                        MetadataWriteCondition::Update(old.clone()),
                        &None
                    )
                    .await,
                Err(ConditionalMetadataError::Conflict)
            ));
            assert!(matches!(
                first.delete_metadata_conditional(path, old, &None).await,
                Err(ConditionalMetadataError::Conflict)
            ));
            second
                .delete_metadata_conditional(path, new, &None)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn legacy_identical_writes_and_deletes_rotate_generation_without_replacing_lock() {
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalFS::new(directory.path().to_path_buf());
        let path = RelativePath::new(".users/owner/dashboards/legacy.json");
        let bytes = Bytes::from_static(b"identical");
        storage
            .put_object(path, bytes.clone(), &None)
            .await
            .unwrap();
        let lock_path = storage.metadata_lock_path(path);
        let mut original_lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lock_path)
            .unwrap();
        let old_generation = read_metadata_generation(&mut original_lock).unwrap();
        let old = storage
            .get_metadata_versioned(path, &None)
            .await
            .unwrap()
            .unwrap();
        storage
            .put_object(path, bytes.clone(), &None)
            .await
            .unwrap();
        assert_ne!(
            old_generation,
            read_metadata_generation(&mut original_lock).unwrap()
        );
        let updated = storage
            .get_metadata_versioned(path, &None)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(old.version, updated.version);
        storage.delete_object(path, &None).await.unwrap();
        let deleted_generation = read_metadata_generation(&mut original_lock).unwrap();
        storage.put_object(path, bytes, &None).await.unwrap();
        assert_ne!(
            deleted_generation,
            read_metadata_generation(&mut original_lock).unwrap()
        );
        assert!(matches!(
            storage
                .delete_metadata_conditional(path, updated.version, &None)
                .await,
            Err(ConditionalMetadataError::Conflict)
        ));
    }

    pub(super) fn assert_synced_up_to_root(root: &Path, object: &Path, context: &str) {
        let synced = take_directory_syncs_under(root);
        for ancestor in object
            .parent()
            .unwrap()
            .ancestors()
            .take_while(|ancestor| ancestor.starts_with(root))
        {
            assert!(
                synced.contains(ancestor),
                "{context} did not sync {}",
                ancestor.display()
            );
        }
    }

    async fn create_metadata(storage: &LocalFS, path: &RelativePath) {
        storage
            .put_metadata_conditional(
                path,
                Bytes::from_static(b"{}"),
                MetadataWriteCondition::Create,
                &None,
            )
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn writes_sync_every_new_directory_entry_up_to_root() {
        let paths = [
            ".users/.dashboard-locations/01ARZ3NDEKTSV4RRFFQ69G5FAV.json",
            ".users/.dashboard-titles/first-title.json",
            ".users/owner/dashboards/01ARZ3NDEKTSV4RRFFQ69G5FAV.json",
            "tenant/.users/.dashboard-titles/first-title.json",
            "tenant/.users/owner/dashboards/01ARZ3NDEKTSV4RRFFQ69G5FAV.json",
        ];
        for scenario in ["absent", "legacy", "unsynced", "concurrent", "recreated"] {
            for path in paths {
                let directory = tempfile::tempdir().unwrap();
                let root = directory.path().to_path_buf();
                let storage = Arc::new(LocalFS::new(root.clone()));
                let path = RelativePath::new(path);
                let object = storage.path_in_root(path);
                match scenario {
                    "absent" => create_metadata(&storage, path).await,
                    "legacy" => storage
                        .put_object(path, Bytes::from_static(b"{}"), &None)
                        .await
                        .unwrap(),
                    // Another opener created the hierarchy without syncing it.
                    "unsynced" => {
                        std::fs::create_dir_all(object.parent().unwrap()).unwrap();
                        std::fs::create_dir_all(root.join(METADATA_LOCK_DIRECTORY)).unwrap();
                        create_metadata(&storage, path).await;
                    }
                    // First writers race to create shared directories.
                    "concurrent" => {
                        let sibling = format!("{}.sibling", path.as_str());
                        let writers = [path.to_relative_path_buf(), sibling.into()].map(|path| {
                            let storage = storage.clone();
                            tokio::spawn(async move { create_metadata(&storage, &path).await })
                        });
                        for writer in writers {
                            writer.await.unwrap();
                        }
                    }
                    // A nonzero lock generation does not prove the hierarchy
                    // still exists: a prefix delete keeps locks but not dirs.
                    _ => {
                        create_metadata(&storage, path).await;
                        let mut lock =
                            std::fs::File::open(storage.metadata_lock_path(path)).unwrap();
                        assert_ne!(read_metadata_generation(&mut lock).unwrap(), [0; 16]);
                        let users = path.as_str().split_once(".users/").unwrap().0;
                        storage
                            .delete_prefix(&RelativePath::new(users).join(".users"), &None)
                            .await
                            .unwrap();
                        take_directory_syncs_under(&root);
                        create_metadata(&storage, path).await;
                    }
                }
                assert_synced_up_to_root(&root, &object, &format!("{scenario} write of {path}"));
            }
        }
    }

    #[tokio::test]
    async fn reading_unknown_ids_and_titles_creates_no_files_or_directories() {
        let directory = tempfile::tempdir().unwrap();
        let paths = [
            ".users/.dashboard-locations/01ARZ3NDEKTSV4RRFFQ69G5FAV.json",
            ".users/.dashboard-titles/unknown-title.json",
            ".users/owner/dashboards/01ARZ3NDEKTSV4RRFFQ69G5FAV.json",
        ];
        let root = directory.path().join("absent-root");
        let storage = LocalFS::new(root.clone());
        for path in paths {
            assert!(
                storage
                    .get_metadata_versioned(RelativePath::new(path), &None)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert!(!root.exists());
        std::fs::create_dir(&root).unwrap();
        for path in paths {
            assert!(
                storage
                    .get_metadata_versioned(RelativePath::new(path), &None)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
        let locks = root.join(METADATA_LOCK_DIRECTORY);
        std::fs::create_dir(&locks).unwrap();
        for path in paths {
            assert!(
                storage
                    .get_metadata_versioned(RelativePath::new(path), &None)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
        assert_eq!(std::fs::read_dir(&locks).unwrap().count(), 0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn preexisting_readonly_metadata_and_locks_have_stable_versions() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalFS::new(directory.path().to_path_buf());
        let path = RelativePath::new(".users/owner/dashboards/readonly.json");
        let object_path = storage.path_in_root(path);
        std::fs::create_dir_all(object_path.parent().unwrap()).unwrap();
        std::fs::write(&object_path, b"existing").unwrap();
        std::fs::set_permissions(&object_path, std::fs::Permissions::from_mode(0o444)).unwrap();
        let lock_path = storage.metadata_lock_path(path);
        // Exercise no lock, an empty legacy lock, and a durable generation.
        for format in 0..3 {
            if format != 0 {
                std::fs::create_dir_all(lock_path.parent().unwrap()).unwrap();
                let mut lock = std::fs::OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(&lock_path)
                    .unwrap();
                if format == 2 {
                    rotate_metadata_generation(&mut lock).unwrap();
                }
                std::fs::set_permissions(&lock_path, std::fs::Permissions::from_mode(0o444))
                    .unwrap();
                std::fs::set_permissions(
                    lock_path.parent().unwrap(),
                    std::fs::Permissions::from_mode(0o555),
                )
                .unwrap();
            }
            std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o555))
                .unwrap();
            let first = storage.get_metadata_versioned(path, &None).await;
            let second = storage.get_metadata_versioned(path, &None).await;
            // Restore directory permissions before assertions/TempDir cleanup.
            std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o755))
                .unwrap();
            if format != 0 {
                std::fs::set_permissions(
                    lock_path.parent().unwrap(),
                    std::fs::Permissions::from_mode(0o755),
                )
                .unwrap();
                std::fs::set_permissions(&lock_path, std::fs::Permissions::from_mode(0o644))
                    .unwrap();
            }
            let first = first.unwrap().unwrap();
            let second = second.unwrap().unwrap();
            assert_eq!(first.bytes, b"existing"[..]);
            assert_eq!(first.version, second.version);
            assert_eq!(lock_path.exists(), format != 0);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_without_lock_rejects_stale_version_after_concurrent_first_writer() {
        let directory = tempfile::tempdir().unwrap();
        let reader = LocalFS::new(directory.path().to_path_buf());
        let writer = LocalFS::new(directory.path().to_path_buf());
        let path = RelativePath::new(".users/owner/dashboards/first-writer.json");
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let reading = tokio::spawn(async move {
            reader
                .metadata_with_lock_mode(path, false, move |path, lock| {
                    assert!(lock.is_none());
                    ready_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    // Force content from the first writer to pair with zero,
                    // never its new generation, after observing no lock.
                    read_local_metadata(path, lock)
                })
                .await
        });
        ready_rx.await.unwrap();
        let written = writer
            .put_metadata_conditional(
                path,
                Bytes::from_static(b"first content"),
                MetadataWriteCondition::Create,
                &None,
            )
            .await;
        release_tx.send(()).unwrap();
        let stale = reading.await.unwrap().unwrap().unwrap();
        let written = written.unwrap();
        assert_eq!(stale.bytes, b"first content"[..]);
        assert_ne!(stale.version, written);
        assert!(matches!(
            writer
                .put_metadata_conditional(
                    path,
                    Bytes::from_static(b"stale update"),
                    MetadataWriteCondition::Update(stale.version.clone()),
                    &None,
                )
                .await,
            Err(ConditionalMetadataError::Conflict)
        ));
        assert!(matches!(
            writer
                .delete_metadata_conditional(path, stale.version, &None)
                .await,
            Err(ConditionalMetadataError::Conflict)
        ));
        let current = writer
            .get_metadata_versioned(path, &None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.version, written);
        assert_eq!(current.bytes, stale.bytes);
    }

    #[tokio::test]
    async fn empty_legacy_lock_migrates_and_interrupted_mutation_only_invalidates_version() {
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalFS::new(directory.path().to_path_buf());
        let path = RelativePath::new(".users/owner/dashboards/migration.json");
        let object_path = storage.path_in_root(path);
        std::fs::create_dir_all(object_path.parent().unwrap()).unwrap();
        std::fs::write(&object_path, b"old content").unwrap();
        // An existing empty lock must still exclude the first mutation.
        let lock_path = storage.metadata_lock_path(path);
        std::fs::create_dir_all(lock_path.parent().unwrap()).unwrap();
        std::fs::File::create(&lock_path).unwrap();
        storage
            .metadata_with_lock_mode(path, false, move |_, lock| {
                let lock = lock.expect("existing empty lock");
                let contender = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(lock_path)
                    .unwrap();
                assert!(matches!(
                    contender.try_lock(),
                    Err(std::fs::TryLockError::WouldBlock)
                ));
                assert_eq!(read_metadata_generation(lock)?, [0; 16]);
                Ok(())
            })
            .await
            .unwrap();
        let old = storage
            .get_metadata_versioned(path, &None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            std::fs::metadata(storage.metadata_lock_path(path))
                .unwrap()
                .len(),
            0
        );
        assert_eq!(
            old.version,
            storage
                .get_metadata_versioned(path, &None)
                .await
                .unwrap()
                .unwrap()
                .version
        );
        // Model a crash after the generation fsync but before object mutation.
        storage
            .metadata_with_lock(path, |_, lock| {
                rotate_metadata_generation(lock)?;
                Ok(())
            })
            .await
            .unwrap();
        let current = storage
            .get_metadata_versioned(path, &None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(old.bytes, current.bytes);
        assert_ne!(old.version, current.version);
        assert!(matches!(
            storage
                .put_metadata_conditional(
                    path,
                    Bytes::from_static(b"stale"),
                    MetadataWriteCondition::Update(old.version),
                    &None
                )
                .await,
            Err(ConditionalMetadataError::Conflict)
        ));
        storage
            .put_metadata_conditional(
                path,
                Bytes::from_static(b"new content"),
                MetadataWriteCondition::Update(current.version),
                &None,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn partial_or_corrupt_generation_fails_closed_for_read_and_all_writers() {
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalFS::new(directory.path().to_path_buf());
        let path = RelativePath::new(".users/owner/dashboards/corrupt.json");
        let old = storage
            .put_metadata_conditional(
                path,
                Bytes::from_static(b"original"),
                MetadataWriteCondition::Create,
                &None,
            )
            .await
            .unwrap();
        let lock_path = storage.metadata_lock_path(path);
        let valid = std::fs::read(&lock_path).unwrap();
        let mut corrupt = valid.clone();
        corrupt[8] ^= 1;
        let mut oversized = valid.clone();
        oversized.push(0);
        for record in [
            valid[..1].to_vec(),
            valid[..24].to_vec(),
            corrupt,
            oversized,
        ] {
            // Deliberately inject an interrupted/corrupt record with no live operations.
            std::fs::write(&lock_path, &record).unwrap();
            assert!(matches!(
                storage.get_metadata_versioned(path, &None).await,
                Err(ConditionalMetadataError::Storage(_))
            ));
            for condition in [
                MetadataWriteCondition::Create,
                MetadataWriteCondition::Update(old.clone()),
            ] {
                assert!(matches!(
                    storage
                        .put_metadata_conditional(
                            path,
                            Bytes::from_static(b"unsafe"),
                            condition,
                            &None
                        )
                        .await,
                    Err(ConditionalMetadataError::Storage(_))
                ));
            }
            assert!(matches!(
                storage
                    .delete_metadata_conditional(path, old.clone(), &None)
                    .await,
                Err(ConditionalMetadataError::Storage(_))
            ));
            assert!(
                storage
                    .put_object(path, Bytes::from_static(b"unsafe legacy"), &None)
                    .await
                    .is_err()
            );
            assert!(storage.delete_object(path, &None).await.is_err());
            assert_eq!(
                std::fs::read(storage.path_in_root(path)).unwrap(),
                b"original"
            );
            assert_eq!(std::fs::read(&lock_path).unwrap(), record);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn versioned_read_holds_shared_lock_across_generation_and_content() {
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalFS::new(directory.path().to_path_buf());
        let path = RelativePath::new(".users/owner/dashboards/read.json");
        let old = storage
            .put_metadata_conditional(
                path,
                Bytes::from_static(b"old"),
                MetadataWriteCondition::Create,
                &None,
            )
            .await
            .unwrap();
        let lock_path = storage.metadata_lock_path(path);
        let expected = storage
            .metadata_with_lock_mode(path, false, move |path, lock| {
                // Independent writers cannot rotate the generation between these reads.
                let lock = lock.expect("existing generation lock");
                let contender = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(lock_path)
                    .unwrap();
                assert!(matches!(
                    contender.try_lock(),
                    Err(std::fs::TryLockError::WouldBlock)
                ));
                let generation = read_metadata_generation(lock)?;
                let read = read_local_metadata(path, Some(lock))?.unwrap();
                assert_eq!(read_metadata_generation(lock)?, generation);
                Ok(read)
            })
            .await
            .unwrap();
        assert_eq!(expected.version, old);
        let actual = storage
            .get_metadata_versioned(path, &None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(actual.version, expected.version);
        assert_eq!(actual.bytes, expected.bytes);
    }

    #[tokio::test]
    async fn ordinary_objects_avoid_metadata_lock_overhead_and_listing_filters_see_only_content() {
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalFS::new(directory.path().to_path_buf());
        for path in [
            "stream/date=2026-10-17/data.parquet",
            ".schema.json",
            ".ingestor-node.json",
        ] {
            storage
                .put_object(RelativePath::new(path), Bytes::from_static(b"{}"), &None)
                .await
                .unwrap();
        }
        assert!(!directory.path().join(METADATA_LOCK_DIRECTORY).exists());
        let dashboard = RelativePath::new(".users/owner/dashboards/test.json");
        storage
            .put_object(
                dashboard,
                Bytes::from_static(b"{\"title\":\"Example\"}"),
                &None,
            )
            .await
            .unwrap();
        let locks = directory.path().join(METADATA_LOCK_DIRECTORY);
        assert!(locks.is_dir());
        assert!(storage.metadata_lock_path(dashboard).is_file());
        assert_eq!(
            storage.metadata_lock_path(dashboard),
            storage.metadata_lock_path(RelativePath::new("./.users/owner/dashboards/test.json"))
        );
        assert!(
            !directory
                .path()
                .join(".users/owner/dashboards/test.json.metadata.lock")
                .exists()
        );
        for needle in [".schema", ".ingestor"] {
            let needle = needle.to_owned();
            let objects = storage
                .get_objects(None, Box::new(move |name| name.contains(&needle)), &None)
                .await
                .unwrap();
            assert_eq!(objects.len(), 1);
            assert_eq!(objects[0], Bytes::from_static(b"{}"));
        }
        let dashboards = storage
            .get_objects(
                Some(RelativePath::new(".users/owner/dashboards")),
                Box::new(|name| name.ends_with(".json")),
                &None,
            )
            .await
            .unwrap();
        assert_eq!(dashboards.len(), 1);
        assert!(!dashboards[0].is_empty());
        assert!(
            !storage
                .list_dirs(&None)
                .await
                .unwrap()
                .iter()
                .any(|name| name == METADATA_LOCK_DIRECTORY)
        );
        storage.delete_object(dashboard, &None).await.unwrap();
        assert!(storage.metadata_lock_path(dashboard).is_file());
        storage
            .delete_object(
                RelativePath::new("stream/date=2026-10-17/data.parquet"),
                &None,
            )
            .await
            .unwrap();
        assert_eq!(std::fs::read_dir(locks).unwrap().count(), 1);
    }
}

#[cfg(test)]
mod upload_multipart_tests {
    use super::conditional_metadata_tests::{assert_synced_up_to_root, fail_directory_syncs};
    use super::*;

    fn assert_no_upload_temps(directory: &Path) {
        assert!(
            std::fs::read_dir(directory)
                .unwrap()
                .all(|entry| !is_upload_temp(&entry.unwrap().path()))
        );
    }

    async fn finish_fallback(
        root: &Path,
        key: &str,
        fallback: Option<fs::File>,
    ) -> Result<(), ObjectStorageError> {
        if let Some(mut source) = fallback {
            let mut data = Vec::new();
            source.read_to_end(&mut data).await?;
            LocalFS::new(root.to_path_buf())
                .put_object(RelativePath::new(key), data.into(), &None)
                .await?;
        }
        Ok(())
    }

    fn pause_at(
        stage: UploadCopyStage,
    ) -> (
        impl FnMut(UploadCopyStage, &Path) + Send + 'static,
        tokio::sync::oneshot::Receiver<PathBuf>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let mut ready_tx = Some(ready_tx);
        let hook = move |current, path: &Path| {
            if current == stage {
                ready_tx.take().unwrap().send(path.to_path_buf()).unwrap();
                release_rx.recv().unwrap();
            }
        };
        (hook, ready_rx, release_tx)
    }

    fn fail_after_partial_copy(
        source: &mut std::fs::File,
        dest: &mut std::fs::File,
    ) -> std::io::Result<u64> {
        use std::io::{Read, Write};

        let mut prefix = [0; 128];
        let len = source.read(&mut prefix)?;
        dest.write_all(&prefix[..len])?;
        Err(std::io::Error::new(
            std::io::ErrorKind::WriteZero,
            "injected copy failure after partial write",
        ))
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn real_source_read_error_keeps_concurrent_commit() {
        let dir = tempfile::tempdir().unwrap();
        let object = dir.path().join("object");
        let baseline = std::fs::read("/proc/self/mem").unwrap_err();
        let (hook, ready, release) = pause_at(UploadCopyStage::CopyFailed);
        let copying = tokio::spawn(async move {
            copy_into_new_file_with(
                fs::File::open("/proc/self/mem").await.unwrap(),
                &object,
                std::io::copy,
                |temp, final_path| std::fs::hard_link(temp, final_path),
                hook,
            )
            .await
        });
        let private = ready.await.unwrap();
        assert!(private.is_file());
        assert!(!dir.path().join("object").exists());
        LocalFS::new(dir.path().to_path_buf())
            .put_object(
                RelativePath::new("object"),
                Bytes::from_static(b"B committed"),
                &None,
            )
            .await
            .unwrap();
        release.send(()).unwrap();
        match copying.await.unwrap().unwrap_err() {
            ObjectStorageError::IoError(err) => {
                assert_eq!(err.raw_os_error(), baseline.raw_os_error())
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(
            std::fs::read(dir.path().join("object")).unwrap(),
            b"B committed"
        );
        assert!(!private.exists());
        assert_no_upload_temps(dir.path());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn source_read_error_leaves_no_public_object_or_private_copy() {
        let dir = tempfile::tempdir().unwrap();
        let baseline = std::fs::read("/proc/self/mem").unwrap_err();
        for key in ["new/parent/object", "existing-directory"] {
            std::fs::create_dir_all(dir.path().join("existing-directory")).unwrap();
            match upload(dir.path(), key, Path::new("/proc/self/mem"))
                .await
                .unwrap_err()
            {
                ObjectStorageError::IoError(err) => {
                    assert_eq!(err.raw_os_error(), baseline.raw_os_error())
                }
                other => panic!("unexpected error: {other:?}"),
            }
        }
        assert!(!dir.path().join("new/parent/object").exists());
        assert!(dir.path().join("existing-directory").is_dir());
        assert_no_upload_temps(&dir.path().join("new/parent"));
        assert_no_upload_temps(dir.path());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cleanup_failure_keeps_original_copy_error_and_concurrent_object() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        let object = dir.path().join("object");
        std::fs::write(&source, pattern(1024)).unwrap();
        let raced_object = object.clone();
        let result = copy_into_new_file_with(
            fs::File::open(source).await.unwrap(),
            &object,
            fail_after_partial_copy,
            |temp, final_path| std::fs::hard_link(temp, final_path),
            move |stage, temp| {
                if stage == UploadCopyStage::CopyFailed {
                    std::fs::write(&raced_object, b"B committed").unwrap();
                    // Force remove_file to fail without changing process-wide
                    // permissions or limits. The replacement remains private.
                    std::fs::remove_file(temp).unwrap();
                    std::fs::create_dir(temp).unwrap();
                }
            },
        )
        .await;
        match result.unwrap_err() {
            ObjectStorageError::IoError(err) => {
                assert_eq!(err.kind(), std::io::ErrorKind::WriteZero);
                assert_eq!(err.to_string(), "injected copy failure after partial write");
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(std::fs::read(object).unwrap(), b"B committed");
    }

    #[tokio::test]
    async fn copy_error_keeps_concurrent_commit_even_with_same_inode() {
        for same_inode in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let source = dir.path().join("source");
            let object = dir.path().join("object");
            std::fs::write(&source, pattern(1024)).unwrap();
            let (hook, ready, release) = pause_at(UploadCopyStage::CopyFailed);
            let copying = tokio::spawn(async move {
                copy_into_new_file_with(
                    fs::File::open(&source).await.unwrap(),
                    &object,
                    fail_after_partial_copy,
                    |temp, final_path| std::fs::hard_link(temp, final_path),
                    hook,
                )
                .await
            });
            let private = ready.await.unwrap();
            let object = dir.path().join("object");
            if same_inode {
                // Exercise the stronger case: B overwrites A's inode, so an
                // inode-identity check would not justify unlinking the final.
                std::fs::hard_link(&private, &object).unwrap();
            }
            LocalFS::new(dir.path().to_path_buf())
                .put_object(
                    RelativePath::new("object"),
                    Bytes::from_static(b"B committed"),
                    &None,
                )
                .await
                .unwrap();
            if same_inode {
                assert_eq!(std::fs::read(&private).unwrap(), b"B committed");
            }
            release.send(()).unwrap();
            match copying.await.unwrap().unwrap_err() {
                ObjectStorageError::IoError(err) => {
                    assert_eq!(err.kind(), std::io::ErrorKind::WriteZero);
                    assert_eq!(err.to_string(), "injected copy failure after partial write");
                }
                other => panic!("unexpected error: {other:?}"),
            }
            assert_eq!(std::fs::read(object).unwrap(), b"B committed");
            assert!(!private.exists());
            assert_no_upload_temps(dir.path());
        }
    }

    #[tokio::test]
    async fn identical_upload_retry_survives_failed_private_copy() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        let object = dir.path().join("object");
        let data = pattern(64 * 1024 + 5);
        std::fs::write(&source, &data).unwrap();
        let (hook, ready, release) = pause_at(UploadCopyStage::CopyFailed);
        let input = fs::File::open(&source).await.unwrap();
        let copying = tokio::spawn(async move {
            copy_into_new_file_with(
                input,
                &object,
                fail_after_partial_copy,
                |temp, final_path| std::fs::hard_link(temp, final_path),
                hook,
            )
            .await
        });
        ready.await.unwrap();
        upload(dir.path(), "object", &source).await.unwrap();
        release.send(()).unwrap();
        assert!(copying.await.unwrap().is_err());
        assert_eq!(std::fs::read(dir.path().join("object")).unwrap(), data);
        assert_no_upload_temps(dir.path());
    }

    #[tokio::test]
    async fn publication_failure_restores_exact_fallback_bytes_and_position() {
        use tokio::io::AsyncSeekExt;

        for initial_position in [0, 37] {
            let dir = tempfile::tempdir().unwrap();
            let source = dir.path().join("source");
            let object = dir.path().join("object");
            let data = pattern(3 * 1024 * 1024 + 5);
            std::fs::write(&source, &data).unwrap();
            let mut input = fs::File::open(&source).await.unwrap();
            input
                .seek(std::io::SeekFrom::Start(initial_position))
                .await
                .unwrap();
            let fallback = copy_into_new_file_with(
                input,
                &object,
                std::io::copy,
                |_, _| Err(std::io::ErrorKind::Unsupported.into()),
                |_, _| {},
            )
            .await
            .unwrap();
            assert!(fallback.is_some());
            assert!(!object.exists());
            assert_no_upload_temps(dir.path());
            finish_fallback(dir.path(), "object", fallback)
                .await
                .unwrap();
            assert_eq!(
                std::fs::read(&object).unwrap(),
                data[initial_position as usize..]
            );
        }
    }

    #[tokio::test]
    async fn newly_appearing_destination_uses_complete_buffered_fallback() {
        for directory in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let source = dir.path().join("source");
            let object = dir.path().join("object");
            let data = pattern(64 * 1024 + 5);
            std::fs::write(&source, &data).unwrap();
            let raced_object = object.clone();
            let fallback = copy_into_new_file_with(
                fs::File::open(source).await.unwrap(),
                &object,
                std::io::copy,
                |temp, final_path| std::fs::hard_link(temp, final_path),
                move |stage, _| {
                    if stage == UploadCopyStage::BeforePublish {
                        if directory {
                            std::fs::create_dir(&raced_object).unwrap();
                        } else {
                            std::fs::write(&raced_object, b"concurrent old bytes").unwrap();
                        }
                    }
                },
            )
            .await
            .unwrap();
            assert!(fallback.is_some());
            let result = finish_fallback(dir.path(), "object", fallback).await;
            if directory {
                let expected = std::fs::write(&object, &data).unwrap_err();
                match result.unwrap_err() {
                    ObjectStorageError::IoError(actual) => {
                        assert_eq!(actual.kind(), expected.kind())
                    }
                    other => panic!("unexpected error: {other:?}"),
                }
                assert!(object.is_dir());
            } else {
                result.unwrap();
                assert_eq!(std::fs::read(&object).unwrap(), data);
            }
            assert_no_upload_temps(dir.path());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn newly_appearing_links_keep_alias_mode_and_symlink_type() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        for symlink in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let source = dir.path().join("source");
            let target = dir.path().join("target");
            let object = dir.path().join("object");
            std::fs::write(&source, b"complete source bytes").unwrap();
            std::fs::write(&target, b"old").unwrap();
            std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o640)).unwrap();
            let before = std::fs::metadata(&target).unwrap();
            let raced_target = target.clone();
            let raced_object = object.clone();
            let fallback = copy_into_new_file_with(
                fs::File::open(&source).await.unwrap(),
                &object,
                std::io::copy,
                |temp, final_path| std::fs::hard_link(temp, final_path),
                move |stage, _| {
                    if stage == UploadCopyStage::BeforePublish {
                        if symlink {
                            std::os::unix::fs::symlink(&raced_target, &raced_object).unwrap();
                        } else {
                            std::fs::hard_link(&raced_target, &raced_object).unwrap();
                        }
                    }
                },
            )
            .await
            .unwrap();
            assert!(fallback.is_some());
            finish_fallback(dir.path(), "object", fallback)
                .await
                .unwrap();
            let after = std::fs::metadata(&object).unwrap();
            assert_eq!(after.ino(), before.ino());
            assert_eq!(after.permissions().mode(), before.permissions().mode());
            assert_eq!(
                std::fs::symlink_metadata(&object)
                    .unwrap()
                    .file_type()
                    .is_symlink(),
                symlink
            );
            assert_eq!(std::fs::read(&target).unwrap(), b"complete source bytes");
            assert_no_upload_temps(dir.path());
        }
    }

    #[tokio::test]
    async fn private_copy_is_invisible_to_listings_before_publication() {
        let dir = tempfile::tempdir().unwrap();
        let source_dir = tempfile::tempdir().unwrap();
        let source = source_dir.path().join("source");
        std::fs::write(&source, b"private unfinished bytes").unwrap();
        let object = dir.path().join(".ingestor-node.json");
        let (hook, ready, release) = pause_at(UploadCopyStage::BeforePublish);
        let copying = tokio::spawn(async move {
            copy_into_new_file_with(
                fs::File::open(source).await.unwrap(),
                &object,
                std::io::copy,
                |temp, final_path| std::fs::hard_link(temp, final_path),
                hook,
            )
            .await
        });
        let private = ready.await.unwrap();
        assert!(private.is_file());
        assert_ne!(private.extension(), Some(std::ffi::OsStr::new("parquet")));
        let storage = LocalFS::new(dir.path().to_path_buf());
        // A stale private name must stay invisible even if a caller's broad
        // substring filter matches it. Live UUID names contain no key suffix.
        let residue = dir
            .path()
            .join(format!("{UPLOAD_TEMP_PREFIX}ingestor.schema.json"));
        std::fs::write(&residue, b"stale residue").unwrap();
        let private_dir = dir
            .path()
            .join(format!("{UPLOAD_TEMP_PREFIX}stale-directory"));
        std::fs::create_dir_all(private_dir.join(STREAM_ROOT_DIRECTORY)).unwrap();
        std::fs::write(private_dir.join(STREAM_METADATA_FILE_NAME), b"{}").unwrap();
        std::fs::write(
            private_dir
                .join(STREAM_ROOT_DIRECTORY)
                .join(STREAM_METADATA_FILE_NAME),
            b"{}",
        )
        .unwrap();
        for filter in ["", "ingestor", ".schema"] {
            let objects = storage
                .get_objects(None, Box::new(move |name| name.contains(filter)), &None)
                .await
                .unwrap();
            assert!(objects.is_empty());
        }
        assert!(
            storage
                .get_ingestor_meta_file_paths(&None)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(storage.list_dirs(&None).await.unwrap().is_empty());
        assert!(
            storage
                .list_dirs_relative(RelativePath::new(""), &None)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(storage.list_streams().await.unwrap().is_empty());
        assert!(storage.list_old_streams().await.unwrap().is_empty());
        assert!(storage.list_dates("", &None).await.unwrap().is_empty());
        assert!(storage.list_hours("", "", &None).await.unwrap().is_empty());
        assert!(
            storage
                .list_minutes("", "", "", &None)
                .await
                .unwrap()
                .is_empty()
        );
        release.send(()).unwrap();
        assert!(copying.await.unwrap().unwrap().is_none());
        assert!(!private.exists());
        assert_eq!(std::fs::read(&residue).unwrap(), b"stale residue");
        assert_eq!(
            storage
                .get_ingestor_meta_file_paths(&None)
                .await
                .unwrap()
                .len(),
            1
        );
        std::fs::remove_file(residue).unwrap();
        std::fs::remove_dir_all(private_dir).unwrap();
        assert_no_upload_temps(dir.path());
    }

    #[test]
    fn private_name_collision_attempts_are_bounded_and_do_not_remove_other_files() {
        let dir = tempfile::tempdir().unwrap();
        let name = format!("{UPLOAD_TEMP_PREFIX}collision.tmp");
        let path = dir.path().join(&name);
        std::fs::write(&path, b"owned by somebody else").unwrap();
        let mut attempts = 0;
        let result = UploadTemp::create_with_name(dir.path(), &dir.path().join("object"), || {
            attempts += 1;
            name.clone()
        });
        assert!(matches!(result, Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists));
        assert_eq!(attempts, UploadTemp::COLLISION_ATTEMPTS);
        assert_eq!(std::fs::read(path).unwrap(), b"owned by somebody else");
    }

    #[test]
    fn private_name_must_not_equal_the_final_name() {
        let dir = tempfile::tempdir().unwrap();
        let name = format!("{UPLOAD_TEMP_PREFIX}excluded.tmp");
        let object = dir.path().join(&name);
        let result = UploadTemp::create_with_name(dir.path(), &object, || name.clone());
        assert!(matches!(result, Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists));
        assert!(!object.exists());
    }

    #[test]
    fn private_copy_cleanup_runs_during_unwinding() {
        let dir = tempfile::tempdir().unwrap();
        let object = dir.path().join("object");
        std::fs::write(&object, b"B committed").unwrap();
        let result = std::panic::catch_unwind(|| {
            let _temp = UploadTemp::create(dir.path(), &object).unwrap();
            panic!("simulated copy task panic");
        });
        assert!(result.is_err());
        assert_eq!(std::fs::read(object).unwrap(), b"B committed");
        assert_no_upload_temps(dir.path());
    }

    #[tokio::test]
    async fn blocking_copy_owns_cleanup_after_async_waiter_is_cancelled() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        let object = dir.path().join("object");
        std::fs::write(&source, pattern(1024)).unwrap();
        let (hook, ready, release) = pause_at(UploadCopyStage::TempCreated);
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        // This sender is captured by the blocking closure's publication function.
        // Its drop signals that the entire blocking closure (including its
        // operation-owned temp guard) has finished unwinding after failure.
        struct Finished(Option<tokio::sync::oneshot::Sender<()>>);
        impl Drop for Finished {
            fn drop(&mut self) {
                let _ = self.0.take().unwrap().send(());
            }
        }
        let finished = Finished(Some(finished_tx));
        let copying = tokio::spawn(async move {
            copy_into_new_file_with(
                fs::File::open(source).await.unwrap(),
                &object,
                fail_after_partial_copy,
                move |temp, final_path| {
                    let _keep_finished_alive = &finished;
                    std::fs::hard_link(temp, final_path)
                },
                hook,
            )
            .await
        });
        let private = ready.await.unwrap();
        copying.abort();
        assert!(copying.await.unwrap_err().is_cancelled());
        LocalFS::new(dir.path().to_path_buf())
            .put_object(
                RelativePath::new("object"),
                Bytes::from_static(b"B committed"),
                &None,
            )
            .await
            .unwrap();
        release.send(()).unwrap();
        finished_rx.await.unwrap();
        assert!(!private.exists());
        assert_eq!(
            std::fs::read(dir.path().join("object")).unwrap(),
            b"B committed"
        );
    }

    fn pattern(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    async fn upload(root: &Path, key: &str, source: &Path) -> Result<(), ObjectStorageError> {
        LocalFS::new(root.to_path_buf())
            .upload_multipart(RelativePath::new(key), source, &None)
            .await
    }

    #[tokio::test]
    async fn new_object_is_streamed_with_exact_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("staging.parquet");
        let data = pattern(3 * 1024 * 1024 + 5);
        std::fs::write(&source, &data).unwrap();
        let root = dir.path().join("store");

        upload(&root, "stream/date=x/file.parquet", &source)
            .await
            .unwrap();

        let object = root.join("stream/date=x/file.parquet");
        assert_eq!(std::fs::read(&object).unwrap(), data);
        assert_eq!(std::fs::read(&source).unwrap(), data);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let written = dir.path().join("written");
            std::fs::write(&written, b"x").unwrap();
            assert_eq!(
                std::fs::metadata(&object).unwrap().permissions().mode(),
                std::fs::metadata(&written).unwrap().permissions().mode()
            );
        }
    }

    #[tokio::test]
    async fn only_new_destinations_are_streamed() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::write(&source, b"payload").unwrap();
        let existing = dir.path().join("existing");
        std::fs::write(&existing, b"old").unwrap();

        let open = || fs::File::open(&source);
        let streamed = copy_into_new_file(open().await.unwrap(), &dir.path().join("a/new"))
            .await
            .unwrap();
        assert!(streamed.is_none());
        assert_eq!(std::fs::read(dir.path().join("a/new")).unwrap(), b"payload");

        let fallback = copy_into_new_file(open().await.unwrap(), &existing)
            .await
            .unwrap();
        let mut rest = Vec::new();
        fallback.unwrap().read_to_end(&mut rest).await.unwrap();
        assert_eq!(rest, b"payload");
        assert_eq!(std::fs::read(&existing).unwrap(), b"old");
    }

    #[tokio::test]
    async fn empty_source_creates_empty_object() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("empty");
        std::fs::write(&source, b"").unwrap();

        upload(dir.path(), "out/empty", &source).await.unwrap();

        assert_eq!(std::fs::read(dir.path().join("out/empty")).unwrap(), b"");
    }

    #[tokio::test]
    async fn existing_object_is_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::write(&source, b"new").unwrap();
        std::fs::create_dir_all(dir.path().join("out")).unwrap();
        std::fs::write(dir.path().join("out/object"), b"much longer old object").unwrap();

        upload(dir.path(), "out/object", &source).await.unwrap();

        assert_eq!(
            std::fs::read(dir.path().join("out/object")).unwrap(),
            b"new"
        );
    }

    #[tokio::test]
    async fn source_aliasing_destination_keeps_contents() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("same");
        std::fs::write(&source, b"payload").unwrap();

        upload(dir.path(), "same", &source).await.unwrap();

        assert_eq!(std::fs::read(&source).unwrap(), b"payload");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn existing_hardlink_and_mode_are_preserved() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        let target = dir.path().join("target");
        let object = dir.path().join("object");
        std::fs::write(&source, b"new payload").unwrap();
        std::fs::write(&target, b"old").unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o640)).unwrap();
        std::fs::hard_link(&target, &object).unwrap();
        let before = std::fs::metadata(&object).unwrap();

        upload(dir.path(), "object", &source).await.unwrap();

        let after = std::fs::metadata(&object).unwrap();
        assert_eq!(before.ino(), after.ino());
        assert_eq!(before.permissions().mode(), after.permissions().mode());
        assert_eq!(std::fs::read(&target).unwrap(), b"new payload");
        // An alias of the source must also be fully read before truncation.
        std::fs::remove_file(&object).unwrap();
        std::fs::hard_link(&source, &object).unwrap();
        upload(dir.path(), "object", &source).await.unwrap();
        assert_eq!(std::fs::read(&source).unwrap(), b"new payload");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn readonly_destination_matches_buffered_write_result() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        let object = dir.path().join("object");
        let control = dir.path().join("control");
        std::fs::write(&source, b"new payload").unwrap();
        for path in [&object, &control] {
            std::fs::write(path, b"old").unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o444)).unwrap();
        }
        // Also valid under root, where both writes may succeed despite mode.
        let expected = std::fs::write(&control, b"new payload");
        let actual = upload(dir.path(), "object", &source).await;
        match (expected, actual) {
            (Ok(()), Ok(())) => {}
            (Err(expected), Err(ObjectStorageError::IoError(actual))) => {
                assert_eq!(expected.kind(), actual.kind());
            }
            other => panic!("buffered/streaming result mismatch: {other:?}"),
        }
        assert_eq!(
            std::fs::read(&object).unwrap(),
            std::fs::read(&control).unwrap()
        );
        assert_eq!(
            std::fs::metadata(&object).unwrap().permissions().mode() & 0o777,
            0o444
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn destination_symlink_to_source_keeps_contents() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::write(&source, b"payload").unwrap();
        std::os::unix::fs::symlink(&source, dir.path().join("link")).unwrap();

        upload(dir.path(), "link", &source).await.unwrap();

        assert_eq!(std::fs::read(&source).unwrap(), b"payload");
        assert!(
            std::fs::symlink_metadata(dir.path().join("link"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    #[tokio::test]
    async fn directory_destination_fails_and_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::write(&source, b"payload").unwrap();
        std::fs::create_dir_all(dir.path().join("out/object")).unwrap();

        let err = upload(dir.path(), "out/object", &source).await.unwrap_err();

        assert!(matches!(err, ObjectStorageError::IoError(_)), "{err:?}");
        assert!(dir.path().join("out/object").is_dir());
    }

    #[tokio::test]
    async fn directory_source_fails_before_creating_destination() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source-dir");
        std::fs::create_dir(&source).unwrap();

        let err = upload(dir.path(), "out/object", &source).await.unwrap_err();

        assert!(matches!(err, ObjectStorageError::IoError(_)), "{err:?}");
        assert!(!dir.path().join("out").exists());
    }

    #[tokio::test]
    async fn missing_source_fails_before_creating_destination() {
        let dir = tempfile::tempdir().unwrap();

        let err = upload(dir.path(), "out/object", &dir.path().join("missing"))
            .await
            .unwrap_err();

        match err {
            ObjectStorageError::IoError(err) => {
                assert_eq!(err.kind(), std::io::ErrorKind::NotFound)
            }
            other => panic!("unexpected error {other:?}"),
        }
        assert!(!dir.path().join("out").exists());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn source_read_error_precedes_invalid_destination_parent() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("blocked"), b"not a directory").unwrap();
        // Linux exposes this as a regular file, but offset zero is unreadable.
        let source = Path::new("/proc/self/mem");
        let baseline = std::fs::read(source).unwrap_err();
        let err = upload(dir.path(), "blocked/object", source)
            .await
            .unwrap_err();
        match err {
            ObjectStorageError::IoError(err) => {
                assert_eq!(err.raw_os_error(), baseline.raw_os_error());
            }
            other => panic!("unexpected error {other:?}"),
        }
        assert_eq!(
            std::fs::read(dir.path().join("blocked")).unwrap(),
            b"not a directory"
        );
    }

    #[tokio::test]
    async fn same_fs_upload_hard_links_zero_copy_and_survives_source_unlink() {
        let dir = tempfile::tempdir().unwrap();
        let staging = dir.path().join("staging");
        let store = dir.path().join("data");
        std::fs::create_dir_all(&staging).unwrap();
        let source = staging.join("part-0001.parquet");
        let data = pattern(600 * 1024 + 13);
        std::fs::write(&source, &data).unwrap();
        #[cfg(unix)]
        let src_meta = std::fs::metadata(&source).unwrap();

        upload(&store, "logs/date=2026-11-30/part-0001.parquet", &source)
            .await
            .unwrap();

        let object = store.join("logs/date=2026-11-30/part-0001.parquet");
        assert_eq!(std::fs::read(&object).unwrap(), data);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let dst_meta = std::fs::metadata(&object).unwrap();
            assert_eq!(dst_meta.dev(), src_meta.dev());
            assert_eq!(dst_meta.ino(), src_meta.ino());
            assert!(dst_meta.nlink() >= 2);
        }

        // Unlinking the staged source must leave the published object intact.
        std::fs::remove_file(&source).unwrap();
        assert!(!source.exists());
        assert_eq!(std::fs::read(&object).unwrap(), data);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let dst_meta = std::fs::metadata(&object).unwrap();
            assert_eq!(dst_meta.ino(), src_meta.ino());
            assert_eq!(dst_meta.nlink(), 1);
        }
        assert_no_upload_temps(object.parent().unwrap());
    }

    #[tokio::test]
    async fn existing_parquet_destination_is_atomically_replaced_preserving_existing_inode() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.parquet");
        let data = pattern(128 * 1024 + 7);
        std::fs::write(&source, &data).unwrap();
        #[cfg(unix)]
        let src_ino = {
            use std::os::unix::fs::MetadataExt;
            std::fs::metadata(&source).unwrap().ino()
        };

        // Case 1: destination already exists before upload starts (e.g. held by a query lease).
        let store1 = dir.path().join("store1");
        std::fs::create_dir_all(store1.join("stream")).unwrap();
        let existing = store1.join("stream/existing.parquet");
        std::fs::write(&existing, b"previous object contents").unwrap();
        let leased_fd = std::fs::File::open(&existing).unwrap();
        #[cfg(unix)]
        let existing_ino = {
            use std::os::unix::fs::MetadataExt;
            std::fs::metadata(&existing).unwrap().ino()
        };

        upload(&store1, "stream/existing.parquet", &source)
            .await
            .unwrap();

        assert_eq!(std::fs::read(&existing).unwrap(), data);
        // Active reader holding an open fd to the prior inode must see unmodified bytes.
        {
            use std::io::Read;
            let mut leased_bytes = Vec::new();
            (&leased_fd).read_to_end(&mut leased_bytes).unwrap();
            assert_eq!(leased_bytes, b"previous object contents");
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let after_ino = std::fs::metadata(&existing).unwrap().ino();
            assert_ne!(after_ino, existing_ino);
            assert_ne!(after_ino, src_ino);
        }

        // Case 2: concurrent destination appears right before hard_link (AlreadyExists).
        // Replacing the destination must not mutate the hard-linked alias inode.
        let store2 = dir.path().join("store2");
        let alias = dir.path().join("alias.parquet");
        std::fs::write(&alias, b"raced destination").unwrap();
        #[cfg(unix)]
        let alias_ino = {
            use std::os::unix::fs::MetadataExt;
            std::fs::metadata(&alias).unwrap().ino()
        };
        let raced_alias = alias.clone();
        let storage2 = LocalFS::new(store2.clone());
        storage2
            .upload_multipart_with_link(
                RelativePath::new("stream/raced.parquet"),
                &source,
                &None,
                move |src, dst| {
                    std::fs::hard_link(&raced_alias, dst)?;
                    // Now hard_link returns AlreadyExists, triggering atomic replacement fallback.
                    std::fs::hard_link(src, dst)
                },
            )
            .await
            .unwrap();

        let raced_object = store2.join("stream/raced.parquet");
        assert_eq!(std::fs::read(&raced_object).unwrap(), data);
        assert_eq!(std::fs::read(&alias).unwrap(), b"raced destination");
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let after_ino = std::fs::metadata(&raced_object).unwrap().ino();
            assert_ne!(after_ino, alias_ino);
            assert_ne!(after_ino, src_ino);
        }
        assert_no_upload_temps(raced_object.parent().unwrap());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn parquet_put_object_does_not_mutate_hard_linked_staging_lease() {
        use std::os::unix::fs::MetadataExt;

        let dir = tempfile::tempdir().unwrap();
        let staging = dir.path().join("staging");
        let store = dir.path().join("data");
        std::fs::create_dir_all(&staging).unwrap();
        let staged = staging.join("part-0001.parquet");
        std::fs::write(&staged, b"original parquet bytes").unwrap();
        let staged_ino = std::fs::metadata(&staged).unwrap().ino();

        // Publish via zero-copy hard_link.
        upload(&store, "logs/part-0001.parquet", &staged)
            .await
            .unwrap();
        let published = store.join("logs/part-0001.parquet");
        assert_eq!(std::fs::metadata(&published).unwrap().ino(), staged_ino);

        // Idempotent retry of the exact same source inode keeps the hard link intact.
        upload(&store, "logs/part-0001.parquet", &staged)
            .await
            .unwrap();
        assert_eq!(std::fs::metadata(&published).unwrap().ino(), staged_ino);
        assert_eq!(std::fs::read(&staged).unwrap(), b"original parquet bytes");

        // A later put_object to the same .parquet key must replace atomically
        // without truncating or mutating the staged/leased inode.
        let storage = LocalFS::new(store.clone());
        storage
            .put_object(
                RelativePath::new("logs/part-0001.parquet"),
                Bytes::from_static(b"replacement parquet bytes"),
                &None,
            )
            .await
            .unwrap();
        assert_eq!(
            std::fs::read(&published).unwrap(),
            b"replacement parquet bytes"
        );
        assert_eq!(std::fs::read(&staged).unwrap(), b"original parquet bytes");
        assert_ne!(std::fs::metadata(&published).unwrap().ino(), staged_ino);
        assert_no_upload_temps(published.parent().unwrap());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn non_parquet_upload_bypasses_hard_link() {
        use std::os::unix::fs::MetadataExt;

        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("manifest.json");
        std::fs::write(&source, br#"{"version":1}"#).unwrap();
        let src_ino = std::fs::metadata(&source).unwrap().ino();

        let store = dir.path().join("store");
        upload(&store, "logs/manifest.json", &source).await.unwrap();

        let object = store.join("logs/manifest.json");
        assert_eq!(std::fs::read(&object).unwrap(), br#"{"version":1}"#);
        assert_ne!(std::fs::metadata(&object).unwrap().ino(), src_ino);
    }

    #[tokio::test]
    async fn cross_device_and_failing_hard_link_falls_back_to_copy() {
        let error_kinds = [
            std::io::ErrorKind::CrossesDevices,
            std::io::ErrorKind::Unsupported,
            std::io::ErrorKind::PermissionDenied,
        ];
        // Exceed the 256 KiB copy buffer so multi-chunk streaming copy is exercised.
        let data = pattern(600 * 1024 + 17);

        for (idx, kind) in error_kinds.into_iter().enumerate() {
            let dir = tempfile::tempdir().unwrap();
            let source = dir.path().join(format!("source-{idx}.parquet"));
            std::fs::write(&source, &data).unwrap();
            #[cfg(unix)]
            let src_ino = {
                use std::os::unix::fs::MetadataExt;
                std::fs::metadata(&source).unwrap().ino()
            };

            let store = dir.path().join("store");
            let storage = LocalFS::new(store.clone());
            storage
                .upload_multipart_with_link(
                    RelativePath::new("stream/date=2026-11-30/part.parquet"),
                    &source,
                    &None,
                    move |_, _| Err(std::io::Error::from(kind)),
                )
                .await
                .unwrap();

            let object = store.join("stream/date=2026-11-30/part.parquet");
            assert_eq!(std::fs::read(&object).unwrap(), data);
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                assert_ne!(std::fs::metadata(&object).unwrap().ino(), src_ino);
            }
            assert_no_upload_temps(object.parent().unwrap());

            std::fs::remove_file(&source).unwrap();
            assert_eq!(std::fs::read(&object).unwrap(), data);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn symlink_source_falls_back_to_copy_creating_regular_destination() {
        use std::os::unix::fs::MetadataExt;

        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target.parquet");
        let source_link = dir.path().join("source-link.parquet");
        let data = pattern(300 * 1024 + 3);
        std::fs::write(&target, &data).unwrap();
        std::os::unix::fs::symlink(&target, &source_link).unwrap();

        let store = dir.path().join("store");
        upload(&store, "stream/date=x/from-link.parquet", &source_link)
            .await
            .unwrap();

        let object = store.join("stream/date=x/from-link.parquet");
        let meta = std::fs::symlink_metadata(&object).unwrap();
        assert!(meta.file_type().is_file());
        assert!(!meta.file_type().is_symlink());
        assert_ne!(meta.ino(), std::fs::metadata(&target).unwrap().ino());
        assert_eq!(std::fs::read(&object).unwrap(), data);
        assert_no_upload_temps(object.parent().unwrap());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dashboard_metadata_upload_bypasses_hard_link() {
        use std::os::unix::fs::MetadataExt;

        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("dashboard.json");
        std::fs::write(&source, br#"{"title":"Test"}"#).unwrap();
        let src_ino = std::fs::metadata(&source).unwrap().ino();

        let store = dir.path().join("store");
        upload(&store, ".users/owner/dashboards/test.json", &source)
            .await
            .unwrap();

        let object = store.join(".users/owner/dashboards/test.json");
        assert_eq!(std::fs::read(&object).unwrap(), br#"{"title":"Test"}"#);
        assert_ne!(std::fs::metadata(&object).unwrap().ino(), src_ino);
    }

    fn files_under(directory: &Path) -> Vec<PathBuf> {
        let mut files = Vec::new();
        let mut pending = vec![directory.to_path_buf()];
        while let Some(directory) = pending.pop() {
            for entry in std::fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    pending.push(path);
                } else {
                    files.push(path);
                }
            }
        }
        files.sort();
        files
    }

    fn assert_injected_sync_failure<T: std::fmt::Debug>(result: Result<T, ObjectStorageError>) {
        match result {
            Err(ObjectStorageError::IoError(err)) => {
                assert_eq!(err.to_string(), "injected directory sync failure")
            }
            other => panic!("unexpected result: {other:?}"),
        }
    }

    #[tokio::test]
    async fn plain_put_object_replaces_the_object_and_leaves_no_private_file() {
        use std::io::Read;

        let dir = tempfile::tempdir().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());
        let keys = [
            "logs/.stream/.stream.json",
            "logs/.stream/.schema",
            "logs/date=2026-11-30/manifest.json",
            ".parseable/.parseable.json",
        ];
        let first = Bytes::from_static(
            br#"{"version":1,"padding":"a first version that is a good deal longer"}"#,
        );
        let second = Bytes::from_static(br#"{"version":2}"#);
        for key in keys {
            let key = RelativePath::new(key);
            let object = storage.path_in_root(key);
            storage.put_object(key, first.clone(), &None).await.unwrap();
            assert_eq!(std::fs::read(&object).unwrap(), first);
            assert_no_upload_temps(object.parent().unwrap());

            // A reader that has the object open, as a GET in flight has.
            let mut reader = std::fs::File::open(&object).unwrap();
            storage
                .put_object(key, second.clone(), &None)
                .await
                .unwrap();
            assert_eq!(std::fs::read(&object).unwrap(), second);
            assert_eq!(storage.get_object(key, &None).await.unwrap(), second);
            // The old object was replaced, not truncated and written again:
            // the reader still gets all of it, never an empty or mixed one.
            let mut seen = Vec::new();
            reader.read_to_end(&mut seen).unwrap();
            assert_eq!(seen, first);
            assert_no_upload_temps(object.parent().unwrap());
        }
        // Nothing but the objects is left anywhere under the store: no
        // private file, and no metadata lock, which plain objects do not take.
        let mut expected: Vec<PathBuf> = keys.iter().map(|key| dir.path().join(key)).collect();
        expected.sort();
        assert_eq!(files_under(dir.path()), expected);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn plain_put_object_carries_the_mode_of_the_object_it_replaces() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let dir = tempfile::tempdir().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());
        let key = RelativePath::new("logs/.stream/.stream.json");
        let object = storage.path_in_root(key);
        storage
            .put_object(key, Bytes::from_static(b"old"), &None)
            .await
            .unwrap();
        std::fs::set_permissions(&object, std::fs::Permissions::from_mode(0o640)).unwrap();
        let before = std::fs::metadata(&object).unwrap();

        storage
            .put_object(key, Bytes::from_static(b"new"), &None)
            .await
            .unwrap();

        let after = std::fs::metadata(&object).unwrap();
        assert_eq!(std::fs::read(&object).unwrap(), b"new");
        assert_ne!(after.ino(), before.ino());
        assert_eq!(after.permissions().mode(), before.permissions().mode());
        assert_eq!(after.nlink(), 1);
        assert_no_upload_temps(object.parent().unwrap());
    }

    #[tokio::test]
    async fn put_object_syncs_every_directory_up_to_the_root() {
        for key in [
            "logs/.stream/.stream.json",
            "logs/date=2026-11-30/manifest.json",
            "logs/date=2026-11-30/hour=10/minute=05/data.parquet",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().to_path_buf();
            let storage = LocalFS::new(root.clone());
            let object = root.join(key);
            storage
                .put_object(RelativePath::new(key), Bytes::from_static(b"{}"), &None)
                .await
                .unwrap();
            assert_synced_up_to_root(&root, &object, &format!("first write of {key}"));
            // A directory that is already there proves nothing about its
            // entry: another writer may have created it a moment ago.
            storage
                .put_object(RelativePath::new(key), Bytes::from_static(b"[]"), &None)
                .await
                .unwrap();
            assert_synced_up_to_root(&root, &object, &format!("overwrite of {key}"));
            assert_eq!(std::fs::read(&object).unwrap(), b"[]");
        }
    }

    #[tokio::test]
    async fn put_object_is_not_acknowledged_when_a_directory_sync_fails() {
        for key in [
            "logs/.stream/.stream.json",
            "logs/date=2026-11-30/data.parquet",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().to_path_buf();
            let storage = LocalFS::new(root.clone());
            let object = root.join(key);
            // The object's own directory, and one that only leads to it.
            for failing in [object.parent().unwrap().to_path_buf(), root.clone()] {
                let failure = fail_directory_syncs(&failing);
                assert_injected_sync_failure(
                    storage
                        .put_object(RelativePath::new(key), Bytes::from_static(b"{}"), &None)
                        .await,
                );
                assert_no_upload_temps(object.parent().unwrap());
                drop(failure);
                storage
                    .put_object(RelativePath::new(key), Bytes::from_static(b"{}"), &None)
                    .await
                    .unwrap();
                assert_eq!(std::fs::read(&object).unwrap(), b"{}");
                assert_no_upload_temps(object.parent().unwrap());
            }
        }
    }

    #[tokio::test]
    async fn uploads_sync_every_directory_up_to_the_root() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("data");
        let source = dir.path().join("staged.parquet");
        std::fs::write(&source, pattern(1024)).unwrap();

        // Hard-linked into partitions that did not exist.
        let key = "logs/date=2026-11-30/hour=10/minute=05/part.parquet";
        upload(&store, key, &source).await.unwrap();
        assert_synced_up_to_root(&store, &store.join(key), "linked upload");
        // A retry of the same file syncs them again: the attempt before it
        // may have failed at exactly that step.
        upload(&store, key, &source).await.unwrap();
        assert_synced_up_to_root(&store, &store.join(key), "retried linked upload");
        // Another upload may have created the partition a moment ago, so an
        // existing one is synced all the same.
        let key = "logs/date=2026-11-30/hour=10/minute=05/part-2.parquet";
        upload(&store, key, &source).await.unwrap();
        assert_synced_up_to_root(&store, &store.join(key), "upload into a partition");

        // Copied instead of linked.
        let key = "logs/date=2026-11-30/hour=10/minute=06/part.parquet";
        LocalFS::new(store.clone())
            .upload_multipart_with_link(RelativePath::new(key), &source, &None, |_, _| {
                Err(std::io::Error::from(std::io::ErrorKind::CrossesDevices))
            })
            .await
            .unwrap();
        assert_synced_up_to_root(&store, &store.join(key), "copied upload");

        // A non-Parquet object, which is copied into a new name.
        let key = "logs/date=2026-12-01/manifest.json";
        upload(&store, key, &source).await.unwrap();
        assert_synced_up_to_root(&store, &store.join(key), "copied plain upload");
    }

    /// A staged file on another filesystem than the store cannot be linked.
    /// If the destination appears while the file is being copied, the copy
    /// that is already there is renamed over it: the source is not read again.
    #[tokio::test]
    async fn destination_appearing_during_the_copy_is_replaced_without_a_second_copy() {
        use std::io::Read;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("store");
        let source = dir.path().join("staged.parquet");
        // More than one copy buffer.
        let data = pattern(600 * 1024 + 17);
        std::fs::write(&source, &data).unwrap();
        let object = root.join("stream/date=2026-11-30/hour=10/minute=05/part.parquet");

        let copies = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (leased_tx, leased_rx) = std::sync::mpsc::channel();
        let counted = copies.clone();
        let raced = object.clone();
        atomic_replace_parquet_from_file_with(
            &root,
            fs::File::open(&source).await.unwrap(),
            &object,
            move |src, dst| {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                // Another upload of the key wins the race while this one is
                // still copying, and a query takes a lease on its object.
                std::fs::write(&raced, b"published by the other upload")?;
                leased_tx.send(std::fs::File::open(&raced)?).unwrap();
                copy_file_buffered(src, dst)
            },
        )
        .await
        .unwrap();

        assert_eq!(copies.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(std::fs::read(&object).unwrap(), data);
        // The object that was replaced was not written into: the lease on
        // it still reads what the other upload published.
        let mut leased = leased_rx.recv().unwrap();
        let mut leased_bytes = Vec::new();
        leased.read_to_end(&mut leased_bytes).unwrap();
        assert_eq!(leased_bytes, b"published by the other upload");
        assert_no_upload_temps(object.parent().unwrap());
        assert_eq!(files_under(&root), vec![object.clone()]);
        assert_synced_up_to_root(&root, &object, "copy that replaced a raced destination");
        // The staged source is untouched, for its owner to unlink.
        assert_eq!(std::fs::read(&source).unwrap(), data);
    }

    #[tokio::test]
    async fn cross_device_upload_replaces_a_colliding_destination() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store");
        let source = dir.path().join("staged.parquet");
        let data = pattern(300 * 1024 + 3);
        std::fs::write(&source, &data).unwrap();
        let key = "stream/date=2026-11-30/part.parquet";
        let object = store.join(key);

        let raced = object.clone();
        LocalFS::new(store.clone())
            .upload_multipart_with_link(RelativePath::new(key), &source, &None, move |_, _| {
                // The destination appears, and the link fails across devices.
                std::fs::write(&raced, b"colliding destination")?;
                Err(std::io::Error::from(std::io::ErrorKind::CrossesDevices))
            })
            .await
            .unwrap();

        assert_eq!(std::fs::read(&object).unwrap(), data);
        assert_eq!(files_under(&store), vec![object.clone()]);
        assert_synced_up_to_root(&store, &object, "cross-device upload over a collision");
        std::fs::remove_file(&source).unwrap();
        assert_eq!(std::fs::read(&object).unwrap(), data);
    }

    /// The staged file is deleted once its upload is acknowledged, so an
    /// upload whose directory entries may not be durable must not be.
    #[tokio::test]
    async fn upload_is_not_acknowledged_when_a_directory_sync_fails() {
        for cross_device in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = dir.path().join("store");
            let source = dir.path().join("staged.parquet");
            let data = pattern(64 * 1024 + 5);
            std::fs::write(&source, &data).unwrap();
            let key = "stream/date=2026-11-30/hour=10/part.parquet";
            let object = store.join(key);
            let storage = LocalFS::new(store.clone());
            let link = move |src: &Path, dst: &Path| {
                if cross_device {
                    Err(std::io::Error::from(std::io::ErrorKind::CrossesDevices))
                } else {
                    std::fs::hard_link(src, dst)
                }
            };
            // The object's own directory, one that leads to it, and the root.
            for failing in [
                object.parent().unwrap().to_path_buf(),
                store.join("stream"),
                store.clone(),
            ] {
                let failure = fail_directory_syncs(&failing);
                assert_injected_sync_failure(
                    storage
                        .upload_multipart_with_link(RelativePath::new(key), &source, &None, link)
                        .await,
                );
                assert_eq!(std::fs::read(&source).unwrap(), data);
                drop(failure);
                // The retry makes durable what the failed attempt published.
                storage
                    .upload_multipart_with_link(RelativePath::new(key), &source, &None, link)
                    .await
                    .unwrap();
                assert_eq!(std::fs::read(&object).unwrap(), data);
                assert_eq!(files_under(&store), vec![object.clone()]);
            }
        }
    }

    #[tokio::test]
    async fn copied_new_object_is_not_acknowledged_when_a_directory_sync_fails() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::write(&source, b"payload").unwrap();
        let store = dir.path().join("store");

        // The directory the object is published into.
        let object = store.join("out/object");
        let failure = fail_directory_syncs(object.parent().unwrap());
        assert_injected_sync_failure(
            copy_into_new_file(fs::File::open(&source).await.unwrap(), &object).await,
        );
        assert_no_upload_temps(object.parent().unwrap());
        drop(failure);

        // A directory above it, which the upload syncs after the copy.
        let failure = fail_directory_syncs(&store);
        assert_injected_sync_failure(upload(&store, "other/dir/object", &source).await);
        drop(failure);
        upload(&store, "other/dir/object", &source).await.unwrap();
        assert_eq!(
            std::fs::read(store.join("other/dir/object")).unwrap(),
            b"payload"
        );
        assert_no_upload_temps(&store.join("other/dir"));
    }

    #[test]
    fn copy_length_must_match_the_source() {
        verify_copied_length(0, 0).unwrap();
        verify_copied_length(7, 7).unwrap();
        assert_eq!(
            verify_copied_length(6, 7).unwrap_err().kind(),
            std::io::ErrorKind::UnexpectedEof
        );
        assert_eq!(
            verify_copied_length(8, 7).unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );
    }

    /// A staged Parquet file is complete before it is uploaded. A copy that
    /// ends early, or finds the file longer than it was, is not published.
    #[tokio::test]
    async fn copy_of_another_length_than_the_source_is_not_published() {
        for (grown, kind) in [
            (false, std::io::ErrorKind::UnexpectedEof),
            (true, std::io::ErrorKind::InvalidData),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("store");
            let source = dir.path().join("staged.parquet");
            std::fs::write(&source, pattern(600 * 1024 + 17)).unwrap();
            let object = root.join("stream/part.parquet");
            let result = atomic_replace_parquet_from_file_with(
                &root,
                fs::File::open(&source).await.unwrap(),
                &object,
                move |src, dst| {
                    use std::io::{Read, Write};

                    if grown {
                        let appended = b"appended while it was read";
                        let copied = copy_file_buffered(src, dst)?;
                        dst.write_all(appended)?;
                        Ok(copied + appended.len() as u64)
                    } else {
                        let mut some = [0u8; 100];
                        src.read_exact(&mut some)?;
                        dst.write_all(&some)?;
                        Ok(some.len() as u64)
                    }
                },
            )
            .await;
            match result {
                Err(ObjectStorageError::IoError(err)) => assert_eq!(err.kind(), kind),
                other => panic!("unexpected result: {other:?}"),
            }
            assert!(!object.exists());
            assert!(files_under(&root).is_empty());
        }
    }

    #[tokio::test]
    async fn parquet_source_that_cannot_be_read_fails_before_anything_is_created() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source-dir.parquet");
        std::fs::create_dir(&source).unwrap();
        let store = dir.path().join("store");

        let err = upload(&store, "out/object.parquet", &source)
            .await
            .unwrap_err();

        assert!(matches!(err, ObjectStorageError::IoError(_)), "{err:?}");
        assert!(!store.exists());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn parquet_source_read_error_precedes_a_destination_that_cannot_be_set_up() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("blocked"), b"not a directory").unwrap();
        // Linux exposes this as a regular file, but offset zero is unreadable.
        let source = Path::new("/proc/self/mem");
        let baseline = std::fs::read(source).unwrap_err();
        for key in ["new/parent/part.parquet", "blocked/part.parquet"] {
            match upload(dir.path(), key, source).await.unwrap_err() {
                ObjectStorageError::IoError(err) => {
                    assert_eq!(err.raw_os_error(), baseline.raw_os_error())
                }
                other => panic!("unexpected error: {other:?}"),
            }
        }
        assert!(!dir.path().join("new/parent/part.parquet").exists());
        assert_eq!(
            std::fs::read(dir.path().join("blocked")).unwrap(),
            b"not a directory"
        );
        assert_no_upload_temps(dir.path());
    }

    #[tokio::test]
    async fn parquet_copy_reports_a_destination_that_cannot_be_set_up() {
        let dir = tempfile::tempdir().unwrap();
        let blocked = dir.path().join("blocked");
        std::fs::write(&blocked, b"not a directory").unwrap();
        let source = dir.path().join("staged.parquet");
        let data = pattern(600 * 1024 + 17);
        std::fs::write(&source, &data).unwrap();
        // What creating the object's directory fails with.
        let expected = std::fs::create_dir_all(&blocked).unwrap_err();

        match upload(dir.path(), "blocked/part.parquet", &source)
            .await
            .unwrap_err()
        {
            ObjectStorageError::IoError(err) => assert_eq!(err.kind(), expected.kind()),
            other => panic!("unexpected error: {other:?}"),
        }

        assert_eq!(std::fs::read(&blocked).unwrap(), b"not a directory");
        assert_eq!(std::fs::read(&source).unwrap(), data);
        assert_no_upload_temps(dir.path());
    }

    #[test]
    fn streaming_copies_are_exact_from_the_current_position() {
        use std::io::{Seek, SeekFrom};

        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        // Several buffers and a remainder, read from an offset.
        let data = pattern(3 * UPLOAD_COPY_BUFFER_SIZE + 5);
        std::fs::write(&source, &data).unwrap();
        type FileCopy = fn(&mut std::fs::File, &mut std::fs::File) -> std::io::Result<u64>;
        let copies: [(&str, FileCopy); 2] = [
            ("chunked", copy_file_chunked),
            ("buffered", copy_file_buffered),
        ];
        for (name, copy) in copies {
            let mut input = std::fs::File::open(&source).unwrap();
            input.seek(SeekFrom::Start(37)).unwrap();
            let dest = dir.path().join(name);
            let mut output = std::fs::File::create(&dest).unwrap();
            assert_eq!(
                copy(&mut input, &mut output).unwrap(),
                (data.len() - 37) as u64,
                "{name}"
            );
            drop(output);
            assert_eq!(std::fs::read(&dest).unwrap(), data[37..], "{name}");
        }

        // A buffer is filled completely, and comes up short only at the end
        // of the file.
        let mut input = std::fs::File::open(&source).unwrap();
        let mut head = vec![0u8; UPLOAD_COPY_BUFFER_SIZE];
        assert_eq!(read_until_full(&mut input, &mut head).unwrap(), head.len());
        assert_eq!(head, data[..UPLOAD_COPY_BUFFER_SIZE]);
        let mut rest = vec![0u8; data.len()];
        let rest_len = read_until_full(&mut input, &mut rest).unwrap();
        assert_eq!(rest[..rest_len], data[UPLOAD_COPY_BUFFER_SIZE..]);
        assert_eq!(read_until_full(&mut input, &mut rest).unwrap(), 0);
    }

    #[test]
    fn cross_device_fallback_is_announced_once() {
        // Whichever upload is the first, in this test or another, no later
        // one is the first again.
        let _ = first_cross_device_upload();
        assert!(!first_cross_device_upload());
        assert!(!first_cross_device_upload());
    }

    /// The private file of a write in flight, or one that a crash left
    /// behind, is not an object of the store.
    #[tokio::test]
    async fn private_files_are_not_in_the_metadata_inventory() {
        let dir = tempfile::tempdir().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());
        storage
            .put_object(
                RelativePath::new("logs/.stream/.stream.json"),
                Bytes::from_static(b"{}"),
                &None,
            )
            .await
            .unwrap();
        std::fs::write(
            dir.path()
                .join("logs/.stream")
                .join(format!("{UPLOAD_TEMP_PREFIX}crashed.tmp")),
            b"half a write",
        )
        .unwrap();

        let keys: Vec<String> = storage
            .metadata_inventory()
            .await
            .unwrap()
            .into_iter()
            .map(|(key, _)| key)
            .collect();
        assert_eq!(keys, ["logs/.stream/.stream.json"]);
    }

    #[tokio::test]
    async fn local_cache_invalidation_hooks_fire_on_write_and_delete() {
        use std::sync::Mutex;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let events: Arc<Mutex<Vec<(PathBuf, bool)>>> = Arc::new(Mutex::new(Vec::new()));
        let events_cb = Arc::clone(&events);
        let filter_root = root.clone();
        FSConfig::register_local_cache_invalidator(move |path, is_prefix| {
            if path.starts_with(&filter_root) {
                events_cb
                    .lock()
                    .unwrap()
                    .push((path.to_path_buf(), is_prefix));
            }
        });

        let storage = LocalFS::new(root.clone());
        let rel = RelativePath::new("stream/date=2026-01-01/a.parquet");
        storage
            .put_object(rel, Bytes::from_static(b"v1"), &None)
            .await
            .unwrap();
        storage.delete_object(rel, &None).await.unwrap();
        storage
            .put_object(rel, Bytes::from_static(b"v2"), &None)
            .await
            .unwrap();
        storage
            .delete_prefix(RelativePath::new("stream/date=2026-01-01"), &None)
            .await
            .unwrap();
        storage.delete_stream("stream", &None).await.unwrap();

        let recorded = events.lock().unwrap().clone();
        assert!(recorded.contains(&(storage.path_in_root(rel), false)));
        assert!(recorded.contains(&(
            storage.path_in_root(RelativePath::new("stream/date=2026-01-01")),
            true
        )));
        assert!(recorded.contains(&(root.join("stream"), true)));
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn get_object_uses_exact_prefix_match_and_does_not_escape_root() {
        let outer = tempfile::tempdir().unwrap();
        let data_root = outer.path().join("data");
        std::fs::create_dir_all(&data_root).unwrap();
        let outside_secret = outer.path().join("outside.txt");
        std::fs::write(&outside_secret, b"outside-secret").unwrap();

        let storage = LocalFS::new(data_root.clone());

        // Stream named `metadata` (whose name contains `data`) under `.../data`:
        let metadata_key = RelativePath::new("metadata/.stream/.stream.json");
        storage
            .put_object(metadata_key, Bytes::from_static(b"metadata-stream"), &None)
            .await
            .unwrap();
        assert_eq!(
            storage.get_object(metadata_key, &None).await.unwrap(),
            Bytes::from_static(b"metadata-stream")
        );

        // Stream literally named `data` under `.../data`:
        let data_stream_key = RelativePath::new("data/.stream/.stream.json");
        storage
            .put_object(data_stream_key, Bytes::from_static(b"data-stream"), &None)
            .await
            .unwrap();
        assert_eq!(
            storage.get_object(data_stream_key, &None).await.unwrap(),
            Bytes::from_static(b"data-stream")
        );

        // Missing key whose name contains `data` returns NoSuchKey (never resolves to `/metadata/...`).
        assert!(matches!(
            storage
                .get_object(RelativePath::new("metadata/missing.json"), &None)
                .await,
            Err(ObjectStorageError::NoSuchKey(_))
        ));

        // Legacy rooted manifest path with exact `self.root` prefix still resolves.
        let manifest_key = RelativePath::new("logs/date=2026-01-01/manifest.json");
        storage
            .put_object(manifest_key, Bytes::from_static(b"manifest-body"), &None)
            .await
            .unwrap();
        let rooted_manifest = format!(
            "{}/logs/date=2026-01-01/manifest.json",
            data_root.to_string_lossy().trim_start_matches('/')
        );
        assert_eq!(
            storage
                .get_object(RelativePath::new(&rooted_manifest), &None)
                .await
                .unwrap(),
            Bytes::from_static(b"manifest-body")
        );

        // Parent traversal cannot escape `self.root`.
        let traversal = format!(
            "{}/../outside.txt",
            data_root.to_string_lossy().trim_start_matches('/')
        );
        assert!(matches!(
            storage
                .get_object(RelativePath::new(&traversal), &None)
                .await,
            Err(ObjectStorageError::NoSuchKey(_))
        ));
    }
}

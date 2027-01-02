/*
 * Parseable Server (C) 2022 - 2027 Parseable, Inc.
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
    sync::Arc,
};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use datafusion::{datasource::listing::ListingTableUrl, execution::runtime_env::RuntimeEnvBuilder};
use futures::{TryStreamExt, stream::FuturesUnordered};
use object_store::{Extensions, ListResult, ObjectMeta, buffered::BufReader};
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
    storage::object_storage::tombstone_path,
};

use super::{
    ALERTS_ROOT_DIRECTORY, KEYSTONE_ROOT_DIRECTORY, ObjectStorage, ObjectStorageError,
    ObjectStorageProvider, PARSEABLE_ROOT_DIRECTORY, STREAM_METADATA_FILE_NAME,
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

#[derive(Debug)]
pub struct LocalFS {
    // absolute path of the data directory
    root: PathBuf,
}

impl LocalFS {
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    pub fn path_in_root(&self, path: &RelativePath) -> PathBuf {
        path.to_path(&self.root)
    }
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
        let mut file = OpenOptions::new().read(true).open(path).await?;
        let mut data = Vec::new();
        file.read_to_end(&mut data).await?;
        self.put_object(key, data.into(), tenant_id).await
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

    async fn get_object(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<Bytes, ObjectStorageError> {
        let file_path;
        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);

        // this is for the `get_manifest()` function because inside a snapshot, we store the absolute path (without `/`) on linux based OS
        // `home/user/.../manifest.json`
        // on windows, the path is stored with the drive letter
        // `D:\\parseable\\data..\\manifest.json`
        // thus, we need to check if the root of localfs is already present in the path
        #[cfg(windows)]
        {
            // in windows the absolute path (self.root) doesn't matter because we store the complete path
            file_path = path.to_path("");
        }
        #[cfg(not(windows))]
        {
            // absolute path (self.root) will always start with `/`
            let root_str = self.root.to_str().unwrap();
            file_path = if path.to_string().contains(&root_str[1..]) && root_str.len() > 1 {
                path.to_path("/")
            } else {
                self.path_in_root(path)
            };
        }

        let file_result = fs::read(file_path).await;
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

        let mut entries = fs::read_dir(&self.root).await?;

        while let Some(entry) = entries.next_entry().await? {
            files_scanned += 1;
            let entry_path = entry.path();
            let name = entry_path
                .file_name()
                .unwrap_or_default()
                .to_str()
                .unwrap_or_default();
            let flag = name.contains("ingestor") && !is_partial(name);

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

        let mut entries = fs::read_dir(&prefix).await?;

        let mut res = Vec::new();
        let mut files_scanned = 0;
        while let Some(entry) = entries.next_entry().await? {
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
            // An interrupted atomic write leaves `<name>.<id>.partial` behind; its name still matches
            // `contains`-style filters such as ".schema", so it must never be read as an object.
            if is_partial(&path) {
                continue;
            }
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
        let path = self.path_in_root(path);
        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);

        let res = write_atomically(self.root.clone(), path, resource).await;
        if res.is_ok() {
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

        res.map_err(Into::into)
    }

    async fn delete_prefix(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let path = self.path_in_root(path);
        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);

        let result = tokio::fs::remove_dir_all(path).await;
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

        let path = self.path_in_root(path);
        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);

        let result = tokio::fs::remove_file(path).await;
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

        let result = fs::remove_dir_all(path).await;
        // A retried deletion (e.g. resumed after a crash between the
        // directory being removed and the tombstone being cleared) finds
        // nothing left to remove -- treat that the same as success, matching
        // S3/Azure/GCS, whose prefix delete is already a no-op success when
        // the prefix is already empty.
        let result = match result {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            other => other,
        };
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
        let ignore_dir = &[
            "lost+found",
            DEFAULT_TENANT,
            PARSEABLE_ROOT_DIRECTORY,
            USERS_ROOT_DIR,
            ALERTS_ROOT_DIRECTORY,
            SETTINGS_ROOT_DIRECTORY,
            TARGETS_ROOT_DIRECTORY,
            KEYSTONE_ROOT_DIRECTORY,
            TOMBSTONE_ROOT_DIRECTORY,
        ];

        let metadata_path = PathBuf::from(STREAM_ROOT_DIRECTORY).join(STREAM_METADATA_FILE_NAME);
        stream_directories(&self.root, ignore_dir, &metadata_path).await
    }

    async fn list_old_streams(&self) -> Result<HashSet<LogStream>, ObjectStorageError> {
        let ignore_dir = &[
            "lost+found",
            DEFAULT_TENANT,
            PARSEABLE_ROOT_DIRECTORY,
            ALERTS_ROOT_DIRECTORY,
            SETTINGS_ROOT_DIRECTORY,
            TARGETS_ROOT_DIRECTORY,
            KEYSTONE_ROOT_DIRECTORY,
            TOMBSTONE_ROOT_DIRECTORY,
        ];

        let metadata_path = PathBuf::from(STREAM_METADATA_FILE_NAME);
        stream_directories(&self.root, ignore_dir, &metadata_path).await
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

        directory_names(read_dir).await
    }

    async fn list_dirs_relative(
        &self,
        relative_path: &RelativePath,
        _tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError> {
        let root = self.root.join(relative_path.as_str());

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

        directory_names(read_dir).await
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

        directory_names(read_dir).await
    }

    async fn list_hours(
        &self,
        stream_name: &str,
        date: &str,
        _tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError> {
        let path = self.root.join(stream_name).join(date);
        Ok(directory_names(fs::read_dir(&path).await?)
            .await?
            .into_iter()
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
        Ok(directory_names(fs::read_dir(&path).await?)
            .await?
            .into_iter()
            .filter(|dir| dir.starts_with("minute="))
            .collect())
    }

    async fn upload_file(
        &self,
        key: &str,
        path: &Path,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let to_path = self.root.join(key);

        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);

        let result = copy_atomically(self.root.clone(), path.to_path_buf(), to_path).await;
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

    fn local_manifest_path(&self, path: &RelativePath) -> Option<PathBuf> {
        let candidate = Path::new(std::path::MAIN_SEPARATOR_STR).join(path.as_str());
        candidate.starts_with(&self.root).then_some(candidate)
    }

    fn query_prefixes(&self, prefixes: Vec<String>) -> Vec<ListingTableUrl> {
        prefixes
            .into_iter()
            .filter_map(|prefix| ListingTableUrl::parse(format!("/{prefix}")).ok())
            .collect()
    }

    fn store_url(&self) -> url::Url {
        url::Url::parse("file:///").unwrap()
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<object_store::path::Path>,
    ) -> Result<ListResult, ObjectStorageError> {
        let directory = prefix.as_ref().map_or_else(
            || self.root.clone(),
            |prefix| self.root.join(prefix.as_ref()),
        );
        let mut entries = match fs::read_dir(&directory).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(ObjectStorageError::NoSuchKey(
                    prefix.map_or_else(String::default, |prefix| prefix.to_string()),
                ));
            }
            Err(error) => return Err(ObjectStorageError::IoError(error)),
        };
        let prefix = prefix.map_or_else(String::default, |prefix| prefix.to_string());
        let mut objects = Vec::new();
        let mut common_prefixes = Vec::new();
        let mut files_scanned = 0;
        while let Some(entry) = entries.next_entry().await? {
            files_scanned += 1;
            let name = entry.file_name().to_string_lossy().into_owned();
            let location = object_store::path::Path::from(if prefix.is_empty() {
                name
            } else {
                format!("{prefix}/{name}")
            });
            let metadata = entry.metadata().await?;
            if metadata.is_dir() {
                common_prefixes.push(location);
            } else if metadata.is_file() {
                objects.push(ObjectMeta {
                    location,
                    last_modified: metadata
                        .modified()
                        .map_err(ObjectStorageError::IoError)?
                        .into(),
                    size: metadata.len(),
                    e_tag: None,
                    version: None,
                });
            }
        }

        let tenant = DEFAULT_TENANT;
        increment_files_scanned_in_object_store_calls_by_date(
            "LIST",
            files_scanned,
            &Utc::now().date_naive().to_string(),
            tenant,
        );
        increment_object_store_calls_by_date("LIST", &Utc::now().date_naive().to_string(), tenant);
        Ok(ListResult {
            common_prefixes,
            objects,
            extensions: Extensions::default(),
        })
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

#[cfg(test)]
mod delimiter_listing_tests {
    use object_store::path::Path;
    use relative_path::RelativePath;
    use temp_dir::TempDir;

    use super::{LocalFS, ObjectStorage};

    #[tokio::test]
    async fn lists_manifest_objects_under_a_date_prefix() {
        let root = TempDir::new().unwrap();
        let date = root.path().join("logs/date=2026-12-26");
        std::fs::create_dir_all(date.join("nested")).unwrap();
        std::fs::write(date.join("node.manifest.json"), b"{}").unwrap();
        std::fs::write(date.join("data.parquet"), b"parquet").unwrap();

        let result = LocalFS::new(root.path().to_path_buf())
            .list_with_delimiter(Some(Path::from("logs/date=2026-12-26")))
            .await
            .unwrap();

        assert!(result.objects.iter().any(|object| {
            object.location.as_ref() == "logs/date=2026-12-26/node.manifest.json"
        }));
        assert!(
            result
                .common_prefixes
                .iter()
                .any(|prefix| { prefix.as_ref() == "logs/date=2026-12-26/nested" })
        );
    }

    #[test]
    fn resolves_manifest_locations_without_changing_relative_object_keys() {
        let temporary = TempDir::new().unwrap();
        let root = temporary.path().join("data");
        let storage = LocalFS::new(root.clone());
        let location = storage.absolute_url(RelativePath::new("logs/data.parquet"));

        assert_eq!(
            storage.local_manifest_path(RelativePath::new(location.as_ref())),
            Some(root.join("logs/data.parquet"))
        );
        assert_eq!(
            storage.path_in_root(RelativePath::new("data/.stream/.stream.json")),
            root.join("data/.stream/.stream.json")
        );
    }
}

/// Collect directory names in completion order, propagating entry and file-type errors.
async fn directory_names(read_dir: fs::ReadDir) -> Result<Vec<String>, ObjectStorageError> {
    let entries = ReadDirStream::new(read_dir)
        .try_collect::<Vec<DirEntry>>()
        .await?;
    Ok(
        FuturesUnordered::from_iter(entries.into_iter().map(dir_name))
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .flatten()
            .collect(),
    )
}

/// Discover streams using the caller's ignore list and metadata layout; missing roots are errors.
async fn stream_directories(
    root: &Path,
    ignore_dirs: &[&str],
    metadata_path: &Path,
) -> Result<HashSet<LogStream>, ObjectStorageError> {
    let read_dir = fs::read_dir(root).await?;
    increment_object_store_calls_by_date(
        "LIST",
        &Utc::now().date_naive().to_string(),
        DEFAULT_TENANT,
    );
    let entries = ReadDirStream::new(read_dir)
        .try_collect::<Vec<DirEntry>>()
        .await?;
    Ok(FuturesUnordered::from_iter(
        entries
            .into_iter()
            .map(|entry| dir_with_stream(entry, ignore_dirs, metadata_path, root)),
    )
    .try_collect::<Vec<_>>()
    .await?
    .into_iter()
    .flatten()
    .collect())
}

/// Skip ignored entries and files; a stream directory without its metadata is an error.
async fn dir_with_stream(
    entry: DirEntry,
    ignore_dirs: &[&str],
    metadata_path: &Path,
    root: &Path,
) -> Result<Option<String>, ObjectStorageError> {
    let dir_name = entry
        .path()
        .file_name()
        .expect("valid path")
        .to_str()
        .expect("valid unicode")
        .to_owned();

    if ignore_dirs.contains(&dir_name.as_str()) {
        return Ok(None);
    }

    if entry.file_type().await?.is_dir() {
        let path = entry.path();

        // even in ingest mode, we should only look for the global stream metadata file
        let stream_json_path = path.join(metadata_path);

        if stream_json_path.exists() {
            Ok(Some(dir_name))
        } else if tombstone_path(&dir_name, &None).to_path(root).exists() {
            // Mid-async-deletion: `.stream.json` is deleted eagerly by the
            // DELETE handler well before the background job finishes
            // physically clearing the rest of the prefix, so a directory
            // without it is expected here, not corrupt -- don't fail the
            // whole listing over a stream that's in the middle of being
            // deleted.
            Ok(None)
        } else if !path.exists() {
            // The whole directory -- including its tombstone -- can vanish
            // between this listing's `read_dir` snapshot and the checks
            // above, e.g. a small/fast stream's background deletion runs to
            // completion in that exact window. Nothing here is actually
            // corrupt; there's simply nothing left to report.
            Ok(None)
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

/// Object stores give a PUT all-or-nothing semantics: readers see the previous object or the complete new one.
/// A plain write to the final path does not: a crash, a full disk or a concurrent reader can observe a truncated
/// file there, and LocalFS readers then treat that truncated metadata or parquet file as a valid object.
///
/// The writers below give LocalFS the same guarantee. Bytes go to a uniquely named `.partial` sibling (so concurrent
/// writers to the same key never share a temporary file), the file is fsynced, renamed over the destination (atomic
/// within one filesystem), and then every directory from the destination's up to the store root is fsynced (see
/// [`sync_dir_chain`]). On failure the temporary file is removed; one left behind by a crash is skipped by every
/// LocalFS listing (see [`is_partial`]).
async fn write_atomically(root: PathBuf, dest: PathBuf, contents: Bytes) -> std::io::Result<()> {
    tokio::task::spawn_blocking(move || {
        commit_via_partial(&root, &dest, |partial| {
            let mut file = std::fs::File::create(partial)?;
            std::io::Write::write_all(&mut file, &contents)?;
            file.sync_all()
        })
    })
    .await
    .map_err(std::io::Error::other)?
}

/// Copies `src` to `dest` with the same all-or-nothing guarantee as [`write_atomically`]. `src` is left in place.
async fn copy_atomically(root: PathBuf, src: PathBuf, dest: PathBuf) -> std::io::Result<()> {
    tokio::task::spawn_blocking(move || {
        commit_via_partial(&root, &dest, |partial| {
            std::fs::copy(&src, partial)?;
            // Windows' FlushFileBuffers (behind sync_all) needs a handle with write access.
            std::fs::OpenOptions::new()
                .write(true)
                .open(partial)?
                .sync_all()
        })
    })
    .await
    .map_err(std::io::Error::other)?
}

fn commit_via_partial(
    root: &Path,
    dest: &Path,
    fill: impl FnOnce(&Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let mut name = dest
        .file_name()
        .ok_or_else(|| std::io::Error::other(format!("{} has no file name", dest.display())))?
        .to_os_string();
    name.push(format!(".{}{PARTIAL_SUFFIX}", ulid::Ulid::new()));
    let partial = dest.with_file_name(name);
    let parent = dest
        .parent()
        .ok_or_else(|| std::io::Error::other(format!("{} has no parent", dest.display())))?;
    std::fs::create_dir_all(parent)?;

    let result = fill(&partial)
        .and_then(|()| std::fs::rename(&partial, dest))
        .and_then(|()| sync_dir_chain(parent, root));
    if result.is_err() {
        let _ = std::fs::remove_file(&partial);
    }
    result
}

const PARTIAL_SUFFIX: &str = ".partial";

/// Temporary file of an atomic write that has not been renamed into place (possibly left by a crash).
fn is_partial(file_name: &str) -> bool {
    file_name.ends_with(PARTIAL_SUFFIX)
}

/// Makes a committed file reachable after a power loss: fsyncs `dir` (persisting the rename) and every ancestor up
/// to and including the store `root` (persisting the entries that link each directory to its parent).
///
/// Syncing only the directories this write created is not enough: a directory created moments earlier by a
/// concurrent writer, or by code that never synced it, can still be lost and take this file with it. Syncing a
/// directory with no pending changes is close to free, so the whole chain is synced on every commit.
/// Windows has no equivalent call for directories.
fn sync_dir_chain(dir: &Path, root: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut current = Some(dir);
        while let Some(path) = current {
            std::fs::File::open(path)?.sync_all()?;
            if path == root || !path.starts_with(root) {
                break;
            }
            current = path.parent();
        }
    }
    #[cfg(not(unix))]
    let _ = (dir, root);
    Ok(())
}

impl From<fs_extra::error::Error> for ObjectStorageError {
    fn from(e: fs_extra::error::Error) -> Self {
        ObjectStorageError::UnhandledError(Box::new(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn partial_files(dir: &Path) -> Vec<String> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.ends_with(".partial"))
            .collect()
    }

    #[tokio::test]
    async fn put_object_replaces_content_and_leaves_no_partial_file() {
        let root = tempfile::tempdir().unwrap();
        let store = LocalFS::new(root.path().to_path_buf());
        let key = RelativePath::new("stream/.stream/.stream.json");

        store
            .put_object(key, Bytes::from_static(b"first version"), &None)
            .await
            .unwrap();
        store
            .put_object(key, Bytes::from_static(b"second"), &None)
            .await
            .unwrap();

        let written = store.path_in_root(key);
        assert_eq!(std::fs::read(&written).unwrap(), b"second");
        assert!(partial_files(written.parent().unwrap()).is_empty());
    }

    #[tokio::test]
    async fn upload_file_copies_atomically_and_keeps_the_source() {
        let root = tempfile::tempdir().unwrap();
        let staging = tempfile::tempdir().unwrap();
        let store = LocalFS::new(root.path().to_path_buf());
        let staged = staging.path().join("data.parquet");
        std::fs::write(&staged, b"parquet bytes").unwrap();

        store
            .upload_file("stream/date=2026-01-01/data.parquet", &staged, &None)
            .await
            .unwrap();

        let uploaded = root.path().join("stream/date=2026-01-01/data.parquet");
        assert_eq!(std::fs::read(&uploaded).unwrap(), b"parquet bytes");
        assert!(
            staged.exists(),
            "the caller removes the staged file after a successful upload"
        );
        assert!(partial_files(uploaded.parent().unwrap()).is_empty());
    }

    #[tokio::test]
    async fn listings_skip_partial_files_left_by_a_crash() {
        let root = tempfile::tempdir().unwrap();
        let store = LocalFS::new(root.path().to_path_buf());
        let dir = root.path().join("stream").join(STREAM_ROOT_DIRECTORY);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("host.schema"), b"{}").unwrap();
        std::fs::write(
            dir.join("host.schema.01J0000000000000000000000.partial"),
            b"{trunc",
        )
        .unwrap();
        std::fs::write(
            root.path()
                .join("ingestor.abc.json.01J0000000000000000000000.partial"),
            b"{trunc",
        )
        .unwrap();

        let schemas = store
            .get_objects(
                Some(&RelativePathBuf::from(format!(
                    "stream/{STREAM_ROOT_DIRECTORY}"
                ))),
                Box::new(|name: String| name.contains(".schema")),
                &None,
            )
            .await
            .unwrap();
        assert_eq!(schemas, vec![Bytes::from_static(b"{}")]);
        assert!(
            store
                .get_ingestor_meta_file_paths(&None)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn atomic_write_creates_missing_directories() {
        let root = tempfile::tempdir().unwrap();
        let dest = root.path().join("a/b/c/object.json");

        commit_via_partial(root.path(), &dest, |partial| std::fs::write(partial, b"ok")).unwrap();

        assert_eq!(std::fs::read(&dest).unwrap(), b"ok");
    }

    #[tokio::test]
    async fn failed_atomic_write_keeps_the_old_object_and_cleans_up() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("object.json");
        std::fs::write(&dest, b"old").unwrap();

        let err = commit_via_partial(dir.path(), &dest, |partial| {
            std::fs::write(partial, b"half writ")?;
            Err(std::io::Error::other("disk full"))
        })
        .unwrap_err();

        assert_eq!(err.to_string(), "disk full");
        assert_eq!(std::fs::read(&dest).unwrap(), b"old");
        assert!(partial_files(dir.path()).is_empty());
    }

    #[tokio::test]
    async fn directory_listing_keeps_metadata_layouts_and_missing_path_rules() {
        let root = tempfile::tempdir().unwrap();
        let store = LocalFS::new(root.path().to_path_buf());
        let new_metadata = root
            .path()
            .join("new")
            .join(STREAM_ROOT_DIRECTORY)
            .join(STREAM_METADATA_FILE_NAME);
        let old_metadata = root.path().join("old").join(STREAM_METADATA_FILE_NAME);
        std::fs::create_dir_all(new_metadata.parent().unwrap()).unwrap();
        std::fs::create_dir_all(old_metadata.parent().unwrap()).unwrap();
        std::fs::write(new_metadata, "{}").unwrap();
        std::fs::write(old_metadata, "{}").unwrap();
        std::fs::write(root.path().join("file"), "data").unwrap();
        let new = stream_directories(
            root.path(),
            &["old"],
            &PathBuf::from(STREAM_ROOT_DIRECTORY).join(STREAM_METADATA_FILE_NAME),
        )
        .await
        .unwrap();
        let old = stream_directories(root.path(), &["new"], Path::new(STREAM_METADATA_FILE_NAME))
            .await
            .unwrap();
        assert_eq!(new, ["new".to_owned()].into());
        assert_eq!(old, ["old".to_owned()].into());
        let mut names = store.list_dirs(&None).await.unwrap();
        names.sort();
        assert_eq!(names, ["new", "old"]);
        assert!(store.list_dates("missing", &None).await.unwrap().is_empty());
        assert!(
            store
                .list_dirs_relative(RelativePath::new("missing"), &None)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(store.list_hours("missing", "date", &None).await.is_err());
        assert!(
            store
                .list_minutes("missing", "date", "hour", &None)
                .await
                .is_err()
        );
    }
}

#[cfg(test)]
mod list_streams_tombstone_tests {
    use temp_dir::TempDir;

    use super::{LocalFS, ObjectStorage};
    use crate::storage::object_storage::{to_bytes, tombstone_path};
    use crate::storage::{
        KEYSTONE_ROOT_DIRECTORY, STREAM_METADATA_FILE_NAME, STREAM_ROOT_DIRECTORY,
        TARGETS_ROOT_DIRECTORY,
    };
    use relative_path::RelativePathBuf;

    // Deliberately not using `object_storage::stream_json_path` here: it
    // reads the global PARSEABLE.options.mode, which isn't initialized under
    // `cargo test` and crashes the whole test binary. This replicates its
    // non-Ingest-mode path (tenant/stream/.stream/.stream.json) directly.
    fn stream_json_path_for_test(stream_name: &str) -> RelativePathBuf {
        RelativePathBuf::from_iter([
            "",
            stream_name,
            STREAM_ROOT_DIRECTORY,
            STREAM_METADATA_FILE_NAME,
        ])
    }

    #[tokio::test]
    async fn normal_stream_is_still_listed() {
        let dir = TempDir::new().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());

        storage
            .put_object(&stream_json_path_for_test("mystream"), to_bytes(&()), &None)
            .await
            .unwrap();

        let listed = storage.list_streams().await.unwrap();
        assert!(listed.contains("mystream"));
    }

    #[tokio::test]
    async fn metadata_directories_are_not_treated_as_streams() {
        let dir = TempDir::new().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());
        std::fs::create_dir_all(dir.path().join(KEYSTONE_ROOT_DIRECTORY)).unwrap();
        std::fs::create_dir_all(dir.path().join(TARGETS_ROOT_DIRECTORY)).unwrap();

        let listed = storage.list_streams().await.unwrap();
        assert!(listed.is_empty());
    }

    #[tokio::test]
    async fn stream_mid_deletion_is_skipped_not_a_listing_error() {
        let dir = TempDir::new().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());

        // Set up as the DELETE handler leaves it: stream.json already gone,
        // tombstone marker present, rest of the directory (and its other
        // files) still there because the background delete hasn't finished.
        storage
            .put_object(
                &stream_json_path_for_test("deleting-stream"),
                to_bytes(&()),
                &None,
            )
            .await
            .unwrap();
        storage
            .delete_object(&stream_json_path_for_test("deleting-stream"), &None)
            .await
            .unwrap();
        storage
            .put_object(
                &tombstone_path("deleting-stream", &None),
                to_bytes(&()),
                &None,
            )
            .await
            .unwrap();

        let listed = storage.list_streams().await.unwrap();
        assert!(!listed.contains("deleting-stream"));
    }

    #[tokio::test]
    async fn genuinely_corrupt_directory_still_errors() {
        let dir = TempDir::new().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());

        // A real directory with neither a stream.json nor a tombstone is
        // still treated as unexpected/corrupt, not silently skipped --
        // the fix narrows the exception to the tombstoned case specifically.
        std::fs::create_dir_all(dir.path().join("not-a-stream")).unwrap();

        assert!(storage.list_streams().await.is_err());
    }

    #[tokio::test]
    async fn corrupt_directory_still_errors_alongside_a_tombstoned_one() {
        let dir = TempDir::new().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());

        // A per-directory check keyed on that directory's own tombstone
        // path must still catch a genuinely corrupt directory even when a
        // legitimately tombstoned stream exists elsewhere in the same
        // listing -- an implementation that treated "any tombstone exists
        // anywhere" as license to skip every missing-stream.json directory
        // would incorrectly let this one through too.
        storage
            .put_object(
                &stream_json_path_for_test("deleting-stream"),
                to_bytes(&()),
                &None,
            )
            .await
            .unwrap();
        storage
            .delete_object(&stream_json_path_for_test("deleting-stream"), &None)
            .await
            .unwrap();
        storage
            .put_object(
                &tombstone_path("deleting-stream", &None),
                to_bytes(&()),
                &None,
            )
            .await
            .unwrap();
        std::fs::create_dir_all(dir.path().join("not-a-stream")).unwrap();

        assert!(storage.list_streams().await.is_err());
    }

    #[tokio::test]
    async fn dir_that_finished_deleting_between_snapshot_and_check_is_skipped() {
        use futures::stream::StreamExt;
        use tokio_stream::wrappers::ReadDirStream;

        let dir = TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join("deleting-stream")).unwrap();

        // Snapshot the directory listing (as list_streams does) while
        // "deleting-stream" still exists, capturing its DirEntry.
        let read_dir = tokio::fs::read_dir(dir.path()).await.unwrap();
        let mut entries = ReadDirStream::new(read_dir);
        let entry = entries.next().await.unwrap().unwrap();
        assert_eq!(entry.file_name(), "deleting-stream");

        // Simulate the whole deletion (directory + tombstone) completing
        // after the snapshot was taken but before dir_with_stream's own
        // stream.json/tombstone checks run against it.
        std::fs::remove_dir_all(dir.path().join("deleting-stream")).unwrap();

        let result = super::dir_with_stream(
            entry,
            &[],
            &std::path::PathBuf::from(STREAM_ROOT_DIRECTORY).join(STREAM_METADATA_FILE_NAME),
            dir.path(),
        )
        .await;
        assert_eq!(result.unwrap(), None);
    }
}

#[cfg(test)]
mod delete_stream_idempotency_tests {
    use temp_dir::TempDir;

    use super::{LocalFS, ObjectStorage};

    #[tokio::test]
    async fn deleting_an_existing_stream_directory_succeeds() {
        let dir = TempDir::new().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());
        std::fs::create_dir_all(dir.path().join("mystream")).unwrap();

        assert!(storage.delete_stream("mystream", &None).await.is_ok());
        assert!(!dir.path().join("mystream").exists());
    }

    #[tokio::test]
    async fn retrying_delete_on_an_already_removed_prefix_is_a_no_op_success() {
        let dir = TempDir::new().unwrap();
        let storage = LocalFS::new(dir.path().to_path_buf());

        // Never created "mystream" at all -- this is what a resumed
        // deletion sees if the process crashed after `remove_dir_all`
        // already finished but before the tombstone was cleared. Matches
        // S3/Azure/GCS, whose prefix delete is already a no-op success
        // against an empty/nonexistent prefix.
        assert!(storage.delete_stream("mystream", &None).await.is_ok());
    }
}

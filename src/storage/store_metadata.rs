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
    collections::{HashMap, HashSet},
    fs::{self, File, OpenOptions, create_dir_all},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use bytes::Bytes;
use once_cell::sync::OnceCell;

use crate::{
    metastore::metastore_traits::MetastoreObject,
    option::Mode,
    parseable::{JOIN_COMMUNITY, PARSEABLE},
    rbac::{
        role::model::Role,
        user::{User, UserGroup},
    },
    storage::{ObjectStorageError, object_storage::parseable_json_path},
    tenants::Service,
    utils::uid,
};

use super::PARSEABLE_METADATA_FILE_NAME;

// Expose some static variables for internal usage
pub static STORAGE_METADATA: OnceCell<StaticStorageMetadata> = OnceCell::new();
pub const CURRENT_STORAGE_METADATA_VERSION: &str = "v8";
// For use in global static
#[derive(Debug, PartialEq, Eq)]
pub struct StaticStorageMetadata {
    pub mode: String,
    pub deployment_id: uid::Uid,
}

// Type for serialization and deserialization
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IngestionQuota {
    #[serde(rename = "type")]
    pub quota_type: IngestionQuotaType,
    pub limit: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum IngestionQuotaType {
    SizeBytes,
    EventCount,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum QuotaPeriod {
    Monthly,
    Yearly,
    Lifetime,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StorageMetadata {
    pub version: String,
    pub mode: String,
    pub staging: PathBuf,
    pub storage: String,
    #[serde(default = "crate::utils::uid::generate_ulid")]
    pub deployment_id: uid::Uid,
    pub users: Vec<User>,
    pub user_groups: Vec<UserGroup>,
    pub streams: Vec<String>,
    pub server_mode: Mode,
    #[serde(default)]
    pub roles: HashMap<String, Role>,
    #[serde(default)]
    pub default_role: Option<String>,
    pub suspended_services: Option<HashSet<Service>>,
    pub global_query_auth: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub customer_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_date: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_date: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingestion_quota: Option<IngestionQuota>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_period: Option<QuotaPeriod>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
}

impl Default for StorageMetadata {
    fn default() -> Self {
        Self {
            version: CURRENT_STORAGE_METADATA_VERSION.to_string(),
            mode: PARSEABLE.storage.name().to_owned(),
            staging: PARSEABLE.options.staging_dir().to_path_buf(),
            storage: PARSEABLE.storage.get_endpoint(),
            deployment_id: uid::generate_ulid(),
            server_mode: PARSEABLE.options.mode,
            users: Vec::new(),
            user_groups: Vec::new(),
            streams: Vec::new(),
            roles: HashMap::default(),
            default_role: None,
            suspended_services: None,
            global_query_auth: None,
            customer_name: None,
            start_date: None,
            end_date: None,
            plan: None,
            ingestion_quota: None,
            quota_period: None,
            owner: None,
        }
    }
}

impl StorageMetadata {
    pub fn global() -> &'static StaticStorageMetadata {
        STORAGE_METADATA
            .get()
            .expect("global static is initialized")
    }

    pub fn set_global(self) {
        let metadata = StaticStorageMetadata {
            mode: self.mode,
            deployment_id: self.deployment_id,
        };

        STORAGE_METADATA.set(metadata).expect("only set once")
    }
}

impl MetastoreObject for StorageMetadata {
    fn get_object_path(&self) -> String {
        parseable_json_path().to_string()
    }

    fn get_object_id(&self) -> String {
        unimplemented!()
    }
}

/// deals with the staging directory creation and metadata resolution
/// always returns remote metadata as it is source of truth
/// overwrites staging metadata while updating storage info
pub async fn resolve_parseable_metadata(
    parseable_metadata: &Option<Bytes>,
    tenant_id: &Option<String>,
) -> Result<StorageMetadata, ObjectStorageError> {
    let staging_metadata = get_staging_metadata(tenant_id)?;
    let remote_metadata = parseable_metadata
        .as_ref()
        .map(|meta| serde_json::from_slice(meta).expect("parseable config is valid json"));

    let env_change = determine_environment(staging_metadata, remote_metadata);

    let (mut metadata, overwrite_staging, overwrite_remote) = process_env_change(env_change)?;

    metadata.server_mode = PARSEABLE.options.mode;

    if overwrite_remote {
        put_remote_metadata(&metadata, tenant_id).await?;
    }
    if overwrite_staging {
        put_staging_metadata(&metadata, tenant_id)?;
    }

    Ok(metadata)
}

fn process_env_change(
    env_change: EnvChange,
) -> Result<(StorageMetadata, bool, bool), ObjectStorageError> {
    match env_change {
        EnvChange::None(mut metadata) => handle_none_env(&mut metadata),
        EnvChange::NewRemote => handle_new_remote_env(),
        EnvChange::NewStaging(mut metadata) => handle_new_staging_env(&mut metadata),
        EnvChange::CreateBoth => handle_create_both_env(),
    }
}

fn handle_none_env(
    metadata: &mut StorageMetadata,
) -> Result<(StorageMetadata, bool, bool), ObjectStorageError> {
    let overwrite_staging = true;
    let mut overwrite_remote = false;

    match PARSEABLE.options.mode {
        Mode::All => {
            metadata.server_mode.standalone_after_distributed()?;
            overwrite_remote = true;
            update_metadata_mode_and_staging(metadata);
        }
        Mode::Query => {
            overwrite_remote = true;
            update_metadata_mode_and_staging(metadata);
        }
        _ => {}
    }
    if PARSEABLE.options.mode == Mode::All {
        metadata.server_mode.standalone_after_distributed()?;
    }
    Ok((metadata.clone(), overwrite_staging, overwrite_remote))
}

fn handle_new_remote_env() -> Result<(StorageMetadata, bool, bool), ObjectStorageError> {
    Err(ObjectStorageError::UnhandledError(format!(
        "Could not start the server because staging directory indicates stale data from previous deployment, please choose an empty staging directory and restart the server. {JOIN_COMMUNITY}"
    ).into()))
}

fn handle_new_staging_env(
    metadata: &mut StorageMetadata,
) -> Result<(StorageMetadata, bool, bool), ObjectStorageError> {
    if metadata.server_mode == Mode::All && PARSEABLE.options.mode == Mode::Ingest {
        return Err(ObjectStorageError::UnhandledError(
            format!(
            "Starting Ingest Mode is not allowed, Since Query Server has not been started yet. {JOIN_COMMUNITY}"
        )
            .into(),
        ));
    }
    create_dir_all(PARSEABLE.options.staging_dir())?;
    metadata.staging = PARSEABLE.options.staging_dir().canonicalize()?;
    let overwrite_staging = true;
    let mut overwrite_remote = false;

    match PARSEABLE.options.mode {
        Mode::All => {
            metadata
                .server_mode
                .standalone_after_distributed()
                .map_err(|err| ObjectStorageError::Custom(err.to_string()))?;
            overwrite_remote = true;
        }
        Mode::Query | Mode::Prism | Mode::Ingest | Mode::Index => {
            update_metadata_mode_and_staging(metadata);
            if matches!(PARSEABLE.options.mode, Mode::Query | Mode::Prism) {
                overwrite_remote = true;
            }
        }
    }
    Ok((metadata.clone(), overwrite_staging, overwrite_remote))
}

fn handle_create_both_env() -> Result<(StorageMetadata, bool, bool), ObjectStorageError> {
    create_dir_all(PARSEABLE.options.staging_dir())?;
    let metadata = StorageMetadata::default();
    let overwrite_remote = matches!(
        PARSEABLE.options.mode,
        Mode::All | Mode::Query | Mode::Prism
    );
    let overwrite_staging = true;
    Ok((metadata, overwrite_staging, overwrite_remote))
}

fn update_metadata_mode_and_staging(metadata: &mut StorageMetadata) {
    metadata.server_mode = PARSEABLE.options.mode;
    metadata.staging = PARSEABLE.options.staging_dir().to_path_buf();
}

pub fn determine_environment(
    staging_metadata: Option<StorageMetadata>,
    remote_metadata: Option<StorageMetadata>,
) -> EnvChange {
    match (staging_metadata, remote_metadata) {
        (Some(staging), Some(remote)) => {
            // if both staging and remote have same deployment id but different server modes
            if staging.deployment_id == remote.deployment_id
                && remote.server_mode == Mode::All
                && matches!(PARSEABLE.options.mode, Mode::Query | Mode::Ingest)
            {
                EnvChange::NewStaging(remote)
            } else if staging.deployment_id != remote.deployment_id {
                // if deployment id is different
                EnvChange::NewRemote
            } else {
                // if deployment id is same
                EnvChange::None(remote)
            }
        }
        (None, Some(remote)) => EnvChange::NewStaging(remote),
        (Some(_), None) => EnvChange::NewRemote,
        (None, None) => EnvChange::CreateBoth,
    }
}

// variant contain remote metadata
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnvChange {
    /// No change in env i.e both staging and remote have same id
    /// or deployment id of staging is not matching with that of remote
    None(StorageMetadata),
    /// Metadata not found in storage. Treated as possible misconfiguration on user side.
    NewRemote,
    /// If a new staging is found then we just copy remote metadata to this staging.
    NewStaging(StorageMetadata),
    /// Fresh remote and staging, hence create a new metadata file on both
    CreateBoth,
}

pub fn get_staging_metadata(tenant_id: &Option<String>) -> io::Result<Option<StorageMetadata>> {
    let path = if let Some(tenant_id) = tenant_id.as_ref() {
        let tenant_dir = PARSEABLE.options.staging_dir().join(tenant_id);
        create_dir_all(&tenant_dir)?;
        tenant_dir.join(PARSEABLE_METADATA_FILE_NAME)
    } else {
        PARSEABLE
            .options
            .staging_dir()
            .join(PARSEABLE_METADATA_FILE_NAME)
    };
    // let path = RelativePathBuf::from(PARSEABLE_METADATA_FILE_NAME)
    //     .to_path(PARSEABLE.options.staging_dir());
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) => match err.kind() {
            io::ErrorKind::NotFound => return Ok(None),
            _ => return Err(err),
        },
    };

    let meta: StorageMetadata = serde_json::from_slice(&bytes)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;

    Ok(Some(meta))
}

/// Atomically writes JSON to `path` via a unique sibling temp file, `sync_all`,
/// rename, and parent-directory sync so a crash mid-write cannot leave a
/// truncated or corrupted metadata file behind.
pub(crate) fn atomic_write_json_file<T: serde::Serialize + ?Sized>(
    path: &Path,
    value: &T,
) -> io::Result<()> {
    static NEXT_TMP_ID: AtomicU64 = AtomicU64::new(0);

    let parent = path.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("metadata path has no parent directory: {}", path.display()),
        )
    })?;
    create_dir_all(parent)?;

    let bytes =
        serde_json::to_vec(value).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(PARSEABLE_METADATA_FILE_NAME);
    let tmp_path = parent.join(format!(
        ".{file_name}.tmp.{}.{}",
        std::process::id(),
        NEXT_TMP_ID.fetch_add(1, Ordering::Relaxed)
    ));

    let write_res = (|| -> io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp_path, path)?;
        #[cfg(unix)]
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_all();
        }
        Ok(())
    })();

    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    write_res
}

pub async fn put_remote_metadata(
    metadata: &StorageMetadata,
    tenant_id: &Option<String>,
) -> Result<(), ObjectStorageError> {
    PARSEABLE
        .metastore
        .put_parseable_metadata(metadata, tenant_id)
        .await
        .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))
}

pub fn put_staging_metadata(meta: &StorageMetadata, tenant_id: &Option<String>) -> io::Result<()> {
    let mut staging_metadata = meta.clone();
    staging_metadata.server_mode = PARSEABLE.options.mode;
    staging_metadata.staging = PARSEABLE.options.staging_dir().to_path_buf();
    let path = if let Some(tenant_id) = tenant_id.as_ref() {
        PARSEABLE
            .options
            .staging_dir()
            .join(tenant_id)
            .join(PARSEABLE_METADATA_FILE_NAME)
    } else {
        PARSEABLE
            .options
            .staging_dir()
            .join(PARSEABLE_METADATA_FILE_NAME)
    };
    atomic_write_json_file(&path, &staging_metadata)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn atomic_write_json_file_overwrites_cleanly_without_leaving_temp_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir
            .path()
            .join("tenant-a")
            .join(PARSEABLE_METADATA_FILE_NAME);

        let first = serde_json::json!({"version": "v8", "step": 1});
        atomic_write_json_file(&path, &first).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&fs::read(&path).unwrap()).unwrap(),
            first
        );

        let second = serde_json::json!({"version": "v8", "step": 2});
        atomic_write_json_file(&path, &second).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&fs::read(&path).unwrap()).unwrap(),
            second
        );

        // No temporary files may remain in the parent directory.
        let entries: Vec<String> = fs::read_dir(path.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec![PARSEABLE_METADATA_FILE_NAME.to_owned()]);
    }

    #[test]
    fn corrupted_staging_metadata_returns_error_instead_of_panicking() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(PARSEABLE_METADATA_FILE_NAME);
        fs::write(&path, b"{truncated-json").unwrap();

        let bytes = fs::read(&path).unwrap();
        let err = serde_json::from_slice::<StorageMetadata>(&bytes)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }
}

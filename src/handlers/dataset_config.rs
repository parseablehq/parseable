/*
 * Parseable Server (C) 2022 - 2026 Parseable, Inc.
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

use std::collections::HashSet;

use actix_web::http::{StatusCode, header::HeaderMap};
use dashmap::DashMap;
use futures::{StreamExt, TryStreamExt};
use once_cell::sync::Lazy;
use relative_path::RelativePathBuf;
use serde::{Deserialize, Serialize};

use crate::{
    handlers::{PRESERVE_NESTED_JSON_HEADER, http::logstream::error::StreamError},
    metastore::MetastoreError,
    parseable::PARSEABLE,
    storage::{ObjectStorageError, STREAM_ROOT_DIRECTORY, object_storage::to_bytes},
};

pub fn immutable_config_error() -> StreamError {
    StreamError::Custom {
        msg: "Nested JSON storage behavior can only be set when the dataset is created".to_owned(),
        status: StatusCode::BAD_REQUEST,
    }
}

const DATASET_CONFIG_FILE: &str = ".config.json";
const STARTUP_LOAD_CONCURRENCY: usize = 32;

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DatasetConfig {
    pub preserve_nested_json: bool,
}

static DATASET_CONFIGS: Lazy<DashMap<(String, String), DatasetConfig>> = Lazy::new(DashMap::new);

pub fn preserve_nested_json_from_headers(headers: &HeaderMap) -> bool {
    headers
        .get(PRESERVE_NESTED_JSON_HEADER)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

pub fn dataset_config_header_is_set(headers: &HeaderMap) -> bool {
    headers.contains_key(PRESERVE_NESTED_JSON_HEADER)
}

pub async fn write_dataset_config(
    stream_name: &str,
    tenant_id: &Option<String>,
    config: DatasetConfig,
) -> Result<(), ObjectStorageError> {
    PARSEABLE
        .storage
        .get_object_store()
        .put_object(
            &dataset_config_path(stream_name, tenant_id),
            to_bytes(&config),
            tenant_id,
        )
        .await?;
    set_dataset_config(stream_name, tenant_id, config);
    Ok(())
}

pub fn set_dataset_config(stream_name: &str, tenant_id: &Option<String>, config: DatasetConfig) {
    DATASET_CONFIGS.insert(dataset_key(stream_name, tenant_id), config);
}

/// Refresh a dataset configuration from object storage and install it in memory.
/// Lazy stream loading uses this to recover from a missed creation sync and to
/// replace configuration left behind by a deleted dataset with the same name.
pub async fn load_dataset_config(
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<DatasetConfig, ObjectStorageError> {
    let key = dataset_key(stream_name, tenant_id);
    let config = match PARSEABLE
        .storage
        .get_object_store()
        .get_object(&dataset_config_path(stream_name, tenant_id), tenant_id)
        .await
    {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|error| {
            ObjectStorageError::Custom(format!(
                "failed to parse dataset config for {stream_name}: {error}"
            ))
        })?,
        Err(ObjectStorageError::NoSuchKey(_)) => DatasetConfig::default(),
        Err(ObjectStorageError::IoError(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            DatasetConfig::default()
        }
        Err(error) => return Err(error),
    };

    DATASET_CONFIGS.insert(key, config);
    Ok(config)
}

pub fn dataset_config(stream_name: &str, tenant_id: &Option<String>) -> DatasetConfig {
    DATASET_CONFIGS
        .get(&dataset_key(stream_name, tenant_id))
        .map(|config| *config.value())
        .unwrap_or_default()
}

pub async fn load_all_dataset_configs() -> anyhow::Result<()> {
    let tenants = PARSEABLE
        .list_tenants()
        .map(|tenants| tenants.into_iter().map(Some).collect())
        .unwrap_or_else(|| vec![None]);

    let datasets = futures::stream::iter(tenants)
        .map(|tenant_id| async move {
            let streams = match PARSEABLE.metastore.list_streams(&tenant_id).await {
                Ok(streams) => streams,
                Err(MetastoreError::ObjectStorageError(ObjectStorageError::NoSuchKey(_))) => {
                    HashSet::<String>::default()
                }
                Err(MetastoreError::ObjectStorageError(ObjectStorageError::IoError(error)))
                    if error.kind() == std::io::ErrorKind::NotFound =>
                {
                    HashSet::<String>::default()
                }
                Err(error) => return Err(error.into()),
            };
            Ok::<_, anyhow::Error>(
                streams
                    .into_iter()
                    .map(|stream_name| (tenant_id.clone(), stream_name))
                    .collect::<Vec<_>>(),
            )
        })
        .buffer_unordered(STARTUP_LOAD_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .flatten();

    futures::stream::iter(datasets)
        .map(|(tenant_id, stream_name)| async move {
            load_dataset_config(&stream_name, &tenant_id).await?;
            Ok::<_, anyhow::Error>(())
        })
        .buffer_unordered(STARTUP_LOAD_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;

    Ok(())
}

fn dataset_config_path(stream_name: &str, tenant_id: &Option<String>) -> RelativePathBuf {
    RelativePathBuf::from_iter([
        tenant_id.as_deref().unwrap_or(""),
        stream_name,
        STREAM_ROOT_DIRECTORY,
        DATASET_CONFIG_FILE,
    ])
}

fn dataset_key(stream_name: &str, tenant_id: &Option<String>) -> (String, String) {
    (
        tenant_id.as_deref().unwrap_or_default().to_owned(),
        stream_name.to_owned(),
    )
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{DatasetConfig, dataset_config_path};

    #[test]
    fn dataset_config_uses_stream_config_path() {
        assert_eq!(
            dataset_config_path("events", &Some("tenant-a".to_owned())).as_str(),
            "tenant-a/events/.stream/.config.json"
        );
        assert_eq!(
            dataset_config_path("events", &None).as_str(),
            "events/.stream/.config.json"
        );
    }

    #[test]
    fn dataset_config_serializes_in_camel_case() {
        assert_eq!(
            serde_json::to_value(DatasetConfig {
                preserve_nested_json: true,
            })
            .unwrap(),
            json!({ "preserveNestedJson": true })
        );
    }
}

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
    num::NonZeroUsize,
    ops::Range,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use datafusion::{
    datasource::listing::ListingTableUrl,
    execution::{
        object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry, ObjectStoreUrl},
        runtime_env::RuntimeEnvBuilder,
    },
};
use futures::{StreamExt, TryStreamExt, stream::FuturesUnordered};
use object_store::{
    BackoffConfig, ClientOptions, ListResult, ObjectMeta, ObjectStore, ObjectStoreExt, PutPayload,
    RetryConfig,
    azure::{MicrosoftAzure, MicrosoftAzureBuilder},
    buffered::BufReader,
    limit::LimitStore,
    path::Path as StorePath,
};
use relative_path::{RelativePath, RelativePathBuf};
use tokio::fs::OpenOptions;
use tracing::error;
use url::Url;

use crate::{
    metrics::{
        increment_bytes_scanned_in_object_store_calls_by_date,
        increment_files_scanned_in_object_store_calls_by_date,
        increment_object_store_calls_by_date,
        increment_partial_file_scans_in_object_store_calls_by_date,
    },
    parseable::{DEFAULT_TENANT, LogStream, PARSEABLE},
    storage::RETRY_TIMEOUT_SECS,
};

use super::{
    CONNECT_TIMEOUT_SECS, DEFAULT_MAX_OBJECT_STORE_REQUESTS, ObjectStorage, ObjectStorageError,
    ObjectStorageProvider, PARSEABLE_ROOT_DIRECTORY, REQUEST_TIMEOUT_SECS,
    STREAM_METADATA_FILE_NAME,
    metrics_layer::MetricLayer,
    object_storage::{
        UploadBuffering, max_upload_memory_bytes, parseable_json_path, stream_data_listing_prefix,
    },
    partial_path,
    s3::{
        AZURE_MULTIPART_LIMITS, read_file_for_single_put, scaled_multipart_part_size,
        upload_file_parts, use_single_put,
    },
    to_object_store_path,
};
use crate::storage::GET_OBJECTS_CONCURRENCY;

#[derive(Debug, Clone, clap::Args)]
#[command(
    name = "Azure config",
    about = "Start Parseable with Azure Blob storage",
    help_template = "\
{about-section}
{all-args}
"
)]
pub struct AzureBlobConfig {
    /// The endpoint to Azure Blob Storage
    /// eg. `https://{account}.blob.core.windows.net`
    #[arg(long, env = "P_AZR_URL", value_name = "url", required = true)]
    pub endpoint_url: String,

    // The Azure Storage Account ID
    #[arg(long, env = "P_AZR_ACCOUNT", value_name = "account", required = true)]
    pub account: String,

    /// The Azure Storage Access key
    #[arg(
        long,
        env = "P_AZR_ACCESS_KEY",
        value_name = "access-key",
        required = false
    )]
    pub access_key: Option<String>,

    ///Client ID
    #[arg(
        long,
        env = "P_AZR_CLIENT_ID",
        value_name = "client-id",
        required = false
    )]
    pub client_id: Option<String>,

    ///Secret ID
    #[arg(
        long,
        env = "P_AZR_CLIENT_SECRET",
        value_name = "client-secret",
        required = false
    )]
    pub client_secret: Option<String>,

    ///Tenant ID
    #[arg(
        long,
        env = "P_AZR_TENANT_ID",
        value_name = "tenant-id",
        required = false
    )]
    pub tenant_id: Option<String>,

    /// The container name to be used for storage
    #[arg(
        long,
        env = "P_AZR_CONTAINER",
        value_name = "container",
        required = true
    )]
    pub container: String,

    /// Cap on concurrent in-flight requests to the object store.
    #[arg(
        long,
        env = "P_MAX_OBJECT_STORE_REQUESTS",
        value_name = "number",
        default_value_t = DEFAULT_MAX_OBJECT_STORE_REQUESTS
    )]
    pub max_object_store_requests: NonZeroUsize,
}

impl AzureBlobConfig {
    fn get_default_builder(&self) -> MicrosoftAzureBuilder {
        let client_options = ClientOptions::default()
            .with_allow_http(true)
            .with_connect_timeout(Duration::from_secs(CONNECT_TIMEOUT_SECS))
            .with_timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS));

        let retry_config = RetryConfig {
            max_retries: 5,
            retry_timeout: Duration::from_secs(RETRY_TIMEOUT_SECS),
            backoff: BackoffConfig::default(),
        };

        let mut builder = MicrosoftAzureBuilder::new()
            .with_endpoint(self.endpoint_url.clone())
            .with_account(&self.account)
            .with_container_name(&self.container)
            .with_retry(retry_config);

        if let Some(access_key) = self.access_key.clone() {
            builder = builder.with_access_key(access_key)
        }

        if let (Some(client_id), Some(client_secret), Some(tenant_id)) = (
            self.client_id.clone(),
            self.client_secret.clone(),
            self.tenant_id.clone(),
        ) {
            builder = builder.with_client_secret_authorization(client_id, client_secret, tenant_id)
        }

        builder.with_client_options(client_options)
    }
}

impl ObjectStorageProvider for AzureBlobConfig {
    fn name(&self) -> &'static str {
        "blob-store"
    }

    fn get_datafusion_runtime(&self) -> RuntimeEnvBuilder {
        let azure = self.get_default_builder().build().unwrap();
        // limit objectstore to a concurrent request limit
        let azure = LimitStore::new(azure, self.max_object_store_requests.get());
        let azure = MetricLayer::new(azure, "azure_blob");

        let object_store_registry = DefaultObjectStoreRegistry::new();
        let url = ObjectStoreUrl::parse(format!("https://{}.blob.core.windows.net", self.account))
            .unwrap();
        object_store_registry.register_store(url.as_ref(), Arc::new(azure));

        RuntimeEnvBuilder::new().with_object_store_registry(Arc::new(object_store_registry))
    }

    fn construct_client(&self) -> Arc<dyn super::ObjectStorage> {
        let azure = self.get_default_builder().build().unwrap();
        // limit objectstore to a concurrent request limit
        let azure = LimitStore::new(azure, self.max_object_store_requests.get());
        let azure = MetricLayer::new(azure, "azure_blob");
        Arc::new(BlobStore {
            client: Arc::new(azure),
            account: self.account.clone(),
            container: self.container.clone(),
            root: StorePath::from(""),
        })
    }

    fn get_endpoint(&self) -> String {
        self.endpoint_url.clone()
    }
}

// ObjStoreClient is generic client to enable interactions with different cloudprovider's
// object store such as S3 and Azure Blob
#[derive(Debug)]
pub struct BlobStore {
    client: Arc<MetricLayer<LimitStore<MicrosoftAzure>>>,
    account: String,
    container: String,
    root: StorePath,
}

impl BlobStore {
    async fn _parallel_download(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
        write_path: PathBuf,
    ) -> Result<(), ObjectStorageError> {
        let partial = partial_path(&write_path)?;
        match self
            ._parallel_download_inner(path, tenant_id, partial.clone())
            .await
        {
            Ok(()) => {
                if let Err(e) = tokio::fs::rename(&partial, &write_path).await {
                    let _ = tokio::fs::remove_file(&partial).await;
                    return Err(e.into());
                }
                Ok(())
            }
            Err(e) => {
                let _ = tokio::fs::remove_file(&partial).await;
                Err(e)
            }
        }
    }

    #[tracing::instrument(
        name = "azure.parallel_download",
        skip(self, partial_path),
        fields(path = %path, tenant = ?tenant_id, total_bytes = tracing::field::Empty, chunks = tracing::field::Empty),
        err
    )]
    async fn _parallel_download_inner(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
        partial_path: PathBuf,
    ) -> Result<(), ObjectStorageError> {
        let tenant_str = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let date = Utc::now().date_naive().to_string();
        let src = to_object_store_path(path);

        let meta = self.client.head(&src).await?;
        increment_object_store_calls_by_date("HEAD", &date, tenant_str);
        let total = meta.size;

        if let Some(parent) = partial_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let file = tokio::fs::File::create(&partial_path).await?;
        file.set_len(total).await?;
        let std_file = Arc::new(file.into_std().await);

        let chunk = PARSEABLE.options.hot_tier_download_chunk_size;
        let concurrency = PARSEABLE.options.hot_tier_download_concurrency;
        let ranges: Vec<Range<u64>> = (0..total)
            .step_by(chunk as usize)
            .map(|s| s..(s + chunk).min(total))
            .collect();
        let chunk_count = ranges.len() as u64;
        tracing::Span::current()
            .record("total_bytes", total)
            .record("chunks", chunk_count);
        let semaphore = Arc::new(tokio::sync::Semaphore::new(concurrency as usize));

        futures::stream::iter(ranges)
            .map(|r| {
                let src = src.clone();
                let std_file = std_file.clone();
                let semaphore = semaphore.clone();
                async move {
                    let _permit = semaphore.acquire_owned().await.map_err(|e| {
                        ObjectStorageError::Custom(format!("semaphore closed: {e}"))
                    })?;
                    let bytes = self.client.get_range(&src, r.clone()).await?;
                    let expected = (r.end - r.start) as usize;
                    if bytes.len() != expected {
                        return Err(ObjectStorageError::Custom(format!(
                            "short ranged read for {src}: expected {expected} bytes for {r:?}, got {}",
                            bytes.len()
                        )));
                    }
                    let offset = r.start;
                    tokio::task::spawn_blocking(move || -> std::io::Result<()> {
                        crate::storage::write_all_at(&std_file, &bytes, offset)
                    })
                    .await
                    .map_err(|e| ObjectStorageError::Custom(format!("join: {e}")))??;
                    Ok::<_, ObjectStorageError>(())
                }
            })
            .buffer_unordered(concurrency as usize)
            .try_collect::<Vec<_>>()
            .await?;

        increment_object_store_calls_by_date("GET", &date, tenant_str);
        increment_files_scanned_in_object_store_calls_by_date("GET", 1, &date, tenant_str);
        increment_bytes_scanned_in_object_store_calls_by_date("GET", total, &date, tenant_str);
        increment_partial_file_scans_in_object_store_calls_by_date(
            "GET",
            chunk_count,
            &date,
            tenant_str,
        );
        Ok(())
    }

    #[tracing::instrument(
        name = "azure.get_object",
        skip(self),
        fields(path = %path, tenant = ?tenant_id, bytes = tracing::field::Empty)
    )]
    async fn _get_object(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<Bytes, ObjectStorageError> {
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let resp = self.client.get(&to_object_store_path(path)).await;
        increment_object_store_calls_by_date("GET", &Utc::now().date_naive().to_string(), tenant);

        match resp {
            Ok(resp) => {
                let body: Bytes = resp.bytes().await?;
                tracing::Span::current().record("bytes", body.len());
                increment_files_scanned_in_object_store_calls_by_date(
                    "GET",
                    1,
                    &Utc::now().date_naive().to_string(),
                    tenant,
                );
                increment_bytes_scanned_in_object_store_calls_by_date(
                    "GET",
                    body.len() as u64,
                    &Utc::now().date_naive().to_string(),
                    tenant,
                );
                Ok(body)
            }
            Err(err) => Err(err.into()),
        }
    }

    #[tracing::instrument(
        name = "azure.put_object",
        skip(self, resource),
        fields(path = %path, tenant = ?tenant_id, bytes = resource.content_length())
    )]
    async fn _put_object(
        &self,
        path: &RelativePath,
        resource: PutPayload,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let resp = self.client.put(&to_object_store_path(path), resource).await;
        increment_object_store_calls_by_date("PUT", &Utc::now().date_naive().to_string(), tenant);
        match resp {
            Ok(_) => {
                increment_files_scanned_in_object_store_calls_by_date(
                    "PUT",
                    1,
                    &Utc::now().date_naive().to_string(),
                    tenant,
                );
                Ok(())
            }
            Err(err) => Err(err.into()),
        }
    }

    #[tracing::instrument(
        name = "azure.delete_prefix",
        skip(self),
        fields(prefix = %key, tenant = ?tenant_id, deleted = tracing::field::Empty, failed = tracing::field::Empty),
        err
    )]
    async fn _delete_prefix(
        &self,
        key: &str,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);

        // List all objects under the prefix
        let object_stream = self.client.list(Some(&(key.into())));
        increment_object_store_calls_by_date("LIST", &Utc::now().date_naive().to_string(), tenant);

        // Map listed objects to their locations for delete_stream
        let locations_stream = object_stream.map(|result| result.map(|obj| obj.location));

        // Use delete_stream which batches deletes via the bulk delete API
        let mut delete_results = self.client.delete_stream(Box::pin(locations_stream));

        let mut files_deleted: u64 = 0;
        let mut failed_deletes: u64 = 0;
        while let Some(result) = delete_results.next().await {
            match result {
                Ok(_) => files_deleted += 1,
                Err(err) => {
                    failed_deletes += 1;
                    error!("Failed to delete object during prefix deletion: {:?}", err);
                }
            }
        }

        let total_files = files_deleted + failed_deletes;
        tracing::Span::current()
            .record("deleted", files_deleted)
            .record("failed", failed_deletes);
        increment_files_scanned_in_object_store_calls_by_date(
            "LIST",
            total_files,
            &Utc::now().date_naive().to_string(),
            tenant,
        );
        increment_files_scanned_in_object_store_calls_by_date(
            "DELETE",
            files_deleted,
            &Utc::now().date_naive().to_string(),
            tenant,
        );

        if failed_deletes > 0 {
            return Err(ObjectStorageError::UnhandledError(
                anyhow::anyhow!("Failed to delete {failed_deletes} out of {total_files} objects under prefix '{key}'").into(),
            ));
        }

        Ok(())
    }

    #[tracing::instrument(
        name = "azure.list_dates",
        skip(self),
        fields(stream = %stream, tenant = ?tenant_id, dates = tracing::field::Empty)
    )]
    async fn _list_dates(
        &self,
        stream: &str,
        tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError> {
        let (pre, prefix) = stream_data_listing_prefix(stream, &[], tenant_id);
        let resp: Result<object_store::ListResult, object_store::Error> =
            self.client.list_with_delimiter(Some(&pre)).await;
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        increment_object_store_calls_by_date("LIST", &Utc::now().date_naive().to_string(), tenant);

        let resp = match resp {
            Ok(resp) => resp,
            Err(err) => {
                return Err(err.into());
            }
        };

        let common_prefixes = resp.common_prefixes;

        increment_files_scanned_in_object_store_calls_by_date(
            "LIST",
            common_prefixes.len() as u64,
            &Utc::now().date_naive().to_string(),
            tenant,
        );

        // return prefixes at the root level
        let dates: Vec<_> = common_prefixes
            .iter()
            .filter_map(|path| path.as_ref().strip_prefix(&prefix))
            .map(String::from)
            .collect();
        tracing::Span::current().record("dates", dates.len());

        Ok(dates)
    }

    #[tracing::instrument(
        name = "azure.upload_file",
        skip(self),
        fields(key = %key, path = %path.display(), tenant = ?tenant_id)
    )]
    async fn _upload_file(
        &self,
        key: &str,
        path: &Path,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let bytes = tokio::fs::read(path).await?;
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let result = self.client.put(&key.into(), bytes.into()).await;
        increment_object_store_calls_by_date("PUT", &Utc::now().date_naive().to_string(), tenant);
        match result {
            Ok(_) => {
                increment_files_scanned_in_object_store_calls_by_date(
                    "PUT",
                    1,
                    &Utc::now().date_naive().to_string(),
                    tenant,
                );
                Ok(())
            }
            Err(err) => Err(err.into()),
        }
    }

    #[tracing::instrument(
        name = "azure.upload_multipart",
        skip(self),
        fields(key = %key, path = %path.display(), tenant = ?tenant_id, total_bytes = tracing::field::Empty, parts = tracing::field::Empty)
    )]
    async fn _upload_multipart(
        &self,
        key: &RelativePath,
        path: &Path,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let mut file = OpenOptions::new().read(true).open(path).await?;
        let location = &to_object_store_path(key);
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);

        let meta = file.metadata().await?;
        let total_size = meta.len() as usize;
        tracing::Span::current().record("total_bytes", total_size);
        let min_multipart_size = azure_multipart_threshold(PARSEABLE.options.min_multipart_size);
        if use_single_put(
            total_size,
            min_multipart_size,
            PARSEABLE.options.enable_multipart,
        ) {
            // The body is exactly the file that was measured above. One that
            // ended early or grew while it was read fails here and is never
            // put.
            let data = read_file_for_single_put(file, total_size).await?;
            let result = self.client.put(location, data.into()).await;
            increment_object_store_calls_by_date(
                "PUT",
                &Utc::now().date_naive().to_string(),
                tenant,
            );

            match result {
                Ok(_) => {
                    increment_files_scanned_in_object_store_calls_by_date(
                        "PUT",
                        1,
                        &Utc::now().date_naive().to_string(),
                        tenant,
                    );
                }
                Err(err) => {
                    return Err(err.into());
                }
            }

            return Ok(());
        } else {
            // Sized before the upload is created, so a file too large for
            // Azure is refused without sending a part.
            let part_size = scaled_multipart_part_size(
                total_size,
                min_multipart_size,
                AZURE_MULTIPART_LIMITS,
                max_upload_memory_bytes(),
            )?;
            tracing::Span::current().record("parts", total_size.div_ceil(part_size));
            let async_writer = self.client.put_multipart(location).await;
            let async_writer = match async_writer {
                Ok(writer) => writer,
                Err(err) => {
                    return Err(err.into());
                }
            };

            // The file is read one part at a time, never whole, and has to
            // be exactly as long as it was measured. A read, part or
            // completion failure aborts the upload, and so does dropping it
            // when the task is cancelled, so that no blocks are left behind.
            upload_file_parts(&mut file, async_writer, total_size, part_size, || {
                increment_object_store_calls_by_date(
                    "PUT_MULTIPART",
                    &Utc::now().date_naive().to_string(),
                    tenant,
                )
            })
            .await?;
        }
        Ok(())
    }
}

/// The multipart threshold and base block size for Azure: the configured one,
/// at most 4,000 MiB. Azure takes at most 5,000 MiB in one Put Blob and
/// 4,000 MiB in one block, so a file of 4,000 MiB or more is always sent in
/// blocks, although the configured threshold may be up to 5 GiB.
fn azure_multipart_threshold(min_multipart_size: u64) -> usize {
    min_multipart_size.min(AZURE_MULTIPART_LIMITS.max_part_size) as usize
}

#[async_trait]
impl ObjectStorage for BlobStore {
    fn upload_buffering(&self) -> UploadBuffering {
        UploadBuffering::Parts {
            part_size: azure_multipart_threshold(PARSEABLE.options.min_multipart_size) as u64,
            multipart: PARSEABLE.options.enable_multipart,
        }
    }

    async fn parallel_chunked_download(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
        write_path: PathBuf,
    ) -> Result<(), ObjectStorageError> {
        self._parallel_download(path, tenant_id, write_path).await
    }
    async fn get_buffered_reader(
        &self,
        _path: &RelativePath,
        _tenant_id: &Option<String>,
    ) -> Result<BufReader, ObjectStorageError> {
        Err(ObjectStorageError::UnhandledError(Box::new(
            std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "Buffered reader not implemented for Blob Storage yet",
            ),
        )))
    }

    async fn upload_multipart(
        &self,
        key: &RelativePath,
        path: &Path,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        self._upload_multipart(key, path, tenant_id).await
    }

    #[tracing::instrument(
        name = "azure.head",
        skip(self),
        fields(path = %path, tenant = ?tenant_id)
    )]
    async fn head(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<ObjectMeta, ObjectStorageError> {
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let result = self.client.head(&to_object_store_path(path)).await;
        increment_object_store_calls_by_date("HEAD", &Utc::now().date_naive().to_string(), tenant);
        if result.is_ok() {
            increment_files_scanned_in_object_store_calls_by_date(
                "HEAD",
                1,
                &Utc::now().date_naive().to_string(),
                tenant,
            );
        }

        Ok(result?)
    }

    async fn get_metadata_versioned(
        &self,
        path: &RelativePath,
        _tenant_id: &Option<String>,
    ) -> Result<
        Option<super::object_storage::VersionedMetadata>,
        super::object_storage::ConditionalMetadataError,
    > {
        super::object_storage::get_cloud_metadata(self.client.as_ref(), path).await
    }

    async fn put_metadata_conditional(
        &self,
        path: &RelativePath,
        bytes: Bytes,
        condition: super::object_storage::MetadataWriteCondition,
        _tenant_id: &Option<String>,
    ) -> Result<
        super::object_storage::MetadataVersion,
        super::object_storage::ConditionalMetadataError,
    > {
        super::object_storage::put_cloud_metadata(self.client.as_ref(), path, bytes, condition)
            .await
    }

    async fn get_object(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<Bytes, ObjectStorageError> {
        Ok(self._get_object(path, tenant_id).await?)
    }

    async fn get_object_ranged(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<Bytes, ObjectStorageError> {
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let date = Utc::now().date_naive().to_string();
        let body = crate::storage::get_object_ranged(
            &self.client,
            &to_object_store_path(path),
            path,
            || increment_object_store_calls_by_date("GET", &date, tenant),
        )
        .await?;
        increment_files_scanned_in_object_store_calls_by_date("GET", 1, &date, tenant);
        increment_bytes_scanned_in_object_store_calls_by_date(
            "GET",
            body.len() as u64,
            &date,
            tenant,
        );
        Ok(body)
    }

    async fn get_objects(
        &self,
        base_path: Option<&RelativePath>,
        filter_func: Box<dyn Fn(String) -> bool + Send>,
        tenant_id: &Option<String>,
    ) -> Result<Vec<Bytes>, ObjectStorageError> {
        let prefix = if let Some(base_path) = base_path {
            to_object_store_path(base_path)
        } else {
            self.root.clone()
        };
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let mut list_stream = self.client.list(Some(&prefix));

        let mut paths = vec![];
        let mut files_scanned = 0;

        // Drain the listing first, then fetch. Awaiting each GET inside the
        // listing loop serialises every download against the one before it.
        // Note: We track each streaming list item retrieval
        while let Some(meta_result) = list_stream.next().await {
            let meta = match meta_result {
                Ok(meta) => meta,
                Err(err) => {
                    return Err(err.into());
                }
            };

            files_scanned += 1;
            let ingestor_file = filter_func(meta.location.filename().unwrap().to_string());

            if !ingestor_file {
                continue;
            }

            paths.push(
                RelativePath::from_path(meta.location.as_ref())
                    .map_err(ObjectStorageError::PathError)?
                    .to_relative_path_buf(),
            );
        }

        // `buffered` rather than `buffer_unordered`: callers of this generic
        // helper may rely on results following listing order.
        let res: Vec<Bytes> = futures::stream::iter(paths)
            .map(|path| async move { self.get_object(&path, tenant_id).await })
            .buffered(GET_OBJECTS_CONCURRENCY)
            .try_collect()
            .await?;

        // Record total files scanned
        increment_files_scanned_in_object_store_calls_by_date(
            "LIST",
            files_scanned as u64,
            &Utc::now().date_naive().to_string(),
            tenant,
        );
        increment_object_store_calls_by_date("LIST", &Utc::now().date_naive().to_string(), tenant);
        Ok(res)
    }

    async fn get_ingestor_meta_file_paths(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<Vec<RelativePathBuf>, ObjectStorageError> {
        let mut path_arr = vec![];
        let mut files_scanned = 0;
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let mut object_stream = self.client.list(Some(&self.root));
        increment_object_store_calls_by_date("LIST", &Utc::now().date_naive().to_string(), tenant);

        while let Some(meta_result) = object_stream.next().await {
            let meta = match meta_result {
                Ok(meta) => meta,
                Err(err) => {
                    return Err(err.into());
                }
            };

            files_scanned += 1;
            let flag = meta.location.filename().unwrap().starts_with("ingestor");

            if flag {
                path_arr.push(RelativePathBuf::from(meta.location.as_ref()));
            }
        }
        // Record total files scanned
        increment_files_scanned_in_object_store_calls_by_date(
            "LIST",
            files_scanned as u64,
            &Utc::now().date_naive().to_string(),
            tenant,
        );
        Ok(path_arr)
    }

    async fn put_object(
        &self,
        path: &RelativePath,
        resource: Bytes,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        self._put_object(path, resource.into(), tenant_id)
            .await
            .map_err(|err| ObjectStorageError::ConnectionError(Box::new(err)))?;

        Ok(())
    }

    async fn delete_prefix(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        self._delete_prefix(path.as_ref(), tenant_id).await?;

        Ok(())
    }

    #[tracing::instrument(
        name = "azure.delete_object",
        skip(self),
        fields(path = %path, tenant = ?tenant_id),
        err
    )]
    async fn delete_object(
        &self,
        path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let result = self.client.delete(&to_object_store_path(path)).await;
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        increment_object_store_calls_by_date(
            "DELETE",
            &Utc::now().date_naive().to_string(),
            tenant,
        );
        if result.is_ok() {
            increment_files_scanned_in_object_store_calls_by_date(
                "DELETE",
                1,
                &Utc::now().date_naive().to_string(),
                tenant,
            );
        }

        Ok(result?)
    }

    #[tracing::instrument(
        name = "azure.check",
        skip(self),
        fields(tenant = ?tenant_id, ok = tracing::field::Empty)
    )]
    async fn check(&self, tenant_id: &Option<String>) -> Result<(), ObjectStorageError> {
        let result = self
            .client
            .head(&to_object_store_path(&parseable_json_path()))
            .await;
        tracing::Span::current().record("ok", result.is_ok());
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        increment_object_store_calls_by_date("HEAD", &Utc::now().date_naive().to_string(), tenant);
        if result.is_ok() {
            increment_files_scanned_in_object_store_calls_by_date(
                "HEAD",
                1,
                &Utc::now().date_naive().to_string(),
                tenant,
            );
        }

        Ok(result.map(|_| ())?)
    }

    async fn delete_stream(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let prefix = if let Some(tenant) = tenant_id.as_ref() {
            &format!("{tenant}/{stream_name}")
        } else {
            stream_name
        };
        self._delete_prefix(prefix, tenant_id).await?;

        Ok(())
    }

    async fn try_delete_node_meta(
        &self,
        node_filename: String,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        let file = RelativePathBuf::from(&node_filename);
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let result = self.client.delete(&to_object_store_path(&file)).await;
        increment_object_store_calls_by_date(
            "DELETE",
            &Utc::now().date_naive().to_string(),
            tenant,
        );
        match result {
            Ok(_) => {
                increment_files_scanned_in_object_store_calls_by_date(
                    "DELETE",
                    1,
                    &Utc::now().date_naive().to_string(),
                    tenant,
                );
                Ok(())
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn list_streams(&self) -> Result<HashSet<LogStream>, ObjectStorageError> {
        // self._list_streams().await
        Err(ObjectStorageError::Custom(
            "Azure Blob Store doesn't implement list_streams".into(),
        ))
    }

    async fn list_old_streams(&self) -> Result<HashSet<LogStream>, ObjectStorageError> {
        let resp = self.client.list_with_delimiter(None).await?;

        let common_prefixes = resp.common_prefixes; // get all dirs
        increment_files_scanned_in_object_store_calls_by_date(
            "LIST",
            common_prefixes.len() as u64,
            &Utc::now().date_naive().to_string(),
            DEFAULT_TENANT,
        );
        increment_object_store_calls_by_date(
            "LIST",
            &Utc::now().date_naive().to_string(),
            DEFAULT_TENANT,
        );
        // return prefixes at the root level
        let dirs: HashSet<_> = common_prefixes
            .iter()
            .filter_map(|path| path.parts().next())
            .map(|name| name.as_ref().to_string())
            .filter(|x| x != PARSEABLE_ROOT_DIRECTORY)
            .collect();

        let stream_json_check = FuturesUnordered::new();

        for dir in &dirs {
            let key = format!("{dir}/{STREAM_METADATA_FILE_NAME}");
            let task = async move {
                let result = self.client.head(&StorePath::from(key)).await;
                increment_object_store_calls_by_date(
                    "HEAD",
                    &Utc::now().date_naive().to_string(),
                    DEFAULT_TENANT,
                );
                result.map(|_| ())
            };
            stream_json_check.push(task);
        }
        increment_files_scanned_in_object_store_calls_by_date(
            "HEAD",
            dirs.len() as u64,
            &Utc::now().date_naive().to_string(),
            DEFAULT_TENANT,
        );
        stream_json_check.try_collect::<()>().await?;

        Ok(dirs)
    }

    async fn list_dates(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError> {
        let streams = self._list_dates(stream_name, tenant_id).await?;

        Ok(streams)
    }

    async fn list_hours(
        &self,
        stream_name: &str,
        date: &str,
        tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError> {
        let (pre, prefix) = stream_data_listing_prefix(stream_name, &[date], tenant_id);
        let resp = self.client.list_with_delimiter(Some(&pre)).await?;
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        increment_files_scanned_in_object_store_calls_by_date(
            "LIST",
            resp.common_prefixes.len() as u64,
            &Utc::now().date_naive().to_string(),
            tenant,
        );
        increment_object_store_calls_by_date("LIST", &Utc::now().date_naive().to_string(), tenant);

        let hours: Vec<String> = resp
            .common_prefixes
            .iter()
            .filter_map(|path| {
                let path_str = path.as_ref();
                if let Some(stripped) = path_str.strip_prefix(&prefix) {
                    // Remove trailing slash if present, otherwise use as is
                    let clean_path = stripped.strip_suffix('/').unwrap_or(stripped);
                    Some(clean_path.to_string())
                } else {
                    None
                }
            })
            .filter(|dir| dir.starts_with("hour="))
            .collect();

        Ok(hours)
    }

    async fn list_minutes(
        &self,
        stream_name: &str,
        date: &str,
        hour: &str,
        tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError> {
        let (pre, prefix) = stream_data_listing_prefix(stream_name, &[date, hour], tenant_id);
        let resp = self.client.list_with_delimiter(Some(&pre)).await?;
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        increment_files_scanned_in_object_store_calls_by_date(
            "LIST",
            resp.common_prefixes.len() as u64,
            &Utc::now().date_naive().to_string(),
            tenant,
        );
        increment_object_store_calls_by_date("LIST", &Utc::now().date_naive().to_string(), tenant);
        let minutes: Vec<String> = resp
            .common_prefixes
            .iter()
            .filter_map(|path| {
                let path_str = path.as_ref();
                if let Some(stripped) = path_str.strip_prefix(&prefix) {
                    // Remove trailing slash if present, otherwise use as is
                    let clean_path = stripped.strip_suffix('/').unwrap_or(stripped);
                    Some(clean_path.to_string())
                } else {
                    None
                }
            })
            .filter(|dir| dir.starts_with("minute="))
            .collect();

        Ok(minutes)
    }

    async fn upload_file(
        &self,
        key: &str,
        path: &Path,
        tenant_id: &Option<String>,
    ) -> Result<(), ObjectStorageError> {
        Ok(self._upload_file(key, path, tenant_id).await?)
    }

    fn absolute_url(&self, prefix: &RelativePath) -> object_store::path::Path {
        object_store::path::Path::parse(prefix).unwrap()
    }

    fn query_prefixes(&self, prefixes: Vec<String>) -> Vec<ListingTableUrl> {
        prefixes
            .into_iter()
            .map(|prefix| {
                let path = format!(
                    "https://{}.blob.core.windows.net/{}/{}",
                    self.account, self.container, prefix
                );
                ListingTableUrl::parse(path).unwrap()
            })
            .collect()
    }

    fn store_url(&self) -> Url {
        let url_string = format!("https://{}.blob.core.windows.net", self.account);
        Url::parse(&url_string).unwrap()
    }

    async fn list_dirs(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError> {
        let pre = object_store::path::Path::from("/");
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let resp = self.client.list_with_delimiter(Some(&pre)).await;
        increment_object_store_calls_by_date("LIST", &Utc::now().date_naive().to_string(), tenant);
        let resp = match resp {
            Ok(resp) => {
                increment_files_scanned_in_object_store_calls_by_date(
                    "LIST",
                    resp.common_prefixes.len() as u64,
                    &Utc::now().date_naive().to_string(),
                    tenant,
                );

                resp
            }
            Err(err) => {
                return Err(err.into());
            }
        };

        Ok(resp
            .common_prefixes
            .iter()
            .flat_map(|path| path.parts())
            .map(|name| name.as_ref().to_string())
            .collect::<Vec<_>>())
    }

    async fn list_dirs_relative(
        &self,
        relative_path: &RelativePath,
        tenant_id: &Option<String>,
    ) -> Result<Vec<String>, ObjectStorageError> {
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let prefix = object_store::path::Path::from(relative_path.as_str());
        let resp = self.client.list_with_delimiter(Some(&prefix)).await;
        increment_object_store_calls_by_date("LIST", &Utc::now().date_naive().to_string(), tenant);
        let resp = match resp {
            Ok(resp) => {
                increment_files_scanned_in_object_store_calls_by_date(
                    "LIST",
                    resp.common_prefixes.len() as u64,
                    &Utc::now().date_naive().to_string(),
                    tenant,
                );

                resp
            }
            Err(err) => {
                return Err(err.into());
            }
        };

        Ok(resp
            .common_prefixes
            .iter()
            .flat_map(|path| path.parts())
            .map(|name| name.as_ref().to_string())
            .collect::<Vec<_>>())
    }

    async fn metadata_hidden_prefix(
        &self,
        prefix: object_store::path::Path,
    ) -> Result<Vec<(String, chrono::DateTime<chrono::Utc>)>, ObjectStorageError> {
        use futures::TryStreamExt;
        let objects: Vec<_> = self.client.list(Some(&prefix)).try_collect().await?;
        objects
            .into_iter()
            .map(|o| {
                crate::storage::object_storage::decode_metadata_key(o.location.as_ref())
                    .map(|key| (key, o.last_modified))
            })
            .collect()
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<object_store::path::Path>,
    ) -> Result<ListResult, ObjectStorageError> {
        Ok(self.client.list_with_delimiter(prefix.as_ref()).await?)
    }

    fn get_bucket_name(&self) -> String {
        self.container.clone()
    }
}

#[cfg(test)]
mod multipart_threshold_tests {
    use super::azure_multipart_threshold;

    const MIB: u64 = 1024 * 1024;

    #[test]
    fn files_of_4000_mib_or_more_are_always_sent_in_blocks() {
        assert_eq!(azure_multipart_threshold(5 * MIB), 5 * MIB as usize);
        assert_eq!(azure_multipart_threshold(16 * MIB), 16 * MIB as usize);
        assert_eq!(azure_multipart_threshold(4000 * MIB), 4000 * MIB as usize);
        // Above Azure's largest block, and the largest the CLI accepts, which
        // is also above its 5,000 MiB single Put Blob.
        assert_eq!(
            azure_multipart_threshold(4000 * MIB + 1),
            4000 * MIB as usize
        );
        assert_eq!(
            azure_multipart_threshold(5 * 1024 * MIB),
            4000 * MIB as usize
        );
    }
}

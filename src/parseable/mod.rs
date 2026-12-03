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
 *
 */

use std::{
    collections::{HashMap, HashSet},
    num::NonZeroU32,
    path::PathBuf,
    sync::{Arc, LazyLock, RwLock},
};

use actix_web::http::{StatusCode, header::HeaderMap};
use arrow_schema::{Field, Schema};
use bytes::Bytes;
use chrono::Utc;
use clap::{Parser, error::ErrorKind};
use once_cell::sync::{Lazy, OnceCell};
use regex::Regex;
pub use staging::{
    StagingCapture, StagingDiskSource, StagingError, StagingMemoryBudget,
    configure_memory_staging_budget, memory_staging_budget_bytes,
    set_memory_staging_external_pressure, total_memory_staging_bytes,
};
pub(crate) use streams::IngestSnapshot;
pub use streams::{Stream, StreamNotFound, StreamRef, Streams};
use tokio::try_join;
use tracing::error;

pub const DEFAULT_TENANT: &str = "DEFAULT_TENANT";

#[cfg(feature = "kafka")]
use crate::connectors::kafka::config::KafkaConfig;
use crate::{
    cli::{Cli, Options, StorageOptions},
    event::{
        commit_schema,
        format::{LogSource, LogSourceEntry},
    },
    handlers::{
        DatasetTag, TelemetryType,
        http::{
            ingest::PostError,
            logstream::error::{CreateStreamError, StreamError},
            modal::{
                ingest_server::INGESTOR_META,
                utils::{logstream_utils::PutStreamHeaders, rbac_utils::get_metadata},
            },
        },
    },
    hottier::GLOBAL_HOTTIER,
    metadata::{LogStreamMetadata, SchemaVersion},
    metastore::{
        metastore_traits::Metastore, metastores::object_store_metastore::ObjectStoreMetastore,
    },
    option::Mode,
    rbac::{
        Users,
        map::{mut_roles, mut_users, write_user_groups},
    },
    static_schema::{StaticSchema, convert_static_schema_to_arrow_schema},
    storage::{
        ObjectStorage, ObjectStorageError, ObjectStorageProvider, ObjectStoreFormat, Owner,
        Permisssion, StorageMetadata, StreamType, put_remote_metadata,
    },
    tenants::{Service, TENANT_METADATA},
    validator,
};

mod schema_refresh;
pub(crate) mod staging;
mod streams;

/// File extension for arrow files in staging
const ARROW_FILE_EXTENSION: &str = "arrows";

/// Final extension segment for temporary staging files.
const PART_FILE_EXTENSION: &str = "part";

/// Filename suffix for incomplete Arrow IPC files.
const ARROW_PART_FILE_SUFFIX: &str = ".arrows.part";

/// Filename suffix for incomplete Parquet files.
const PARQUET_PART_FILE_SUFFIX: &str = ".parquet.part";

/// Name of a Stream
/// NOTE: this used to be a struct, flattened out for simplicity
pub type LogStream = String;

pub const JOIN_COMMUNITY: &str =
    "Join us on Parseable Slack community for questions : https://logg.ing/community";
pub const STREAM_EXISTS: &str = "Stream exists";

/// OnceCell to return metastore
pub static METASTORE: OnceCell<Arc<dyn Metastore>> = OnceCell::new();

/// LazyLock for tenant id regex
pub static TENANT_ID_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    regex::RegexBuilder::new(r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,35}$")
        .build()
        .expect("Unable to create tenant id validation regex")
});

pub fn validate_tenant_id(tenant_id: &str) -> Result<(), String> {
    if !TENANT_ID_REGEX.is_match(tenant_id) {
        return Err("tenant ID should follow regex- ^[a-zA-Z0-9][a-zA-Z0-9_-]{0,35}$".into());
    }
    if tenant_id.eq(DEFAULT_TENANT) {
        return Err(format!("tenant ID can't be {DEFAULT_TENANT}"));
    }
    Ok(())
}

/// For OTel log sources the telemetry_type is fully determined by the log_source.
/// When the user explicitly sets x-p-telemetry-type and it disagrees with the
/// implied type for an otel-* source, reject the request. When they don't set it,
/// derive the value automatically.
fn resolve_telemetry_type(
    log_source: &LogSource,
    telemetry_type: TelemetryType,
    telemetry_type_set: bool,
) -> Result<TelemetryType, StreamError> {
    let expected = match log_source {
        LogSource::OtelLogs => Some(TelemetryType::Logs),
        LogSource::OtelMetrics => Some(TelemetryType::Metrics),
        LogSource::OtelTraces => Some(TelemetryType::Traces),
        _ => None,
    };
    match expected {
        Some(expected) if telemetry_type_set && telemetry_type != expected => {
            Err(StreamError::Custom {
                msg: format!(
                    "Header {} '{}' does not match log source '{}'. Expected '{}'.",
                    crate::handlers::TELEMETRY_TYPE_KEY,
                    telemetry_type,
                    log_source,
                    expected,
                ),
                status: StatusCode::BAD_REQUEST,
            })
        }
        Some(expected) => Ok(expected),
        None => Ok(telemetry_type),
    }
}

#[cfg(test)]
pub(crate) static CONTRACT_PARSEABLE_FACTORY: OnceCell<fn() -> Parseable> = OnceCell::new();

/// Test-only: install a factory-backed `PARSEABLE` backed by a temporary
/// local store, so tests can exercise code that reads the global without the
/// process command line being parsed. A factory installed by another test
/// wins (the cell is set once), which is fine: the tests that use this only
/// need *a* server context, never a specific one.
#[cfg(test)]
pub(crate) fn install_default_test_parseable() {
    install_test_parseable_with_flatten_level::<0>();
}

#[cfg(test)]
pub(crate) fn install_test_parseable_with_flatten_level<const LEVEL: usize>() {
    fn factory<const LEVEL: usize>() -> Parseable {
        use crate::storage::object_storage::ObjectStorageProvider;
        // Kept for the life of the test process: the global outlives every test
        let root = tempfile::tempdir().expect("a temporary directory").keep();
        let provider = Arc::new(crate::storage::FSConfig { root });
        let storage = provider.construct_client();
        let metastore = Arc::new(
            crate::metastore::metastores::object_store_metastore::ObjectStoreMetastore {
                storage: storage.clone(),
            },
        );
        let mut options = crate::cli::Options::default();
        if LEVEL != 0 {
            options.event_flatten_level = LEVEL;
        }
        Parseable::new(
            options,
            #[cfg(feature = "kafka")]
            <crate::connectors::kafka::config::KafkaConfig as clap::Parser>::parse_from([
                "contract",
            ]),
            provider,
            metastore,
            storage,
        )
    }
    let _ = CONTRACT_PARSEABLE_FACTORY.set(factory::<LEVEL>);
    Lazy::force(&PARSEABLE);
}

/// Test-only: names of streams that were not in memory when something tried
/// to load them from storage. Tests use it to show that a refused request
/// never got as far as a load; they use unique stream names, so concurrent
/// tests do not disturb each other.
#[cfg(test)]
static COLD_LOAD_ATTEMPTS: Lazy<std::sync::Mutex<Vec<String>>> = Lazy::new(Default::default);

#[cfg(test)]
fn record_cold_load_attempt(stream_name: &str) {
    COLD_LOAD_ATTEMPTS
        .lock()
        .expect("cold load log is not poisoned")
        .push(stream_name.to_owned());
}

/// Test-only: whether a load from storage was attempted for `stream_name`.
#[cfg(test)]
pub(crate) fn cold_load_attempted(stream_name: &str) -> bool {
    COLD_LOAD_ATTEMPTS
        .lock()
        .expect("cold load log is not poisoned")
        .iter()
        .any(|attempted| attempted == stream_name)
}

/// Serializes the creation of each stream on this node, see `create_stream`.
static STREAM_CREATIONS: Lazy<crate::utils::keyed_lock::KeyedLocks<(String, String)>> =
    Lazy::new(Default::default);
static STREAM_LOG_SOURCE_UPDATES: Lazy<crate::utils::keyed_lock::KeyedLocks<(String, String)>> =
    Lazy::new(Default::default);

fn stream_creation_key(stream_name: &str, tenant_id: &Option<String>) -> (String, String) {
    (
        tenant_id.as_deref().unwrap_or(DEFAULT_TENANT).to_owned(),
        stream_name.to_owned(),
    )
}

/// Test-only: holds a stream's creation lock, as a request that is creating
/// the stream does until the stream is registered.
#[cfg(test)]
pub(crate) async fn hold_stream_creation(
    stream_name: &str,
    tenant_id: &Option<String>,
) -> crate::utils::keyed_lock::KeyedGuard<'static, (String, String)> {
    STREAM_CREATIONS
        .lock(stream_creation_key(stream_name, tenant_id))
        .await
}

/// Shared state of the Parseable server.
pub static PARSEABLE: Lazy<Parseable> = Lazy::new(|| {
    #[cfg(test)]
    if let Some(factory) = CONTRACT_PARSEABLE_FACTORY.get() {
        return factory();
    }
    let metastore = METASTORE.get_or_init(|| {
        // Prompt user for missing env vars before clap validates them.
        // Values are set in env but NOT saved to disk yet.
        let collected_envs = crate::interactive::prompt_missing_envs();

        // Use try_parse so we can avoid persisting bad values on failure.
        let cli = match Cli::try_parse() {
            Ok(cli) => {
                // Clap accepted all values — safe to persist to .parseable.env
                crate::interactive::save_collected_envs(&collected_envs);
                cli
            }
            Err(e) => {
                // Clap rejected something — don't save, just show the error and exit.
                e.exit();
            }
        };
        let storage = match &cli.storage {
            StorageOptions::Local(args) => args.storage.construct_client(),
            StorageOptions::S3(args) => args.storage.construct_client(),
            StorageOptions::Blob(args) => args.storage.construct_client(),
            StorageOptions::Gcs(args) => args.storage.construct_client(),
        };
        let options = match &cli.storage {
            StorageOptions::Local(a) => &a.options,
            StorageOptions::S3(a) => &a.options,
            StorageOptions::Blob(a) => &a.options,
            StorageOptions::Gcs(a) => &a.options,
        };
        if options.postgres.enabled() {
            use crate::metastore::metastores::{
                postgres_documents::PostgresDocuments, postgres_metastore::PostgresMetastore,
            };
            let endpoint = match &cli.storage {
                StorageOptions::Local(a) => a.storage.get_endpoint(),
                StorageOptions::S3(a) => a.storage.get_endpoint(),
                StorageOptions::Blob(a) => a.storage.get_endpoint(),
                StorageOptions::Gcs(a) => a.storage.get_endpoint(),
            };
            let documents = PostgresDocuments::new(&options.postgres, endpoint, storage)
                .unwrap_or_else(|e| panic!("PostgreSQL metastore configuration failed: {e}"));
            return Arc::new(PostgresMetastore {
                storage: Arc::new(documents),
            }) as Arc<dyn Metastore>;
        }
        tracing::warn!("creating objectstoremetastore");
        let metastore = ObjectStoreMetastore { storage };
        Arc::new(metastore) as Arc<dyn Metastore>
    });

    // Prompt user for missing env vars before clap validates them.
    // Values are set in env but NOT saved to disk yet.
    let collected_envs = crate::interactive::prompt_missing_envs();

    // Use try_parse so we can avoid persisting bad values on failure.
    let cli = match Cli::try_parse() {
        Ok(cli) => {
            // Clap accepted all values — safe to persist to .parseable.env
            crate::interactive::save_collected_envs(&collected_envs);
            cli
        }
        Err(e) => {
            // Clap rejected something — don't save, just show the error and exit.
            e.exit();
        }
    };
    match cli.storage {
        StorageOptions::Local(args) => {
            if args.options.staging_dir() == &args.storage.root {
                clap::Error::raw(
                    ErrorKind::ValueValidation,
                    "Cannot use same path for storage and staging",
                )
                .exit();
            }

            if args.options.hot_tier_storage_path.is_some() {
                clap::Error::raw(
                    ErrorKind::ValueValidation,
                    "Cannot use hot tier with local-store subcommand.",
                )
                .exit();
            }

            let hottier_connection_pool = args.storage.construct_client();
            Parseable::new(
                args.options,
                #[cfg(feature = "kafka")]
                args.kafka,
                Arc::new(args.storage),
                metastore.clone(),
                hottier_connection_pool,
            )
        }
        StorageOptions::S3(args) => {
            let hottier_connection_pool = args.storage.construct_client();
            Parseable::new(
                args.options,
                #[cfg(feature = "kafka")]
                args.kafka,
                Arc::new(args.storage),
                metastore.clone(),
                hottier_connection_pool,
            )
        }
        StorageOptions::Blob(args) => {
            let hottier_connection_pool = args.storage.construct_client();
            Parseable::new(
                args.options,
                #[cfg(feature = "kafka")]
                args.kafka,
                Arc::new(args.storage),
                metastore.clone(),
                hottier_connection_pool,
            )
        }
        StorageOptions::Gcs(args) => {
            let hottier_connection_pool = args.storage.construct_client();
            Parseable::new(
                args.options,
                #[cfg(feature = "kafka")]
                args.kafka,
                Arc::new(args.storage),
                metastore.clone(),
                hottier_connection_pool,
            )
        }
    }
});

/// All state related to parseable, in one place.
pub struct Parseable {
    /// Configuration variables for parseable
    pub options: Arc<Options>,
    /// Storage engine backing parseable
    pub storage: Arc<dyn ObjectStorageProvider>,
    // /// ObjectStorageProvider for each tenant
    // pub tenant_storage: Arc<DashMap<String, Arc<dyn ObjectStorageProvider>>>,
    /// Metadata and staging relating to each logstreams
    /// A globally shared mapping of `Streams` that parseable is aware of.
    pub streams: Streams,
    pub tenants: Arc<RwLock<Vec<String>>>,
    /// metastore
    pub metastore: Arc<dyn Metastore>,
    /// Hot-tier connection pool
    pub hottier_connection_pool: Arc<dyn ObjectStorage>,
    /// Used to configure the kafka connector
    #[cfg(feature = "kafka")]
    pub kafka_config: KafkaConfig,
}

impl Parseable {
    pub fn new(
        options: Options,
        #[cfg(feature = "kafka")] kafka_config: KafkaConfig,
        storage: Arc<dyn ObjectStorageProvider>,
        metastore: Arc<dyn Metastore>,
        hottier_connection_pool: Arc<dyn ObjectStorage>,
    ) -> Self {
        Parseable {
            options: Arc::new(options),
            storage,
            metastore,
            hottier_connection_pool,
            streams: Streams::default(),
            tenants: Arc::new(RwLock::new(vec![])),
            #[cfg(feature = "kafka")]
            kafka_config,
        }
    }
    /// Try to get the handle of a stream in staging, if it doesn't exist return `None`.
    pub fn get_stream(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<StreamRef, StreamNotFound> {
        let tenant_id = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        self.streams
            .read()
            .unwrap()
            .get(tenant_id)
            .ok_or_else(|| StreamNotFound(format!("{stream_name} with tenant {tenant_id}")))
            .map(|v| v.get(stream_name))?
            .ok_or_else(|| StreamNotFound(stream_name.to_owned()))
            .cloned()
    }

    /// Get the handle to a stream in staging, create one if it doesn't exist
    pub fn get_or_create_stream(&self, stream_name: &str, tenant_id: &Option<String>) -> StreamRef {
        if let Ok(staging) = self.get_stream(stream_name, tenant_id) {
            return staging;
        }

        let ingestor_id = INGESTOR_META
            .get()
            .map(|ingestor_metadata| ingestor_metadata.get_node_id());

        // Gets write privileges only for creating the stream when it doesn't already exist.
        self.streams.get_or_create(
            self.options.clone(),
            stream_name.to_owned(),
            LogStreamMetadata::default(),
            ingestor_id,
            tenant_id,
        )
    }

    /// Checks for the stream in memory, or loads it from storage when in distributed mode
    /// return true if stream exists in memory or loaded from storage
    /// return false if stream doesn't exist in memory and not loaded from storage
    pub async fn check_or_load_stream(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> bool {
        if self.streams.contains(stream_name, tenant_id) {
            return true;
        }
        #[cfg(test)]
        record_cold_load_attempt(stream_name);
        (self.options.mode == Mode::Query || self.options.mode == Mode::Prism)
            && self
                .create_stream_and_schema_from_storage(stream_name, tenant_id)
                .await
                .unwrap_or_default()
    }

    // validate the storage, if the proper path for staging directory is provided
    // if the proper data directory is provided, or s3 bucket is provided etc
    pub async fn validate_storage(&self) -> Result<Option<Bytes>, ObjectStorageError> {
        let obj_store = self.storage.get_object_store();
        let mut has_parseable_json = false;
        let parseable_json_result = self
            .metastore
            .get_parseable_metadata(&None) // load the server meta
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

        if parseable_json_result.is_some() {
            has_parseable_json = true;
        }

        // Lists all the directories in the root of the bucket/directory
        // can be a stream (if it contains .stream.json file) or not
        let has_dirs = match obj_store.list_dirs(&None).await {
            Ok(dirs) => !dirs.is_empty(),
            Err(_) => false,
        };

        if !has_dirs && !has_parseable_json {
            return Ok(None);
        }
        let has_stream = if let Some(tenants) = PARSEABLE.list_tenants() {
            let mut has_stream = true;
            for tenant in tenants {
                if let Err(e) = PARSEABLE.metastore.list_streams(&Some(tenant)).await {
                    tracing::error!("{e}");
                    has_stream = false;
                    break;
                };
            }
            has_stream
        } else {
            PARSEABLE.metastore.list_streams(&None).await.is_ok()
        };

        if has_stream {
            return Ok(parseable_json_result);
        }

        if self.storage.name() == "drive" {
            return Err(ObjectStorageError::Custom(format!(
                "Could not start the server because directory '{}' contains stale data, please use an empty directory, and restart the server.\n{}",
                self.storage.get_endpoint(),
                JOIN_COMMUNITY
            )));
        }

        // S3 bucket mode
        Err(ObjectStorageError::Custom(format!(
            "Could not start the server because bucket '{}' contains stale data, please use an empty bucket and restart the server.\n{}",
            self.storage.get_endpoint(),
            JOIN_COMMUNITY
        )))
    }

    /// this function only gets called from enterprise main
    /// If the server has traces of multi-tenancy AND is started with multi-tenant flag, then proceed
    /// otherwise fail with error
    ///
    /// if the server doesn't have traces of multi-tenancy AND is started without the flag, then proceed
    /// otherwise fail with error
    pub async fn validate_multi_tenancy(&self) -> Result<(), anyhow::Error> {
        self.load_tenants().await
    }

    pub fn storage(&self) -> Arc<dyn ObjectStorageProvider> {
        self.storage.clone()
    }

    pub fn hot_tier_dir(&self) -> &Option<PathBuf> {
        &self.options.hot_tier_storage_path
    }

    // returns the string representation of the storage mode
    // drive --> Local drive
    // s3 --> S3 bucket
    // azure_blob --> Azure Blob Storage
    pub fn get_storage_mode_string(&self) -> &str {
        if self.storage.name() == "drive" {
            return "Local drive";
        } else if self.storage.name() == "s3" {
            return "S3 bucket";
        } else if self.storage.name() == "blob_store" {
            return "Azure Blob Storage";
        } else if self.storage.name() == "gcs" {
            return "Google Object Store";
        }
        "Unknown"
    }

    pub fn get_server_mode_string(&self) -> &str {
        match self.options.mode {
            Mode::Query => "Distributed (Query)",
            Mode::Ingest => "Distributed (Ingest)",
            Mode::Index => "Distributed (Index)",
            Mode::Prism => "Distributed (Prism)",
            Mode::All => "Standalone",
        }
    }

    /// Refresh a resident stream's schema, or load a cold stream from storage.
    ///
    /// A stream that is not resident is loaded under its creation lock. A
    /// creation writes the stream's metadata to storage before it registers
    /// the stream in memory; a load in between would find the stream in
    /// storage and register it first, built from what a loader can read
    /// (defaults when no ingestor has written metadata yet), and that entry
    /// would stay. Waiting for the creation finds its stream instead.
    ///
    /// The lock is held for the load only. A request that waited for it and
    /// finds the stream registered releases it before refreshing, so the
    /// requests that queued behind one load refresh together, sharing a fetch
    /// as requests for a resident stream do, and not one after another.
    ///
    /// When the load fails or finds nothing, each request that waited makes
    /// its own attempt in turn: a failure is not shared.
    pub async fn create_stream_and_schema_from_storage(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<bool, StreamError> {
        loop {
            // Resident: a refresh, which no creation is in the way of
            if self.refresh_resident_stream(stream_name, tenant_id).await? {
                return Ok(true);
            }
            let _creating = STREAM_CREATIONS
                .lock(stream_creation_key(stream_name, tenant_id))
                .await;
            if self.streams.contains(stream_name, tenant_id) {
                // Registered while this request waited: refresh it without
                // the lock (released as this turn of the loop ends)
                continue;
            }
            return self.load_stream_from_storage(stream_name, tenant_id).await;
        }
    }

    /// Refreshes the schema of a stream that is in memory. `false` when the
    /// stream is not in memory, with nothing done.
    async fn refresh_resident_stream(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<bool, StreamError> {
        let Ok(stream) = self.get_stream(stream_name, tenant_id) else {
            return Ok(false);
        };
        stream
            .schema_refresh
            .run(self.options.mode, || async {
                let schema_file = if self.options.mode == Mode::Ingest {
                    crate::storage::object_storage::schema_path(stream_name, tenant_id)
                        .file_name()
                        .expect("schema filename")
                        .to_owned()
                } else {
                    crate::storage::SCHEMA_FILE_NAME.to_owned()
                };
                let schema = self
                    .metastore
                    .refresh_schema(stream_name, tenant_id, &schema_file)
                    .await?;
                crate::event::commit_schema_to_metadata(&stream.metadata, &schema)?;
                Ok(())
            })
            .await
            .map_err(StreamError::Anyhow)?;
        Ok(true)
    }

    /// Loads a stream that is not in memory from storage and registers it.
    /// `false` when storage has no such stream. The caller holds the stream's
    /// creation lock.
    async fn load_stream_from_storage(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<bool, StreamError> {
        #[cfg(test)]
        record_cold_load_attempt(stream_name);
        let storage = self.storage.get_object_store();
        // A deletion in progress (or left unfinished by a crashed node) must
        // never be resurrected by a concurrent lazy reload.
        if self
            .metastore
            .is_stream_deleting(stream_name, tenant_id)
            .await
            .map_err(crate::metastore::MetastoreError::into_storage_error)?
        {
            if self.options.postgres.enabled() {
                return Err(crate::storage::ObjectStorageError::StreamDeleting.into());
            }
            return Ok(false);
        }
        if !self
            .metastore
            .stream_exists(stream_name, tenant_id)
            .await
            .map_err(crate::metastore::MetastoreError::into_storage_error)?
        {
            return Ok(false);
        }
        let (stream_metadata_bytes, schema_bytes) = try_join!(
            storage.create_stream_from_ingestor(stream_name, tenant_id),
            storage.create_schema_from_metastore(stream_name, tenant_id)
        )?;
        let stream_metadata = if stream_metadata_bytes.is_empty() {
            ObjectStoreFormat::default()
        } else {
            serde_json::from_slice::<ObjectStoreFormat>(&stream_metadata_bytes)?
        };

        let schema = if schema_bytes.is_empty() {
            Arc::new(Schema::empty())
        } else {
            serde_json::from_slice::<Arc<Schema>>(&schema_bytes)?
        };

        let static_schema: HashMap<String, Arc<Field>> = schema
            .fields
            .into_iter()
            .map(|field| (field.name().to_string(), field.clone()))
            .collect();

        let created_at = stream_metadata.created_at;
        let time_partition = stream_metadata.time_partition.unwrap_or_default();
        let time_partition_limit = stream_metadata
            .time_partition_limit
            .and_then(|limit| limit.parse().ok());
        let custom_partition = stream_metadata.custom_partition;
        let static_schema_flag = stream_metadata.static_schema_flag;
        let hot_tier_enabled = stream_metadata.hot_tier_enabled;
        let hot_tier = stream_metadata.hot_tier.clone();
        let stream_type = stream_metadata.stream_type;
        let schema_version = stream_metadata.schema_version;
        let log_source = stream_metadata.log_source;
        let telemetry_type = stream_metadata.telemetry_type;
        let dataset_tags = stream_metadata.dataset_tags;
        let dataset_labels = stream_metadata.dataset_labels;
        let infer_timestamp = stream_metadata.infer_timestamp;
        let mut metadata = LogStreamMetadata::new(
            created_at,
            time_partition,
            time_partition_limit,
            custom_partition,
            static_schema_flag,
            static_schema,
            stream_type,
            schema_version,
            log_source,
            telemetry_type,
            dataset_tags,
            dataset_labels,
            infer_timestamp,
        );

        // Set hot tier fields from the stored metadata
        metadata.hot_tier_enabled = hot_tier_enabled;
        metadata.hot_tier.clone_from(&hot_tier);

        let ingestor_id = INGESTOR_META
            .get()
            .map(|ingestor_metadata| ingestor_metadata.get_node_id());

        // Gets write privileges only for creating the stream when it doesn't already exist.
        let stream = self.streams.get_or_create(
            self.options.clone(),
            stream_name.to_owned(),
            metadata,
            ingestor_id,
            tenant_id,
        );

        // Set hot tier configuration in memory based on stored metadata
        if let Some(hot_tier_config) = hot_tier {
            stream.set_hot_tier(Some(hot_tier_config));
        }
        // commit schema in memory
        commit_schema(stream_name, schema, tenant_id).map_err(|e| StreamError::Anyhow(e.into()))?;

        Ok(true)
    }

    // Check if the stream exists and create a new stream if doesn't exist
    #[allow(clippy::too_many_arguments)]
    pub async fn create_stream_if_not_exists(
        &self,
        stream_name: &str,
        stream_type: StreamType,
        custom_partition: Option<&String>,
        log_source: Vec<LogSourceEntry>,
        telemetry_type: TelemetryType,
        tenant_id: &Option<String>,
        dataset_tags: Vec<DatasetTag>,
        dataset_labels: Vec<String>,
    ) -> Result<bool, PostError> {
        self.create_stream_if_not_exists_with(
            stream_name,
            stream_type,
            custom_partition,
            log_source,
            telemetry_type,
            tenant_id,
            || Ok(dataset_tags),
            dataset_labels,
        )
        .await
    }

    /// `create_stream_if_not_exists`, with the tags of the new stream asked
    /// for only when this call is about to create it. A request whose tags
    /// are read from its headers is then neither parsed nor refused for them
    /// when the stream already exists, where they would have no effect.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_stream_if_not_exists_with(
        &self,
        stream_name: &str,
        stream_type: StreamType,
        custom_partition: Option<&String>,
        log_source: Vec<LogSourceEntry>,
        telemetry_type: TelemetryType,
        tenant_id: &Option<String>,
        dataset_tags: impl FnOnce() -> Result<Vec<DatasetTag>, PostError>,
        dataset_labels: Vec<String>,
    ) -> Result<bool, PostError> {
        let (_, existed) = self
            .ensure_stream_with(
                stream_name,
                stream_type,
                custom_partition,
                log_source,
                telemetry_type,
                tenant_id,
                dataset_tags,
                dataset_labels,
            )
            .await?;
        Ok(existed)
    }

    /// Like `create_stream_if_not_exists_with`, returning the resident
    /// `StreamRef` alongside whether the stream already existed (`true`) or was
    /// created by this call (`false`), so callers do not need a follow-up
    /// `get_stream` lookup.
    #[allow(clippy::too_many_arguments)]
    pub async fn ensure_stream_with(
        &self,
        stream_name: &str,
        stream_type: StreamType,
        custom_partition: Option<&String>,
        log_source: Vec<LogSourceEntry>,
        telemetry_type: TelemetryType,
        tenant_id: &Option<String>,
        dataset_tags: impl FnOnce() -> Result<Vec<DatasetTag>, PostError>,
        dataset_labels: Vec<String>,
    ) -> Result<(StreamRef, bool), PostError> {
        if let Ok(stream) = self.get_stream(stream_name, tenant_id) {
            return Ok((stream, true));
        }

        // validate custom partition if provided
        if let Some(partition) = custom_partition {
            validate_custom_partition(partition)?;
        }

        // Whether this request creates the stream is decided under the
        // stream's creation lock: another request may be creating it right
        // now, and this one must then find that stream, not act as a creator.
        let _creating = STREAM_CREATIONS
            .lock(stream_creation_key(stream_name, tenant_id))
            .await;
        if let Ok(stream) = self.get_stream(stream_name, tenant_id) {
            return Ok((stream, true));
        }

        // For distributed deployments, if the stream not found in memory map,
        // check if it exists in the storage
        // create stream and schema from storage
        if self.options.mode != Mode::All
            && self
                .load_stream_from_storage(stream_name, tenant_id)
                .await?
        {
            let stream = self
                .get_stream(stream_name, tenant_id)
                .expect(STREAM_EXISTS);
            return Ok((stream, true));
        }

        // This request creates the stream: only now are its tags asked for
        let dataset_tags = dataset_tags()?;
        let stream = self
            .write_new_stream(
                stream_name.to_string(),
                "",
                None,
                custom_partition,
                false,
                Arc::new(Schema::empty()),
                stream_type,
                log_source,
                telemetry_type,
                tenant_id,
                dataset_tags,
                dataset_labels,
                true,
            )
            .await?;

        Ok((stream, false))
    }

    pub async fn add_update_log_source(
        &self,
        stream_name: &str,
        log_source: LogSourceEntry,
        tenant_id: &Option<String>,
    ) -> Result<(), StreamError> {
        let stream = self
            .get_stream(stream_name, tenant_id)
            .expect(STREAM_EXISTS);
        self.add_update_log_source_on_stream(&stream, log_source, tenant_id)
            .await
    }

    /// Updates the stream's recorded log sources and fields if `log_source`
    /// introduces a new format or any new field, persisting only on change.
    ///
    /// Fast path: takes a single `stream.metadata.read()` lock and returns
    /// `Ok(())` with zero clones and zero `HashSet` allocations when a matching
    /// entry already exists and either `log_source.fields` is empty or every
    /// field is already present.
    pub async fn add_update_log_source_on_stream(
        &self,
        stream: &Stream,
        log_source: LogSourceEntry,
        tenant_id: &Option<String>,
    ) -> Result<(), StreamError> {
        // Fast path: check under a read lock with zero clones or allocations.
        {
            let metadata = stream.metadata.read().expect(crate::LOCK_EXPECT);
            if let Some(existing) = metadata
                .log_source
                .iter()
                .find(|source| source.log_source_format == log_source.log_source_format)
                && (log_source.fields.is_empty()
                    || log_source
                        .fields
                        .iter()
                        .all(|field| existing.fields.contains(field)))
            {
                return Ok(());
            }
        }

        // Slow path: serialize per-stream log_source updates so concurrent
        // additions cannot clobber each other, persist BEFORE updating memory
        // so failed storage writes remain retryable on the next request.
        let _updating = STREAM_LOG_SOURCE_UPDATES
            .lock(stream_creation_key(&stream.stream_name, tenant_id))
            .await;

        let updated_log_sources = {
            let metadata = stream.metadata.read().expect(crate::LOCK_EXPECT);
            if let Some(existing) = metadata
                .log_source
                .iter()
                .find(|source| source.log_source_format == log_source.log_source_format)
                && (log_source.fields.is_empty()
                    || log_source
                        .fields
                        .iter()
                        .all(|field| existing.fields.contains(field)))
            {
                return Ok(());
            }

            let mut candidate = metadata.log_source.clone();
            if let Some(existing) = candidate
                .iter_mut()
                .find(|source| source.log_source_format == log_source.log_source_format)
            {
                for field in log_source.fields {
                    existing.fields.insert(field);
                }
            } else {
                candidate.push(log_source);
            }
            candidate
        };

        let storage = self.storage.get_object_store();
        if let Err(err) = storage
            .update_log_source_in_stream(&stream.stream_name, &updated_log_sources, tenant_id)
            .await
        {
            return Err(StreamError::Storage(err));
        }

        // Only update in-memory metadata after storage persistence succeeded.
        {
            let mut metadata = stream.metadata.write().expect(crate::LOCK_EXPECT);
            metadata.log_source = updated_log_sources;
        }

        Ok(())
    }

    pub async fn create_update_stream(
        &self,
        headers: &HeaderMap,
        body: &Bytes,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<HeaderMap, StreamError> {
        let PutStreamHeaders {
            time_partition_limit,
            custom_partition,
            static_schema_flag,
            update_stream_flag,
            stream_type,
            log_source,
            mut telemetry_type,
            telemetry_type_set,
            dataset_tags,
            dataset_labels,
            infer_timestamp,
            infer_timestamp_set,
        } = PutStreamHeaders::try_from(headers)?;

        // x-p-infer-timestamp can only be set during stream creation, not on update.
        // It is only valid for otel-metrics datasets.
        if infer_timestamp_set {
            if update_stream_flag {
                return Err(StreamError::Custom {
                    msg: format!(
                        "Header {} can only be set at stream creation, not on update",
                        crate::handlers::INFER_TIMESTAMP_KEY
                    ),
                    status: StatusCode::BAD_REQUEST,
                });
            }
            if log_source != LogSource::OtelMetrics {
                return Err(StreamError::Custom {
                    msg: format!(
                        "Header {} is only supported for otel-metrics datasets",
                        crate::handlers::INFER_TIMESTAMP_KEY
                    ),
                    status: StatusCode::BAD_REQUEST,
                });
            }
        }

        // For OTel datasets the telemetry_type is implied by the log_source and
        // they must be consistent. Auto-derive it when not provided; reject any
        // mismatch when both x-p-log-source and x-p-telemetry-type are set.
        telemetry_type = resolve_telemetry_type(&log_source, telemetry_type, telemetry_type_set)?;

        let stream_in_memory_dont_update =
            self.streams.contains(stream_name, tenant_id) && !update_stream_flag;

        // check if stream in storage only if not in memory
        // for Parseable OSS, create_update_stream is called only from query node
        // for Parseable Enterprise, create_update_stream is called from prism node
        let stream_in_storage_only_for_query_node = !self.streams.contains(stream_name, tenant_id)
            && (self.options.mode == Mode::Query || self.options.mode == Mode::Prism)
            && self
                .create_stream_and_schema_from_storage(stream_name, tenant_id)
                .await?;
        if stream_in_memory_dont_update || stream_in_storage_only_for_query_node {
            return Err(StreamError::Custom {
                msg: format!(
                    "Logstream {stream_name} already exists, please create a new log stream with unique name"
                ),
                status: StatusCode::BAD_REQUEST,
            });
        }

        if update_stream_flag {
            return self
                .update_stream(
                    headers,
                    stream_name,
                    static_schema_flag,
                    &time_partition_limit,
                    custom_partition.as_ref(),
                    tenant_id,
                )
                .await;
        }

        let time_partition_in_days = if !time_partition_limit.is_empty() {
            Some(validate_time_partition_limit(&time_partition_limit)?)
        } else {
            None
        };

        if let Some(custom_partition) = &custom_partition {
            validate_custom_partition(custom_partition)?;
        }

        let schema = validate_static_schema(
            body,
            stream_name,
            "",
            custom_partition.as_ref(),
            static_schema_flag,
        )?;

        let log_source_entry = LogSourceEntry::new(log_source, HashSet::new());
        let created = self
            .create_stream(
                stream_name.to_string(),
                "",
                time_partition_in_days,
                custom_partition.as_ref(),
                static_schema_flag,
                schema,
                stream_type,
                vec![log_source_entry],
                telemetry_type,
                tenant_id,
                dataset_tags,
                dataset_labels,
                infer_timestamp,
            )
            .await?;
        if !created {
            // Created by another request since the check above
            return Err(StreamError::Custom {
                msg: format!(
                    "Logstream {stream_name} already exists, please create a new log stream with unique name"
                ),
                status: StatusCode::BAD_REQUEST,
            });
        }

        Ok(headers.clone())
    }

    async fn update_stream(
        &self,
        headers: &HeaderMap,
        stream_name: &str,
        static_schema_flag: bool,
        time_partition_limit: &str,
        custom_partition: Option<&String>,
        tenant_id: &Option<String>,
    ) -> Result<HeaderMap, StreamError> {
        if !self.streams.contains(stream_name, tenant_id) {
            return Err(StreamNotFound(stream_name.to_string()).into());
        }
        if static_schema_flag {
            return Err(StreamError::Custom {
                msg: "Altering the schema of an existing stream is restricted.".to_string(),
                status: StatusCode::BAD_REQUEST,
            });
        }
        if !time_partition_limit.is_empty() {
            let time_partition_days = validate_time_partition_limit(time_partition_limit)?;
            self.update_time_partition_limit_in_stream(
                stream_name.to_string(),
                time_partition_days,
                tenant_id,
            )
            .await?;
            return Ok(headers.clone());
        }
        self.validate_and_update_custom_partition(stream_name, custom_partition, tenant_id)
            .await?;

        Ok(headers.clone())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_stream(
        &self,
        stream_name: String,
        time_partition: &str,
        time_partition_limit: Option<NonZeroU32>,
        custom_partition: Option<&String>,
        static_schema_flag: bool,
        schema: Arc<Schema>,
        stream_type: StreamType,
        log_source: Vec<LogSourceEntry>,
        telemetry_type: TelemetryType,
        tenant_id: &Option<String>,
        dataset_tags: Vec<DatasetTag>,
        dataset_labels: Vec<String>,
        infer_timestamp: bool,
    ) -> Result<bool, CreateStreamError> {
        // fail to proceed if invalid stream name
        if stream_type != StreamType::Internal {
            validator::new_stream_name(&stream_name, stream_type)?;
        }
        // One creation of a stream at a time on this node. Callers check that
        // the stream is missing before they get here, and two of them can both
        // have seen it missing: without this the second would write its own
        // metadata (its tags, among others) over the first's in storage while
        // the first's stays in memory. Only one writes; the other finds the
        // stream and is told it did not create it.
        let _creating = STREAM_CREATIONS
            .lock(stream_creation_key(&stream_name, tenant_id))
            .await;
        if self.streams.contains(&stream_name, tenant_id) {
            return Ok(false);
        }
        let _ = self
            .write_new_stream(
                stream_name,
                time_partition,
                time_partition_limit,
                custom_partition,
                static_schema_flag,
                schema,
                stream_type,
                log_source,
                telemetry_type,
                tenant_id,
                dataset_tags,
                dataset_labels,
                infer_timestamp,
            )
            .await?;
        Ok(true)
    }

    /// Writes a new stream to storage and registers it in memory. The caller
    /// holds the stream's creation lock and has found the stream missing.
    #[allow(clippy::too_many_arguments)]
    async fn write_new_stream(
        &self,
        stream_name: String,
        time_partition: &str,
        time_partition_limit: Option<NonZeroU32>,
        custom_partition: Option<&String>,
        static_schema_flag: bool,
        schema: Arc<Schema>,
        stream_type: StreamType,
        log_source: Vec<LogSourceEntry>,
        telemetry_type: TelemetryType,
        tenant_id: &Option<String>,
        dataset_tags: Vec<DatasetTag>,
        dataset_labels: Vec<String>,
        infer_timestamp: bool,
    ) -> Result<StreamRef, CreateStreamError> {
        // fail to proceed if invalid stream name
        if stream_type != StreamType::Internal {
            validator::new_stream_name(&stream_name, stream_type)?;
        }
        // Proceed to create log stream if it doesn't exist
        let storage = self.storage.get_object_store();

        // update owner and permissions
        let meta = ObjectStoreFormat {
            created_at: Utc::now().to_rfc3339(),
            permissions: vec![Permisssion::new(PARSEABLE.options.username.clone())],
            stream_type,
            time_partition: (!time_partition.is_empty()).then(|| time_partition.to_string()),
            time_partition_limit: time_partition_limit.map(|limit| limit.to_string()),
            custom_partition: custom_partition.cloned(),
            static_schema_flag,
            schema_version: SchemaVersion::V1, // NOTE: Newly created streams are all V1
            owner: Owner {
                id: PARSEABLE.options.username.clone(),
                group: PARSEABLE.options.username.clone(),
            },
            log_source: log_source.clone(),
            telemetry_type,
            dataset_tags: dataset_tags.clone(),
            dataset_labels: dataset_labels.clone(),
            infer_timestamp,
            ..Default::default()
        };

        match storage
            .create_stream(&stream_name, meta, schema.clone(), tenant_id)
            .await
        {
            Ok(created_at) => {
                let mut static_schema: HashMap<String, Arc<Field>> = HashMap::new();

                for (field_name, field) in schema
                    .fields()
                    .iter()
                    .map(|field| (field.name().to_string(), field.clone()))
                {
                    static_schema.insert(field_name, field);
                }

                let metadata = LogStreamMetadata::new(
                    created_at,
                    time_partition.to_owned(),
                    time_partition_limit,
                    custom_partition.cloned(),
                    static_schema_flag,
                    static_schema,
                    stream_type,
                    SchemaVersion::V1, // New stream
                    log_source,
                    telemetry_type,
                    dataset_tags,
                    dataset_labels,
                    infer_timestamp,
                );
                let ingestor_id = INGESTOR_META
                    .get()
                    .map(|ingestor_metadata| ingestor_metadata.get_node_id());

                // Gets write privileges only for creating the stream when it doesn't already exist.
                let stream = self.streams.get_or_create(
                    self.options.clone(),
                    stream_name.to_owned(),
                    metadata,
                    ingestor_id,
                    tenant_id,
                );
                Ok(stream)
            }
            Err(err) => Err(CreateStreamError::Storage { stream_name, err }),
        }
    }

    async fn validate_and_update_custom_partition(
        &self,
        stream_name: &str,
        custom_partition: Option<&String>,
        tenant_id: &Option<String>,
    ) -> Result<(), StreamError> {
        let stream = self
            .get_stream(stream_name, tenant_id)
            .expect(STREAM_EXISTS);
        if stream.get_time_partition().is_some() {
            return Err(StreamError::Custom {
                msg: "Cannot set both time partition and custom partition".to_string(),
                status: StatusCode::BAD_REQUEST,
            });
        }
        if let Some(custom_partition) = custom_partition {
            validate_custom_partition(custom_partition)?;
        }

        self.update_custom_partition_in_stream(
            stream_name.to_string(),
            custom_partition,
            tenant_id,
        )
        .await?;

        Ok(())
    }

    pub async fn update_time_partition_limit_in_stream(
        &self,
        stream_name: String,
        time_partition_limit: NonZeroU32,
        tenant_id: &Option<String>,
    ) -> Result<(), CreateStreamError> {
        let storage = self.storage.get_object_store();
        if let Err(err) = storage
            .update_time_partition_limit_in_stream(&stream_name, time_partition_limit, tenant_id)
            .await
        {
            return Err(CreateStreamError::Storage { stream_name, err });
        }

        if let Ok(stream) = self.get_stream(&stream_name, tenant_id) {
            stream.set_time_partition_limit(time_partition_limit)
        } else {
            return Err(CreateStreamError::Custom {
                msg: "failed to update time partition limit in metadata".to_string(),
                status: StatusCode::EXPECTATION_FAILED,
            });
        }

        Ok(())
    }

    pub async fn update_custom_partition_in_stream(
        &self,
        stream_name: String,
        custom_partition: Option<&String>,
        tenant_id: &Option<String>,
    ) -> Result<(), CreateStreamError> {
        let stream = self
            .get_stream(&stream_name, tenant_id)
            .expect(STREAM_EXISTS);
        let static_schema_flag = stream.get_static_schema_flag();
        let time_partition = stream.get_time_partition();
        if static_schema_flag {
            let schema = stream.get_schema();

            if let Some(custom_partition) = custom_partition {
                let custom_partition_list = custom_partition.split(',').collect::<Vec<&str>>();
                for partition in custom_partition_list.iter() {
                    if !schema
                        .fields()
                        .iter()
                        .any(|field| field.name() == partition)
                    {
                        return Err(CreateStreamError::Custom {
                            msg: format!(
                                "custom partition field {partition} does not exist in the schema for the stream {stream_name}"
                            ),
                            status: StatusCode::BAD_REQUEST,
                        });
                    }
                }

                for partition in custom_partition_list {
                    if time_partition
                        .as_ref()
                        .is_some_and(|time| time == partition)
                    {
                        return Err(CreateStreamError::Custom {
                            msg: format!(
                                "time partition {partition} cannot be set as custom partition"
                            ),
                            status: StatusCode::BAD_REQUEST,
                        });
                    }
                }
            }
        }
        let storage = self.storage.get_object_store();
        if let Err(err) = storage
            .update_custom_partition_in_stream(&stream_name, custom_partition, tenant_id)
            .await
        {
            return Err(CreateStreamError::Storage { stream_name, err });
        }

        stream.set_custom_partition(custom_partition);

        Ok(())
    }

    /// Updates the first-event-at in storage and logstream metadata for the specified stream.
    ///
    /// This function updates the `first-event-at` in both the object store and the stream info metadata.
    /// If either update fails, an error is logged, but the function will still return the `first-event-at`.
    ///
    /// # Arguments
    ///
    /// * `stream_name` - The name of the stream to update.
    /// * `first_event_at` - The value of first-event-at.
    ///
    /// # Returns
    ///
    /// * `Option<String>` - Returns `Some(String)` with the provided timestamp if the update is successful,
    ///   or `None` if an error occurs.
    ///
    /// # Errors
    ///
    /// This function logs an error if:
    /// * The `first-event-at` cannot be updated in the object store.
    /// * The `first-event-at` cannot be updated in the stream info.
    ///
    /// # Examples
    ///```ignore
    /// ```rust
    /// use parseable::handlers::http::modal::utils::logstream_utils::update_first_event_at;
    /// let result = update_first_event_at("my_stream", "2023-01-01T00:00:00Z").await;
    /// match result {
    ///     Some(timestamp) => println!("first-event-at: {}", timestamp),
    ///     None => eprintln!("Failed to update first-event-at"),
    /// }
    /// ```
    pub async fn update_first_event_at(
        &self,
        stream_name: &str,
        first_event_at: &str,
        tenant_id: &Option<String>,
    ) -> Option<String> {
        let storage = self.storage.get_object_store();
        if let Err(err) = storage
            .update_first_event_in_stream(stream_name, first_event_at, tenant_id)
            .await
        {
            error!(
                "Failed to update first_event_at in storage for stream {stream_name:?}: {err:?}"
            );
        }

        match self.get_stream(stream_name, tenant_id) {
            Ok(stream) => stream.set_first_event_at(first_event_at),
            Err(err) => error!(
                "Failed to update first_event_at in stream info for stream {stream_name:?}: {err:?}"
            ),
        }

        Some(first_event_at.to_string())
    }

    pub async fn update_log_source(
        &self,
        stream_name: &str,
        log_source: Vec<LogSourceEntry>,
        tenant_id: &Option<String>,
    ) -> Result<(), StreamError> {
        let storage = self.storage.get_object_store();
        if let Err(err) = storage
            .update_log_source_in_stream(stream_name, &log_source, tenant_id)
            .await
        {
            return Err(StreamError::Storage(err));
        }

        let stream = self
            .get_stream(stream_name, tenant_id)
            .expect(STREAM_EXISTS);
        stream.set_log_source(log_source);

        Ok(())
    }

    pub fn add_tenant(
        &self,
        tenant_id: String,
        tenant_meta: StorageMetadata,
    ) -> Result<(), anyhow::Error> {
        if !self.options.is_multi_tenant() {
            return Err(anyhow::Error::msg("P_MULTI_TENANCY is set to false"));
        }
        validate_tenant_id(&tenant_id).map_err(|e| anyhow::anyhow!(e))?;
        let mut tenants = self.tenants.write().unwrap();
        if tenants.contains(&tenant_id) {
            return Err(anyhow::Error::msg(format!(
                "Tenant with id- {tenant_id} already exists"
            )));
        }
        tenants.push(tenant_id.clone());
        drop(tenants);
        TENANT_METADATA.insert_tenant(tenant_id, tenant_meta);

        Ok(())
    }

    pub async fn suspend_tenant_service(
        &self,
        tenant_id: &str,
        service: &Service,
    ) -> Result<(), anyhow::Error> {
        TENANT_METADATA.suspend_service(tenant_id, service);

        // write to disk
        let tenant_id = &Some(tenant_id.to_owned());
        let mut meta = get_metadata(tenant_id).await?;
        if let Some(sus) = meta.suspended_services.as_mut() {
            sus.insert(service.clone());
        } else {
            meta.suspended_services = Some(HashSet::from_iter([service.clone()]));
        }

        put_remote_metadata(&meta, tenant_id).await?;
        Ok(())
    }

    pub async fn resume_tenant_service(
        &self,
        tenant_id: &str,
        service: &Service,
    ) -> Result<(), anyhow::Error> {
        TENANT_METADATA.resume_service(tenant_id, service);

        // write to disk
        let tenant_id = &Some(tenant_id.to_owned());
        let mut meta = get_metadata(tenant_id).await?;
        if let Some(sus) = meta.suspended_services.as_mut() {
            sus.remove(service);
        }

        put_remote_metadata(&meta, tenant_id).await?;
        Ok(())
    }

    pub async fn delete_tenant(&self, tenant_id: &str) -> Result<(), anyhow::Error> {
        if tenant_id.is_empty()
            || tenant_id == DEFAULT_TENANT
            || tenant_id.starts_with('.')
            || tenant_id.contains('/')
            || tenant_id.contains('\\')
        {
            return Err(anyhow::anyhow!(
                "Invalid tenant id for deletion: {tenant_id}"
            ));
        }

        // Remove tenant from metadata/registry first so new hot-tier/request
        // admissions immediately reject it.
        if let Ok(mut tenants) = self.tenants.write() {
            tenants.retain(|t| t != tenant_id);
        }
        TENANT_METADATA.delete_tenant(tenant_id);

        if let Some(hot_tier_manager) = GLOBAL_HOTTIER.get() {
            hot_tier_manager.cleanup_tenant(tenant_id).await;
        }

        // Tear down tenant alert tasks, persisted-alert/target/policy caches,
        // dashboards, filters, and metastore metadata caches.
        let alerts_manager = crate::alerts::ALERTS.read().await.clone();
        if let Some(alerts) = alerts_manager {
            alerts.delete_all_for_tenant(tenant_id).await;
        } else {
            crate::alerts::alert_types::forget_persisted_alerts_for_tenant(tenant_id);
        }
        crate::alerts::target::TARGETS
            .delete_tenant(tenant_id)
            .await;
        crate::alerts::outbound_http_policy::delete_tenant_policy(tenant_id).await;
        crate::users::dashboards::DASHBOARDS
            .delete_tenant(tenant_id)
            .await;
        crate::users::filters::FILTERS
            .delete_tenant(tenant_id)
            .await;
        crate::metastore::metadata_cache::METADATA_CACHE.invalidate_tenant(tenant_id);

        // delete users and sessions
        let users = mut_users().remove(tenant_id);
        if let Some(users) = users {
            for (userid, user) in users {
                Users.delete_user(&userid, &user.tenant);
            }
        }
        crate::rbac::map::mut_sessions().remove_tenant_sessions(tenant_id);

        // delete roles
        mut_roles().remove(tenant_id);

        // delete user group
        write_user_groups().remove(tenant_id);

        // Fence and remove all tenant stream writers before deleting local staging
        // so in-flight writers or periodic sync cannot repopulate the directory.
        let removed_streams = self.streams.delete_tenant(tenant_id);
        let tenant_opt = Some(tenant_id.to_owned());
        for stream_name in removed_streams {
            let _ = crate::stats::delete_stats(&stream_name, "json", &tenant_opt);
        }

        // Remove `<local_staging>/<tenant>/` on disk so old staged rows cannot
        // resurrect if a tenant with the same ID is recreated later.
        let tenant_staging_dir = self.options.staging_dir().join(tenant_id);
        if let Err(err) = std::fs::remove_dir_all(&tenant_staging_dir)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(
                tenant = tenant_id,
                path = %tenant_staging_dir.display(),
                %err,
                "Failed to remove local staging directory for deleted tenant"
            );
        }

        if let Some(hot_tier_manager) = GLOBAL_HOTTIER.get() {
            hot_tier_manager.finish_tenant_cleanup(tenant_id).await;
        }
        Ok(())
    }

    async fn load_tenants(&self) -> Result<(), anyhow::Error> {
        let is_multi_tenant = self.options.is_multi_tenant();

        let dirs = self
            .metastore
            .list_tenant_candidates()
            .await
            .map_err(crate::metastore::MetastoreError::into_storage_error)?;

        let mut recognized_tenants = vec![];
        let mut invalid_tenants = vec![];

        // validate the possible presence of tenant storage metadata
        for tenant_id in dirs.into_iter() {
            if let Some(meta) = PARSEABLE
                .metastore
                .get_parseable_metadata(&Some(tenant_id.clone()))
                .await?
                && is_multi_tenant
            {
                // check if tenantID is valid
                validate_tenant_id(&tenant_id).map_err(|e| anyhow::anyhow!(e))?;
                let metadata: StorageMetadata = serde_json::from_slice(&meta)?;

                // An API key stored before keys were hashed was hashed by reading
                // it. Write the metadata back, to storage and to this node's
                // staging copy, so that the key itself leaves both now, not at
                // the tenant's next change. The nodes that write the default
                // tenant's metadata at every start (see
                // `resolve_parseable_metadata`) do this for theirs; the key keeps
                // working either way, so a failure here only delays it.
                //
                // This runs only where `validate_multi_tenancy` is called at
                // start, which this repository's own `main` does not do: there a
                // tenant's keys are hashed in storage at its next metadata write.
                if crate::rbac::user::stores_unhashed_api_key(&meta) {
                    let tenant = Some(tenant_id.clone());
                    if matches!(self.options.mode, Mode::All | Mode::Query)
                        && let Err(error) = self
                            .metastore
                            .put_parseable_metadata(&metadata, &tenant)
                            .await
                    {
                        tracing::warn!(
                            %tenant_id,
                            %error,
                            "Could not rewrite tenant metadata with its API keys hashed"
                        );
                    }
                    if let Err(error) = crate::storage::put_staging_metadata(&metadata, &tenant) {
                        tracing::warn!(
                            %tenant_id,
                            %error,
                            "Could not rewrite the staging copy of tenant metadata with its API keys hashed"
                        );
                    }
                }

                TENANT_METADATA.insert_tenant(tenant_id.clone(), metadata.clone());
                recognized_tenants.push(tenant_id);
            } else if !is_multi_tenant {
            } else {
                invalid_tenants.push(tenant_id);
            }
        }
        // Discovery and validation must finish before destructive cleanup.
        for tenant_id in invalid_tenants {
            // found an invalid multi-tenant directory, delete
            tracing::warn!(
                "Found invalid tenant directory with multi-tenant mode- {tenant_id}.\nDeleting."
            );

            // delete from storage
            if let Err(e) = self
                .metastore
                .delete_tenant(&tenant_id)
                .await
                .map_err(crate::metastore::MetastoreError::into_storage_error)
            {
                tracing::error!("Unable to delete invalid directory- {tenant_id} with error-\n{e}");
            };
        }

        if is_multi_tenant {
            let mut t = self
                .tenants
                .write()
                .expect("Unable to write to in-memory tenant map");
            t.extend(recognized_tenants);
            Ok(())
        } else {
            Ok(())
        }
    }

    pub fn list_tenants(&self) -> Option<Vec<String>> {
        if let Ok(t) = self.tenants.as_ref().read()
            && !t.is_empty()
        {
            let t = t.clone();
            Some(t)
        } else {
            None
        }
    }
}

pub fn validate_static_schema(
    body: &Bytes,
    stream_name: &str,
    time_partition: &str,
    custom_partition: Option<&String>,
    static_schema_flag: bool,
) -> Result<Arc<Schema>, CreateStreamError> {
    if !static_schema_flag {
        return Ok(Arc::new(Schema::empty()));
    }

    if body.is_empty() {
        return Err(CreateStreamError::Custom {
            msg: format!(
                "Please provide schema in the request body for static schema logstream {stream_name}"
            ),
            status: StatusCode::BAD_REQUEST,
        });
    }

    let static_schema: StaticSchema = serde_json::from_slice(body)?;
    let parsed_schema =
        convert_static_schema_to_arrow_schema(static_schema, time_partition, custom_partition)
            .map_err(|_| CreateStreamError::Custom {
                msg: format!("Unable to commit static schema, logstream {stream_name} not created"),
                status: StatusCode::BAD_REQUEST,
            })?;

    Ok(parsed_schema)
}

pub fn validate_time_partition_limit(
    time_partition_limit: &str,
) -> Result<NonZeroU32, CreateStreamError> {
    if !time_partition_limit.ends_with('d') {
        return Err(CreateStreamError::Custom {
            msg: "Missing 'd' suffix for duration value".to_string(),
            status: StatusCode::BAD_REQUEST,
        });
    }
    let days = &time_partition_limit[0..time_partition_limit.len() - 1];
    let Ok(days) = days.parse::<NonZeroU32>() else {
        return Err(CreateStreamError::Custom {
            msg: "Could not convert duration to an unsigned number".to_string(),
            status: StatusCode::BAD_REQUEST,
        });
    };

    Ok(days)
}

pub fn validate_custom_partition(custom_partition: &str) -> Result<(), CreateStreamError> {
    let custom_partition_list = custom_partition.split(',').collect::<Vec<&str>>();
    if custom_partition_list.len() > 1 {
        return Err(CreateStreamError::Custom {
            msg: "Maximum 1 custom partition key is supported".to_string(),
            status: StatusCode::BAD_REQUEST,
        });
    }

    for partition in custom_partition_list.iter() {
        if partition.contains('.') {
            return Err(CreateStreamError::Custom {
                msg: format!("custom partition field {partition} must not contain '.'"),
                status: StatusCode::BAD_REQUEST,
            });
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn new_stream_name(prefix: &str) -> String {
        format!("{prefix}{}", ulid::Ulid::new()).to_lowercase()
    }

    async fn stored_tags(stream_name: &str) -> Option<Vec<DatasetTag>> {
        let bytes = PARSEABLE
            .metastore
            .get_stream_json(stream_name, false, &None, false)
            .await
            .ok()?;
        Some(
            serde_json::from_slice::<ObjectStoreFormat>(&bytes)
                .unwrap()
                .dataset_tags,
        )
    }

    fn create_if_missing(
        stream_name: &str,
        tag: DatasetTag,
    ) -> impl std::future::Future<Output = Result<bool, PostError>> + '_ {
        PARSEABLE.create_stream_if_not_exists(
            stream_name,
            StreamType::UserDefined,
            None,
            vec![],
            TelemetryType::Logs,
            &None,
            vec![tag],
            vec![],
        )
    }

    /// Two requests that both find a stream missing: one creates it, and the
    /// other must not write its own tags over the first's in storage.
    #[tokio::test]
    async fn a_creation_that_waited_for_another_writes_nothing() {
        install_default_test_parseable();
        let name = new_stream_name("createdonce");
        let creating = STREAM_CREATIONS
            .lock(stream_creation_key(&name, &None))
            .await;

        // Finds the stream missing, then waits for the creation in progress
        let late = create_if_missing(&name, DatasetTag::APM);
        tokio::pin!(late);
        assert!(futures::poll!(late.as_mut()).is_pending());

        // The creation in progress finishes: the stream is there, with its tags
        PARSEABLE.streams.get_or_create(
            PARSEABLE.options.clone(),
            name.clone(),
            LogStreamMetadata {
                dataset_tags: vec![DatasetTag::K8sObservability],
                ..Default::default()
            },
            None,
            &None,
        );
        drop(creating);

        assert!(late.await.unwrap(), "the stream existed by then");
        let stream = PARSEABLE.get_stream(&name, &None).unwrap();
        assert_eq!(stream.get_dataset_tags(), [DatasetTag::K8sObservability]);
        assert_eq!(stored_tags(&name).await, None, "the late request wrote");
    }

    /// Only the request that creates the stream is asked for its tags (which
    /// may refuse them). One that waited for another request's creation finds
    /// the stream and is not asked, whatever its header holds.
    #[tokio::test]
    async fn only_the_request_that_creates_the_stream_is_asked_for_its_tags() {
        install_default_test_parseable();
        fn create_with<'a>(
            name: &'a str,
            asked: &'a std::cell::Cell<bool>,
        ) -> impl std::future::Future<Output = Result<bool, PostError>> + 'a {
            PARSEABLE.create_stream_if_not_exists_with(
                name,
                StreamType::UserDefined,
                None,
                vec![],
                TelemetryType::Logs,
                &None,
                move || {
                    asked.set(true);
                    Err(PostError::Invalid(anyhow::anyhow!(
                        "these tags are refused"
                    )))
                },
                vec![],
            )
        }

        let name = new_stream_name("tagsnotasked");
        let asked = std::cell::Cell::new(false);
        let creating = hold_stream_creation(&name, &None).await;
        let late = create_with(&name, &asked);
        tokio::pin!(late);
        assert!(futures::poll!(late.as_mut()).is_pending());
        assert!(
            !asked.get(),
            "asked before it is known who creates the stream"
        );
        PARSEABLE.streams.get_or_create(
            PARSEABLE.options.clone(),
            name.clone(),
            LogStreamMetadata::default(),
            None,
            &None,
        );
        drop(creating);
        assert!(late.await.expect("the stream exists: nothing to refuse"));
        assert!(!asked.get());

        // The request that does create its stream is asked, and a refusal
        // leaves no stream behind
        let name = new_stream_name("tagsasked");
        let asked = std::cell::Cell::new(false);
        let error = create_with(&name, &asked).await.unwrap_err();
        assert!(asked.get());
        assert!(matches!(error, PostError::Invalid(_)), "{error}");
        assert!(!PARSEABLE.streams.contains(&name, &None));
        assert_eq!(stored_tags(&name).await, None);
    }

    /// A creation has written the stream to storage and not yet registered
    /// it. A load of the stream from storage in that interval must wait:
    /// registering what it reads would replace the creation's stream.
    #[tokio::test]
    async fn a_load_from_storage_waits_for_a_creation_in_progress() {
        install_default_test_parseable();
        let name = new_stream_name("coldload");
        let metrics = || vec![LogSourceEntry::new(LogSource::OtelMetrics, HashSet::new())];
        let creating = hold_stream_creation(&name, &None).await;
        PARSEABLE
            .storage
            .get_object_store()
            .create_stream(
                &name,
                ObjectStoreFormat {
                    log_source: metrics(),
                    dataset_tags: vec![DatasetTag::APM],
                    ..Default::default()
                },
                Arc::new(Schema::empty()),
                &None,
            )
            .await
            .unwrap();

        let load = PARSEABLE.create_stream_and_schema_from_storage(&name, &None);
        tokio::pin!(load);
        // Long enough for a load that did not wait to read local storage
        let waited =
            tokio::time::timeout(std::time::Duration::from_millis(500), load.as_mut()).await;
        assert!(waited.is_err(), "the load did not wait for the creation");
        assert!(!PARSEABLE.streams.contains(&name, &None));

        // The creation registers its stream
        PARSEABLE.streams.get_or_create(
            PARSEABLE.options.clone(),
            name.clone(),
            LogStreamMetadata {
                log_source: metrics(),
                dataset_tags: vec![DatasetTag::APM],
                ..Default::default()
            },
            None,
            &None,
        );
        drop(creating);

        assert!(load.await.unwrap());
        let stream = PARSEABLE.get_stream(&name, &None).unwrap();
        assert_eq!(stream.get_dataset_tags(), [DatasetTag::APM]);
        assert_eq!(
            stream.get_log_source()[0].log_source_format,
            LogSource::OtelMetrics
        );
    }

    /// Requests that waited for a load of a stream do not then refresh its
    /// schema one after another under the creation lock: they release it and
    /// refresh together, sharing a fetch like requests for a resident stream.
    #[tokio::test]
    async fn requests_that_waited_for_a_load_share_one_schema_refresh() {
        use crate::storage::{FSConfig, LocalFS};
        // A query node: a resident stream's schema is refreshed from storage
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(LocalFS::new(dir.path().to_owned()));
        let server = Parseable::new(
            Options {
                mode: Mode::Query,
                ..Options::default()
            },
            #[cfg(feature = "kafka")]
            KafkaConfig::parse_from(["test"]),
            Arc::new(FSConfig {
                root: dir.path().to_owned(),
            }),
            Arc::new(ObjectStoreMetastore {
                storage: storage.clone(),
            }),
            storage.clone(),
        );
        let name = new_stream_name("sharedrefresh");
        storage
            .put_object(
                &relative_path::RelativePathBuf::from(format!(
                    "{name}/.stream/.ingestor.other.schema"
                )),
                crate::storage::object_storage::to_bytes(&Schema::empty()),
                &None,
            )
            .await
            .unwrap();

        // The first request of a burst is loading the stream; the rest wait
        const WAITING: usize = 20;
        let loading = hold_stream_creation(&name, &None).await;
        let mut waiting: Vec<_> = (0..WAITING)
            .map(|_| Box::pin(server.create_stream_and_schema_from_storage(&name, &None)))
            .collect();
        for request in &mut waiting {
            assert!(futures::poll!(request.as_mut()).is_pending());
        }

        // The load registers the stream and finishes
        let stream = server.streams.get_or_create(
            server.options.clone(),
            name.clone(),
            LogStreamMetadata::default(),
            None,
            &None,
        );
        drop(loading);

        for refreshed in futures::future::join_all(waiting).await {
            assert!(refreshed.unwrap());
        }
        // One fetch for the requests that were waiting when it started, and
        // at most one more for any that asked while it ran. Refreshing in
        // turn under the lock made it one fetch each.
        let fetches = stream.schema_refresh.fetches();
        assert!(
            (1..=2).contains(&fetches),
            "{fetches} schema fetches for {WAITING} waiting requests"
        );
    }

    #[tokio::test]
    async fn requests_creating_one_stream_at_once_agree_on_its_tags() {
        install_default_test_parseable();
        let name = new_stream_name("createdtogether");

        let (first, second) = tokio::join!(
            create_if_missing(&name, DatasetTag::APM),
            create_if_missing(&name, DatasetTag::ServiceMap),
        );

        // One created it, the other found it
        assert_ne!(first.unwrap(), second.unwrap());
        let in_memory = PARSEABLE
            .get_stream(&name, &None)
            .unwrap()
            .get_dataset_tags();
        assert_eq!(in_memory.len(), 1);
        assert_eq!(stored_tags(&name).await, Some(in_memory));
    }

    #[tokio::test]
    async fn resident_all_reload_never_touches_storage() {
        use crate::storage::{FSConfig, LocalFS};
        let dir = tempfile::tempdir().unwrap();
        // Any metadata request would fail: the backing directory is absent.
        let root = dir.path().join("absent-storage");
        let storage = Arc::new(LocalFS::new(root.clone()));
        let server = Parseable::new(
            Options::default(),
            #[cfg(feature = "kafka")]
            KafkaConfig::parse_from(["test"]),
            Arc::new(FSConfig { root: root.clone() }),
            Arc::new(ObjectStoreMetastore {
                storage: storage.clone(),
            }),
            storage,
        );
        let stream = server.get_or_create_stream("logs", &None);
        assert!(
            server
                .create_stream_and_schema_from_storage("logs", &None)
                .await
                .unwrap()
        );
        assert!(Arc::ptr_eq(
            &stream,
            &server.get_stream("logs", &None).unwrap()
        ));
        assert!(!root.exists());
    }

    #[tokio::test]
    async fn resident_query_reload_learns_remote_fields() {
        use crate::storage::{FSConfig, LocalFS};
        use arrow_schema::DataType;
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(LocalFS::new(dir.path().to_owned()));
        let options = Options {
            mode: Mode::Query,
            ..Options::default()
        };
        let server = Parseable::new(
            options,
            #[cfg(feature = "kafka")]
            KafkaConfig::parse_from(["test"]),
            Arc::new(FSConfig {
                root: dir.path().to_owned(),
            }),
            Arc::new(ObjectStoreMetastore {
                storage: storage.clone(),
            }),
            storage.clone(),
        );
        let stream = server.get_or_create_stream("logs", &None);
        let remote_path =
            relative_path::RelativePathBuf::from("logs/.stream/.ingestor.other.schema");
        storage
            .put_object(
                &remote_path,
                crate::storage::object_storage::to_bytes(&Schema::empty()),
                &None,
            )
            .await
            .unwrap();
        server
            .create_stream_and_schema_from_storage("logs", &None)
            .await
            .unwrap();
        let remote = Schema::new(vec![Field::new(
            "added_on_other_node",
            DataType::Utf8,
            true,
        )]);
        storage
            .put_object(
                &remote_path,
                crate::storage::object_storage::to_bytes(&remote),
                &None,
            )
            .await
            .unwrap();
        server
            .create_stream_and_schema_from_storage("logs", &None)
            .await
            .unwrap();
        assert_eq!(stream.get_schema().as_ref(), &remote);
        // No stream metadata file was needed for either resident refresh.
        assert!(!storage.stream_exists("logs", &None).await.unwrap());
    }

    #[test]
    fn telemetry_type_inferred_for_otel_metrics_when_unset() {
        let resolved =
            resolve_telemetry_type(&LogSource::OtelMetrics, TelemetryType::Logs, false).unwrap();
        assert_eq!(resolved, TelemetryType::Metrics);
    }

    #[test]
    fn telemetry_type_inferred_for_otel_traces_when_unset() {
        let resolved =
            resolve_telemetry_type(&LogSource::OtelTraces, TelemetryType::Logs, false).unwrap();
        assert_eq!(resolved, TelemetryType::Traces);
    }

    #[test]
    fn telemetry_type_inferred_for_otel_logs_when_unset() {
        let resolved =
            resolve_telemetry_type(&LogSource::OtelLogs, TelemetryType::Logs, false).unwrap();
        assert_eq!(resolved, TelemetryType::Logs);
    }

    #[test]
    fn telemetry_type_overridden_for_otel_when_set_to_matching_value() {
        // Explicit telemetry_type matching the OTel log source is accepted.
        let resolved =
            resolve_telemetry_type(&LogSource::OtelMetrics, TelemetryType::Metrics, true).unwrap();
        assert_eq!(resolved, TelemetryType::Metrics);
    }

    #[test]
    fn telemetry_type_mismatch_with_otel_returns_error() {
        // otel-metrics + telemetry=logs is a contradiction -> 400.
        let err =
            resolve_telemetry_type(&LogSource::OtelMetrics, TelemetryType::Logs, true).unwrap_err();
        match err {
            StreamError::Custom { msg, status } => {
                assert_eq!(status, StatusCode::BAD_REQUEST);
                assert!(msg.contains("otel-metrics"));
                assert!(msg.contains("metrics"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn telemetry_type_mismatch_otel_traces_vs_metrics() {
        let err = resolve_telemetry_type(&LogSource::OtelTraces, TelemetryType::Metrics, true)
            .unwrap_err();
        assert!(matches!(err, StreamError::Custom { .. }));
    }

    #[test]
    fn telemetry_type_passthrough_for_non_otel_log_source() {
        // For non-otel sources we keep whatever the user supplied (or the default).
        for source in [
            LogSource::Json,
            LogSource::Kinesis,
            LogSource::Custom("syslog".into()),
        ] {
            let resolved = resolve_telemetry_type(&source, TelemetryType::Events, true).unwrap();
            assert_eq!(resolved, TelemetryType::Events);
            let resolved = resolve_telemetry_type(&source, TelemetryType::Logs, false).unwrap();
            assert_eq!(resolved, TelemetryType::Logs);
        }
    }

    #[tokio::test]
    async fn add_update_log_source_fast_path_skips_write_lock_and_persistence() {
        use crate::storage::{FSConfig, LocalFS};

        let dir = tempfile::tempdir().unwrap();
        // Absent backing directory: any persistence attempt would fail or create it.
        let root = dir.path().join("absent-storage");
        let storage = Arc::new(LocalFS::new(root.clone()));
        let server = Parseable::new(
            Options::default(),
            #[cfg(feature = "kafka")]
            KafkaConfig::parse_from(["test"]),
            Arc::new(FSConfig { root: root.clone() }),
            Arc::new(ObjectStoreMetastore {
                storage: storage.clone(),
            }),
            storage,
        );

        let name = new_stream_name("logsourcefast");
        let initial_sources = vec![
            LogSourceEntry::new(LogSource::Json, HashSet::new()),
            LogSourceEntry::new(
                LogSource::Custom("syslog".into()),
                HashSet::from(["host".to_string(), "msg".to_string()]),
            ),
        ];
        let stream = server.streams.get_or_create(
            server.options.clone(),
            name.clone(),
            LogStreamMetadata {
                log_source: initial_sources.clone(),
                ..Default::default()
            },
            None,
            &None,
        );

        // Hold a read lock while polling the fast path: any attempt to take a
        // write lock would deadlock here.
        {
            let _read_guard = stream.metadata.read().unwrap();

            // Matching format with empty fields -> immediate Ok(())
            let fut = server.add_update_log_source_on_stream(
                &stream,
                LogSourceEntry::new(LogSource::Json, HashSet::new()),
                &None,
            );
            tokio::pin!(fut);
            assert!(matches!(
                futures::poll!(fut),
                std::task::Poll::Ready(Ok(()))
            ));

            // Matching format with a subset of existing fields -> immediate Ok(())
            let fut = server.add_update_log_source_on_stream(
                &stream,
                LogSourceEntry::new(
                    LogSource::Custom("syslog".into()),
                    HashSet::from(["host".to_string()]),
                ),
                &None,
            );
            tokio::pin!(fut);
            assert!(matches!(
                futures::poll!(fut),
                std::task::Poll::Ready(Ok(()))
            ));

            // Matching format with all existing fields -> immediate Ok(())
            let fut = server.add_update_log_source_on_stream(
                &stream,
                LogSourceEntry::new(
                    LogSource::Custom("syslog".into()),
                    HashSet::from(["host".to_string(), "msg".to_string()]),
                ),
                &None,
            );
            tokio::pin!(fut);
            assert!(matches!(
                futures::poll!(fut),
                std::task::Poll::Ready(Ok(()))
            ));
        }

        // Also exercise the by-name wrapper on the fast path.
        server
            .add_update_log_source(
                &name,
                LogSourceEntry::new(LogSource::Json, HashSet::new()),
                &None,
            )
            .await
            .unwrap();

        assert_eq!(stream.get_log_source(), initial_sources);
        assert!(
            !root.exists(),
            "unchanged log source must never touch storage"
        );
    }

    #[tokio::test]
    async fn add_update_log_source_updates_and_persists_new_format_and_fields() {
        install_default_test_parseable();
        let storage = PARSEABLE.storage.get_object_store();

        for tenant in [None, Some("tenant1".to_string())] {
            let name = new_stream_name("logsourcepersist");
            let initial = vec![LogSourceEntry::new(LogSource::Json, HashSet::new())];
            storage
                .create_stream(
                    &name,
                    ObjectStoreFormat {
                        log_source: initial.clone(),
                        ..Default::default()
                    },
                    Arc::new(Schema::empty()),
                    &tenant,
                )
                .await
                .unwrap();
            let stream = PARSEABLE.streams.get_or_create(
                PARSEABLE.options.clone(),
                name.clone(),
                LogStreamMetadata {
                    log_source: initial,
                    ..Default::default()
                },
                None,
                &tenant,
            );

            // Adding a new log source format updates memory and persists.
            PARSEABLE
                .add_update_log_source_on_stream(
                    &stream,
                    LogSourceEntry::new(
                        LogSource::Custom("syslog".into()),
                        HashSet::from(["host".to_string()]),
                    ),
                    &tenant,
                )
                .await
                .unwrap();

            let expected_after_format = vec![
                LogSourceEntry::new(LogSource::Json, HashSet::new()),
                LogSourceEntry::new(
                    LogSource::Custom("syslog".into()),
                    HashSet::from(["host".to_string()]),
                ),
            ];
            assert_eq!(stream.get_log_source(), expected_after_format);
            let stored: ObjectStoreFormat = serde_json::from_slice(
                &PARSEABLE
                    .metastore
                    .get_stream_json(&name, false, &tenant, false)
                    .await
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(stored.log_source, expected_after_format);

            // Adding a new field to an existing format updates memory and persists.
            PARSEABLE
                .add_update_log_source_on_stream(
                    &stream,
                    LogSourceEntry::new(
                        LogSource::Custom("syslog".into()),
                        HashSet::from(["host".to_string(), "severity".to_string()]),
                    ),
                    &tenant,
                )
                .await
                .unwrap();

            let expected_after_field = vec![
                LogSourceEntry::new(LogSource::Json, HashSet::new()),
                LogSourceEntry::new(
                    LogSource::Custom("syslog".into()),
                    HashSet::from(["host".to_string(), "severity".to_string()]),
                ),
            ];
            assert_eq!(stream.get_log_source(), expected_after_field);
            let stored: ObjectStoreFormat = serde_json::from_slice(
                &PARSEABLE
                    .metastore
                    .get_stream_json(&name, false, &tenant, false)
                    .await
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(stored.log_source, expected_after_field);

            // Re-sending the same fields now hits the fast path cleanly.
            PARSEABLE
                .add_update_log_source(
                    &name,
                    LogSourceEntry::new(
                        LogSource::Custom("syslog".into()),
                        HashSet::from(["severity".to_string()]),
                    ),
                    &tenant,
                )
                .await
                .unwrap();
            assert_eq!(stream.get_log_source(), expected_after_field);

            PARSEABLE.streams.delete(&name, &tenant);
        }
    }

    #[tokio::test]
    async fn ensure_stream_with_returns_stream_ref_and_existed_flag() {
        install_default_test_parseable();
        let name = new_stream_name("ensurestream");

        let (created_stream, existed) = PARSEABLE
            .ensure_stream_with(
                &name,
                StreamType::UserDefined,
                None,
                vec![LogSourceEntry::new(LogSource::Json, HashSet::new())],
                TelemetryType::Logs,
                &None,
                || Ok(vec![]),
                vec![],
            )
            .await
            .unwrap();
        assert!(!existed);

        let (existing_stream, existed) = PARSEABLE
            .ensure_stream_with(
                &name,
                StreamType::UserDefined,
                None,
                vec![LogSourceEntry::new(LogSource::Json, HashSet::new())],
                TelemetryType::Logs,
                &None,
                || Err(PostError::Invalid(anyhow::anyhow!("must not be called"))),
                vec![],
            )
            .await
            .unwrap();
        assert!(existed);
        assert!(Arc::ptr_eq(&created_stream, &existing_stream));
    }

    #[tokio::test]
    async fn delete_tenant_fences_writers_removes_staging_and_clears_alert_and_target_caches() {
        install_default_test_parseable();
        crate::rbac::map::USERS
            .get_or_init(|| parking_lot::RwLock::new(crate::rbac::map::Users::default()));
        crate::rbac::map::SESSIONS
            .get_or_init(|| parking_lot::RwLock::new(crate::rbac::map::Sessions::default()));
        crate::rbac::map::USER_GROUPS
            .get_or_init(|| parking_lot::RwLock::new(crate::rbac::map::UserGroups::default()));
        crate::rbac::map::ROLES
            .get_or_init(|| parking_lot::RwLock::new(crate::rbac::map::Roles::default()));

        let tenant_id = format!(
            "tenant-del-{}",
            ulid::Ulid::new().to_string().to_lowercase()
        );
        let tenant_opt = Some(tenant_id.clone());

        // Populate tenant stream + staged file on disk + in-flight cloned StreamRef.
        let stream = PARSEABLE.get_or_create_stream("events", &tenant_opt);
        std::fs::create_dir_all(&stream.data_path).unwrap();
        let staged_file = stream.data_path.join("2026-01-01-00-00.arrows");
        std::fs::write(&staged_file, b"stale-staged-rows").unwrap();
        assert!(staged_file.exists());

        // Populate tenant target and outbound policy caches.
        let target_id = ulid::Ulid::new();
        let target: crate::alerts::target::Target = serde_json::from_value(serde_json::json!({
            "id": target_id,
            "name": "hook",
            "type": "slack",
            "endpoint": "https://hooks.slack.com/services/T0/B0/XX",
            "tenant": tenant_id,
        }))
        .unwrap();
        {
            let mut target_map = crate::alerts::target::TARGETS.target_configs.write().await;
            target_map
                .entry(tenant_id.clone())
                .or_default()
                .insert(target_id, target);
        }
        {
            let mut policies = crate::alerts::outbound_http_policy::ALERT_TARGET_POLICY
                .write()
                .await;
            policies.insert(
                tenant_id.clone(),
                crate::alerts::outbound_http_policy::AlertTargetPolicyConfig::default(),
            );
        }

        // Delete the tenant.
        PARSEABLE.delete_tenant(&tenant_id).await.unwrap();

        // 1. Cloned in-flight stream writer is fenced and rejects further writes/schema staging.
        assert!(stream.is_deleted());
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "msg",
            arrow_schema::DataType::Utf8,
            true,
        )]));
        let batch = arrow::record_batch::RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow::array::StringArray::from(vec!["late"]))],
        )
        .unwrap();
        assert!(matches!(
            stream.push(
                "k",
                &batch,
                chrono::Utc::now().naive_utc(),
                &HashMap::new(),
                StreamType::UserDefined,
            ),
            Err(crate::parseable::staging::StagingError::StreamNotFound(_))
        ));
        assert!(matches!(
            stream.stage_schema_file(schema.as_ref().clone()),
            Err(crate::parseable::staging::StagingError::StreamNotFound(_))
        ));

        // 2. `<local_staging>/<tenant>/` was completely deleted and NOT recreated by fenced writes.
        let tenant_staging_dir = PARSEABLE.options.staging_dir().join(&tenant_id);
        assert!(
            !tenant_staging_dir.exists(),
            "tenant staging dir must be removed and remain absent after fenced write attempts"
        );

        // 3. Target and outbound policy caches for the deleted tenant are torn down.
        assert!(
            crate::alerts::target::TARGETS
                .list(&tenant_opt)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            !crate::alerts::outbound_http_policy::ALERT_TARGET_POLICY
                .read()
                .await
                .contains_key(&tenant_id)
        );
    }
}

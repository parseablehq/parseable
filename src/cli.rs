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

use clap::{Parser, value_parser};
use std::{env, fs, ops::Mul, path::PathBuf};

use url::Url;

#[cfg(feature = "kafka")]
use crate::connectors::kafka::config::KafkaConfig;

use crate::{
    oidc::{self, OpenidConfig},
    option::{Compression, Mode, UiRoot, validation},
    storage::{AzureBlobConfig, FSConfig, GcsConfig, S3Config},
};

/// Default username and password for Parseable server, used by default for local mode.
/// NOTE: obviously not recommended for production
pub const DEFAULT_USERNAME: &str = "admin";
pub const DEFAULT_PASSWORD: &str = "admin";

pub const DATASET_FIELD_COUNT_LIMIT: usize = 1000;
pub const DEFAULT_MAX_FLATTEN_ROWS_PER_EVENT: usize = 1000;
pub const DEFAULT_MAX_FLATTEN_ROWS_PER_REQUEST: usize = 10_000;
pub const DEFAULT_MAX_FLATTEN_BYTES_PER_REQUEST: usize = 64 * 1024 * 1024;
// The upload default equals the number of uploads a single stream ran at once
// before these caps existed, so one stream syncs as it did then. The stream default
// lets a 100-stream sync wave through without queueing
pub const DEFAULT_MAX_CONCURRENT_OBJECT_STORE_UPLOADS: usize = 32;
pub const DEFAULT_MAX_CONCURRENT_STREAM_SYNCS: usize = 32;
const DEFAULT_PARQUET_METADATA_CACHE_SIZE: usize = 50 * 1024 * 1024; // 50 MB
pub const DEFAULT_PARQUET_ROW_GROUP_BYTES: usize = 128 * 1024 * 1024; // 128 MiB
#[derive(Parser)]
#[command(
    name = "parseable",
    bin_name = "parseable",
    about = "The open source observability data lake",
    long_about = r#"
Open source observability data lake — logs, metrics, and traces in a single binary.

Usage:
parseable [command] [options..]


Help:
parseable [command] --help

"#,
    arg_required_else_help = true,
    color = clap::ColorChoice::Always,
    version = env!("CARGO_PKG_VERSION"),
    propagate_version = true,
    next_line_help = false,
    help_template = r#"

{about}. Join the community at https://logg.ing/community.

Version: v{version}

{all-args}
        "#,
    subcommand_required = true,
)]
pub struct Cli {
    #[command(subcommand)]
    pub storage: StorageOptions,
}

#[derive(Parser)]
pub enum StorageOptions {
    #[command(name = "local-store")]
    Local(LocalStoreArgs),

    #[command(name = "s3-store")]
    S3(S3StoreArgs),

    #[command(name = "blob-store")]
    Blob(BlobStoreArgs),

    #[command(name = "gcs-store")]
    Gcs(GcsStoreArgs),
}

#[derive(Parser)]
pub struct LocalStoreArgs {
    #[command(flatten)]
    pub options: Options,
    #[command(flatten)]
    pub storage: FSConfig,
    #[cfg(feature = "kafka")]
    #[command(flatten)]
    pub kafka: KafkaConfig,
}

#[derive(Parser)]
pub struct S3StoreArgs {
    #[command(flatten)]
    pub options: Options,
    #[command(flatten)]
    pub storage: S3Config,
    #[cfg(feature = "kafka")]
    #[command(flatten)]
    pub kafka: KafkaConfig,
}

#[derive(Parser)]
pub struct BlobStoreArgs {
    #[command(flatten)]
    pub options: Options,
    #[command(flatten)]
    pub storage: AzureBlobConfig,
    #[cfg(feature = "kafka")]
    #[command(flatten)]
    pub kafka: KafkaConfig,
}

#[derive(Parser)]
pub struct GcsStoreArgs {
    #[command(flatten)]
    pub options: Options,
    #[command(flatten)]
    pub storage: GcsConfig,
    #[cfg(feature = "kafka")]
    #[command(flatten)]
    pub kafka: KafkaConfig,
}

#[derive(Parser, Debug, Default)]
pub struct Options {
    #[command(flatten)]
    pub migration: crate::metastore::metastores::migration::MigrationOptions,
    #[command(flatten)]
    pub postgres: crate::metastore::metastores::postgres_metastore::PostgresOptions,

    // Authentication
    #[arg(long, env = "P_USERNAME", help = "Admin username to be set for this Parseable server", default_value = DEFAULT_USERNAME)]
    pub username: String,

    #[arg(long, env = "P_PASSWORD", help = "Admin password to be set for this Parseable server", default_value = DEFAULT_PASSWORD)]
    pub password: String,

    #[arg(long, env = "P_DASHBOARD_AGENT_WRITES", default_value = "false", action = clap::ArgAction::Set,
        help = "Allow authenticated dashboard mutation tools through the external tool API; dashboard RBAC and ownership still apply")]
    pub dashboard_agent_writes: bool,

    // Server configuration
    #[arg(
        long,
        env = "P_ADDR",
        default_value = "0.0.0.0:8000",
        value_parser = validation::socket_addr,
        help = "Address and port for Parseable HTTP(s) server"
    )]
    pub address: String,

    // Origins to allow for cors
    #[arg(
        long,
        env = "P_ALLOW_ORIGINS",
        required = false,
        value_delimiter = ',',
        value_parser = validation::url,
        help = "Comma separated URLs to allow as origins"
    )]
    pub allow_origins: Vec<Url>,

    // Retained to reject an obsolete classic override with an actionable error.
    #[arg(
        long,
        env = "P_UI_ROOT",
        value_parser = validation::ui_root,
        help = "UI served at /: native (default). The classic UI has been removed"
    )]
    pub ui_root: Option<UiRoot>,

    // Actix request timeout in seconds
    #[arg(
        long,
        env = "P_ACTIX_REQUEST_TIMEOUT",
        default_value = "5",
        help = "Client request timeout"
    )]
    pub request_timeout: u64,

    // Actix keep alive in seconds
    #[arg(
        long,
        env = "P_ACTIX_KEEP_ALIVE",
        default_value = "5",
        help = "Server keep-alive"
    )]
    pub keep_alive: u64,

    // Actix num workers
    #[arg(
        long,
        env = "P_ACTIX_NUM_WORKERS",
        default_value_t = num_cpus::get() as u64,
        value_parser = value_parser!(u64).range(1..),
        help = "Number of workers for actix-web"
    )]
    pub num_workers: u64,

    // Actix connections backlog
    #[arg(
        long,
        env = "P_ACTIX_BACKLOG",
        default_value = "2048",
        help = "Maximum number of pending connections"
    )]
    pub connection_backlog: u32,

    // Actix max connections
    #[arg(
        long,
        env = "P_ACTIX_MAX_CONNECTIONS",
        default_value = "25000",
        help = "Per-worker maximum number of concurrent connections"
    )]
    pub max_connections: usize,

    // SQL timeout in seconds
    #[arg(
        long,
        env = "P_SQL_TIMEOUT",
        default_value = "300",
        value_parser = value_parser!(u64).range(5..),
        help = "SQL execution timeout"
    )]
    pub sql_timeout: u64,

    // DataFusion target partitions
    #[arg(
        long,
        env = "P_DATAFUSION_TARGET_PARTITIONS",
        default_value_t = num_cpus::get().mul(4).max(1) as u64,
        value_parser = value_parser!(u64).range(1..),
        help = "Number of partitions for DF to split execution into"
    )]
    pub target_partitions: u64,

    // DataFusion bloom filter position
    // defaults to true, which means `BloomFilterPosition::AfterRowGroup`
    #[arg(
        long,
        env = "P_DATAFUSION_BLOOM_FILTER_DEFAULT_POSITION",
        default_value_t = true,
        help = "DataFusion bloom filter position"
    )]
    pub bloom_filter_default_position: bool,

    #[arg(
        long = "origin",
        env = "P_ORIGIN_URI",
        value_parser = validation::url,
        help = "Parseable server global domain address"
    )]
    pub domain_address: Option<Url>,

    #[arg(
        long,
        env = "P_MULTI_TENANCY",
        default_value = "false",
        help = "Mode of parseable instance"
    )]
    pub multi_tenancy: bool,

    #[arg(
        long,
        env = "P_MODE",
        default_value = "all",
        value_parser = validation::mode,
        help = "Mode of operation"
    )]
    pub mode: Mode,

    #[arg(
        long,
        env = "P_CORS",
        default_value = "true",
        help = "Enable/Disable CORS, default disabled"
    )]
    pub cors: bool,

    #[arg(
        long,
        env = "P_CHECK_UPDATE",
        default_value = "true",
        help = "Enable/Disable checking for new Parseable release"
    )]
    pub check_update: bool,

    #[arg(
        long,
        env = "P_SEND_ANONYMOUS_USAGE_DATA",
        default_value = "true",
        help = "Enable/Disable anonymous telemetry data collection"
    )]
    pub send_analytics: bool,

    #[arg(
        long,
        env = "P_MASK_PII",
        default_value = "false",
        help = "mask PII data when sending to Prism"
    )]
    pub mask_pii: bool,

    #[arg(
        long,
        env = "P_METRICS_ENDPOINT_AUTH",
        default_value = "true",
        help = "Enable/Disable authentication for /v1/metrics endpoint"
    )]
    pub metrics_endpoint_auth: bool,

    #[arg(
        long,
        env = "P_OTEL_FLATTEN_EXEMPLARS",
        default_value = "false",
        help = "Use the legacy flat per-exemplar columns (exemplar_time_unix_nano, exemplar_span_id, exemplar_trace_id, exemplar_value) for OTEL metrics. These columns keep only the last exemplar of each data point. When false (default), all exemplars are stored under a single nested `exemplars` array column."
    )]
    pub otel_flatten_exemplars: bool,

    #[arg(
        long,
        env = "P_PROMQL_MAX_INGEST_DELAY",
        value_parser = clap::value_parser!(u64).range(0..=44640),
        default_value = "60",
        help = "Max minutes between an OTLP metric sample's timestamp and its ingestion that PromQL still finds on datasets without time_unix_nano partitioning; it also covers producer clock skew. 0 scans the dataset's full lifetime."
    )]
    pub promql_max_ingest_delay: u64,

    // TLS/Security
    #[arg(
        long,
        env = "P_TLS_CERT_PATH",
        value_parser = validation::file_path,
        help = "Local path on this device where certificate file is located. Required to enable TLS"
    )]
    pub tls_cert_path: Option<PathBuf>,

    #[arg(
        long,
        env = "P_TLS_KEY_PATH",
        value_parser = validation::file_path,
        help = "Local path on this device where private key file is located. Required to enable TLS"
    )]
    pub tls_key_path: Option<PathBuf>,

    #[arg(
        long,
        env = "P_TRUSTED_CA_CERTS_DIR",
        value_parser = validation::canonicalize_path,
        help = "Local path on this device where all trusted certificates are located"
    )]
    pub trusted_ca_certs_path: Option<PathBuf>,

    /// Allows invalid TLS certificates for intra-cluster communication.
    /// This is needed when nodes connect to each other via IP addresses
    /// which don't match the domain names in their certificates.
    /// SECURITY NOTE: Only enable this for trusted internal networks.
    #[arg(
        long,
        env = "P_TLS_SKIP_VERIFY",
        value_name = "bool",
        default_value = "false"
    )]
    pub tls_skip_verify: bool,

    // Storage configuration
    #[arg(
        long,
        env = "P_STAGING_DIR",
        default_value = "./staging",
        value_parser = validation::canonicalize_path,
        help = "Local path on this device to be used as landing point for incoming events"
    )]
    pub local_staging_path: PathBuf,

    #[arg(
        long = "hot-tier-path",
        env = "P_HOT_TIER_DIR",
        value_parser = validation::canonicalize_path,
        help = "Local path on this device to be used for hot tier data"
    )]
    pub hot_tier_storage_path: Option<PathBuf>,

    #[arg(
        long = "hot-tier-download-chunk-size",
        env = "P_HOT_TIER_DOWNLOAD_CHUNK_SIZE",
        value_parser = clap::value_parser!(u64).range(5242880..),
        default_value = "8388608",
        help = "Chunk size in bytes for parallel hot tier downloads (default 8 MiB)"
    )]
    pub hot_tier_download_chunk_size: u64,

    #[arg(
        long = "hot-tier-download-concurrency",
        env = "P_HOT_TIER_DOWNLOAD_CONCURRENCY",
        value_parser = clap::value_parser!(u64).range(1..),
        default_value = "16",
        help = "Number of concurrent range requests per hot tier download"
    )]
    pub hot_tier_download_concurrency: u64,

    #[arg(
        long = "hot-tier-files-per-stream-concurrency",
        env = "P_HOT_TIER_FILES_PER_STREAM_CONCURRENCY",
        value_parser = clap::value_parser!(u32).range(1..),
        default_value = "4",
        help = "Number of concurrent parquet file downloads per stream during hot tier sync"
    )]
    pub hot_tier_files_per_stream_concurrency: u32,

    #[arg(
        long = "hot-tier-latest-minutes",
        env = "P_HOT_TIER_LATEST_MINUTES",
        value_parser = clap::value_parser!(u64).range(1..),
        default_value = "10",
        help = "Files whose timestamp is within the last N minutes are 'latest'"
    )]
    pub hot_tier_latest_minutes: u64,

    //TODO: remove this when smart cache is implemented
    #[arg(
        long = "index-storage-path",
        env = "P_INDEX_DIR",
        value_parser = validation::canonicalize_path,
        help = "Local path on this indexer used for indexing"
    )]
    pub index_storage_path: Option<PathBuf>,

    #[arg(
        long,
        env = "P_MAX_DISK_USAGE_PERCENT",
        default_value = "80.0",
        value_parser = validation::validate_disk_usage,
        help = "Maximum allowed disk usage in percentage e.g 90.0 for 90%"
    )]
    pub max_disk_usage: f64,

    // Service ports
    #[arg(
        long,
        env = "P_GRPC_PORT",
        default_value = "8001",
        help = "Port for gRPC server"
    )]
    pub grpc_port: u16,

    #[arg(
        long,
        env = "P_FLIGHT_PORT",
        default_value = "8002",
        help = "Port for Arrow Flight Querying Engine"
    )]
    pub flight_port: u16,

    #[arg(
        long,
        env = "P_QUERY_GRPC_PORT",
        default_value = "8003",
        help = "Port for query gRPC server"
    )]
    pub query_grpc_port: u16,

    // Performance settings
    #[arg(
        long,
        long = "livetail-capacity",
        env = "P_LIVETAIL_CAPACITY",
        default_value = "1000",
        help = "Number of rows in livetail channel"
    )]
    pub livetail_channel_capacity: usize,

    #[arg(
        long,
        long = "query-mempool-size",
        env = "P_QUERY_MEMORY_LIMIT",
        help = "Set a fixed memory limit for query in Bytes"
    )]
    pub query_memory_pool_size: Option<usize>,

    #[arg(
        long,
        env = "P_MEMORY_STAGING_MAX_BYTES",
        help = "Maximum bytes of Arrow batches cached in memory across all streams to serve queries of staged (not yet converted) rows. Rows over the budget are read from their staging files instead. 0 disables the cache, auto/empty uses the smaller of 10% of effective RAM and 512 MiB"
    )]
    pub memory_staging_max_bytes:
        Option<crate::parseable::staging::memory_budget::MemoryStagingBudget>,

    #[arg(
        long,
        env = "P_PARQUET_METADATA_CACHE_SIZE",
        default_value_t = DEFAULT_PARQUET_METADATA_CACHE_SIZE,
        help = "Maximum size in bytes of the DataFusion Parquet metadata cache"
    )]
    pub parquet_metadata_cache_size: usize,

    #[arg(long, help = "Validate and cache small remote Parquet bodies", env = "P_SMALL_FILE_CACHE_ENABLED", default_value = "true", action = clap::ArgAction::Set)]
    pub small_file_cache_enabled: bool,

    #[arg(
        long,
        help = "Serve cached small Parquet bodies without If-None-Match revalidation. Data files are write-once, so this saves one object-store round trip per cached file; leave false if Parquet objects can be overwritten in place",
        env = "P_SMALL_FILE_CACHE_TRUST_IMMUTABLE",
        default_value = "false",
        action = clap::ArgAction::Set
    )]
    pub small_file_cache_trust_immutable: bool,

    #[arg(
        long,
        help = "Maximum resident small-file body bytes (zero disables caching)",
        env = "P_SMALL_FILE_CACHE_SIZE",
        default_value = "67108864"
    )]
    pub small_file_cache_size: usize,

    // reduced the max row group size from 1048576
    // smaller row groups help in faster query performance in multi threaded query
    #[arg(
        long,
        env = "P_PARQUET_ROW_GROUP_SIZE",
        default_value = "262144",
        help = "Number of rows in a row group"
    )]
    pub row_group_size: usize,

    #[arg(
        long,
        env = "P_PARQUET_ROW_GROUP_BYTES",
        default_value_t = DEFAULT_PARQUET_ROW_GROUP_BYTES,
        help = "Maximum encoded size in bytes of a Parquet row group (0 disables the byte cap)"
    )]
    pub row_group_bytes: usize,

    /// Top-level scalar columns only; names are trimmed, and absent columns and metrics
    /// streams are ignored.
    #[arg(
        long,
        env = "P_PARQUET_BLOOM_FILTER_COLUMNS",
        value_delimiter = ',',
        help = "Opt-in Parquet bloom filters for comma-separated top-level log/trace columns; unset disables (1% target false positives)"
    )]
    pub parquet_bloom_filter_columns: Vec<String>,

    #[arg(
        long,
        env = "P_PARQUET_BLOOM_FILTER_POSITION",
        default_value = "after-row-group",
        value_parser = ["after-row-group", "end"],
        help = "Position of opt-in log/trace bloom filters. 'end' keeps every row group's filters in memory until the file is closed. Does not affect metrics filters"
    )]
    pub parquet_bloom_filter_position: String,

    // Opt-in physical clustering of log rows inside each Parquet row group.
    // Unset (the default) keeps the existing writer behaviour.
    #[arg(
        long,
        env = "P_LOG_SEVERITY_CLUSTER_COLUMN",
        value_parser = validation::cluster_column,
        help = "Comma-separated clustering choices for Parquet row groups (maximum 16). The first supported choice present is used. Join columns with + for composite clustering, e.g. level+app. Unset disables clustering."
    )]
    pub log_severity_cluster_column: Option<String>,

    #[arg(
        long,
        env = "P_EXECUTION_BATCH_SIZE",
        default_value = "20000",
        help = "batch size for query execution"
    )]
    pub execution_batch_size: usize,

    #[arg(
        long,
        env = "P_LATEST_N_PREFILTER",
        default_value = "false",
        action = clap::ArgAction::Set,
        help = "Preflight wide descending time-column LIMIT queries in standalone mode"
    )]
    pub latest_n_prefilter: bool,

    #[arg(
        long = "compression-algo",
        env = "P_PARQUET_COMPRESSION_ALGO",
        default_value = "zstd",
        value_parser = validation::compression,
        help = "Parquet compression algorithm"
    )]
    pub parquet_compression: Compression,

    // Resource monitoring
    #[arg(
        long,
        env = "P_RESOURCE_CHECK_INTERVAL",
        default_value = "5",
        value_parser = validation::validate_seconds,
        help = "Resource monitoring check interval in seconds"
    )]
    pub resource_check_interval: u64,

    #[arg(
        long,
        env = "P_REJECTION_DURATION",
        default_value = "30",
        value_parser = validation::validate_seconds,
        help = "Post threshold breach, reject requests for"
    )]
    pub rejection_duration: u64,

    #[arg(
        long,
        env = "P_MEMORY_SOFT_THRESHOLD",
        default_value = "75.0",
        value_parser = validation::validate_percentage,
        help = "Soft memory utilization threshold percentage (0.0-100.0) that triggers cache trimming, eviction hooks, and jemalloc arena purging"
    )]
    pub memory_soft_threshold: f32,

    #[arg(
        long,
        env = "P_MEMORY_THRESHOLD",
        default_value = "85.0",
        value_parser = validation::validate_percentage,
        help = "Hard memory utilization threshold percentage (0.0-100.0) for ingest backpressure"
    )]
    pub memory_utilization_threshold: f32,

    #[arg(
        long,
        env = "P_RESOURCE_CHECK_ENABLED",
        default_value = "true",
        num_args = 0..=1,
        default_missing_value = "true",
        action = clap::ArgAction::Set,
        help = "Flag to enable resource check"
    )]
    pub resource_check_enabled: bool,

    #[arg(
        long,
        env = "P_INGESTOR_ENDPOINT",
        default_value = "",
        help = "URL to connect to this specific ingestor. Default is the address of the server"
    )]
    pub ingestor_endpoint: String,

    #[arg(
        long,
        env = "P_INDEXER_ENDPOINT",
        default_value = "",
        help = "URL to connect to this specific indexer. Default is the address of the server"
    )]
    pub indexer_endpoint: String,

    #[arg(
        long,
        env = "P_QUERIER_ENDPOINT",
        default_value = "",
        help = "URL to connect to this specific querier. Default is the address of the server"
    )]
    pub querier_endpoint: String,

    #[arg(
        long,
        env = "P_PRISM_ENDPOINT",
        default_value = "",
        help = "URL to connect to the prism node. Default is the address of the server"
    )]
    pub prism_endpoint: String,

    #[command(flatten)]
    pub oidc: Option<OidcConfig>,

    #[arg(long, env = "P_MS_CLARITY_TAG", help = "Tag for MS Clarity")]
    pub ms_clarity_tag: Option<String>,

    #[arg(
        long,
        env = "P_DATASET_FIELD_COUNT_LIMIT",
        default_value_t = DATASET_FIELD_COUNT_LIMIT,
        value_parser = validation::validate_dataset_fields_allowed_limit,
        help = "total number of fields recommended in a dataset"
    )]
    pub dataset_fields_allowed_limit: usize,

    // maximum level of flattening allowed for events
    // this is to prevent nested list type fields from getting created
    #[arg(
        long,
        env = "P_MAX_FLATTEN_LEVEL",
        default_value = "10",
        help = "Maximum level of flattening allowed for events"
    )]
    pub event_flatten_level: usize,

    // maximum limit to store the statistics for a field
    #[arg(
        long,
        env = "P_MAX_FIELD_STATISTICS",
        default_value = "50",
        help = "Maximum number of field statistics to store"
    )]
    pub max_field_statistics: usize,

    // collect statistics for dataset fields
    #[arg(
        long,
        env = "P_COLLECT_DATASET_STATS",
        default_value = "true",
        help = "Collect statistics for dataset fields"
    )]
    pub collect_dataset_stats: bool,

    #[arg(
        long,
        env = "P_MAX_EVENT_PAYLOAD_SIZE",
        default_value = "10485760",
        value_parser = validation::validate_payload_size,
        help = "Maximum allowed event payload size in bytes for ingest endpoints"
    )]
    pub max_event_payload_size: usize,

    // generic flattening expands nested arrays into the cartesian product of their values,
    // these bound that expansion for JSON/custom sources, Kinesis and OTEL log bodies
    #[arg(
        long,
        env = "P_MAX_FLATTEN_ROWS_PER_EVENT",
        default_value_t = DEFAULT_MAX_FLATTEN_ROWS_PER_EVENT,
        value_parser = validation::validate_flatten_limit,
        help = "Maximum number of rows a single event may expand into when its nested arrays are flattened"
    )]
    pub max_flatten_rows_per_event: usize,

    #[arg(
        long,
        env = "P_MAX_FLATTEN_ROWS_PER_REQUEST",
        default_value_t = DEFAULT_MAX_FLATTEN_ROWS_PER_REQUEST,
        value_parser = validation::validate_flatten_limit,
        help = "Maximum number of rows all events of an ingest request may expand into when their nested arrays are flattened. Every event takes at least one row, including an event without arrays"
    )]
    pub max_flatten_rows_per_request: usize,

    #[arg(
        long,
        env = "P_MAX_FLATTEN_BYTES_PER_REQUEST",
        default_value_t = DEFAULT_MAX_FLATTEN_BYTES_PER_REQUEST,
        value_parser = validation::validate_flatten_limit,
        help = "Maximum total size in bytes of the rows, measured as compact JSON, that all events of an ingest request may expand into when their nested arrays are flattened. This is not a bound on the memory used"
    )]
    pub max_flatten_bytes_per_request: usize,

    #[arg(
        long,
        env = "P_NORMALISE_OTEL_PAYLOAD",
        default_value = "false",
        help = "Normalise missing OTLP collection values and retry when JSON deserialization fails"
    )]
    pub normalise_otel_payload: bool,

    #[arg(
        long,
        env = "P_PARTITIONED_INGEST_BATCHING",
        default_value = "false",
        help = "Batch staging for partitioned ingest requests without live-tail subscribers"
    )]
    pub partitioned_ingest_batching: bool,

    // the duration during which local sync should be completed
    #[arg(
        long,
        env = "P_LOCAL_SYNC_THRESHOLD",
        default_value = "30",
        help = "Local sync threshold in seconds"
    )]
    pub local_sync_threshold: u64,
    // the duration during which object store sync should be completed
    #[arg(
        long,
        env = "P_OBJECT_STORE_SYNC_THRESHOLD",
        default_value = "15",
        help = "Object store sync threshold in seconds"
    )]
    pub object_store_sync_threshold: u64,

    // process-wide cap on Parquet uploads in flight; without it every stream
    // with staged files uploaded up to 100 of them at once
    #[arg(
        long,
        env = "P_MAX_CONCURRENT_OBJECT_STORE_UPLOADS",
        default_value_t = DEFAULT_MAX_CONCURRENT_OBJECT_STORE_UPLOADS,
        value_parser = validation::validate_concurrency_limit,
        help = "Maximum number of Parquet files uploaded to object storage at the same time, across all streams. A single stream may use all of them. Must be at least 1: the server does not start with 0 or a value that is not a number"
    )]
    pub max_concurrent_object_store_uploads: usize,

    // process-wide cap on streams whose staged files are being synced
    #[arg(
        long,
        env = "P_MAX_CONCURRENT_STREAM_SYNCS",
        default_value_t = DEFAULT_MAX_CONCURRENT_STREAM_SYNCS,
        value_parser = validation::validate_concurrency_limit,
        help = "Maximum number of streams that upload and publish their staged files at the same time. Must be at least 1: the server does not start with 0 or a value that is not a number"
    )]
    pub max_concurrent_stream_syncs: usize,
    // the oidc scope
    #[arg(
        long = "oidc-scope",
        name = "oidc-scope",
        env = "P_OIDC_SCOPE",
        default_value = "openid profile email",
        required = false,
        help = "OIDC scope to request (default: openid profile email)"
    )]
    pub scope: String,

    // additional query params for oidc auth url
    #[arg(
        long,
        name = "oidc-query-params",
        env = "P_OIDC_QUERY_PARAMS",
        value_parser = validation::validate_query_params,
        required = false,
        help = "Additional query params to add to the auth url"
    )]
    pub oidc_query_params: Option<String>,

    // upper bound on how long an OIDC session is trusted before revalidation
    #[arg(
        long,
        env = "P_OIDC_REVALIDATION_INTERVAL",
        default_value = "300",
        value_parser = clap::value_parser!(u64).range(30..),
        help = "Maximum seconds an OIDC session is trusted before its roles are revalidated with the identity provider. Revalidation needs a refresh token; see docs/oidc.md"
    )]
    pub oidc_revalidation_interval: u64,

    // event's maximum chunk age in hours
    #[arg(
        long,
        env = "P_EVENT_MAX_CHUNK_AGE",
        // Accept 0 to disallow older-than-reference events; cap to one week by default.
        value_parser = clap::value_parser!(u64).range(0..=168),
        default_value = "1",
        help = "Max allowed age gap (in hours) between events within the same node, relative to the reference event"
    )]
    pub event_max_chunk_age: u64,

    // enable multipart uploads to object store
    #[arg(
        long,
        env = "P_ENABLE_MULTIPART",
        default_value = "true",
        help = "Enable multipart uploads to object store"
    )]
    pub enable_multipart: bool,

    // minimum multipart upload size
    #[arg(
        long,
        env = "P_MULTIPART_MIN_SIZE",
        default_value = "16777216",
        value_parser = clap::value_parser!(u64).range(5_242_880..=5_368_709_120),
        help = "Minimum file size and base part size in bytes for multipart uploads (5 MiB to 5 GiB). Parts grow past it automatically for files that would otherwise take more than 10,000 parts"
    )]
    pub min_multipart_size: u64,
}

#[derive(Parser, Debug)]
pub struct OidcConfig {
    #[arg(
        long = "oidc-client",
        name = "oidc-client",
        env = "P_OIDC_CLIENT_ID",
        required = false,
        help = "Client id for OIDC provider"
    )]
    pub client_id: String,

    #[arg(
        long = "oidc-client-secret",
        name = "oidc-client-secret",
        env = "P_OIDC_CLIENT_SECRET",
        required = false,
        help = "Client secret for OIDC provider"
    )]
    pub secret: String,

    #[arg(
        long = "oidc-issuer",
        name = "oidc-issuer",
        env = "P_OIDC_ISSUER",
        required = false,
        value_parser = validation::url,
        help = "OIDC provider's host address"
    )]
    pub issuer: Url,
}

impl Options {
    pub fn local_stream_data_path(&self, stream_name: &str, tenant_id: &Option<String>) -> PathBuf {
        if let Some(tenant_id) = tenant_id.as_ref() {
            self.local_staging_path.join(tenant_id).join(stream_name)
        } else {
            self.local_staging_path.join(stream_name)
        }
    }

    pub fn is_multi_tenant(&self) -> bool {
        self.multi_tenancy
    }

    pub fn get_scheme(&self) -> String {
        if self.tls_cert_path.is_some() && self.tls_key_path.is_some() {
            "https".to_string()
        } else {
            "http".to_string()
        }
    }

    pub fn openid(&self) -> Option<OpenidConfig> {
        let OidcConfig {
            secret,
            client_id,
            issuer,
        } = self.oidc.as_ref()?;
        let origin = if let Some(url) = self.domain_address.clone() {
            oidc::Origin::Production(url)
        } else {
            oidc::Origin::Local {
                socket_addr: self.address.clone(),
                https: self.tls_cert_path.is_some() && self.tls_key_path.is_some(),
            }
        };
        Some(OpenidConfig {
            id: client_id.clone(),
            secret: secret.clone(),
            issuer: issuer.clone(),
            origin,
        })
    }

    pub fn is_default_creds(&self) -> bool {
        self.username == DEFAULT_USERNAME && self.password == DEFAULT_PASSWORD
    }

    /// Path to staging directory, ensures that it exists or panics
    pub fn staging_dir(&self) -> &PathBuf {
        fs::create_dir_all(&self.local_staging_path)
            .expect("Should be able to create dir if doesn't exist");

        &self.local_staging_path
    }

    /// Path to index directory, ensures that it exists or returns the PathBuf
    pub fn index_dir(&self) -> Option<&PathBuf> {
        if let Some(path) = &self.index_storage_path {
            fs::create_dir_all(path)
                .expect("Should be able to create index directory if it doesn't exist");
            Some(path)
        } else {
            None
        }
    }

    /// get the address of the server
    /// based on the mode
    pub fn get_url(&self, mode: Mode) -> Url {
        let endpoint = match mode {
            Mode::Ingest => self.get_endpoint(&self.ingestor_endpoint, "P_INGESTOR_ENDPOINT"),
            Mode::Index => self.get_endpoint(&self.indexer_endpoint, "P_INDEXER_ENDPOINT"),
            Mode::Query => self.get_endpoint(&self.querier_endpoint, "P_QUERIER_ENDPOINT"),
            Mode::Prism => self.get_endpoint(&self.prism_endpoint, "P_PRISM_ENDPOINT"),
            _ => return self.build_url(&self.address),
        };

        self.parse_endpoint(&endpoint)
    }

    /// get the endpoint for the server
    /// if env var is empty, use the address, else use the env var
    fn get_endpoint(&self, endpoint: &str, env_var: &str) -> String {
        if endpoint.is_empty() {
            self.address.to_string()
        } else {
            if endpoint.starts_with("http") {
                panic!(
                    "Invalid value `{endpoint}`, please set the environment variable `{env_var}` to `<ip address / DNS>:<port>` without the scheme (e.g., 192.168.1.1:8000 or example.com:8000). Please refer to the documentation: https://logg.ing/env for more details.",
                );
            }
            endpoint.to_string()
        }
    }

    /// parse the endpoint to get the address and port
    /// if the address is an env var, resolve it
    /// if the port is an env var, resolve it
    fn parse_endpoint(&self, endpoint: &str) -> Url {
        let addr_parts: Vec<&str> = endpoint.split(':').collect();

        if addr_parts.len() != 2 {
            panic!(
                "Invalid value `{endpoint}`, please set the environment variable to `<ip address / DNS>:<port>` without the scheme (e.g., 192.168.1.1:8000 or example.com:8000). Please refer to the documentation: https://logg.ing/env for more details."
            );
        }

        let hostname = self.resolve_env_var(addr_parts[0]);
        let port = self.resolve_env_var(addr_parts[1]);

        self.build_url(&format!("{hostname}:{port}"))
    }

    /// resolve the env var
    /// if the env var is not set, panic
    /// if the env var is set, return the value
    fn resolve_env_var(&self, value: &str) -> String {
        if let Some(env_var) = value.strip_prefix('$') {
            let resolved_value = env::var(env_var).unwrap_or_else(|_| {
                panic!(
                    "The environment variable `{env_var}` is not set. Please set it to a valid value. Refer to the documentation: https://logg.ing/env for more details."
                );
            });

            if resolved_value.starts_with("http") {
                panic!(
                    "Invalid value `{resolved_value}`, please set the environment variable `{env_var}` to `<ip address / DNS>` without the scheme (e.g., 192.168.1.1 or example.com). Please refer to the documentation: https://logg.ing/env for more details.",
                );
            }

            resolved_value
        } else {
            value.to_string()
        }
    }

    /// build the url from the address
    fn build_url(&self, address: &str) -> Url {
        format!("{}://{}", self.get_scheme(), address)
            .parse::<Url>()
            .unwrap_or_else(|err| {
                panic!(
                    "{err}, failed to parse `{address}` as Url. Please set the environment variable `P_ADDR` to `<ip address>:<port>` without the scheme (e.g., 192.168.1.1:8000). Please refer to the documentation: https://logg.ing/env for more details."
                );
            })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{RecordBatch, StringArray, TimestampMillisecondArray};
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use clap::Parser;
    use parquet::arrow::ArrowWriter;

    use super::{DEFAULT_PARQUET_ROW_GROUP_BYTES, Options};
    use crate::{event::DEFAULT_TIMESTAMP_KEY, metadata::LogStreamMetadata, parseable::Stream};

    #[test]
    fn storage_resource_defaults_and_overrides() {
        use crate::option::Compression;

        let defaults = Options::try_parse_from(["parseable"]).unwrap();
        assert_eq!(defaults.parquet_compression, Compression::Zstd);
        assert_eq!(defaults.min_multipart_size, 16 * 1024 * 1024);
        assert_eq!(defaults.max_concurrent_object_store_uploads, 32);
        assert_eq!(defaults.max_concurrent_stream_syncs, 32);

        let overrides = Options::try_parse_from([
            "parseable",
            "--compression-algo",
            "lz4_raw",
            "--min-multipart-size",
            "5242880",
            "--max-concurrent-object-store-uploads",
            "4",
            "--max-concurrent-stream-syncs",
            "2",
        ])
        .unwrap();
        assert_eq!(overrides.parquet_compression, Compression::Lz4Raw);
        assert_eq!(overrides.min_multipart_size, 5 * 1024 * 1024);
        assert_eq!(overrides.max_concurrent_object_store_uploads, 4);
        assert_eq!(overrides.max_concurrent_stream_syncs, 2);
        assert!(Options::try_parse_from(["parseable", "--min-multipart-size", "5242879"]).is_err());
    }

    #[test]
    fn min_multipart_size_is_bounded_by_the_object_store_part_limits() {
        let parse = |value: &str| {
            Options::try_parse_from(["parseable", "--min-multipart-size", value])
                .map(|options| options.min_multipart_size)
        };
        // 5 MiB to 5 GiB, the smallest and largest part S3 and GCS accept.
        assert_eq!(parse("5242880").unwrap(), 5 * 1024 * 1024);
        assert_eq!(parse("5368709120").unwrap(), 5 * 1024 * 1024 * 1024);
        for rejected in ["0", "5242879", "5368709121", "18446744073709551615", "-1"] {
            assert!(parse(rejected).is_err(), "{rejected} must be rejected");
        }
    }

    #[test]
    fn parquet_row_group_bytes_cli_defaults_and_overrides() {
        let defaults = Options::try_parse_from(["parseable"]).unwrap();
        assert_eq!(defaults.row_group_bytes, DEFAULT_PARQUET_ROW_GROUP_BYTES);
        assert_eq!(defaults.row_group_bytes, 128 * 1024 * 1024);
        assert_eq!(defaults.memory_soft_threshold, 75.0);
        assert_eq!(defaults.memory_utilization_threshold, 85.0);
        assert!(defaults.resource_check_enabled);

        let custom = Options::try_parse_from([
            "parseable",
            "--row-group-bytes",
            "67108864",
            "--memory-soft-threshold",
            "70.0",
            "--memory-utilization-threshold",
            "80.0",
            "--resource-check-enabled",
            "false",
        ])
        .unwrap();
        assert_eq!(custom.row_group_bytes, 67_108_864);
        assert_eq!(custom.memory_soft_threshold, 70.0);
        assert_eq!(custom.memory_utilization_threshold, 80.0);
        assert!(!custom.resource_check_enabled);

        let disabled = Options::try_parse_from(["parseable", "--row-group-bytes", "0"]).unwrap();
        assert_eq!(disabled.row_group_bytes, 0);
    }

    #[test]
    fn parquet_writer_props_wires_row_group_bytes_and_splits_row_groups() {
        let dir = temp_dir::TempDir::new().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("payload", DataType::Utf8, false),
        ]));

        // Zero disables the byte cap (None).
        let stream_uncapped = Stream::new(
            Arc::new(Options {
                local_staging_path: dir.path().to_path_buf(),
                row_group_size: 262_144,
                row_group_bytes: 0,
                ..Default::default()
            }),
            "rg-bytes-uncapped",
            LogStreamMetadata::default(),
            None,
            &None,
        );
        let uncapped_props = stream_uncapped.parquet_writer_props(&schema, None, None, false);
        assert_eq!(uncapped_props.max_row_group_bytes(), None);
        assert_eq!(uncapped_props.max_row_group_row_count(), Some(262_144));

        // Positive cap wires Some(bytes) and causes ArrowWriter to split row groups
        // well before max_row_group_row_count is reached.
        let stream_capped = Stream::new(
            Arc::new(Options {
                local_staging_path: dir.path().to_path_buf(),
                row_group_size: 262_144,
                row_group_bytes: 4096,
                ..Default::default()
            }),
            "rg-bytes-capped",
            LogStreamMetadata::default(),
            None,
            &None,
        );
        let capped_props = stream_capped.parquet_writer_props(&schema, None, None, false);
        assert_eq!(capped_props.max_row_group_bytes(), Some(4096));

        let mut buf = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut buf, schema.clone(), Some(capped_props)).unwrap();
        // Write several batches with incompressible-ish distinct payloads totaling > 4 KiB
        for batch_idx in 0..8 {
            let rows = 32usize;
            let ts = TimestampMillisecondArray::from_iter_values(
                (0..rows).map(|i| (batch_idx * rows + i) as i64),
            );
            let payload = StringArray::from_iter_values((0..rows).map(|i| {
                format!(
                    "row-{batch_idx}-{i}-{}",
                    "abcdefghijklmnopqrstuvwxyz0123456789".repeat(4)
                )
            }));
            let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(ts), Arc::new(payload)])
                .unwrap();
            writer.write(&batch).unwrap();
        }
        let metadata = writer.close().unwrap();
        assert!(
            metadata.num_row_groups() > 1,
            "expected byte cap to split into multiple row groups, got {}",
            metadata.num_row_groups()
        );
    }
}

#[cfg(test)]
mod track_e {
    use super::*;
    use crate::parseable::staging::memory_budget::MEMORY_STAGING_MAX_BYTES_VAR;

    #[test]
    fn cli_accepts_budget_environment_values_and_bare_resource_flag() {
        if let Ok(raw) = std::env::var("PARSEABLE_TRACK_E_CLI_BUDGET") {
            let cli = Cli::try_parse_from(["parseable", "local-store", "--resource-check-enabled"])
                .unwrap();
            let StorageOptions::Local(args) = cli.storage else {
                panic!("expected local storage");
            };
            assert_eq!(
                args.options.memory_staging_max_bytes.unwrap().0,
                raw.parse::<usize>().ok()
            );
            assert!(args.options.resource_check_enabled);
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let name = format!(
            "{}::cli_accepts_budget_environment_values_and_bare_resource_flag",
            module_path!().split_once("::").unwrap().1,
        );
        for value in ["auto", "", "0", "16384"] {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &name, "--nocapture"])
                .current_dir(dir.path())
                .env("P_FS_DIR", dir.path())
                .env(MEMORY_STAGING_MAX_BYTES_VAR, value)
                .env("P_RESOURCE_CHECK_ENABLED", "false")
                .env("PARSEABLE_TRACK_E_CLI_BUDGET", value)
                .output()
                .unwrap();
            assert!(
                result.status.success()
                    && String::from_utf8_lossy(&result.stdout).contains("1 passed"),
                "budget={value:?}\n{}\n{}",
                String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr)
            );
        }
    }
}

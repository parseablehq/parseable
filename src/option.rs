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
use parquet::basic::{BrotliLevel, GzipLevel, ZstdLevel};
use serde::{Deserialize, Serialize};

use crate::handlers::http::modal::NodeType;

#[derive(Debug, Default, Eq, PartialEq, Clone, Copy, Serialize, Deserialize)]
pub enum Mode {
    Query,
    Ingest,
    Index,
    Prism,
    #[default]
    All,
}

/// Which embedded UI serves `/`.
#[derive(Debug, Default, Eq, PartialEq, Clone, Copy)]
pub enum UiRoot {
    /// The native frontend. `/next`, where it used to live, redirects to `/`.
    #[default]
    Native,
}

#[derive(Debug, thiserror::Error)]
#[error(
    "Starting Standalone Mode is not permitted when Distributed Mode is enabled. Please restart the server with Distributed Mode enabled."
)]
pub struct StandaloneWithDistributed;

impl Mode {
    // An instance is not allowed
    pub fn standalone_after_distributed(&self) -> Result<(), StandaloneWithDistributed> {
        if *self == Mode::Query {
            return Err(StandaloneWithDistributed);
        }

        Ok(())
    }

    pub fn to_node_type(&self) -> NodeType {
        match self {
            Mode::Ingest => NodeType::Ingestor,
            Mode::Index => NodeType::Indexer,
            Mode::Query => NodeType::Querier,
            Mode::Prism => NodeType::Prism,
            Mode::All => NodeType::All,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Compression {
    Uncompressed,
    Snappy,
    Gzip,
    Lzo,
    Brotli,
    Lz4,
    Lz4Raw,
    #[default]
    Zstd,
}

fn parquet_zstd_level(value: Option<&str>) -> ZstdLevel {
    let level = value
        .and_then(|s| s.trim().parse::<i32>().ok())
        .unwrap_or(1);
    ZstdLevel::try_new(level.clamp(1, 22)).expect("clamped Zstd level is valid")
}

impl From<Compression> for parquet::basic::Compression {
    fn from(value: Compression) -> Self {
        match value {
            Compression::Uncompressed => parquet::basic::Compression::UNCOMPRESSED,
            Compression::Snappy => parquet::basic::Compression::SNAPPY,
            Compression::Gzip => parquet::basic::Compression::GZIP(GzipLevel::default()),
            Compression::Lzo => parquet::basic::Compression::LZO,
            Compression::Brotli => parquet::basic::Compression::BROTLI(BrotliLevel::default()),
            Compression::Lz4 => parquet::basic::Compression::LZ4,
            Compression::Lz4Raw => parquet::basic::Compression::LZ4_RAW,
            Compression::Zstd => parquet::basic::Compression::ZSTD(parquet_zstd_level(
                std::env::var("P_PARQUET_ZSTD_LEVEL").ok().as_deref(),
            )),
        }
    }
}

pub mod validation {
    use super::{Compression, Mode, UiRoot};
    use path_clean::PathClean;
    use std::{
        env, io,
        net::ToSocketAddrs,
        path::{Path, PathBuf},
    };

    pub fn file_path(s: &str) -> Result<PathBuf, String> {
        if s.is_empty() {
            return Err("empty path".to_owned());
        }

        let path = PathBuf::from(s);

        if !path.is_file() {
            return Err("path specified does not point to an accessible file".to_string());
        }

        Ok(path)
    }
    pub fn absolute_path(path: impl AsRef<Path>) -> io::Result<PathBuf> {
        let path = path.as_ref();

        let absolute_path = if path.is_absolute() {
            path.to_path_buf()
        } else {
            env::current_dir()?.join(path)
        }
        .clean();

        Ok(absolute_path)
    }

    pub fn canonicalize_path(s: &str) -> Result<PathBuf, String> {
        let path = PathBuf::from(s);
        Ok(absolute_path(path).unwrap())
    }

    pub fn socket_addr(s: &str) -> Result<String, String> {
        s.to_socket_addrs()
            .is_ok()
            .then_some(s.to_string())
            .ok_or_else(|| "Socket Address for server is invalid".to_string())
    }

    pub fn url(s: &str) -> Result<url::Url, String> {
        url::Url::parse(s).map_err(|_| "Invalid URL provided".to_string())
    }

    pub fn mode(s: &str) -> Result<Mode, String> {
        match s {
            "query" => Ok(Mode::Query),
            "ingest" => Ok(Mode::Ingest),
            "prism" => Ok(Mode::Prism),
            "all" => Ok(Mode::All),
            "index" => Ok(Mode::Index),
            _ => Err("Invalid MODE provided".to_string()),
        }
    }

    pub fn ui_root(s: &str) -> Result<UiRoot, String> {
        match s {
            "native" => Ok(UiRoot::Native),
            "classic" => Err("The classic Prism UI has been removed. Unset P_UI_ROOT (or use native) and rebuild with NEXT_ASSETS_PATH pointing to frontend/dist".to_string()),
            _ => Err("Invalid P_UI_ROOT provided, expected native".to_string()),
        }
    }

    pub fn cluster_column(s: &str) -> Result<String, String> {
        // Bound startup configuration and per-output schema lookups.
        const MAX_CANDIDATES: usize = 16;
        let mut candidates = Vec::new();
        for candidate in s.split(',') {
            let mut columns = Vec::new();
            for column in candidate.split('+').map(str::trim) {
                if column.is_empty() {
                    return Err("P_LOG_SEVERITY_CLUSTER_COLUMN cannot contain empty entries; unset it to disable clustering".to_string());
                }
                if columns.contains(&column) {
                    return Err(format!("Duplicate column in clustering key: {column}"));
                }
                if columns.len() == MAX_CANDIDATES {
                    return Err(format!(
                        "A clustering key accepts at most {MAX_CANDIDATES} columns"
                    ));
                }
                columns.push(column);
            }
            let candidate = columns.join("+");
            if candidates.contains(&candidate) {
                return Err(format!(
                    "P_LOG_SEVERITY_CLUSTER_COLUMN contains duplicate candidate: {candidate}"
                ));
            }
            if candidates.len() == MAX_CANDIDATES {
                return Err(format!(
                    "P_LOG_SEVERITY_CLUSTER_COLUMN accepts at most {MAX_CANDIDATES} candidates"
                ));
            }
            candidates.push(candidate);
        }
        Ok(candidates.join(","))
    }

    pub fn compression(s: &str) -> Result<Compression, String> {
        match s {
            "uncompressed" => Ok(Compression::Uncompressed),
            "snappy" => Ok(Compression::Snappy),
            "gzip" => Ok(Compression::Gzip),
            "lzo" => Ok(Compression::Lzo),
            "brotli" => Ok(Compression::Brotli),
            "lz4" => Ok(Compression::Lz4),
            "lz4_raw" => Ok(Compression::Lz4Raw),
            "zstd" => Ok(Compression::Zstd),
            _ => Err("Invalid COMPRESSION provided".to_string()),
        }
    }

    pub fn validate_disk_usage(max_disk_usage: &str) -> Result<f64, String> {
        if let Ok(max_disk_usage) = max_disk_usage.parse::<f64>() {
            if (0.0..=100.0).contains(&max_disk_usage) {
                Ok(max_disk_usage)
            } else {
                Err("Invalid value for max disk usage. It should be between 0 and 100".to_string())
            }
        } else {
            Err("Invalid value for max disk usage. It should be given as 90.0 for 90%".to_string())
        }
    }

    pub fn validate_percentage(percentage: &str) -> Result<f32, String> {
        if let Ok(percentage) = percentage.parse::<f32>() {
            if (0.0..=100.0).contains(&percentage) {
                Ok(percentage)
            } else {
                Err("Invalid percentage value. It should be between 0.0 and 100.0".to_string())
            }
        } else {
            Err("Invalid percentage value. It should be a decimal number like 80.0".to_string())
        }
    }

    pub fn validate_seconds(s: &str) -> Result<u64, String> {
        if let Ok(seconds) = s.parse::<u64>() {
            Ok(seconds)
        } else {
            Err("Invalid value for seconds. It should be a positive integer".to_string())
        }
    }
    pub fn validate_dataset_fields_allowed_limit(s: &str) -> Result<usize, String> {
        if let Ok(size) = s.parse::<usize>()
            && size > 0
        {
            Ok(size)
        } else {
            Err(
                "Invalid value for P_DATASET_FIELD_COUNT_LIMIT. It should be a positive integer"
                    .to_string(),
            )
        }
    }

    pub fn validate_query_params(mut query: &str) -> Result<String, String> {
        fn valid_component(value: &str) -> bool {
            let bytes = value.as_bytes();
            let mut i = 0;

            while i < bytes.len() {
                match bytes[i] {
                    b'%' if i + 2 < bytes.len()
                        && bytes[i + 1].is_ascii_hexdigit()
                        && bytes[i + 2].is_ascii_hexdigit() =>
                    {
                        i += 3;
                    }
                    b if b.is_ascii_alphanumeric()
                        || matches!(b, b'-' | b'.' | b'_' | b'~' | b'+') =>
                    {
                        i += 1;
                    }
                    _ => return false,
                }
            }

            true
        }

        if query.is_empty() {
            return Err("query string cannot be empty".into());
        }
        query = if let Some(query) = query.strip_prefix('&') {
            query
        } else {
            query
        };
        for param in query.split('&') {
            let (key, value) = param
                .split_once('=')
                .ok_or_else(|| format!("invalid parameter: {param}"))?;

            if key.is_empty() {
                return Err("parameter key cannot be empty".into());
            }

            if !valid_component(key) || !valid_component(value) {
                return Err(format!("invalid characters in parameter: {param}"));
            }
        }

        Ok(query.to_owned())
    }

    pub fn validate_flatten_limit(s: &str) -> Result<usize, String> {
        match s.parse::<usize>() {
            Ok(limit) if limit > 0 => Ok(limit),
            _ => Err(format!(
                "It should be a positive integer no larger than {}",
                usize::MAX
            )),
        }
    }

    /// Accepts the number of permits of a concurrency limit. A value that
    /// cannot be honoured stops the server at startup instead of being
    /// replaced by a default: 0 would stop the work the limit applies to,
    /// and a semaphore cannot hold more than `Semaphore::MAX_PERMITS`.
    pub fn validate_concurrency_limit(s: &str) -> Result<usize, String> {
        const MAX: usize = tokio::sync::Semaphore::MAX_PERMITS;
        match s.parse::<usize>() {
            Ok(limit) if (1..=MAX).contains(&limit) => Ok(limit),
            _ => Err(format!("It should be an integer between 1 and {MAX}")),
        }
    }

    pub fn validate_payload_size(s: &str) -> Result<usize, String> {
        const MIN_SIZE: usize = 100; // 100 bytes
        const MAX_SIZE: usize = 100 * 1024 * 1024; // 100 MB

        if let Ok(size) = s.parse::<usize>() {
            if size < MIN_SIZE {
                Err(format!(
                    "Invalid value for P_MAX_EVENT_PAYLOAD_SIZE. It must be at least {} bytes",
                    MIN_SIZE
                ))
            } else if size > MAX_SIZE {
                Err(format!(
                    "Invalid value for P_MAX_EVENT_PAYLOAD_SIZE. It must be at most {} bytes",
                    MAX_SIZE
                ))
            } else {
                Ok(size)
            }
        } else {
            Err("Invalid value for P_MAX_EVENT_PAYLOAD_SIZE. It should be given as integer number of bytes".to_string())
        }
    }
}

#[cfg(test)]
mod parquet_option_tests {
    use super::{parquet_zstd_level, validation};

    #[test]
    fn parses_and_clamps_parquet_zstd_levels() {
        for (input, expected) in [
            (None, 1),
            (Some("invalid"), 1),
            (Some("-4"), 1),
            (Some(" 7 "), 7),
            (Some("22"), 22),
            (Some("31"), 22),
        ] {
            assert_eq!(parquet_zstd_level(input).compression_level(), expected);
        }
    }

    #[test]
    fn normalizes_composite_cluster_candidates() {
        assert_eq!(
            validation::cluster_column(" level + app , severity_text ").unwrap(),
            "level+app,severity_text"
        );
        for invalid in ["+app", "level+", "level++app", "app+app", "a+b, a + b"] {
            assert!(validation::cluster_column(invalid).is_err(), "{invalid}");
        }
    }
}

#[cfg(test)]
mod ui_tests {
    use super::{UiRoot, validation};

    #[test]
    fn only_native_ui_is_supported() {
        assert_eq!(validation::ui_root("native").unwrap(), UiRoot::Native);
        let error = validation::ui_root("classic").unwrap_err();
        assert!(error.contains("removed"));
        assert!(error.contains("Unset P_UI_ROOT"));
        assert!(validation::ui_root("other").is_err());
    }
}

#[cfg(test)]
mod sync_concurrency_option_tests {
    use clap::{CommandFactory, FromArgMatches};

    use super::validation;
    use crate::cli::{
        DEFAULT_MAX_CONCURRENT_OBJECT_STORE_UPLOADS, DEFAULT_MAX_CONCURRENT_STREAM_SYNCS, Options,
    };

    const OPTIONS: [(&str, &str); 2] = [
        (
            "--max-concurrent-object-store-uploads",
            "P_MAX_CONCURRENT_OBJECT_STORE_UPLOADS",
        ),
        (
            "--max-concurrent-stream-syncs",
            "P_MAX_CONCURRENT_STREAM_SYNCS",
        ),
    ];

    // Parses `args` with the env fallbacks of every argument turned off, so that P_*
    // variables set where the tests run do not change the result
    fn parse(args: &[&str]) -> Result<Options, clap::Error> {
        let mut matches = Options::command()
            .mut_args(|arg| arg.env(None::<&'static str>))
            .try_get_matches_from(std::iter::once("parseable").chain(args.iter().copied()))?;
        Options::from_arg_matches_mut(&mut matches)
    }

    #[test]
    fn sync_concurrency_limits_default_and_override() {
        let options = parse(&[]).unwrap();
        assert_eq!(
            options.max_concurrent_object_store_uploads,
            DEFAULT_MAX_CONCURRENT_OBJECT_STORE_UPLOADS
        );
        assert_eq!(
            options.max_concurrent_stream_syncs,
            DEFAULT_MAX_CONCURRENT_STREAM_SYNCS
        );

        let options = parse(&[OPTIONS[0].0, "8", OPTIONS[1].0, "3"]).unwrap();
        assert_eq!(options.max_concurrent_object_store_uploads, 8);
        assert_eq!(options.max_concurrent_stream_syncs, 3);
    }

    #[test]
    fn sync_concurrency_limits_reject_zero_and_non_numbers() {
        assert_eq!(validation::validate_concurrency_limit("1"), Ok(1));
        let max = tokio::sync::Semaphore::MAX_PERMITS;
        assert_eq!(
            validation::validate_concurrency_limit(&max.to_string()),
            Ok(max)
        );
        let too_large = (max as u128 + 1).to_string();
        for invalid in [
            "0",
            "-1",
            "",
            " 16",
            "16 ",
            "1.5",
            "many",
            too_large.as_str(),
        ] {
            assert!(
                validation::validate_concurrency_limit(invalid).is_err(),
                "{invalid}"
            );
        }
        for (flag, _) in OPTIONS {
            let error = parse(&[flag, "0"]).unwrap_err();
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::ValueValidation,
                "{flag}"
            );
            assert!(parse(&[flag, "many"]).is_err(), "{flag}");
        }
    }

    #[test]
    fn sync_concurrency_limits_read_their_environment_variables() {
        let command = Options::command();
        for (flag, variable) in OPTIONS {
            let argument = command
                .get_arguments()
                .find(|argument| argument.get_long() == flag.strip_prefix("--"))
                .unwrap_or_else(|| panic!("{flag} is not an option"));
            assert_eq!(
                argument.get_env().and_then(|name| name.to_str()),
                Some(variable)
            );
        }
    }
}

#[cfg(test)]
mod flatten_limit_tests {
    use clap::{CommandFactory, FromArgMatches};

    use super::validation;
    use crate::cli::Options;
    use crate::utils::json::flatten::FlattenLimits;

    // Parses `args` with the env fallbacks of every argument turned off, so that P_*
    // variables set where the tests run do not change the result
    fn parse(args: &[&str]) -> Result<Options, clap::Error> {
        let mut matches = Options::command()
            .mut_args(|arg| arg.env(None::<&'static str>))
            .try_get_matches_from(std::iter::once("parseable").chain(args.iter().copied()))?;
        Options::from_arg_matches_mut(&mut matches)
    }

    #[test]
    fn flatten_limits_must_be_positive_integers() {
        assert_eq!(validation::validate_flatten_limit("1"), Ok(1));
        assert_eq!(
            validation::validate_flatten_limit(&usize::MAX.to_string()),
            Ok(usize::MAX)
        );
        for invalid in ["0", "-1", "", "1.5", "ten", "18446744073709551616000"] {
            assert!(
                validation::validate_flatten_limit(invalid).is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn flatten_limits_default_and_override() {
        let options = parse(&[]).unwrap();
        assert_eq!(
            FlattenLimits::from_options(&options),
            FlattenLimits::DEFAULT
        );
        assert_eq!(
            FlattenLimits::DEFAULT,
            FlattenLimits {
                max_rows_per_event: 1000,
                max_rows_per_request: 10_000,
                max_bytes_per_request: 67_108_864,
            }
        );

        let options = parse(&[
            "--max-flatten-rows-per-event",
            "5",
            "--max-flatten-rows-per-request",
            "50",
            "--max-flatten-bytes-per-request",
            "500",
        ])
        .unwrap();
        assert_eq!(
            FlattenLimits::from_options(&options),
            FlattenLimits {
                max_rows_per_event: 5,
                max_rows_per_request: 50,
                max_bytes_per_request: 500,
            }
        );

        for flag in [
            "--max-flatten-rows-per-event",
            "--max-flatten-rows-per-request",
            "--max-flatten-bytes-per-request",
        ] {
            assert!(parse(&[flag, "0"]).is_err());
        }
    }
}

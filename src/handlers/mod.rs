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

use std::collections::HashSet;
use std::fmt::Display;

use serde::{Deserialize, Serialize};
use tracing::debug;

use crate::event::format::LogSource;

pub mod airplane;
pub mod http;
pub mod livetail;

pub const STREAM_NAME_HEADER_KEY: &str = "x-p-stream";
pub const LOG_SOURCE_KEY: &str = "x-p-log-source";
pub const EXTRACT_LOG_KEY: &str = "x-p-extract-log";
pub const TIME_PARTITION_KEY: &str = "x-p-time-partition";
pub const TIME_PARTITION_LIMIT_KEY: &str = "x-p-time-partition-limit";
pub const CUSTOM_PARTITION_KEY: &str = "x-p-custom-partition";
pub const STATIC_SCHEMA_FLAG: &str = "x-p-static-schema-flag";
pub const AUTHORIZATION_KEY: &str = "authorization";
pub const UPDATE_STREAM_KEY: &str = "x-p-update-stream";
pub const STREAM_TYPE_KEY: &str = "x-p-stream-type";
pub const TELEMETRY_TYPE_KEY: &str = "x-p-telemetry-type";
pub const DATASET_TAG_KEY: &str = "x-p-dataset-tag";
pub const DATASET_TAGS_KEY: &str = "x-p-dataset-tags";
pub const DATASET_LABELS_KEY: &str = "x-p-dataset-labels";
pub const INFER_TIMESTAMP_KEY: &str = "x-p-infer-timestamp";
pub const TENANT_ID: &str = "x-p-tenant";
const COOKIE_AGE_DAYS: usize = 7;
const SESSION_COOKIE_NAME: &str = "session";
const USER_COOKIE_NAME: &str = "username";
const USER_ID_COOKIE_NAME: &str = "user_id";
// constants for log Source values for known sources and formats
const LOG_SOURCE_KINESIS: &str = "kinesis";

// AWS Kinesis constants
pub const KINESIS_COMMON_ATTRIBUTES_KEY: &str = "x-amz-firehose-common-attributes";

// constants for content type values
pub const CONTENT_TYPE_JSON: &str = "application/json";
pub const CONTENT_TYPE_PROTOBUF: &str = "application/x-protobuf";

#[derive(Debug, Clone, Copy, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TelemetryType {
    #[default]
    Logs,
    Metrics,
    Traces,
    Events,
}

impl From<&str> for TelemetryType {
    fn from(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "logs" => TelemetryType::Logs,
            "metrics" => TelemetryType::Metrics,
            "traces" => TelemetryType::Traces,
            "events" => TelemetryType::Events,
            _ => TelemetryType::Logs,
        }
    }
}

impl Display for TelemetryType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            TelemetryType::Logs => "logs",
            TelemetryType::Metrics => "metrics",
            TelemetryType::Traces => "traces",
            TelemetryType::Events => "events",
        })
    }
}

/// Tag for categorizing datasets/streams by observability domain
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "kebab-case")]
pub enum DatasetTag {
    AgentObservability,
    K8sObservability,
    DatabaseObservability,
    APM,
    ServiceMap,
}

impl TryFrom<&str> for DatasetTag {
    type Error = &'static str;

    fn try_from(s: &str) -> Result<Self, Self::Error> {
        // Compared in place: this runs on names taken from request headers
        DatasetTag::ALL
            .into_iter()
            .find(|tag| s.eq_ignore_ascii_case(tag.name()))
            .ok_or(
                "Invalid dataset tag. Supported values: agent-observability, k8s-observability, database-observability, apm, service-map",
            )
    }
}

impl DatasetTag {
    const ALL: [DatasetTag; 5] = [
        DatasetTag::AgentObservability,
        DatasetTag::K8sObservability,
        DatasetTag::DatabaseObservability,
        DatasetTag::APM,
        DatasetTag::ServiceMap,
    ];

    fn name(self) -> &'static str {
        match self {
            DatasetTag::AgentObservability => "agent-observability",
            DatasetTag::K8sObservability => "k8s-observability",
            DatasetTag::DatabaseObservability => "database-observability",
            DatasetTag::APM => "apm",
            DatasetTag::ServiceMap => "service-map",
        }
    }
}

impl Display for DatasetTag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

/// A dataset tagged `agent-observability` holds traces: `log_sources` (those
/// the dataset is created with, or the one being ingested) must include
/// `otel-traces`.
pub fn validate_agent_observability_constraints(log_sources: &[LogSource]) -> Result<(), String> {
    if !log_sources.contains(&LogSource::OtelTraces) {
        return Err(
            "Dataset with tag 'agent-observability' must have log source 'otel-traces'".to_string(),
        );
    }
    Ok(())
}

/// How many comma-separated names of a dataset tags header are read. There
/// are five tags, so a list written by hand or by a collector config fits
/// with room for repeats; what follows in a longer list is not looked at.
pub const MAX_DATASET_TAG_NAMES: usize = 16;

/// What a dataset tags header held
#[derive(Debug, Default, PartialEq, Eq)]
pub struct DatasetTagScan {
    /// The tags named, each once, in the order first named
    pub tags: Vec<DatasetTag>,
    /// Names read that are not tags
    pub unknown: usize,
    /// Whether the header had more names than are read
    pub truncated: bool,
}

/// Reads the tags a header names. The header comes from a request, so the
/// work is bounded whatever it holds: at most `MAX_DATASET_TAG_NAMES` names
/// are examined, and nothing is allocated or logged per name.
pub fn scan_dataset_tags(header_value: &str) -> DatasetTagScan {
    let mut scan = DatasetTagScan::default();
    let mut names = header_value.split(',');
    for name in names.by_ref().take(MAX_DATASET_TAG_NAMES) {
        let name = name.trim();
        if name.is_empty() {
            continue;
        }
        match DatasetTag::try_from(name) {
            Ok(tag) if scan.tags.contains(&tag) => {}
            Ok(tag) => scan.tags.push(tag),
            Err(_) => scan.unknown += 1,
        }
    }
    scan.truncated = names.next().is_some();
    scan
}

/// The tags a dataset tags header names. Names that are not tags are dropped.
pub fn parse_dataset_tags(header_value: &str) -> Vec<DatasetTag> {
    let scan = scan_dataset_tags(header_value);
    if scan.unknown > 0 || scan.truncated {
        // At most one line per header, at debug level and without the names:
        // a client decides what is in the header and how often it is sent.
        debug!(
            unknown = scan.unknown,
            truncated = scan.truncated,
            "Ignored part of a dataset tags header"
        );
    }
    scan.tags
}

pub fn parse_dataset_labels(header_value: &str) -> Vec<String> {
    header_value
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect()
}

#[cfg(test)]
mod dataset_tag_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn tags_are_read_once_each_whatever_their_case_or_spacing() {
        let scan = scan_dataset_tags(" APM ,service-map,, apm,K8s-Observability,nope,");
        assert_eq!(
            scan,
            DatasetTagScan {
                tags: vec![
                    DatasetTag::APM,
                    DatasetTag::ServiceMap,
                    DatasetTag::K8sObservability
                ],
                unknown: 1,
                truncated: false,
            }
        );
        assert_eq!(scan_dataset_tags(""), DatasetTagScan::default());
        for tag in DatasetTag::ALL {
            assert_eq!(parse_dataset_tags(&tag.to_string()), [tag]);
            assert_eq!(DatasetTag::try_from(tag.to_string().as_str()), Ok(tag));
        }
        assert!(DatasetTag::try_from("apm ").is_err());
    }

    #[test]
    fn only_the_first_names_of_a_tags_header_are_read() {
        let unknown = |count: usize| vec!["x"; count].join(",");

        // The last name read
        let scan = scan_dataset_tags(&format!("{},apm", unknown(MAX_DATASET_TAG_NAMES - 1)));
        assert_eq!(scan.tags, [DatasetTag::APM]);
        assert_eq!(scan.unknown, MAX_DATASET_TAG_NAMES - 1);
        assert!(!scan.truncated);

        // The first name not read
        let scan = scan_dataset_tags(&format!("{},apm", unknown(MAX_DATASET_TAG_NAMES)));
        assert!(scan.tags.is_empty());
        assert_eq!(scan.unknown, MAX_DATASET_TAG_NAMES);
        assert!(scan.truncated);

        // Empty names count towards the limit like any other, and a header
        // as large as a server accepts costs no more than a short one
        for header in [",".repeat(64 * 1024), unknown(32 * 1024)] {
            let scan = scan_dataset_tags(&format!("{header},apm"));
            assert!(scan.tags.is_empty());
            assert!(scan.unknown <= MAX_DATASET_TAG_NAMES);
            assert!(scan.truncated);
        }
    }

    /// Counts the events logged on this thread while `run` runs: those at
    /// WARN or above, and all of them.
    fn count_events(run: impl FnOnce()) -> (usize, usize) {
        #[derive(Default)]
        struct Counts {
            warnings: AtomicUsize,
            all: AtomicUsize,
        }
        struct CountEvents(Arc<Counts>);
        impl tracing::Subscriber for CountEvents {
            fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                self.0.all.fetch_add(1, Ordering::SeqCst);
                if *event.metadata().level() <= tracing::Level::WARN {
                    self.0.warnings.fetch_add(1, Ordering::SeqCst);
                }
            }
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }

        let counts = Arc::new(Counts::default());
        tracing::subscriber::with_default(CountEvents(counts.clone()), run);
        (
            counts.warnings.load(Ordering::SeqCst),
            counts.all.load(Ordering::SeqCst),
        )
    }

    #[test]
    fn a_tags_header_of_unknown_names_logs_one_line_at_most_and_no_warning() {
        // The counter sees what this thread logs
        assert_eq!(count_events(|| tracing::warn!("control")), (1, 1));

        // A misspelt name in a collector's config, and a header made to be costly
        let thousands = vec!["nope"; 4000].join(",");
        for (header, tags) in [
            ("k8s,apm", vec![DatasetTag::APM]),
            (thousands.as_str(), vec![]),
        ] {
            let (warnings, all) = count_events(|| {
                assert_eq!(parse_dataset_tags(header), tags);
            });
            assert_eq!(warnings, 0, "{} bytes", header.len());
            assert!(all <= 1, "{all} lines for {} bytes", header.len());
        }

        // Nothing at all for a header of known tags
        assert_eq!(
            count_events(|| drop(parse_dataset_tags("apm,service-map"))),
            (0, 0)
        );
    }
}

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

use std::collections::HashSet;
use std::fmt::Display;

use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::event::format::LogSource;

pub mod airplane;
pub mod dataset_config;
pub mod http;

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
pub const PRESERVE_NESTED_JSON_HEADER: &str = "x-p-preserve-nested-json";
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
    GithubEvents,
    APM,
    ServiceMap,
}

impl core::str::FromStr for DatasetTag {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "agent-observability" => Ok(DatasetTag::AgentObservability),
            "k8s-observability" => Ok(DatasetTag::K8sObservability),
            "database-observability" => Ok(DatasetTag::DatabaseObservability),
            "github-events" => Ok(DatasetTag::GithubEvents),
            "apm" => Ok(DatasetTag::APM),
            "service-map" => Ok(DatasetTag::ServiceMap),
            _ => Err(
                "Invalid dataset tag. Supported values: agent-observability, k8s-observability, database-observability, github-events, apm, service-map",
            ),
        }
    }
}

impl Display for DatasetTag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            DatasetTag::AgentObservability => "agent-observability",
            DatasetTag::K8sObservability => "k8s-observability",
            DatasetTag::DatabaseObservability => "database-observability",
            DatasetTag::GithubEvents => "github-events",
            DatasetTag::APM => "apm",
            DatasetTag::ServiceMap => "service-map",
        })
    }
}

pub fn validate_agent_observability_constraints(log_sources: &[LogSource]) -> Result<(), String> {
    if !log_sources.contains(&LogSource::OtelTraces) {
        return Err(
            "Dataset with tag 'agent-observability' must have log source 'otel-traces'".to_string(),
        );
    }
    Ok(())
}

pub fn parse_dataset_tags(header_value: &str) -> Vec<DatasetTag> {
    header_value
        .split(',')
        .filter_map(|s| {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                match trimmed.parse::<DatasetTag>() {
                    Ok(tag) => Some(tag),
                    Err(err) => {
                        warn!("Invalid dataset tag '{trimmed}': {err}");
                        None
                    }
                }
            }
        })
        .collect::<HashSet<_>>()
        .into_iter()
        .collect()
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
mod tests {
    use super::{DatasetTag, parse_dataset_tags};

    #[test]
    fn github_events_dataset_tag_round_trips() {
        let tag = "github-events".parse::<DatasetTag>().unwrap();

        assert_eq!(tag, DatasetTag::GithubEvents);
        assert_eq!(tag.to_string(), "github-events");
        assert_eq!(serde_json::to_string(&tag).unwrap(), r#""github-events""#);
        assert_eq!(
            serde_json::from_str::<DatasetTag>(r#""github-events""#).unwrap(),
            DatasetTag::GithubEvents
        );
    }

    #[test]
    fn dataset_tag_header_accepts_github_events() {
        assert!(
            parse_dataset_tags("github-events")
                .into_iter()
                .any(|tag| tag == DatasetTag::GithubEvents)
        );
    }
}

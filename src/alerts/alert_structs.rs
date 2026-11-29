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

use std::{collections::HashMap, time::Duration};

use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{RwLock, mpsc};
use ulid::Ulid;

use crate::{
    alerts::{
        AlertError, CURRENT_ALERTS_VERSION,
        alert_enums::{
            AlertOperator, AlertQueryType, AlertState, AlertTask, AlertType, AlertVersion,
            EvalConfig, LogicalOperator, NotificationState, Severity, WhereConfigOperator,
        },
        alert_traits::AlertTrait,
        target::{NotificationConfig, TARGETS},
    },
    metastore::metastore_traits::MetastoreObject,
    parseable::PARSEABLE,
    query::resolve_stream_names,
    storage::object_storage::{alert_json_path, alert_state_json_path, mttr_json_path},
};

const RESERVED_FIELDS: &[&str] = &[
    "version",
    "id",
    "severity",
    "title",
    "query",
    "queryType",
    "query_type",
    "creationType",
    "creation_type",
    "datasets",
    "alertType",
    "alert_type",
    "anomalyConfig",
    "anomaly_config",
    "forecastConfig",
    "forecast_config",
    "thresholdConfig",
    "threshold_config",
    "evalConfig",
    "eval_config",
    "targets",
    "state",
    "notificationState",
    "notification_state",
    "notificationConfig",
    "notification_config",
    "created",
    "tags",
    "lastTriggeredAt",
    "last_triggered_at",
];

/// Helper struct for basic alert fields during migration
pub struct BasicAlertFields {
    pub id: Ulid,
    pub title: String,
    pub severity: Severity,
}

pub type AlertMap = HashMap<Ulid, Box<dyn AlertTrait>>;

#[derive(Debug)]
pub struct Alerts {
    pub alerts: RwLock<HashMap<String, AlertMap>>,
    pub sender: mpsc::Sender<AlertTask>,
}

#[derive(Debug, Clone)]
pub struct Context {
    pub alert_info: AlertInfo,
    pub deployment_info: DeploymentInfo,
    pub message: String,
    pub notification_config: NotificationConfig,
}

impl Context {
    pub fn new(
        alert_info: AlertInfo,
        deployment_info: DeploymentInfo,
        notification_config: NotificationConfig,
        message: String,
    ) -> Self {
        Self {
            alert_info,
            deployment_info,
            message,
            notification_config,
        }
    }

    pub(crate) fn default_resolved_string(&self) -> String {
        format!("{} is now `not-triggered` ", self.alert_info.alert_name)
    }

    pub(crate) fn default_disabled_string(&self) -> String {
        format!(
            "{} is now `disabled`. No more evals will be run till the sate is `disabled`.",
            self.alert_info.alert_name
        )
    }
}

#[derive(Debug, Clone)]
pub struct AlertInfo {
    pub alert_id: Ulid,
    pub alert_name: String,
    // message: String,
    // reason: String,
    pub alert_state: AlertState,
    pub notification_state: NotificationState,
    pub severity: String,
}

impl AlertInfo {
    pub fn new(
        alert_id: Ulid,
        alert_name: String,
        alert_state: AlertState,
        notification_state: NotificationState,
        severity: String,
    ) -> Self {
        Self {
            alert_id,
            alert_name,
            alert_state,
            notification_state,
            severity,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DeploymentInfo {
    pub deployment_instance: String,
    pub deployment_id: Ulid,
    pub deployment_mode: String,
}

impl DeploymentInfo {
    pub fn new(deployment_instance: String, deployment_id: Ulid, deployment_mode: String) -> Self {
        Self {
            deployment_instance,
            deployment_id,
            deployment_mode,
        }
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone)]
pub struct OperationConfig {
    pub column: String,
    pub operator: Option<String>,
    pub value: Option<String>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct FilterConfig {
    pub conditions: Vec<Conditions>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone)]
pub struct ConditionConfig {
    pub column: String,
    pub operator: WhereConfigOperator,
    pub value: Option<String>,
    #[serde(rename = "type")]
    #[serde(default)]
    pub column_type: Option<String>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct Conditions {
    pub operator: Option<LogicalOperator>,
    #[serde(default)]
    pub condition_config: Vec<ConditionConfig>,
    /// Nested condition groups for complex logic like (A OR B) AND (C OR D)
    pub groups: Option<Vec<Conditions>>,
}

impl Conditions {
    fn format_condition(cond: &ConditionConfig) -> String {
        match cond.value.as_ref().filter(|v| !v.is_empty()) {
            Some(val) => format!("{} {} {}", cond.column, cond.operator, val),
            None => format!("{} {}", cond.column, cond.operator),
        }
    }

    pub fn generate_filter_message(&self) -> String {
        let op = self.operator.as_ref().unwrap_or(&LogicalOperator::And);
        let separator = format!(" {op} ");

        // Format inline condition_config entries
        let condition_parts: Vec<String> = self
            .condition_config
            .iter()
            .map(Self::format_condition)
            .collect();

        // Format nested groups recursively, skipping empty ones
        let group_parts: Vec<String> = self
            .groups
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|g| g.generate_filter_message())
            .filter(|msg| !msg.is_empty())
            .map(|msg| format!("({msg})"))
            .collect();

        let all_parts: Vec<&str> = condition_parts
            .iter()
            .chain(group_parts.iter())
            .map(|s| s.as_str())
            .collect();

        match all_parts.len() {
            0 => String::default(),
            1 => all_parts[0].to_string(),
            _ => format!("[{}]", all_parts.join(&separator)),
        }
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct GroupBy {
    pub columns: Vec<String>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct ThresholdConfig {
    pub operator: AlertOperator,
    pub value: f64,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct RollingWindow {
    // x minutes (25m)
    pub eval_start: String,
    // should always be "now"
    pub eval_end: String,
    // x minutes (5m)
    pub eval_frequency: u64,
}

impl Default for RollingWindow {
    fn default() -> Self {
        Self {
            eval_start: "10m".into(),
            eval_end: "now".into(),
            eval_frequency: 10,
        }
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct AlertRequest {
    /// The ID a created alert gets, for callers that keep their own (an
    /// import, or a definition managed as code). Generated when left out.
    /// Ignored by an update, which keeps the ID in its path.
    #[serde(default = "Ulid::new")]
    pub id: Ulid,
    #[serde(default = "Severity::default")]
    pub severity: Severity,
    pub title: String,
    pub query: String,
    #[serde(default)]
    pub query_type: AlertQueryType,
    #[serde(default)]
    pub datasets: Vec<String>,
    pub alert_type: String,
    pub anomaly_config: Option<AnomalyConfig>,
    pub forecast_config: Option<ForecastConfig>,
    pub threshold_config: ThresholdConfig,
    #[serde(default)]
    pub notification_config: NotificationConfig,
    pub eval_config: EvalConfig,
    pub targets: Vec<Ulid>,
    pub tags: Option<Vec<String>>,
    #[serde(flatten)]
    pub other_fields: Option<serde_json::Map<String, Value>>,
}

impl AlertRequest {
    pub async fn into(self, tenant_id: Option<String>) -> Result<AlertConfig, AlertError> {
        // Validate that other_fields doesn't contain reserved field names
        let other_fields = if let Some(mut other_fields) = self.other_fields {
            // Limit other_fields to maximum 10 fields
            if other_fields.len() > 10 {
                return Err(AlertError::ValidationFailure(format!(
                    "other_fields can contain at most 10 fields, found {}",
                    other_fields.len()
                )));
            }

            for reserved in RESERVED_FIELDS {
                if other_fields.remove(*reserved).is_some() {
                    tracing::warn!("Removed reserved field '{}' from other_fields", reserved);
                }
            }
            sanitize_runtime_fields(&mut other_fields);

            if other_fields.is_empty() {
                None
            } else {
                Some(other_fields)
            }
        } else {
            None
        };

        // Validate that all target IDs exist
        for id in &self.targets {
            TARGETS.get_target_by_id(id, &tenant_id).await?;
        }
        let datasets = match self.query_type {
            AlertQueryType::Builder | AlertQueryType::Code => resolve_stream_names(&self.query)?,
            AlertQueryType::Promql => self.datasets,
        };

        if matches!(
            self.query_type,
            AlertQueryType::Builder | AlertQueryType::Promql
        ) && datasets.len() != 1
        {
            return Err(AlertError::ValidationFailure(format!(
                "Alert should include only one dataset. Found: {datasets:?}"
            )));
        }
        if self.query_type == AlertQueryType::Promql
            && !PARSEABLE
                .check_or_load_stream(&datasets[0], &tenant_id)
                .await
        {
            return Err(AlertError::ValidationFailure(format!(
                "Invalid PromQL metrics stream: {}",
                datasets[0]
            )));
        }

        let created_timestamp = Utc::now();

        let config = AlertConfig {
            version: AlertVersion::from(CURRENT_ALERTS_VERSION),
            id: self.id,
            severity: self.severity,
            title: self.title,
            query: self.query,
            query_type: self.query_type,
            datasets,
            alert_type: {
                match self.alert_type.as_str() {
                    "anomaly" => {
                        if let Some(conf) = self.anomaly_config {
                            AlertType::Anomaly(conf)
                        } else {
                            return Err(AlertError::Metadata(
                                "anomalyConfig is required for anomaly type alerts",
                            ));
                        }
                    }
                    "forecast" => {
                        if let Some(conf) = self.forecast_config {
                            AlertType::Forecast(conf)
                        } else {
                            return Err(AlertError::Metadata(
                                "forecastConfig is required for forecast type alerts",
                            ));
                        }
                    }
                    "threshold" => AlertType::Threshold,
                    _ => return Err(AlertError::Metadata("Invalid alert type provided")),
                }
            },
            threshold_config: self.threshold_config,
            eval_config: self.eval_config,
            targets: self.targets,
            state: AlertState::default(),
            notification_state: NotificationState::Notify,
            notification_config: self.notification_config,
            created: created_timestamp,
            tags: self.tags,
            last_triggered_at: None,
            other_fields,
            tenant_id,
        };

        Ok(config)
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct AlertConfig {
    pub version: AlertVersion,
    #[serde(default)]
    pub id: Ulid,
    pub severity: Severity,
    pub title: String,
    pub query: String,
    #[serde(default)]
    pub query_type: AlertQueryType,
    pub datasets: Vec<String>,
    pub alert_type: AlertType,
    pub threshold_config: ThresholdConfig,
    pub eval_config: EvalConfig,
    pub targets: Vec<Ulid>,
    // for new alerts, state should be resolved
    #[serde(default)]
    pub state: AlertState,
    pub notification_state: NotificationState,
    pub notification_config: NotificationConfig,
    pub created: DateTime<Utc>,
    pub tags: Option<Vec<String>>,
    pub last_triggered_at: Option<DateTime<Utc>>,
    #[serde(flatten)]
    pub other_fields: Option<serde_json::Map<String, Value>>,
    pub tenant_id: Option<String>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct AlertConfigResponse {
    pub version: AlertVersion,
    #[serde(default)]
    pub id: Ulid,
    pub severity: Severity,
    pub title: String,
    pub query: String,
    pub query_type: AlertQueryType,
    pub datasets: Vec<String>,
    pub alert_type: &'static str,
    pub anomaly_config: Option<AnomalyConfig>,
    pub forecast_config: Option<ForecastConfig>,
    pub threshold_config: ThresholdConfig,
    pub eval_config: EvalConfig,
    pub targets: Vec<Ulid>,
    // for new alerts, state should be resolved
    #[serde(default)]
    pub state: AlertState,
    pub notification_state: NotificationState,
    pub notification_config: NotificationConfig,
    pub created: DateTime<Utc>,
    pub tags: Option<Vec<String>>,
    pub last_triggered_at: Option<DateTime<Utc>>,
    #[serde(flatten)]
    pub other_fields: Option<serde_json::Map<String, Value>>,
}

/// Extension fields holding runtime state whose diagnostics may carry target URLs.
const RUNTIME_FIELDS: [&str; 2] = ["promqlRuntime", "sqlRuntime"];

/// Sanitize runtime diagnostics in extension fields, leaving every other field untouched.
pub(super) fn sanitize_runtime_fields(fields: &mut serde_json::Map<String, Value>) {
    for name in RUNTIME_FIELDS {
        if let Some(runtime) = fields.get_mut(name) {
            if name == "promqlRuntime" {
                sanitize_promql_runtime_errors(runtime);
            } else {
                sanitize_runtime_errors(runtime);
            }
        }
    }
}

// PromQL labels are series identity, not diagnostics. Preserve only the label
// payloads at the known instance/delivery positions; a diagnostic container
// named `labels` elsewhere must still be scrubbed.
fn sanitize_promql_runtime_errors(value: &mut Value) {
    let Value::Object(fields) = value else {
        sanitize_runtime_errors(value);
        return;
    };
    for (key, value) in fields {
        match (key.as_str(), value) {
            ("instances", Value::Object(instances)) => {
                instances
                    .values_mut()
                    .for_each(sanitize_promql_entry_errors);
            }
            ("deliveries", Value::Array(deliveries)) => {
                deliveries.iter_mut().for_each(sanitize_promql_entry_errors);
            }
            (_, value) => sanitize_runtime_error_field(key, value),
        }
    }
}

fn sanitize_promql_entry_errors(value: &mut Value) {
    if let Value::Object(fields) = value {
        for (key, value) in fields {
            if key != "labels" {
                sanitize_runtime_error_field(key, value);
            }
        }
    } else {
        sanitize_runtime_errors(value);
    }
}

fn sanitize_runtime_error_field(key: &str, value: &mut Value) {
    match value {
        Value::String(error)
            if key == "error" && super::target::runtime_error_needs_redaction(error.as_str()) =>
        {
            *error = super::target::safe_runtime_error(error.as_str());
        }
        _ => sanitize_runtime_errors(value),
    }
}

/// Recursively sanitize string `error` fields, preserving the surrounding shape.
/// Containers are always descended into, including ones stored under `error`.
pub(super) fn sanitize_runtime_errors(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            for (key, value) in fields {
                sanitize_runtime_error_field(key, value);
            }
        }
        Value::Array(values) => values.iter_mut().for_each(sanitize_runtime_errors),
        _ => {}
    }
}

impl AlertConfig {
    /// Sanitize stored runtime diagnostics in place. Used when configs enter memory;
    /// the stored object keeps its contents until the next normal save.
    pub fn sanitize_runtime_diagnostics(&mut self) {
        if let Some(fields) = self.other_fields.as_mut() {
            sanitize_runtime_fields(fields);
        }
    }

    /// Filters out reserved field names from other_fields
    /// This prevents conflicts when flattening other_fields during serialization
    pub fn sanitize_other_fields(&mut self) {
        if let Some(ref mut other_fields) = self.other_fields {
            for reserved in RESERVED_FIELDS {
                if other_fields.remove(*reserved).is_some() {
                    tracing::warn!(
                        "Removed reserved field '{}' from other_fields during sanitization",
                        reserved
                    );
                }
            }

            if other_fields.is_empty() {
                self.other_fields = None;
            }
        }
    }

    pub fn to_response(mut self) -> AlertConfigResponse {
        self.sanitize_runtime_diagnostics();
        AlertConfigResponse {
            version: self.version,
            id: self.id,
            severity: self.severity,
            title: self.title,
            query: self.query,
            query_type: self.query_type,
            datasets: self.datasets,
            alert_type: {
                match self.alert_type {
                    AlertType::Threshold => "threshold",
                    AlertType::Anomaly(_) => "anomaly",
                    AlertType::Forecast(_) => "forecast",
                }
            },
            anomaly_config: {
                match &self.alert_type {
                    AlertType::Anomaly(conf) => Some(conf.clone()),
                    _ => None,
                }
            },
            forecast_config: {
                match self.alert_type {
                    AlertType::Forecast(conf) => Some(conf),
                    _ => None,
                }
            },
            threshold_config: self.threshold_config,
            eval_config: self.eval_config,
            targets: self.targets,
            state: self.state,
            notification_state: self.notification_state,
            notification_config: self.notification_config,
            created: self.created,
            tags: self.tags,
            last_triggered_at: self.last_triggered_at,
            other_fields: self.other_fields,
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AlertsSummary {
    pub total: u64,
    pub triggered: AlertsInfoByState,
    pub disabled: AlertsInfoByState,
    pub not_triggered: AlertsInfoByState,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AlertsInfoByState {
    pub total: u64,
    pub alert_info: Vec<AlertsInfo>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AlertsInfo {
    pub title: String,
    pub id: Ulid,
    pub severity: Severity,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ForecastConfig {
    pub historic_duration: String,
    pub forecast_duration: String,
}

impl ForecastConfig {
    pub fn calculate_eval_window(&self) -> Result<String, AlertError> {
        let parsed_historic_duration =
            if let Ok(historic_duration) = humantime::parse_duration(&self.historic_duration) {
                historic_duration
            } else {
                return Err(AlertError::Metadata(
                    "historicDuration should be of type humantime",
                ));
            };

        let eval_window = if parsed_historic_duration.lt(&Duration::from_secs(60 * 60 * 24 * 3)) {
            // less than 3 days = 10 mins
            "10m"
        } else {
            "30m"
        };

        Ok(eval_window.into())
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AnomalyConfig {
    pub historic_duration: String,
}

impl AnomalyConfig {
    pub fn calculate_eval_window(&self) -> Result<String, AlertError> {
        let parsed_historic_duration =
            if let Ok(historic_duration) = humantime::parse_duration(&self.historic_duration) {
                historic_duration
            } else {
                return Err(AlertError::Metadata(
                    "historicDuration should be of type humantime",
                ));
            };

        let eval_window = if parsed_historic_duration.lt(&Duration::from_secs(60 * 60 * 24 * 3)) {
            // less than 3 days = 10 mins
            "10m"
        } else {
            "30m"
        };

        Ok(eval_window.into())
    }
}

/// Result structure for alert query execution with group support
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertQueryResult {
    /// List of group results, each containing group values and the aggregate value
    pub groups: Vec<GroupResult>,
    /// True if this is a simple query without GROUP BY (single group with empty group_values)
    pub is_simple_query: bool,
}

/// Result for a single group in a GROUP BY query
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupResult {
    /// The group-by column values (empty for non-GROUP BY queries)
    pub group_values: HashMap<String, String>,
    /// The aggregate function value for this group
    pub aggregate_value: f64,
}

impl AlertQueryResult {
    /// Get the single aggregate value for simple queries (backward compatibility)
    pub fn get_single_value(&self) -> f64 {
        if self.is_simple_query && !self.groups.is_empty() {
            self.groups[0].aggregate_value
        } else {
            0.0
        }
    }
}

#[derive(Deserialize)]
pub struct NotificationStateRequest {
    pub state: String,
}

/// MTTR (Mean Time To Recovery) statistics
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MTTRStats {
    /// Total number of incidents (triggered -> not-triggered cycles)
    pub total_incidents: usize,
    /// Mean recovery time in seconds
    pub mean_seconds: f64,
    /// Median recovery time in seconds
    pub median_seconds: f64,
    /// Minimum recovery time in seconds
    pub min_seconds: f64,
    /// Maximum recovery time in seconds
    pub max_seconds: f64,
    /// All individual recovery times in seconds
    pub recovery_times_seconds: Vec<i64>,
}

impl MTTRStats {
    /// Check if there are no incidents recorded
    pub fn is_empty(&self) -> bool {
        self.total_incidents == 0
    }

    /// Create MTTRStats from a list of recovery times
    pub fn from_recovery_times(recovery_times: Vec<i64>) -> MTTRStats {
        if recovery_times.is_empty() {
            return MTTRStats::default();
        }

        let total_incidents = recovery_times.len();
        let total_recovery_time: i64 = recovery_times.iter().sum();
        let mean_seconds = total_recovery_time as f64 / total_incidents as f64;

        let min_seconds = *recovery_times.iter().min().unwrap() as f64;
        let max_seconds = *recovery_times.iter().max().unwrap() as f64;

        // Calculate median
        let median_seconds = if total_incidents == 1 {
            recovery_times[0] as f64
        } else {
            let mut sorted_times = recovery_times.clone();
            sorted_times.sort_unstable();

            if total_incidents.is_multiple_of(2) {
                let mid = total_incidents / 2;
                (sorted_times[mid - 1] + sorted_times[mid]) as f64 / 2.0
            } else {
                sorted_times[total_incidents / 2] as f64
            }
        };

        MTTRStats {
            total_incidents,
            mean_seconds,
            median_seconds,
            min_seconds,
            max_seconds,
            recovery_times_seconds: recovery_times,
        }
    }
}

impl Default for MTTRStats {
    fn default() -> Self {
        Self {
            total_incidents: 0,
            mean_seconds: 0.0,
            median_seconds: 0.0,
            min_seconds: 0.0,
            max_seconds: 0.0,
            recovery_times_seconds: Vec::new(),
        }
    }
}

/// Aggregated MTTR statistics across multiple alerts
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AggregatedMTTRStats {
    /// Overall MTTR statistics
    pub overall: MTTRStats,
    /// Number of alerts included in the calculation
    pub total_alerts: usize,
    /// Number of alerts that had incidents
    pub alerts_with_incidents: usize,
    /// Per-alert breakdown (optional, for detailed analysis)
    pub per_alert_stats: HashMap<String, MTTRStats>,
}

/// Daily MTTR statistics for a specific date
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DailyMTTRStats {
    /// Date in YYYY-MM-DD format
    pub date: NaiveDate,
    /// Aggregated MTTR statistics for this date
    pub stats: AggregatedMTTRStats,
}

/// MTTR history containing array of daily MTTR objects
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MTTRHistory {
    /// Array of daily MTTR statistics
    pub daily_stats: Vec<DailyMTTRStats>,
    pub tenant_id: Option<String>,
}

/// Query parameters for MTTR API endpoint
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MTTRQueryParams {
    pub start_date: Option<String>,
    pub end_date: Option<String>,
}

impl AggregatedMTTRStats {
    /// Calculate aggregated MTTR stats from multiple alert state entries
    pub fn from_alert_states(alert_states: Vec<AlertStateEntry>) -> Self {
        let mut all_recovery_times = Vec::new();
        let mut per_alert_stats = HashMap::new();
        let mut alerts_with_incidents = 0;

        for alert_state in &alert_states {
            let alert_stats = alert_state.get_mttr_stats();

            if !alert_stats.is_empty() {
                alerts_with_incidents += 1;
                all_recovery_times.extend(alert_stats.recovery_times_seconds.iter());

                per_alert_stats.insert(alert_state.alert_id.to_string(), alert_stats);
            }
        }

        let overall = MTTRStats::from_recovery_times(all_recovery_times);

        Self {
            overall,
            total_alerts: alert_states.len(),
            alerts_with_incidents,
            per_alert_stats,
        }
    }
}

/// Represents a single state transition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StateTransition {
    /// The alert state
    pub state: AlertState,
    /// Timestamp when this state was set/updated
    pub last_updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertStateEntry {
    /// The unique identifier for the alert
    pub alert_id: Ulid,
    pub states: Vec<StateTransition>,
    pub tenant_id: Option<String>,
}

impl StateTransition {
    /// Creates a new state transition with the current timestamp
    pub fn new(state: AlertState) -> Self {
        Self {
            state,
            last_updated_at: Utc::now(),
        }
    }
}

impl AlertStateEntry {
    /// Creates a new alert state entry with an initial state
    pub fn new(alert_id: Ulid, initial_state: AlertState, tenant_id: Option<String>) -> Self {
        Self {
            alert_id,
            states: vec![StateTransition::new(initial_state)],
            tenant_id,
        }
    }

    /// Updates the state (only adds new entry if state has changed)
    /// Returns true if the state was changed, false if it remained the same
    pub fn update_state(&mut self, new_state: AlertState) -> bool {
        match self.states.last() {
            Some(last_transition) => {
                if last_transition.state != new_state {
                    // State changed - add new transition
                    self.states.push(StateTransition::new(new_state));
                    true
                } else {
                    // If state hasn't changed, do nothing - preserve the original timestamp
                    false
                }
            }
            None => {
                // No previous states - add the first one
                self.states.push(StateTransition::new(new_state));
                true
            }
        }
    }

    /// Gets the current (latest) state
    pub fn current_state(&self) -> Option<&StateTransition> {
        self.states.last()
    }

    /// Get all recovery times (in seconds) from triggered to not-triggered
    /// Returns recovery times in chronological order
    pub fn get_recovery_times(&self) -> Vec<i64> {
        let mut recovery_times = Vec::new();
        let mut trigger_time: Option<DateTime<Utc>> = None;

        // Create a sorted view without mutating the original
        let mut sorted_states = self.states.clone();
        sorted_states.sort_by_key(|a| a.last_updated_at);

        for transition in &sorted_states {
            match transition.state {
                AlertState::Triggered => {
                    // Record when alert was triggered
                    trigger_time = Some(transition.last_updated_at);
                }
                AlertState::NotTriggered => {
                    // If we have a trigger time, calculate recovery time
                    if let Some(triggered_at) = trigger_time {
                        let recovery_duration = transition
                            .last_updated_at
                            .signed_duration_since(triggered_at);
                        let recovery_seconds = recovery_duration.num_seconds();

                        // Only include positive durations (validation against clock issues)
                        if recovery_seconds > 0 {
                            recovery_times.push(recovery_seconds);
                        } else {
                            tracing::warn!(
                                "Negative or zero recovery time detected: {} seconds. Triggered at: {}, Recovered at: {}",
                                recovery_seconds,
                                triggered_at,
                                transition.last_updated_at
                            );
                        }
                        trigger_time = None; // Reset for next cycle
                    }
                }
                AlertState::Disabled => {
                    // Ignore disabled state - it doesn't affect MTTR calculation
                    // until it's explicitly resolved (moves to not-triggered)
                }
            }
        }

        recovery_times
    }

    /// This is the method that is used for MTTR statistics
    pub fn get_mttr_stats(&self) -> MTTRStats {
        let recovery_times = self.get_recovery_times();
        MTTRStats::from_recovery_times(recovery_times)
    }
}

impl MetastoreObject for AlertStateEntry {
    fn get_object_id(&self) -> String {
        self.alert_id.to_string()
    }

    fn get_object_path(&self) -> String {
        alert_state_json_path(self.alert_id, &self.tenant_id).to_string()
    }
}

impl MetastoreObject for AlertConfig {
    fn get_object_id(&self) -> String {
        self.id.to_string()
    }

    fn get_object_path(&self) -> String {
        alert_json_path(self.id, &self.tenant_id).to_string()
    }
}

impl MetastoreObject for MTTRHistory {
    fn get_object_id(&self) -> String {
        "mttr".to_string()
    }

    fn get_object_path(&self) -> String {
        mttr_json_path(&self.tenant_id).to_string()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use serde_json::{Map, Value, json};

    use super::{AlertConfig, AlertRequest, sanitize_runtime_fields};
    use crate::alerts::AlertError;

    pub(crate) const REDACTED: &str = "Request failed (URL details redacted)";

    /// Extension fields as stored by older builds, with raw delivery URLs in errors.
    pub(crate) fn legacy_runtime_fields() -> Map<String, Value> {
        let labels = json!({
            "host":"a",
            "error":format!("https://metric.example/failure/{}", "é".repeat(1500)),
            "runbook":"https://runbook.example/keep"
        });
        let delivery = |error: &str| {
            json!({"labels":labels.clone(),"value":2.0,"firing":true,
                "target":"01ARZ3NDEKTSV4RRFFQ69G5FAV","attempts":3,"error":error})
        };
        let Value::Object(fields) = json!({
            "promqlConfig":{"holdDuration":"5m"},
            "executionIdentity":{"userId":"owner","tenantId":"DEFAULT_TENANT"},
            "promqlRuntime":{
                "health":"error",
                "error":"error sending request for url (https://user:SECRET-PASS@am.example/api?token=SECRET-TOKEN#frag)",
                "lastEvaluatedAt":"2026-01-01T00:00:00Z",
                "instances":{
                    "a":{"labels":labels,"state":"firing","pendingSince":null,
                        "lastSeen":"2026-01-01T00:00:00Z","value":2.0},
                    "b":{"labels":{"host":"b","error":"é".repeat(3000)},"state":"resolved",
                        "pendingSince":null,"lastSeen":"2026-01-01T00:00:00Z","value":0.0}
                },
                "diagnostics":{"error":{"labels":{"error":"https://hook.example/SECRET-DIAGNOSTIC-LABEL"}}},
                "deliveries":[
                    delivery("HTTP status server error (500) for url (HTTP://hook.example/SECRET-PATH)"),
                    delivery("Notification delivery timed out"),
                ]
            },
            "sqlRuntime":{
                "runs":[
                    {"error":"hTtPs://hook.example/SECRET-SQL"},
                    {"nested":{"error":"é".repeat(3000)}},
                    {"error":42}
                ],
                // Containers stored directly under `error` are still descended into.
                "error":{"error":"https://user:SECRET-NESTED@host.example/token","code":7},
                "history":{"error":[
                    {"error":"https://hook.example/SECRET-ARRAY"},
                    [{"error":{"error":"http://hook.example/SECRET-DEEP"}}],
                    "plain array entry",
                    null
                ]}
            },
            "customNote":{"error":"https://docs.example/keep-this"}
        }) else {
            unreachable!()
        };
        fields
    }

    /// `legacy_runtime_fields` with only the runtime `error` strings sanitized.
    pub(crate) fn sanitized_runtime_fields() -> Map<String, Value> {
        let mut fields = legacy_runtime_fields();
        fields["promqlRuntime"]["error"] = REDACTED.into();
        fields["promqlRuntime"]["deliveries"][0]["error"] = REDACTED.into();
        fields["promqlRuntime"]["diagnostics"]["error"]["labels"]["error"] = REDACTED.into();
        fields["sqlRuntime"]["runs"][0]["error"] = REDACTED.into();
        fields["sqlRuntime"]["runs"][1]["nested"]["error"] = "é".repeat(1024).into();
        fields["sqlRuntime"]["error"]["error"] = REDACTED.into();
        fields["sqlRuntime"]["history"]["error"][0]["error"] = REDACTED.into();
        fields["sqlRuntime"]["history"]["error"][1][0]["error"]["error"] = REDACTED.into();
        fields
    }

    pub(crate) fn legacy_alert_json(state: &str) -> Value {
        let mut alert = json!({
            "version":"v2","id":ulid::Ulid::new(),"severity":"high","title":"Legacy",
            "queryType":"promql","query":"up","datasets":["metrics"],"alertType":"threshold",
            "thresholdConfig":{"operator":">","value":1.0},
            "evalConfig":{"rollingWindow":{"evalStart":"5m","evalEnd":"now","evalFrequency":1}},
            "targets":[],"state":state,"notificationState":"notify","notificationConfig":{"interval":1},
            "created":"2026-01-01T00:00:00Z","tags":["prod"]
        });
        alert
            .as_object_mut()
            .unwrap()
            .extend(legacy_runtime_fields());
        alert
    }

    #[test]
    fn runtime_sanitization_only_touches_runtime_error_strings() {
        let mut fields = legacy_runtime_fields();
        sanitize_runtime_fields(&mut fields);
        assert_eq!(fields, sanitized_runtime_fields());
        // Idempotent: a second pass leaves the result unchanged.
        sanitize_runtime_fields(&mut fields);
        assert_eq!(fields, sanitized_runtime_fields());
    }

    #[test]
    fn detail_response_sanitizes_legacy_runtime_and_keeps_shape() {
        let raw = legacy_alert_json("triggered");
        let config: AlertConfig = serde_json::from_value(raw.clone()).unwrap();
        let response = serde_json::to_value(config.to_response()).unwrap();

        let text = response.to_string();
        for secret in [
            "SECRET-PASS",
            "SECRET-TOKEN",
            "SECRET-PATH",
            "SECRET-SQL",
            "SECRET-NESTED",
            "SECRET-ARRAY",
            "SECRET-DEEP",
            "SECRET-DIAGNOSTIC-LABEL",
        ] {
            assert!(!text.contains(secret), "{secret} leaked in: {text}");
        }
        for (key, value) in sanitized_runtime_fields() {
            assert_eq!(response[&key], value, "{key}");
        }
        for key in [
            "id",
            "title",
            "query",
            "queryType",
            "datasets",
            "state",
            "tags",
        ] {
            assert_eq!(response[key], raw[key], "{key}");
        }
    }

    #[tokio::test]
    async fn alert_request_sanitizes_client_runtime_extras() {
        let mut request = alert_request("code", "SELECT COUNT(*) FROM \"logs-a\"", &[]);
        let mut extras = legacy_runtime_fields();
        extras.remove("executionIdentity");
        request.other_fields = Some(extras);

        let config = request.into(None).await.unwrap();

        let mut expected = sanitized_runtime_fields();
        expected.remove("executionIdentity");
        assert_eq!(config.other_fields, Some(expected));
    }

    fn alert_request(query_type: &str, query: &str, datasets: &[&str]) -> AlertRequest {
        serde_json::from_value(serde_json::json!({
            "severity": "high",
            "title": "Test alert",
            "alertType": "threshold",
            "queryType": query_type,
            "query": query,
            "thresholdConfig": {"operator": ">", "value": 1.0},
            "evalConfig": {
                "rollingWindow": {
                    "evalStart": "10 minutes",
                    "evalEnd": "now",
                    "evalFrequency": 10
                }
            },
            "targets": [],
            "notificationConfig": {"interval": 1},
            "datasets": datasets
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn alert_request_uses_supplied_id() {
        let id = ulid::Ulid::new();
        let mut payload = serde_json::to_value(alert_request(
            "code",
            "SELECT COUNT(*) FROM \"logs-a\"",
            &[],
        ))
        .unwrap();
        payload["id"] = serde_json::json!(id);
        payload["team"] = serde_json::json!("platform");

        let request: AlertRequest = serde_json::from_value(payload).unwrap();
        let config = request.into(None).await.unwrap();

        assert_eq!(config.id, id);
        // The ID is a field of the request, not one of its extra fields
        let extra = config.other_fields.expect("the extra field is kept");
        assert_eq!(extra.keys().collect::<Vec<_>>(), ["team"]);
    }

    #[tokio::test]
    async fn alert_request_without_id_gets_a_new_one_each_time() {
        let request = || alert_request("code", "SELECT COUNT(*) FROM \"logs-a\"", &[]);
        let (first, second) = (request(), request());
        assert_ne!(first.id, second.id);
        let id = first.id;
        assert_eq!(first.into(None).await.unwrap().id, id);
    }

    #[test]
    fn alert_request_rejects_an_id_that_is_not_a_ulid() {
        for id in [
            "",
            "not-a-ulid",
            "../../etc/passwd",
            "01ARZ3NDEKTSV4RRFFQ69G5FA",
        ] {
            let mut payload = serde_json::to_value(alert_request(
                "code",
                "SELECT COUNT(*) FROM \"logs-a\"",
                &[],
            ))
            .unwrap();
            payload["id"] = serde_json::json!(id);
            assert!(
                serde_json::from_value::<AlertRequest>(payload).is_err(),
                "{id:?}"
            );
        }
    }

    #[tokio::test]
    async fn sql_alert_request_accepts_multiple_datasets() {
        let request = alert_request(
            "code",
            "SELECT COUNT(*) FROM \"logs-a\" UNION ALL SELECT COUNT(*) FROM \"logs-b\"",
            &[],
        );

        let config = request.into(None).await.unwrap();

        assert_eq!(config.datasets, ["logs-a", "logs-b"]);
    }

    #[tokio::test]
    async fn builder_alert_request_rejects_multiple_datasets() {
        let request = alert_request(
            "builder",
            "SELECT COUNT(*) FROM \"logs-a\" UNION ALL SELECT COUNT(*) FROM \"logs-b\"",
            &[],
        );

        let error = request.into(None).await.unwrap_err();

        assert!(matches!(error, AlertError::ValidationFailure(_)));
    }

    #[tokio::test]
    async fn promql_alert_request_rejects_multiple_datasets() {
        let request = alert_request("promql", "up", &["metrics-a", "metrics-b"]);

        let error = request.into(None).await.unwrap_err();

        assert!(matches!(
            error,
            AlertError::ValidationFailure(message)
                if message == "Alert should include only one dataset. Found: [\"metrics-a\", \"metrics-b\"]"
        ));
    }

    /// Ignored microbenchmark for the response path: the existing clone + serialize
    /// of runtime extension fields versus clone + sanitize + serialize. It measures
    /// per-response/runtime overhead only, not whole-server throughput. Run with
    /// `cargo test --release --lib bench_runtime_sanitization -- --ignored --nocapture`.
    #[test]
    #[ignore = "microbenchmark; run explicitly with --ignored --nocapture"]
    fn bench_runtime_sanitization_overhead() {
        use std::hint::black_box;
        use std::time::Instant;

        const WARMUP: usize = 500;
        const ITERATIONS: usize = 2_000;
        const ROUNDS: usize = 6;

        fn fixture(errors: &[String]) -> Map<String, Value> {
            let instances: Map<String, Value> = (0..50)
                .map(|i| {
                    let state = if i % 3 == 0 { "firing" } else { "resolved" };
                    (
                        format!("host={i}"),
                        json!({"labels":{"host":format!("host-{i}"),"region":"us-east-1"},
                            "state":state,"pendingSince":null,
                            "lastSeen":"2026-01-01T00:00:00Z","value":i as f64}),
                    )
                })
                .collect();
            let deliveries: Vec<Value> = (0..20)
                .map(|i| {
                    json!({"labels":{"host":format!("host-{i}")},"value":i as f64,"firing":true,
                        "target":"01ARZ3NDEKTSV4RRFFQ69G5FAV","attempts":1,
                        "error":errors[i % errors.len()]})
                })
                .collect();
            let Value::Object(fields) = json!({
                "promqlConfig":{"holdDuration":"5m"},
                "executionIdentity":{"userId":"owner","tenantId":"DEFAULT_TENANT"},
                "promqlRuntime":{"health":"error","error":errors[0],
                    "lastEvaluatedAt":"2026-01-01T00:00:00Z",
                    "instances":instances,"deliveries":deliveries}
            }) else {
                unreachable!()
            };
            fields
        }

        fn serialize(fields: &Map<String, Value>, sanitize: bool) -> Vec<u8> {
            let mut fields = black_box(fields).clone();
            if sanitize {
                sanitize_runtime_fields(&mut fields);
            }
            black_box(serde_json::to_vec(black_box(&fields)).unwrap())
        }

        /// Nanoseconds per operation for one round of `iterations` calls.
        fn run(fields: &Map<String, Value>, sanitize: bool, iterations: usize) -> f64 {
            let start = Instant::now();
            for _ in 0..iterations {
                black_box(serialize(fields, sanitize));
            }
            start.elapsed().as_nanos() as f64 / iterations as f64
        }

        fn median(mut samples: Vec<f64>) -> f64 {
            samples.sort_by(f64::total_cmp);
            let mid = samples.len() / 2;
            if samples.len().is_multiple_of(2) {
                (samples[mid - 1] + samples[mid]) / 2.0
            } else {
                samples[mid]
            }
        }

        let clean = fixture(&[
            "Notification delivery timed out".into(),
            "HTTP status server error (503 Service Unavailable)".into(),
            "error sending request".into(),
        ]);
        let legacy = fixture(&[
            "error sending request for url (https://user:secret@am.example/api/v2/alerts?token=abc)"
                .into(),
            format!(
                "HTTP status client error (401 Unauthorized) for url (http://hook.example/{}?key=secret)",
                "p".repeat(4000)
            ),
            "x".repeat(5000),
        ]);

        // Correctness checks run outside the timed section.
        assert_eq!(serialize(&clean, false), serialize(&clean, true));
        let sanitized_legacy = String::from_utf8(serialize(&legacy, true)).unwrap();
        for needle in ["://", "secret", "token="] {
            assert!(
                !sanitized_legacy.contains(needle),
                "{needle} survived sanitization"
            );
        }

        println!(
            "Response-path microbenchmark: clone+serialize vs clone+sanitize+serialize; \
             not whole-server throughput. Medians of {ROUNDS} rounds x {ITERATIONS} iterations."
        );
        for (name, fields) in [
            ("clean typical", &clean),
            ("legacy credential URL", &legacy),
        ] {
            run(fields, false, WARMUP);
            run(fields, true, WARMUP);
            let (mut baseline, mut sanitized) = (Vec::new(), Vec::new());
            for round in 0..ROUNDS {
                // Alternate order so warm caches and frequency scaling favour neither side.
                let order = if round % 2 == 0 {
                    [false, true]
                } else {
                    [true, false]
                };
                for sanitize in order {
                    let ns = run(fields, sanitize, ITERATIONS);
                    if sanitize {
                        sanitized.push(ns);
                    } else {
                        baseline.push(ns);
                    }
                }
            }
            let baseline_ns = median(baseline);
            let sanitized_ns = median(sanitized);
            let baseline_bytes = serialize(fields, false).len();
            let sanitized_bytes = serialize(fields, true).len();
            println!(
                "{name}: baseline {baseline_ns:.0} ns/op, sanitized {sanitized_ns:.0} ns/op, \
                 ratio {:.3}, payload {baseline_bytes} -> {sanitized_bytes} bytes",
                sanitized_ns / baseline_ns
            );
        }
    }
}

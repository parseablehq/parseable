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

use actix_web::http::StatusCode;
use actix_web::http::header::ContentType;
use arrow_schema::{ArrowError, DataType, Schema};
use async_trait::async_trait;
use chrono::Utc;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::{
    BinaryExpr, LogicalPlan, Operator, Projection, utils::find_aggregate_exprs,
};
use datafusion::prelude::Expr;
use datafusion::sql::sqlparser::parser::ParserError;
use derive_more::FromStrError;
use serde_json::{Error as SerdeError, Value as JsonValue};
use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;
use std::thread;
// use std::time::Duration;
use tokio::sync::oneshot::{Receiver, Sender};
use tokio::sync::{RwLock, mpsc};
use tokio::task::JoinHandle;
use tracing::{error, trace, warn};
use ulid::Ulid;

pub mod alert_enums;
pub mod alert_structs;
pub mod alert_traits;
pub mod alert_types;
pub mod alerts_utils;
pub mod outbound_http_policy;
pub mod target;

pub use crate::alerts::alert_enums::{
    AggregateFunction, AlertOperator, AlertQueryType, AlertState, AlertTask, AlertType,
    AlertVersion, EvalConfig, NotificationState, Severity,
};
pub use crate::alerts::alert_structs::{
    AlertConfig, AlertInfo, AlertRequest, AlertStateEntry, Alerts, AlertsInfo, AlertsInfoByState,
    AlertsSummary, BasicAlertFields, Context, DeploymentInfo, RollingWindow, StateTransition,
    ThresholdConfig,
};
use crate::alerts::alert_traits::{AlertManagerTrait, AlertTrait};
use crate::alerts::alert_types::ThresholdAlert;
use crate::alerts::target::{NotificationConfig, TARGETS};
use crate::handlers::http::fetch_schema;
use crate::metastore::MetastoreError;
use crate::parseable::{DEFAULT_TENANT, PARSEABLE, StreamNotFound};
use crate::query::{QUERY_SESSION, resolve_stream_names, verify_read_only_plan};
use crate::rbac::Users;
use crate::rbac::map::{SessionKey, sessions};
use crate::rbac::policy::require_writer_access_for_session;
use crate::sse::{SSE_HANDLER, SSEAlertInfo, SSEEvent};
use crate::storage;
use crate::storage::ObjectStorageError;
use crate::sync::alert_runtime;
use crate::utils::{
    WhereConfigOperator, get_tenant_id_from_key, user_auth_for_datasets, user_auth_for_query,
};

// these types describe the scheduled task for an alert
pub type ScheduledTaskHandlers = (JoinHandle<()>, Receiver<()>, Sender<()>);

pub const CURRENT_ALERTS_VERSION: &str = "v2";

pub static ALERTS: RwLock<Option<Arc<dyn AlertManagerTrait>>> = RwLock::const_new(None);

pub async fn get_alert_manager() -> Arc<dyn AlertManagerTrait> {
    let guard = ALERTS.read().await;
    if let Some(manager) = guard.as_ref() {
        manager.clone()
    } else {
        drop(guard);
        let mut write_guard = ALERTS.write().await;
        if write_guard.is_none() {
            *write_guard = Some(Arc::new(create_default_alerts_manager()));
        }
        write_guard.as_ref().unwrap().clone()
    }
}

pub async fn set_alert_manager(manager: Arc<dyn AlertManagerTrait>) {
    *ALERTS.write().await = Some(manager);
}

fn ensure_schedulable_in_oss(alert: &dyn AlertTrait) -> Result<(), AlertError> {
    if matches!(alert.get_alert_type(), AlertType::Threshold)
        && alert.get_query_type() == AlertQueryType::Promql
    {
        return Err(AlertError::NotPresentInOSS("promql alerts"));
    }

    Ok(())
}

async fn parse_alert_config(alert_bytes: &[u8], tenant: &Option<String>) -> Option<AlertConfig> {
    let json_value: JsonValue = match serde_json::from_slice(alert_bytes) {
        Ok(val) => val,
        Err(e) => {
            error!("Failed to parse alert JSON: {e}");
            return None;
        }
    };

    match json_value["version"].as_str() {
        Some("v1") => migrate_v1_alert(&json_value, tenant, "Failed to migrate v1 alert").await,
        Some(_) if json_value["query"].is_null() || json_value.get("stream").is_some() => {
            migrate_v1_alert(&json_value, tenant, "Failed to migrate v1 alert").await
        }
        Some(_) => match serde_json::from_value::<AlertConfig>(json_value) {
            Ok(alert) => Some(alert),
            Err(e) => {
                error!("Failed to parse v2 alert: {e}");
                None
            }
        },
        None => {
            warn!("Found alert without version field, assuming v1 and migrating");
            migrate_v1_alert(
                &json_value,
                tenant,
                "Failed to migrate alert without version",
            )
            .await
        }
    }
}

async fn migrate_v1_alert(
    json_value: &JsonValue,
    tenant: &Option<String>,
    error_context: &str,
) -> Option<AlertConfig> {
    match AlertConfig::migrate_from_v1(json_value, tenant).await {
        Ok(migrated) => Some(migrated),
        Err(e) => {
            error!("{error_context}: {e}");
            None
        }
    }
}

fn alert_from_config_oss(alert: AlertConfig) -> Result<Box<dyn AlertTrait>, AlertError> {
    match &alert.alert_type {
        AlertType::Threshold => Ok(Box::new(ThresholdAlert::from(alert)) as Box<dyn AlertTrait>),
        AlertType::Anomaly(_) => Err(AlertError::NotPresentInOSS("anomaly")),
        AlertType::Forecast(_) => Err(AlertError::NotPresentInOSS("forecast")),
    }
}

pub fn create_default_alerts_manager() -> Alerts {
    let (tx, rx) = mpsc::channel::<AlertTask>(1000);
    let alerts = Alerts {
        alerts: RwLock::new(HashMap::new()),
        sender: tx,
    };
    thread::spawn(|| alert_runtime(rx));
    alerts
}

fn alert_tenant_from_storage_key(tenant: &str) -> Option<String> {
    (!tenant.is_empty() && tenant != DEFAULT_TENANT).then(|| tenant.to_owned())
}

pub async fn user_auth_for_alert_config(
    session: &SessionKey,
    alert: &AlertConfig,
) -> Result<(), actix_web::Error> {
    match alert.query_type {
        AlertQueryType::Builder | AlertQueryType::Code => {
            user_auth_for_query(session, &alert.query).await
        }
        AlertQueryType::Promql => {
            let [dataset] = alert.datasets.as_slice() else {
                return Err(actix_web::error::ErrorUnauthorized(
                    "User does not have access to PromQL alert stream",
                ));
            };

            let tenant_id = get_tenant_id_from_key(session);
            let permissions = Users.get_permissions(session);
            user_auth_for_datasets(&permissions, std::slice::from_ref(dataset), &tenant_id).await
        }
    }
}

/// Alert definitions may only be created or moved onto streams where the caller has
/// Writer-or-higher access. Reader query access, including row-policy access, is insufficient.
pub async fn user_writer_auth_for_alert_config(
    session: &SessionKey,
    alert: &AlertConfig,
) -> Result<(), actix_web::Error> {
    let datasets = match alert.query_type {
        AlertQueryType::Builder | AlertQueryType::Code => resolve_stream_names(&alert.query)
            .map_err(|error| {
                actix_web::error::ErrorBadRequest(format!("Failed to extract table names: {error}"))
            })?,
        AlertQueryType::Promql => alert.datasets.clone(),
    };
    let tenant_id = get_tenant_id_from_key(session);
    require_writer_access_for_session(session, &tenant_id, &datasets)
        .map_err(actix_web::error::ErrorUnauthorized)
}

impl AlertConfig {
    /// Migration function to convert v1 alerts to v2 structure
    pub async fn migrate_from_v1(
        alert_json: &JsonValue,
        tenant_id: &Option<String>,
    ) -> Result<AlertConfig, AlertError> {
        let basic_fields = Self::parse_basic_fields(alert_json)?;
        let alert_info = format!("Alert '{}' (ID: {})", basic_fields.title, basic_fields.id);

        let query = Self::build_query_from_v1(alert_json, &alert_info, tenant_id).await?;
        let datasets = resolve_stream_names(&query)?;
        let threshold_config = Self::extract_threshold_config(alert_json, &alert_info)?;
        let eval_config = Self::extract_eval_config(alert_json, &alert_info)?;
        let targets = Self::extract_targets(alert_json, &alert_info)?;
        let state = Self::extract_state(alert_json);

        // Create the migrated v2 alert
        let migrated_alert = AlertConfig {
            version: AlertVersion::V2,
            id: basic_fields.id,
            severity: basic_fields.severity,
            title: basic_fields.title,
            query,
            query_type: AlertQueryType::Builder,
            datasets,
            alert_type: AlertType::Threshold,
            threshold_config,
            eval_config,
            targets,
            state,
            notification_state: NotificationState::Notify,
            notification_config: NotificationConfig::default(),
            created: Utc::now(),
            tags: None,
            last_triggered_at: None,
            other_fields: None,
            tenant_id: tenant_id.clone(),
        };

        // Save the migrated alert back to storage
        PARSEABLE
            .metastore
            .put_alert(&migrated_alert, tenant_id)
            .await?;

        Ok(migrated_alert)
    }

    /// Parse basic fields common between v1 and v2 alerts
    fn parse_basic_fields(alert_json: &JsonValue) -> Result<BasicAlertFields, AlertError> {
        let id: Ulid = alert_json["id"]
            .as_str()
            .ok_or_else(|| AlertError::CustomError("Missing id in v1 alert".to_string()))?
            .parse()
            .map_err(|_| AlertError::CustomError("Invalid id format in v1 alert".to_string()))?;

        let title = alert_json["title"]
            .as_str()
            .ok_or_else(|| {
                AlertError::CustomError(format!("Missing title in v1 alert (ID: {id})"))
            })?
            .to_string();

        let severity_str = alert_json["severity"].as_str().ok_or_else(|| {
            AlertError::CustomError(format!("Missing severity in v1 alert '{title}' (ID: {id})"))
        })?;

        let severity = match severity_str.to_lowercase().as_str() {
            "critical" => Severity::Critical,
            "high" => Severity::High,
            "medium" => Severity::Medium,
            "low" => Severity::Low,
            _ => Severity::Medium, // default
        };

        Ok(BasicAlertFields {
            id,
            title,
            severity,
        })
    }

    /// Build SQL query from v1 alert structure
    async fn build_query_from_v1(
        alert_json: &JsonValue,
        alert_info: &str,
        tenant_id: &Option<String>,
    ) -> Result<String, AlertError> {
        let stream = alert_json["stream"].as_str().ok_or_else(|| {
            AlertError::CustomError(format!("Missing stream in v1 alert for {alert_info}"))
        })?;

        let aggregates = &alert_json["aggregates"];
        let aggregate_config = &aggregates["aggregateConfig"][0];

        let aggregate_function = Self::parse_aggregate_function(aggregate_config, alert_info)?;
        let base_query =
            Self::build_base_query(&aggregate_function, aggregate_config, stream, alert_info)?;
        let final_query =
            Self::add_where_conditions(base_query, aggregate_config, stream, alert_info, tenant_id)
                .await?;

        Ok(final_query)
    }

    /// Parse aggregate function from v1 config
    fn parse_aggregate_function(
        aggregate_config: &JsonValue,
        alert_info: &str,
    ) -> Result<AggregateFunction, AlertError> {
        let aggregate_function_str =
            aggregate_config["aggregateFunction"]
                .as_str()
                .ok_or_else(|| {
                    AlertError::CustomError(format!(
                        "Missing aggregateFunction in v1 alert for {alert_info}"
                    ))
                })?;

        match aggregate_function_str.to_lowercase().as_str() {
            "avg" => Ok(AggregateFunction::Avg),
            "count" => Ok(AggregateFunction::Count),
            "countdistinct" => Ok(AggregateFunction::CountDistinct),
            "min" => Ok(AggregateFunction::Min),
            "max" => Ok(AggregateFunction::Max),
            "sum" => Ok(AggregateFunction::Sum),
            _ => Err(AlertError::CustomError(format!(
                "Unsupported aggregate function: {aggregate_function_str} for {alert_info}"
            ))),
        }
    }

    /// Build base SQL query without WHERE conditions
    fn build_base_query(
        aggregate_function: &AggregateFunction,
        aggregate_config: &JsonValue,
        stream: &str,
        _alert_info: &str,
    ) -> Result<String, AlertError> {
        let column = aggregate_config["column"].as_str().unwrap_or("*");

        let query = match aggregate_function {
            AggregateFunction::CountDistinct => {
                if column == "*" {
                    format!("SELECT COUNT(*) as alert_value FROM \"{stream}\"")
                } else {
                    format!("SELECT COUNT(DISTINCT \"{column}\") as alert_value FROM \"{stream}\"")
                }
            }
            _ => {
                if column == "*" {
                    format!(
                        "SELECT {}(*) as alert_value FROM \"{stream}\"",
                        aggregate_function.to_string().to_uppercase()
                    )
                } else if matches!(aggregate_function, AggregateFunction::Count) && column != "*" {
                    // COUNT with specific column should handle NULLs differently
                    format!("SELECT COUNT(\"{column}\") as alert_value FROM \"{stream}\"")
                } else {
                    format!(
                        "SELECT {}(\"{column}\") as alert_value FROM \"{stream}\"",
                        aggregate_function.to_string().to_uppercase()
                    )
                }
            }
        };
        Ok(query)
    }

    /// Add WHERE conditions to the base query with data type conversion
    async fn add_where_conditions(
        base_query: String,
        aggregate_config: &JsonValue,
        stream: &str,
        alert_info: &str,
        tenant_id: &Option<String>,
    ) -> Result<String, AlertError> {
        let Some(conditions) = aggregate_config["conditions"].as_object() else {
            return Ok(base_query);
        };

        let Some(condition_config) = conditions["conditionConfig"].as_array() else {
            return Ok(base_query);
        };

        if condition_config.is_empty() {
            return Ok(base_query);
        }

        // Fetch the stream schema for data type conversion
        let schema = match fetch_schema(stream, tenant_id).await {
            Ok(schema) => schema,
            Err(e) => {
                return Err(AlertError::CustomError(format!(
                    "Failed to fetch schema for stream '{stream}' during migration of {alert_info}: {e}. Migration cannot proceed without schema information."
                )));
            }
        };

        let mut where_clauses = Vec::new();
        for condition in condition_config {
            let column = condition["column"].as_str().unwrap_or("");
            if column.is_empty() {
                warn!("Skipping WHERE condition with empty column name for {alert_info}");
                continue;
            }
            let operator_str = condition["operator"].as_str().unwrap_or("=");
            let value = condition["value"].as_str().unwrap_or("");

            let operator = Self::parse_where_operator(operator_str);
            let where_clause = Self::format_where_clause_with_types(
                column, &operator, value, &schema, alert_info,
            )?;
            where_clauses.push(where_clause);
        }

        let logical_op = conditions["operator"].as_str().unwrap_or("and");
        let where_clause = where_clauses.join(&format!(" {} ", logical_op.to_uppercase()));

        Ok(format!("{base_query} WHERE {where_clause}"))
    }

    /// Parse WHERE operator from string
    fn parse_where_operator(operator_str: &str) -> WhereConfigOperator {
        match operator_str {
            "=" => WhereConfigOperator::Equal,
            "!=" => WhereConfigOperator::NotEqual,
            "<" => WhereConfigOperator::LessThan,
            ">" => WhereConfigOperator::GreaterThan,
            "<=" => WhereConfigOperator::LessThanOrEqual,
            ">=" => WhereConfigOperator::GreaterThanOrEqual,
            "is null" => WhereConfigOperator::IsNull,
            "is not null" => WhereConfigOperator::IsNotNull,
            "ilike" => WhereConfigOperator::ILike,
            "contains" => WhereConfigOperator::Contains,
            "begins with" => WhereConfigOperator::BeginsWith,
            "ends with" => WhereConfigOperator::EndsWith,
            "does not contain" => WhereConfigOperator::DoesNotContain,
            "does not begin with" => WhereConfigOperator::DoesNotBeginWith,
            "does not end with" => WhereConfigOperator::DoesNotEndWith,
            _ => WhereConfigOperator::Equal, // default fallback
        }
    }

    /// Format a single WHERE clause with proper data type conversion
    fn format_where_clause_with_types(
        column: &str,
        operator: &WhereConfigOperator,
        value: &str,
        schema: &Schema,
        alert_info: &str,
    ) -> Result<String, AlertError> {
        match operator {
            WhereConfigOperator::IsNull | WhereConfigOperator::IsNotNull => {
                Ok(format!("\"{column}\" {}", operator.as_str()))
            }
            WhereConfigOperator::Contains => Ok(format!(
                "\"{column}\" LIKE '%{}%'",
                value.replace('\'', "''")
            )),
            WhereConfigOperator::BeginsWith => Ok(format!(
                "\"{column}\" LIKE '{}%'",
                value.replace('\'', "''")
            )),
            WhereConfigOperator::EndsWith => Ok(format!(
                "\"{column}\" LIKE '%{}'",
                value.replace('\'', "''")
            )),
            WhereConfigOperator::DoesNotContain => Ok(format!(
                "\"{column}\" NOT LIKE '%{}%'",
                value.replace('\'', "''")
            )),
            WhereConfigOperator::DoesNotBeginWith => Ok(format!(
                "\"{column}\" NOT LIKE '{}%'",
                value.replace('\'', "''")
            )),
            WhereConfigOperator::DoesNotEndWith => Ok(format!(
                "\"{column}\" NOT LIKE '%{}'",
                value.replace('\'', "''")
            )),
            WhereConfigOperator::ILike => Ok(format!(
                "\"{column}\" ILIKE '{}'",
                value.replace('\'', "''")
            )),
            _ => {
                // Standard operators: =, !=, <, >, <=, >=
                let formatted_value =
                    Self::convert_value_by_data_type(column, value, schema, alert_info)?;
                Ok(format!(
                    "\"{column}\" {} {formatted_value}",
                    operator.as_str()
                ))
            }
        }
    }

    /// Convert string value to appropriate data type based on schema
    fn convert_value_by_data_type(
        column: &str,
        value: &str,
        schema: &Schema,
        alert_info: &str,
    ) -> Result<String, AlertError> {
        // Find the field in the schema
        let field = schema.fields().iter().find(|f| f.name() == column);
        let Some(field) = field else {
            // Column not found in schema, fail migration
            return Err(AlertError::CustomError(format!(
                "Column '{column}' not found in stream schema during migration of {alert_info}. Available columns: [{}]",
                schema
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        };

        match field.data_type() {
            DataType::Float64 => {
                match value.parse::<f64>() {
                    Ok(float_val) => Ok(float_val.to_string()), // Raw number without quotes
                    Err(_) => Err(AlertError::CustomError(format!(
                        "Failed to parse value '{value}' as float64 for column '{column}' during migration of {alert_info}",
                    ))),
                }
            }
            DataType::Int64 => {
                match value.parse::<i64>() {
                    Ok(int_val) => Ok(int_val.to_string()), // Raw number without quotes
                    Err(_) => Err(AlertError::CustomError(format!(
                        "Failed to parse value '{value}' as int64 for column '{column}' during migration of {alert_info}",
                    ))),
                }
            }
            DataType::Boolean => {
                match value.to_lowercase().parse::<bool>() {
                    Ok(bool_val) => Ok(bool_val.to_string()), // Raw boolean without quotes
                    Err(_) => Err(AlertError::CustomError(format!(
                        "Failed to parse value '{value}' as boolean for column '{column}' during migration of {alert_info}",
                    ))),
                }
            }
            DataType::Date32 | DataType::Date64 => {
                // For date types, try to validate the format but keep as quoted string in SQL
                match chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d") {
                    Ok(_) => Ok(format!("'{}'", value.replace('\'', "''"))),
                    Err(_) => {
                        // Try ISO format
                        match value.parse::<chrono::DateTime<chrono::Utc>>() {
                            Ok(_) => Ok(format!("'{}'", value.replace('\'', "''"))),
                            Err(_) => Err(AlertError::CustomError(format!(
                                "Failed to parse value '{value}' as date for column '{column}' during migration of {alert_info}",
                            ))),
                        }
                    }
                }
            }
            DataType::Timestamp(..) => {
                // For timestamp types, try to validate but keep as quoted string in SQL
                match value.parse::<chrono::DateTime<chrono::Utc>>() {
                    Ok(_) => Ok(format!("'{}'", value.replace('\'', "''"))),
                    Err(_) => Err(AlertError::CustomError(format!(
                        "Failed to parse value '{value}' as timestamp for column '{column}' during migration of {alert_info}",
                    ))),
                }
            }
            _ => {
                // For all other data types (string, binary, etc.), use string with quotes
                Ok(format!("'{}'", value.replace('\'', "''")))
            }
        }
    }

    /// Extract threshold configuration from v1 alert
    fn extract_threshold_config(
        alert_json: &JsonValue,
        alert_info: &str,
    ) -> Result<ThresholdConfig, AlertError> {
        let aggregates = &alert_json["aggregates"];
        let aggregate_config = &aggregates["aggregateConfig"][0];

        let threshold_operator = aggregate_config["operator"].as_str().ok_or_else(|| {
            AlertError::CustomError(format!("Missing operator in v1 alert for {alert_info}"))
        })?;

        let threshold_value = aggregate_config["value"].as_f64().ok_or_else(|| {
            AlertError::CustomError(format!("Missing value in v1 alert for {alert_info}"))
        })?;

        let operator = match threshold_operator {
            ">" => AlertOperator::GreaterThan,
            "<" => AlertOperator::LessThan,
            "=" => AlertOperator::Equal,
            "!=" => AlertOperator::NotEqual,
            ">=" => AlertOperator::GreaterThanOrEqual,
            "<=" => AlertOperator::LessThanOrEqual,
            _ => AlertOperator::GreaterThan, // default
        };

        Ok(ThresholdConfig {
            operator,
            value: threshold_value,
        })
    }

    /// Extract evaluation configuration from v1 alert
    fn extract_eval_config(
        alert_json: &JsonValue,
        alert_info: &str,
    ) -> Result<EvalConfig, AlertError> {
        let rolling_window = &alert_json["evalConfig"]["rollingWindow"];

        let eval_start = rolling_window["evalStart"]
            .as_str()
            .ok_or_else(|| {
                AlertError::CustomError(format!("Missing evalStart in v1 alert for {alert_info}"))
            })?
            .to_string();

        let eval_end = rolling_window["evalEnd"]
            .as_str()
            .ok_or_else(|| {
                AlertError::CustomError(format!("Missing evalEnd in v1 alert for {alert_info}"))
            })?
            .to_string();

        let eval_frequency = rolling_window["evalFrequency"].as_u64().ok_or_else(|| {
            AlertError::CustomError(format!(
                "Missing evalFrequency in v1 alert for {alert_info}"
            ))
        })?;

        Ok(EvalConfig::RollingWindow(RollingWindow {
            eval_start,
            eval_end,
            eval_frequency,
        }))
    }

    /// Extract target IDs from v1 alert
    fn extract_targets(alert_json: &JsonValue, alert_info: &str) -> Result<Vec<Ulid>, AlertError> {
        let targets: Result<Vec<Ulid>, _> = alert_json["targets"]
            .as_array()
            .ok_or_else(|| {
                AlertError::CustomError(format!("Missing targets in v1 alert for {alert_info}"))
            })?
            .iter()
            .map(|t| {
                t.as_str()
                    .ok_or_else(|| {
                        AlertError::CustomError(format!("Invalid target format for {alert_info}"))
                    })?
                    .parse()
                    .map_err(|_| {
                        AlertError::CustomError(format!(
                            "Invalid target ID format for {alert_info}"
                        ))
                    })
            })
            .collect();

        targets
    }

    /// Extract alert state from v1 alert
    fn extract_state(alert_json: &JsonValue) -> AlertState {
        let state_str = alert_json["state"].as_str().unwrap_or("resolved");
        match state_str.to_lowercase().as_str() {
            "triggered" => AlertState::Triggered,
            "resolved" => AlertState::NotTriggered,
            _ => AlertState::NotTriggered,
        }
    }

    pub fn get_eval_frequency(&self) -> u64 {
        match &self.eval_config {
            EvalConfig::RollingWindow(rolling_window) => rolling_window.eval_frequency,
        }
    }
    pub fn get_eval_window(&self) -> String {
        match &self.eval_config {
            EvalConfig::RollingWindow(rolling_window) => format!(
                "Start={}\tEnd={}",
                rolling_window.eval_start, rolling_window.eval_end
            ),
        }
    }

    fn get_context(&self) -> Context {
        let deployment_instance = format!(
            "{}://{}",
            PARSEABLE.options.get_scheme(),
            PARSEABLE.options.address
        );
        let deployment_id = storage::StorageMetadata::global().deployment_id;
        let deployment_mode = storage::StorageMetadata::global().mode.to_string();

        Context::new(
            AlertInfo::new(
                self.id,
                self.title.clone(),
                self.state,
                alert_enums::NotificationState::Notify,
                self.severity.clone().to_string(),
            ),
            DeploymentInfo::new(deployment_instance, deployment_id, deployment_mode),
            self.notification_config.clone(),
            String::default(),
        )
    }

    pub async fn trigger_notifications(&self, message: String) -> Result<(), AlertError> {
        let mut context = self.get_context();
        context.message.clone_from(&message);

        for target_id in &self.targets {
            let target = TARGETS.get_target_by_id(target_id, &self.tenant_id).await?;
            if let Err(e) = target.validate_outbound_policy().await {
                tracing::error!("Target {} failed alert policy check- {e}", target.id);
                continue;
            }
            target.call(context.clone());
        }

        // get active sessions
        let active_session = sessions().get_active_sessions();
        let mut broadcast_to = vec![];
        for (session, _, _) in active_session {
            if user_auth_for_alert_config(&session, self).await.is_ok()
                && let SessionKey::SessionId(id) = &session
            {
                broadcast_to.push(*id);
            }
        }

        if self.state.eq(&AlertState::Triggered)
            && let Ok(msg) = &serde_json::to_string(&SSEEvent {
                criticality: crate::sse::Criticality::Error,
                message: crate::sse::Message::AlertEvent(SSEAlertInfo {
                    id: self.id,
                    state: self.state,
                    name: self.title.clone(),
                }),
                tenant_id: self.tenant_id.clone(),
            })
            && !broadcast_to.is_empty()
            && let Some(handler) = SSE_HANDLER.get()
        {
            handler
                .broadcast(msg, Some(&broadcast_to), &self.tenant_id)
                .await;
        }

        Ok(())
    }

    /// create a summary of the dashboard
    /// used for listing dashboards
    pub fn to_summary(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut map = serde_json::Map::new();

        map.insert(
            "title".to_string(),
            serde_json::Value::String(self.title.clone()),
        );

        map.insert(
            "created".to_string(),
            serde_json::Value::String(self.created.to_string()),
        );

        map.insert(
            "alertType".to_string(),
            serde_json::Value::String(self.alert_type.to_string()),
        );

        map.insert(
            "notificationState".to_string(),
            serde_json::Value::String(self.notification_state.to_string()),
        );

        map.insert(
            "id".to_string(),
            serde_json::Value::String(self.id.to_string()),
        );

        map.insert(
            "severity".to_string(),
            serde_json::Value::String(self.severity.to_string()),
        );

        map.insert(
            "state".to_string(),
            serde_json::Value::String(self.state.to_string()),
        );

        if let Some(tags) = &self.tags {
            map.insert(
                "tags".to_string(),
                serde_json::Value::Array(
                    tags.iter()
                        .map(|tag| serde_json::Value::String(tag.clone()))
                        .collect(),
                ),
            );
        }

        map.insert(
            "datasets".to_string(),
            serde_json::Value::Array(
                self.datasets
                    .iter()
                    .map(|dataset| serde_json::Value::String(dataset.clone()))
                    .collect(),
            ),
        );

        if let Some(ts) = self.last_triggered_at {
            map.insert(
                "lastTriggeredAt".to_string(),
                serde_json::Value::String(ts.to_string()),
            );
        }

        if let Some(other_fields) = &self.other_fields {
            for (key, value) in other_fields {
                map.insert(key.clone(), value.clone());
            }
        }

        map
    }
}

/// Check if a query is an aggregate query that returns a single value without executing it
pub async fn get_number_of_agg_exprs(
    query: &str,
    tenant_id: &Option<String>,
) -> Result<usize, AlertError> {
    let mut session_state = QUERY_SESSION.get_ctx().state();
    session_state
        .config_mut()
        .options_mut()
        .catalog
        .default_schema = tenant_id.as_deref().unwrap_or("public").to_owned();

    // Parse the query into a logical plan
    let logical_plan = session_state
        .create_logical_plan(query)
        .await
        .map_err(|err| AlertError::CustomError(format!("Failed to parse query: {err}")))?;
    verify_read_only_plan(&logical_plan)?;
    check_regex_literals(&logical_plan)?;

    // Check if the plan structure indicates an aggregate query
    let aggregate_count = get_number_of_agg_exprs_from_plan(&logical_plan)?;
    if aggregate_count == 1 {
        resolve_alert_output_layout(&logical_plan)?;
    }
    Ok(aggregate_count)
}

/// Reject a literal pattern of `~`, `~*`, `!~` or `!~*` that is not a valid
/// regex. Planning accepts it, so the alert would only fail once it runs.
fn check_regex_literals(plan: &LogicalPlan) -> Result<(), AlertError> {
    let mut invalid = None;
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|expr| {
                if let Expr::BinaryExpr(BinaryExpr {
                    op:
                        Operator::RegexMatch
                        | Operator::RegexIMatch
                        | Operator::RegexNotMatch
                        | Operator::RegexNotIMatch,
                    right,
                    ..
                }) = expr
                    && let Expr::Literal(value, _) = right.as_ref()
                    && let Some(Some(pattern)) = value.try_as_str()
                    && let Err(err) = regex::Regex::new(pattern)
                {
                    invalid = Some(format!("Invalid regex '{pattern}': {err}"));
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    match invalid {
        Some(message) => Err(AlertError::InvalidAlertQuery(message)),
        None => Ok(()),
    }
}

/// Output columns used when evaluating an alert query.
///
/// Exactly one final output column must derive from the query's aggregate
/// expression. Every other output column is treated as a group dimension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlertOutputLayout {
    pub measure_index: usize,
    pub measure_name: String,
    pub dimension_indices: Vec<usize>,
}

/// Resolve the final aggregate-derived output without relying on function or
/// alias names. Aggregate lineage is propagated through arbitrary projection
/// expressions, including scalar functions, UDFs, casts, arithmetic, and CASE.
pub fn resolve_alert_output_layout(plan: &LogicalPlan) -> Result<AlertOutputLayout, AlertError> {
    let measure_indices = aggregate_output_indices(plan);
    let [measure_index] = measure_indices.as_slice() else {
        return Err(AlertError::InvalidAlertQuery(format!(
            "Alert query must return exactly one aggregate-derived value, found {}",
            measure_indices.len()
        )));
    };

    let measure_field = plan.schema().field(*measure_index);
    if !measure_field.data_type().is_numeric() {
        return Err(AlertError::InvalidAlertQuery(format!(
            "Alert aggregate-derived value '{}' must be numeric, found {}",
            measure_field.name(),
            measure_field.data_type()
        )));
    }

    Ok(AlertOutputLayout {
        measure_index: *measure_index,
        measure_name: measure_field.name().clone(),
        dimension_indices: (0..plan.schema().fields().len())
            .filter(|index| index != measure_index)
            .collect(),
    })
}

/// Return output positions whose values derive from aggregate expressions.
fn aggregate_output_indices(plan: &LogicalPlan) -> Vec<usize> {
    let mut indices = match plan {
        LogicalPlan::Aggregate(aggregate) => {
            let schema_len = aggregate.schema.fields().len();
            let aggregate_start = schema_len - aggregate.aggr_expr.len();
            (aggregate_start..schema_len).collect()
        }
        LogicalPlan::Projection(projection) => {
            let input_indices = aggregate_output_indices(&projection.input);
            projection
                .expr
                .iter()
                .enumerate()
                .filter_map(|(index, expr)| {
                    expression_depends_on_aggregate(expr, projection.input.schema(), &input_indices)
                        .then_some(index)
                })
                .collect()
        }
        LogicalPlan::Window(window) => {
            let mut indices = aggregate_output_indices(&window.input);
            let input_len = window.input.schema().fields().len();
            for (index, expr) in window.window_expr.iter().enumerate() {
                if expression_depends_on_aggregate(expr, window.input.schema(), &indices) {
                    indices.push(input_len + index);
                }
            }
            indices
        }
        LogicalPlan::Union(union) => union
            .inputs
            .iter()
            .flat_map(|input| aggregate_output_indices(input))
            .collect(),
        _ => {
            let inputs = plan.inputs();
            if let [input] = inputs.as_slice()
                && input.schema().fields().len() == plan.schema().fields().len()
            {
                aggregate_output_indices(input)
            } else {
                Vec::new()
            }
        }
    };
    indices.sort_unstable();
    indices.dedup();
    indices
}

/// Check whether an expression directly contains or references an aggregate value.
fn expression_depends_on_aggregate(
    expr: &Expr,
    input_schema: &datafusion::common::DFSchema,
    aggregate_indices: &[usize],
) -> bool {
    if !find_aggregate_exprs([expr]).is_empty() {
        return true;
    }

    expr.column_refs().iter().any(|column| {
        input_schema
            .maybe_index_of_column(column)
            .or_else(|| input_schema.index_of_column_by_name(None, &column.name))
            .is_some_and(|index| aggregate_indices.contains(&index))
    })
}

/// Extract the projection which deals with aggregation
pub async fn get_aggregate_projection(
    query: &str,
    tenant_id: &Option<String>,
) -> Result<String, AlertError> {
    let mut session_state = QUERY_SESSION.get_ctx().state();
    session_state
        .config_mut()
        .options_mut()
        .catalog
        .default_schema = tenant_id.as_deref().unwrap_or("public").to_owned();

    // Parse the query into a logical plan
    let logical_plan = session_state
        .create_logical_plan(query)
        .await
        .map_err(|err| AlertError::CustomError(format!("Failed to parse query: {err}")))?;
    verify_read_only_plan(&logical_plan)?;

    // Check if the plan structure indicates an aggregate query
    _get_aggregate_projection(&logical_plan)
}

fn _get_aggregate_projection(plan: &LogicalPlan) -> Result<String, AlertError> {
    match plan {
        LogicalPlan::Aggregate(agg) => {
            // let fields = exprlist_to_fields(&agg.aggr_expr, &agg.input)?;
            match &agg.aggr_expr[0] {
                datafusion::prelude::Expr::Alias(alias) => Ok(alias.name.clone()),
                _ => Ok(agg.aggr_expr[0].name_for_alias()?),
            }
        }
        // Projection over aggregate: SELECT COUNT(*) as total, SELECT AVG(col) as average
        LogicalPlan::Projection(Projection { input, .. }) => _get_aggregate_projection(input),
        // Do not consider any aggregates inside a subquery or recursive CTEs
        LogicalPlan::Subquery(_) | LogicalPlan::RecursiveQuery(_) => {
            Err(AlertError::InvalidAlertQuery("Subquery not allowed".into()))
        }
        // Recursively check wrapped plans (Filter, Limit, Sort, etc.)
        _ => {
            // Use inputs() method to get all input plans and recursively search
            for input in plan.inputs() {
                if let Ok(result) = _get_aggregate_projection(input) {
                    return Ok(result);
                }
            }
            Err(AlertError::InvalidAlertQuery(
                "No aggregate projection found".into(),
            ))
        }
    }
}

/// Extracts aliases for aggregate functions from a DataFusion logical plan
pub fn extract_aggregate_aliases(plan: &LogicalPlan) -> Vec<(String, Option<String>)> {
    let mut aliases = Vec::new();

    // Handle different logical plan node types
    match plan {
        LogicalPlan::Projection(projection) => {
            for expr in &projection.expr {
                if let Some((agg_name, alias)) = extract_alias_from_expr(expr) {
                    aliases.push((agg_name, alias));
                }
            }
        }
        LogicalPlan::Aggregate(aggregate) => {
            // Check aggregate expressions directly
            for expr in &aggregate.aggr_expr {
                if let Some((agg_name, alias)) = extract_alias_from_expr(expr) {
                    aliases.push((agg_name, alias));
                }
            }

            // Also check group expressions in case they contain aggregates
            for expr in &aggregate.group_expr {
                if let Some((agg_name, alias)) = extract_alias_from_expr(expr) {
                    aliases.push((agg_name, alias));
                }
            }
        }
        _ => {
            // For other node types, continue traversal
        }
    }

    // Recursively check child plans
    for input in plan.inputs() {
        aliases.extend(extract_aggregate_aliases(input));
    }

    aliases
}

/// Extracts aggregate function name and alias from an expression
fn extract_alias_from_expr(expr: &Expr) -> Option<(String, Option<String>)> {
    match expr {
        Expr::Alias(alias_expr) => {
            let alias_name = alias_expr.name.clone();

            // Check if the aliased expression is an aggregate
            if let Some((agg_name, _)) = extract_alias_from_expr(&alias_expr.expr) {
                Some((agg_name, Some(alias_name)))
            } else {
                None
            }
        }
        Expr::AggregateFunction(agg_func) => {
            let agg_name = format!("{:?}", agg_func.func);
            Some((agg_name, None))
        }
        // Handle specific aggregate function variants
        Expr::WindowFunction(window_func) => {
            // Some aggregates might appear as window functions
            let func_name = format!("{:?}", window_func.fun);
            if is_aggregate_function(&func_name) {
                Some((func_name, None))
            } else {
                None
            }
        }
        // Handle built-in aggregate functions that might not be AggregateFunction
        Expr::ScalarFunction(scalar_func) => {
            let func_name = format!("{:?}", scalar_func.func);
            if is_aggregate_function(&func_name) {
                Some((func_name, None))
            } else {
                None
            }
        }
        Expr::Column(column_expr) => {
            // Check if column name suggests it's an aggregate result
            let column_name = column_expr.name();
            if is_likely_aggregate_column(column_name) {
                Some((column_name.to_owned(), None))
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Helper function to determine if a function name represents an aggregate
fn is_aggregate_function(func_name: &str) -> bool {
    let lower_func = func_name.to_lowercase();
    matches!(
        lower_func.as_str(),
        "count"
            | "sum"
            | "avg"
            | "mean"
            | "min"
            | "max"
            | "stddev"
            | "variance"
            | "first"
            | "last"
            | "array_agg"
            | "string_agg"
            | "bit_and"
            | "bit_or"
            | "bit_xor"
    ) || lower_func.contains("count")
        || lower_func.contains("sum")
        || lower_func.contains("avg")
        || lower_func.contains("min")
        || lower_func.contains("max")
}

/// Helper function to determine if a column name suggests it's an aggregate result
fn is_likely_aggregate_column(column_name: &str) -> bool {
    let lower_name = column_name.to_lowercase();
    lower_name.starts_with("count_")
        || lower_name.starts_with("sum_")
        || lower_name.starts_with("avg_")
        || lower_name.starts_with("min_")
        || lower_name.starts_with("max_")
        || lower_name.contains("count(")
        || lower_name.contains("sum(")
        || lower_name.contains("avg(")
        || lower_name.contains("min(")
        || lower_name.contains("max(")
}

/// Analyze a logical plan to determine if it represents an aggregate query
///
/// Returns the number of aggregate expressions found in the plan
pub fn get_number_of_agg_exprs_from_plan(plan: &LogicalPlan) -> Result<usize, AlertError> {
    match plan {
        // Direct aggregate: SELECT COUNT(*), AVG(col), etc.
        LogicalPlan::Aggregate(agg) => Ok(agg.aggr_expr.len()),

        // Projection over aggregate: SELECT COUNT(*) as total, SELECT AVG(col) as average
        LogicalPlan::Projection(Projection { input, .. }) => {
            get_number_of_agg_exprs_from_plan(input)
        }

        // Do not consider any aggregates inside a subquery or recursive CTEs
        LogicalPlan::Subquery(_) | LogicalPlan::RecursiveQuery(_) => {
            Err(AlertError::InvalidAlertQuery("Subquery not allowed".into()))
        }

        // Recursively check wrapped plans (Filter, Limit, Sort, etc.)
        _ => {
            // Use inputs() method to get all input plans
            plan.inputs()
                .iter()
                .map(|input| get_number_of_agg_exprs_from_plan(input))
                .sum()
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum AlertError {
    #[error("Storage Error: {0}")]
    ObjectStorage(#[from] ObjectStorageError),
    #[error("Serde Error: {0}")]
    Serde(#[from] SerdeError),
    #[error("Cannot perform this operation: {0}")]
    Metadata(&'static str),
    #[error("User is not authorized to run this query")]
    Unauthorized,
    #[error("Alert target outbound policy rejected request:{0}")]
    OutboundPolicy(#[from] outbound_http_policy::OutboundPolicyError),
    #[error("ActixError: {0}")]
    Error(#[from] actix_web::Error),
    #[error("DataFusion Error: {0}")]
    DatafusionError(#[from] datafusion::error::DataFusionError),
    #[error("Error: {0}")]
    CustomError(String),
    #[error("{0}")]
    Conflict(String),
    #[error("Invalid State Change: {0}")]
    InvalidStateChange(String),
    #[error("{0}")]
    StreamNotFound(#[from] StreamNotFound),
    #[error("{0}")]
    Anyhow(#[from] anyhow::Error),
    #[error("Invalid alert modification request")]
    InvalidAlertModifyRequest,
    #[error("{0}")]
    FromStrError(#[from] FromStrError),
    #[error("Invalid Target ID- {0}")]
    InvalidTargetID(String),
    #[error("Invalid target modification request: {0}")]
    InvalidTargetModification(String),
    #[error("Can't delete a Target which is being used")]
    TargetInUse,
    #[error("{0}")]
    ParserError(#[from] ParserError),
    #[error("Invalid alert query: {0}")]
    InvalidAlertQuery(String),
    #[error("Invalid query parameter: {0}")]
    InvalidQueryParameter(String),
    #[error("{0}")]
    ArrowError(#[from] ArrowError),
    #[error("Upgrade to Parseable Enterprise for {0} type alerts")]
    NotPresentInOSS(&'static str),
    #[error("{0}")]
    Unimplemented(String),
    #[error("{0}")]
    ValidationFailure(String),
    #[error(transparent)]
    MetastoreError(#[from] MetastoreError),
}

impl actix_web::ResponseError for AlertError {
    fn status_code(&self) -> StatusCode {
        match self {
            Self::ObjectStorage(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::Serde(_) => StatusCode::BAD_REQUEST,
            Self::Metadata(_) => StatusCode::BAD_REQUEST,
            Self::Unauthorized => StatusCode::BAD_REQUEST,
            Self::Error(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::DatafusionError(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::CustomError(_) => StatusCode::BAD_REQUEST,
            Self::InvalidStateChange(_) => StatusCode::BAD_REQUEST,
            Self::StreamNotFound(_) => StatusCode::NOT_FOUND,
            Self::Anyhow(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::InvalidAlertModifyRequest => StatusCode::BAD_REQUEST,
            Self::FromStrError(_) => StatusCode::BAD_REQUEST,
            Self::InvalidTargetID(_) => StatusCode::BAD_REQUEST,
            Self::InvalidTargetModification(_) => StatusCode::BAD_REQUEST,
            Self::TargetInUse | Self::Conflict(_) => StatusCode::CONFLICT,
            Self::ParserError(_) => StatusCode::BAD_REQUEST,
            Self::InvalidAlertQuery(_) => StatusCode::BAD_REQUEST,
            Self::InvalidQueryParameter(_) => StatusCode::BAD_REQUEST,
            Self::ValidationFailure(_) => StatusCode::BAD_REQUEST,
            Self::ArrowError(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::Unimplemented(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::NotPresentInOSS(_) => StatusCode::BAD_REQUEST,
            Self::MetastoreError(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::OutboundPolicy(_) => StatusCode::BAD_REQUEST,
        }
    }

    fn error_response(&self) -> actix_web::HttpResponse<actix_web::body::BoxBody> {
        match self {
            Self::OutboundPolicy(_) => actix_web::HttpResponse::build(self.status_code())
                .insert_header(ContentType::json())
                .json(serde_json::json!({
                    "error": "Alert target blocked by outbound security policy",
                    "message": self.to_string(),
                    "hint": "Ask admin to allow this destination using the alert target policy."
                })),
            _ => actix_web::HttpResponse::build(self.status_code())
                .insert_header(ContentType::plaintext())
                .body(self.to_string()),
        }
    }
}

#[async_trait]
impl AlertManagerTrait for Alerts {
    /// Loads alerts from disk, blocks
    async fn load(&self) -> anyhow::Result<()> {
        // Get alerts path and read raw bytes for migration handling
        let raw_objects = PARSEABLE.metastore.get_alerts().await?;

        let mut map = self.alerts.write().await;

        for (tenant_id, raw_bytes) in raw_objects {
            let tenant = alert_tenant_from_storage_key(&tenant_id);
            for alert_bytes in raw_bytes {
                let Some(mut alert) = parse_alert_config(&alert_bytes, &tenant).await else {
                    continue;
                };

                // ensure that alert config's tenant is correctly set
                alert.tenant_id.clone_from(&tenant);

                let alert = match alert_from_config_oss(alert) {
                    Ok(alert) => alert,
                    Err(e @ AlertError::NotPresentInOSS(_)) => {
                        warn!("Skipping unsupported OSS alert: {e}");
                        continue;
                    }
                    Err(e) => return Err(anyhow::Error::msg(e.to_string())),
                };

                // Create alert task iff alert's state is not paused
                if alert.get_state().eq(&AlertState::Disabled) {
                    map.entry(tenant_id.clone())
                        .or_default()
                        .insert(*alert.get_id(), alert);
                    continue;
                }

                if let Err(e) = ensure_schedulable_in_oss(alert.as_ref()) {
                    warn!(
                        "Skipping unsupported alert task for alert {}: {e}",
                        alert.get_id()
                    );
                    map.entry(tenant_id.clone())
                        .or_default()
                        .insert(*alert.get_id(), alert);
                    continue;
                }

                match self.sender.send(AlertTask::Create(alert.clone_box())).await {
                    Ok(_) => {}
                    Err(e) => {
                        warn!("Failed to create alert task: {e}\nRetrying...");
                        // Retry sending the task
                        match self.sender.send(AlertTask::Create(alert.clone_box())).await {
                            Ok(_) => {}
                            Err(e) => {
                                error!("Failed to create alert task: {e}");
                                continue;
                            }
                        }
                    }
                };
                map.entry(tenant_id.clone())
                    .or_default()
                    .insert(*alert.get_id(), alert);
            }
        }
        Ok(())
    }

    /// Returns a list of alerts that the user has access to (based on query auth)
    async fn list_alerts_for_user(
        &self,
        session: SessionKey,
        tags: Vec<String>,
    ) -> Result<Vec<AlertConfig>, AlertError> {
        let tenant_id = get_tenant_id_from_key(&session);
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        // First, collect all alerts without performing auth checks to avoid holding the lock
        let all_alerts: Vec<AlertConfig> = {
            let alerts_guard = self.alerts.read().await;
            if let Some(alerts) = alerts_guard.get(tenant) {
                alerts
                    .values()
                    .map(|alert| alert.to_alert_config())
                    .collect()
            } else {
                vec![]
            }
            // alerts_guard
            //     .values()
            //     .map(|alert| alert.to_alert_config())
            //     .collect()
        };
        // Lock is released here, now perform expensive auth checks

        let authorized_alerts = if tags.is_empty() {
            // Parallelize authorization checks
            let futures: Vec<_> = all_alerts
                .into_iter()
                .map(|alert| async {
                    if user_auth_for_alert_config(&session.clone(), &alert)
                        .await
                        .is_ok()
                    {
                        Some(alert)
                    } else {
                        None
                    }
                })
                .collect();

            futures::future::join_all(futures)
                .await
                .into_iter()
                .flatten()
                .collect()
        } else {
            // Parallelize authorization checks and then filter by tags
            let futures: Vec<_> = all_alerts
                .into_iter()
                .map(|alert| async {
                    if user_auth_for_alert_config(&session, &alert).await.is_ok() {
                        Some(alert)
                    } else {
                        None
                    }
                })
                .collect();

            futures::future::join_all(futures)
                .await
                .into_iter()
                .flatten()
                .filter(|alert| {
                    if let Some(alert_tags) = &alert.tags {
                        alert_tags.iter().any(|tag| tags.contains(tag))
                    } else {
                        false
                    }
                })
                .collect()
        };

        Ok(authorized_alerts)
    }

    /// Returns a single alert that the user has access to (based on query auth)
    async fn get_alert_by_id(
        &self,
        id: Ulid,
        tenant_id: &Option<String>,
    ) -> Result<Box<dyn AlertTrait>, AlertError> {
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let read_access = self.alerts.read().await;
        if let Some(alerts) = read_access.get(tenant)
            && let Some(alert) = alerts.get(&id)
        {
            Ok(alert.clone_box())
        } else {
            Err(AlertError::CustomError(format!(
                "No alert found for the given ID- {id}"
            )))
        }
    }

    /// Update the in-mem vector of alerts
    async fn update(&self, alert: &dyn AlertTrait) {
        let tenant = alert.get_tenant_id().as_deref().unwrap_or(DEFAULT_TENANT);
        self.alerts
            .write()
            .await
            .entry(tenant.to_owned())
            .or_default()
            .insert(*alert.get_id(), alert.clone_box());
    }

    /// Update the state of alert
    async fn update_state(
        &self,
        alert_id: Ulid,
        new_state: AlertState,
        trigger_notif: Option<String>,
        tenant_id: &Option<String>,
    ) -> Result<(), AlertError> {
        let (mut alert, should_delete_task, should_create_task) = {
            let read_access = self.alerts.read().await;
            let alert = if let Some(alerts) =
                read_access.get(tenant_id.as_deref().unwrap_or(DEFAULT_TENANT))
                && let Some(alert) = alerts.get(&alert_id)
            {
                match &alert.get_alert_type() {
                    AlertType::Threshold => Box::new(ThresholdAlert::from(alert.to_alert_config()))
                        as Box<dyn AlertTrait>,
                    AlertType::Anomaly(_) => {
                        return Err(AlertError::NotPresentInOSS("anomaly"));
                    }
                    AlertType::Forecast(_) => {
                        return Err(AlertError::NotPresentInOSS("forecast"));
                    }
                }
            } else {
                return Err(AlertError::CustomError(format!(
                    "No alert found for the given ID- {alert_id}"
                )));
            };
            // let alert = if let Some(alert) = read_access.get(&alert_id) {
            //     match &alert.get_alert_type() {
            //         AlertType::Threshold => Box::new(ThresholdAlert::from(alert.to_alert_config()))
            //             as Box<dyn AlertTrait>,
            //         AlertType::Anomaly(_) => {
            //             return Err(AlertError::NotPresentInOSS("anomaly"));
            //         }
            //         AlertType::Forecast(_) => {
            //             return Err(AlertError::NotPresentInOSS("forecast"));
            //         }
            //     }
            // } else {
            //     return Err(AlertError::CustomError(format!(
            //         "No alert found for the given ID- {alert_id}"
            //     )));
            // };

            let current_state = *alert.get_state();
            let should_delete_task =
                new_state.eq(&AlertState::Disabled) && !current_state.eq(&AlertState::Disabled);
            let should_create_task =
                current_state.eq(&AlertState::Disabled) && new_state.eq(&AlertState::NotTriggered);

            if new_state.eq(&AlertState::Disabled) && current_state.eq(&AlertState::Disabled) {
                return Err(AlertError::InvalidStateChange(
                    "Can't disable an alert which is currently disabled".into(),
                ));
            }

            (alert, should_delete_task, should_create_task)
        }; // Read lock released here

        // Handle task operations without holding any locks
        if should_delete_task {
            self.sender
                .send(AlertTask::Delete(
                    alert_id,
                    tenant_id.as_deref().unwrap_or(DEFAULT_TENANT).to_owned(),
                ))
                .await
                .map_err(|e| AlertError::CustomError(e.to_string()))?;
        } else if should_create_task {
            ensure_schedulable_in_oss(alert.as_ref())?;
            self.sender
                .send(AlertTask::Create(alert.clone_box()))
                .await
                .map_err(|e| AlertError::CustomError(e.to_string()))?;
        }

        // Update the alert state
        alert.update_state(new_state, trigger_notif).await?;

        // Finally, update the in-memory state with a brief write lock
        {
            let mut write_access = self.alerts.write().await;

            let tenant = alert.get_tenant_id().as_deref().unwrap_or(DEFAULT_TENANT);
            if let Some(alerts) = write_access.get_mut(tenant) {
                alerts.insert(*alert.get_id(), alert.clone_box());
            }
            // write_access.insert(*alert.get_id(), alert.clone_box());
        }

        Ok(())
    }

    /// Update the notification state of alert
    async fn update_notification_state(
        &self,
        alert_id: Ulid,
        new_notification_state: NotificationState,
        tenant_id: &Option<String>,
    ) -> Result<(), AlertError> {
        // read and modify alert
        let mut write_access = self.alerts.write().await;
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let mut alert: Box<dyn AlertTrait> = if let Some(alerts) = write_access.get(tenant)
            && let Some(alert) = alerts.get(&alert_id)
        {
            match &alert.get_alert_type() {
                AlertType::Threshold => {
                    Box::new(ThresholdAlert::from(alert.to_alert_config())) as Box<dyn AlertTrait>
                }
                AlertType::Anomaly(_) => {
                    return Err(AlertError::NotPresentInOSS("anomaly"));
                }
                AlertType::Forecast(_) => {
                    return Err(AlertError::NotPresentInOSS("forecast"));
                }
            }
        } else {
            return Err(AlertError::CustomError(format!(
                "No alert found for the given ID- {alert_id}"
            )));
        };

        alert
            .update_notification_state(new_notification_state)
            .await?;
        if let Some(alerts) = write_access.get_mut(tenant) {
            alerts.insert(*alert.get_id(), alert.clone_box());
        }

        Ok(())
    }

    /// Remove alert and scheduled task from disk and memory
    async fn delete(&self, alert_id: Ulid, tenant_id: &Option<String>) -> Result<(), AlertError> {
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        if let Some(alerts) = self.alerts.write().await.get_mut(tenant)
            && alerts.remove(&alert_id).is_some()
        {
            trace!("removed alert from memory");
        } else {
            warn!("Alert ID- {alert_id} not found in memory!");
        }

        Ok(())
    }

    /// Get state of alert using alert_id
    async fn get_state(
        &self,
        alert_id: Ulid,
        tenant_id: &Option<String>,
    ) -> Result<AlertState, AlertError> {
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let read_access = self.alerts.read().await;

        if let Some(alerts) = read_access.get(tenant)
            && let Some(alert) = alerts.get(&alert_id)
        {
            Ok(*alert.get_state())
        } else {
            let msg = format!("No alert present for ID- {alert_id}");
            Err(AlertError::CustomError(msg))
        }
    }

    /// Start a scheduled alert task
    async fn start_task(&self, alert: Box<dyn AlertTrait>) -> Result<(), AlertError> {
        ensure_schedulable_in_oss(alert.as_ref())?;
        self.sender
            .send(AlertTask::Create(alert))
            .await
            .map_err(|e| AlertError::CustomError(e.to_string()))?;
        Ok(())
    }

    /// Remove a scheduled alert task
    async fn delete_task(
        &self,
        alert_id: Ulid,
        tenant_id: &Option<String>,
    ) -> Result<(), AlertError> {
        self.sender
            .send(AlertTask::Delete(
                alert_id,
                tenant_id.as_deref().unwrap_or(DEFAULT_TENANT).to_owned(),
            ))
            .await
            .map_err(|e| AlertError::CustomError(e.to_string()))?;

        Ok(())
    }

    /// List tags from all alerts
    /// This function returns a list of unique tags from all alerts
    async fn list_tags(&self, tenant_id: &Option<String>) -> Vec<String> {
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        // let alerts = self.alerts.read().await;
        let mut tags = if let Some(alerts) = self.alerts.read().await.get(tenant) {
            alerts
                .values()
                .filter_map(|alert| alert.get_tags().as_ref())
                .flat_map(|t| t.iter().cloned())
                .collect::<Vec<String>>()
        } else {
            vec![]
        };
        tags.sort();
        tags.dedup();
        tags
    }

    async fn get_all_alerts(
        &self,
        tenant_id: &Option<String>,
    ) -> HashMap<Ulid, Box<dyn AlertTrait>> {
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        if let Some(alerts) = self.alerts.read().await.get(tenant) {
            alerts.iter().map(|(k, v)| (*k, v.clone_box())).collect()
        } else {
            HashMap::new()
        }
        // let alerts = self.alerts.read().await;
        // alerts.iter().map(|(k, v)| (*k, v.clone_box())).collect()
    }

    async fn delete_all_for_tenant(&self, tenant_id: &str) {
        let tenant = if tenant_id.is_empty() {
            DEFAULT_TENANT
        } else {
            tenant_id
        };

        let alert_ids: Vec<Ulid> = {
            let read_access = self.alerts.read().await;
            if let Some(alerts) = read_access.get(tenant) {
                alerts.keys().copied().collect()
            } else {
                return;
            }
        };

        for alert_id in &alert_ids {
            if let Err(e) = self
                .sender
                .send(AlertTask::Delete(*alert_id, tenant.to_owned()))
                .await
            {
                warn!("Failed to cancel alert task {alert_id} for tenant {tenant}: {e}");
            }
        }

        self.alerts.write().await.remove(tenant);
    }
}

// TODO: add RBAC
pub async fn get_alerts_summary(key: &SessionKey) -> Result<AlertsSummary, AlertError> {
    let guard = ALERTS.read().await;
    let alerts = if let Some(alerts) = guard.as_ref() {
        alerts.list_alerts_for_user(key.clone(), vec![]).await?
    } else {
        return Err(AlertError::CustomError("No AlertManager registered".into()));
    };

    let total = alerts.len() as u64;

    let mut triggered = 0;
    let mut not_triggered = 0;
    let mut disabled = 0;
    let mut triggered_alerts: Vec<AlertsInfo> = Vec::new();
    let mut disabled_alerts: Vec<AlertsInfo> = Vec::new();
    let mut not_triggered_alerts: Vec<AlertsInfo> = Vec::new();

    // find total alerts for each state
    // get title, id and state of each alert for that state
    for alert in alerts.iter() {
        match alert.state {
            AlertState::Triggered => {
                triggered += 1;
                triggered_alerts.push(AlertsInfo {
                    title: alert.title.clone(),
                    id: alert.id,
                    severity: alert.severity.clone(),
                });
            }
            AlertState::Disabled => {
                disabled += 1;
                disabled_alerts.push(AlertsInfo {
                    title: alert.title.clone(),
                    id: alert.id,
                    severity: alert.severity.clone(),
                });
            }
            AlertState::NotTriggered => {
                not_triggered += 1;
                not_triggered_alerts.push(AlertsInfo {
                    title: alert.title.clone(),
                    id: alert.id,
                    severity: alert.severity.clone(),
                });
            }
        }
    }

    // Sort and limit to top 5 for each state by severity priority
    triggered_alerts.sort_by_key(|alert| get_severity_priority(&alert.severity));
    triggered_alerts.truncate(5);

    disabled_alerts.sort_by_key(|alert| get_severity_priority(&alert.severity));
    disabled_alerts.truncate(5);

    not_triggered_alerts.sort_by_key(|alert| get_severity_priority(&alert.severity));
    not_triggered_alerts.truncate(5);

    let alert_summary = AlertsSummary {
        total,
        triggered: AlertsInfoByState {
            total: triggered,
            alert_info: triggered_alerts,
        },
        disabled: AlertsInfoByState {
            total: disabled,
            alert_info: disabled_alerts,
        },
        not_triggered: AlertsInfoByState {
            total: not_triggered,
            alert_info: not_triggered_alerts,
        },
    };
    Ok(alert_summary)
}

fn get_severity_priority(severity: &Severity) -> u8 {
    match severity {
        Severity::Critical => 0,
        Severity::High => 1,
        Severity::Medium => 2,
        Severity::Low => 3,
    }
}

#[cfg(test)]
mod tests {
    use super::{AlertError, alert_tenant_from_storage_key, check_regex_literals};
    use crate::parseable::DEFAULT_TENANT;
    use datafusion::prelude::SessionContext;

    #[tokio::test]
    async fn invalid_regex_in_alert_sql_is_rejected() {
        let ctx = SessionContext::new();
        let check = async |filter: &str| {
            let sql = format!("SELECT count(*) FROM (VALUES ('a')) AS t(msg) WHERE {filter}");
            check_regex_literals(&ctx.state().create_logical_plan(&sql).await.unwrap())
        };
        for op in ["~", "~*", "!~", "!~*"] {
            check(&format!("msg {op} '^it''s'")).await.unwrap();
            let err = check(&format!("msg = 'b' OR msg {op} '('")).await;
            assert!(matches!(err, Err(AlertError::InvalidAlertQuery(_))));
        }
        // Not a pattern.
        check("msg = '('").await.unwrap();
    }

    #[test]
    fn default_storage_tenant_is_not_an_explicit_tenant() {
        assert_eq!(alert_tenant_from_storage_key(""), None);
        assert_eq!(alert_tenant_from_storage_key(DEFAULT_TENANT), None);
        assert_eq!(
            alert_tenant_from_storage_key("tenant-a"),
            Some("tenant-a".to_owned())
        );
    }
}

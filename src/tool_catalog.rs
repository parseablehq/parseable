use actix_web::{
    HttpRequest, HttpResponse,
    http::header::{CACHE_CONTROL, ETAG, IF_NONE_MATCH},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::utils::get_hash;

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallRequest {
    pub name: String,
    #[serde(default = "empty_arguments")]
    pub arguments: Value,
}

fn empty_arguments() -> Value {
    json!({})
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallResult {
    pub content: Vec<ToolContent>,
    pub structured_content: Value,
    pub is_error: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct ToolContent {
    #[serde(rename = "type")]
    pub content_type: &'static str,
    pub text: String,
}

impl ToolCallResult {
    pub fn success(result: Value) -> Self {
        let text = match &result {
            Value::String(text) => text.clone(),
            result => serde_json::to_string(result).unwrap_or_else(|_| "null".to_owned()),
        };
        Self {
            content: vec![ToolContent {
                content_type: "text",
                text,
            }],
            structured_content: json!({ "result": result }),
            is_error: false,
        }
    }

    pub fn error(message: impl Into<String>) -> Self {
        let message = message.into();
        Self {
            content: vec![ToolContent {
                content_type: "text",
                text: message.clone(),
            }],
            structured_content: json!({ "error": { "message": message } }),
            is_error: true,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ToolEffect {
    ReadOnly,
    ExpensiveRead,
    Mutation,
    ExternalSideEffect,
}

#[derive(Clone, Debug)]
pub struct ToolSpec {
    pub name: &'static str,
    pub title: &'static str,
    pub description: &'static str,
    pub input_schema: Value,
}

impl ToolSpec {
    pub(crate) fn new(
        name: &'static str,
        title: &'static str,
        description: &'static str,
        input_schema: Value,
    ) -> Self {
        Self {
            name,
            title,
            description,
            input_schema,
        }
    }

    pub fn effect(&self) -> ToolEffect {
        match self.name {
            "get_dataset_stats"
            | "sample_events"
            | "get_log_context"
            | "query_sql"
            | "run_dashboard_queries"
            | "get_cluster_metrics"
            | "explain_query"
            | "discover_datasets"
            | "get_traces"
            | "get_trace"
            | "get_trace_activity"
            | "list_log_errors"
            | "list_trace_errors" => ToolEffect::ExpensiveRead,
            "create_alert"
            | "enable_alert"
            | "disable_alert"
            | "create_alert_target"
            | "update_alert"
            | "delete_alert"
            | "update_alert_target"
            | "delete_alert_target"
            | "save_tile"
            | "create_dashboard"
            | "update_dashboard"
            | "delete_dashboard" => ToolEffect::Mutation,
            "evaluate_alert" => ToolEffect::ExternalSideEffect,
            _ => ToolEffect::ReadOnly,
        }
    }

    pub fn validate_arguments(&self, arguments: &Value) -> Result<(), String> {
        validate_tool_arguments(&self.input_schema, arguments)
    }
}

pub fn validate_tool_arguments(schema: &Value, arguments: &Value) -> Result<(), String> {
    validate_schema_value(schema, arguments, "arguments")
}

fn validate_schema_value(schema: &Value, value: &Value, path: &str) -> Result<(), String> {
    if let Some(result) = validate_any_of(schema, value, path) {
        result?;
    }
    if let Some(result) = validate_one_of(schema, value, path) {
        result?;
    }
    if let Some(expected) = schema.get("const")
        && expected != value
    {
        return Err(format!("{path} must equal {expected}"));
    }

    validate_enum(schema, value, path)?;
    validate_type(schema, value, path)?;
    validate_object(schema, value, path)?;
    validate_array(schema, value, path)?;
    validate_string(schema, value, path)?;
    validate_number(schema, value, path)
}

fn validate_one_of(schema: &Value, value: &Value, path: &str) -> Option<Result<(), String>> {
    schema
        .get("oneOf")
        .and_then(Value::as_array)
        .map(|variants| {
            let matches = variants
                .iter()
                .filter(|variant| validate_schema_value(variant, value, path).is_ok())
                .count();
            (matches == 1)
                .then_some(())
                .ok_or_else(|| format!("{path} must match exactly one allowed schema"))
        })
}

fn validate_any_of(schema: &Value, value: &Value, path: &str) -> Option<Result<(), String>> {
    schema
        .get("anyOf")
        .and_then(Value::as_array)
        .map(|variants| {
            variants
                .iter()
                .any(|variant| validate_schema_value(variant, value, path).is_ok())
                .then_some(())
                .ok_or_else(|| format!("{path} does not match any allowed schema"))
        })
}

fn validate_enum(schema: &Value, value: &Value, path: &str) -> Result<(), String> {
    if let Some(allowed) = schema.get("enum").and_then(Value::as_array)
        && !allowed.contains(value)
    {
        return Err(format!("{path} must be one of {allowed:?}"));
    }
    Ok(())
}

fn validate_type(schema: &Value, value: &Value, path: &str) -> Result<(), String> {
    let expected_types = match schema.get("type") {
        Some(Value::String(expected_type)) => vec![expected_type.as_str()],
        Some(Value::Array(expected_types)) => {
            expected_types.iter().filter_map(Value::as_str).collect()
        }
        _ => return Ok(()),
    };
    let type_matches = |expected_type: &str| match expected_type {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
        "number" => value.is_number(),
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        _ => true,
    };
    if expected_types.is_empty() || expected_types.iter().any(|kind| type_matches(kind)) {
        Ok(())
    } else {
        Err(format!("{path} must be a {}", expected_types.join(" or ")))
    }
}

fn validate_object(schema: &Value, value: &Value, path: &str) -> Result<(), String> {
    let Some(object) = value.as_object() else {
        return Ok(());
    };
    let properties = schema.get("properties").and_then(Value::as_object);
    if let Some(required) = schema.get("required").and_then(Value::as_array) {
        for name in required.iter().filter_map(Value::as_str) {
            if !object.contains_key(name) {
                return Err(format!("{path}.{name} is required"));
            }
        }
    }
    if schema.get("additionalProperties").and_then(Value::as_bool) == Some(false)
        && let Some(properties) = properties
        && let Some(name) = object.keys().find(|name| !properties.contains_key(*name))
    {
        return Err(format!("{path}.{name} is not allowed"));
    }
    if let Some(properties) = properties {
        for (name, value) in object {
            if let Some(property_schema) = properties.get(name) {
                validate_schema_value(property_schema, value, &format!("{path}.{name}"))?;
            }
        }
    }
    Ok(())
}

fn validate_array(schema: &Value, value: &Value, path: &str) -> Result<(), String> {
    let Some(array) = value.as_array() else {
        return Ok(());
    };
    if let Some(minimum) = schema.get("minItems").and_then(Value::as_u64)
        && array.len() < minimum as usize
    {
        return Err(format!("{path} must contain at least {minimum} items"));
    }
    if let Some(maximum) = schema.get("maxItems").and_then(Value::as_u64)
        && array.len() > maximum as usize
    {
        return Err(format!("{path} must contain at most {maximum} items"));
    }
    if let Some(item_schema) = schema.get("items") {
        for (index, item) in array.iter().enumerate() {
            validate_schema_value(item_schema, item, &format!("{path}[{index}]"))?;
        }
    }
    Ok(())
}

fn validate_string(schema: &Value, value: &Value, path: &str) -> Result<(), String> {
    if let Some(string) = value.as_str()
        && let Some(minimum) = schema.get("minLength").and_then(Value::as_u64)
        && string.chars().count() < minimum as usize
    {
        return Err(format!("{path} must contain at least {minimum} characters"));
    }
    if let Some(string) = value.as_str()
        && let Some(maximum) = schema.get("maxLength").and_then(Value::as_u64)
        && string.chars().count() > maximum as usize
    {
        return Err(format!("{path} must contain at most {maximum} characters"));
    }
    Ok(())
}

fn validate_number(schema: &Value, value: &Value, path: &str) -> Result<(), String> {
    let Some(number) = value.as_f64() else {
        return Ok(());
    };
    if let Some(minimum) = schema.get("minimum").and_then(Value::as_f64)
        && number < minimum
    {
        return Err(format!("{path} must be at least {minimum}"));
    }
    if let Some(maximum) = schema.get("maximum").and_then(Value::as_f64)
        && number > maximum
    {
        return Err(format!("{path} must be at most {maximum}"));
    }
    Ok(())
}

fn object_schema(properties: Value, required: &[&str]) -> Value {
    json!({
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": false,
    })
}

fn empty_schema() -> Value {
    object_schema(json!({}), &[])
}

fn string_property(description: &str) -> Value {
    json!({ "type": "string", "minLength": 1, "description": description })
}

fn dataset_schema() -> Value {
    object_schema(
        json!({ "dataset": string_property("Dataset (log stream) name.") }),
        &["dataset"],
    )
}

fn alert_schema() -> Value {
    object_schema(
        json!({ "alert_id": string_property("Alert ID. Use list_alerts to discover.") }),
        &["alert_id"],
    )
}

fn target_schema() -> Value {
    object_schema(
        json!({ "target_id": string_property("Alert target ID. Use list_alert_targets to discover.") }),
        &["target_id"],
    )
}

/// Read-only tools implemented by Parseable OSS and safe for generic external
/// invocation without a confirmation flow.
pub fn oss_read_tool_specs() -> Vec<ToolSpec> {
    let mut tools = vec![
        ToolSpec::new(
            "list_datasets",
            "List datasets",
            "List all log datasets available on this Parseable server.",
            empty_schema(),
        ),
        ToolSpec::new(
            "discover_datasets",
            "Discover active datasets",
            "Find RBAC-visible datasets that contain logs, metrics, or traces in a resolved time range. Use this for broad telemetry analysis when the user did not name an exact dataset.",
            object_schema(
                json!({
                    "telemetryType": { "type": "string", "enum": ["logs", "metrics", "traces"] },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 500, "default": 50 },
                    "startTime": string_property("Resolved RFC3339 start time."),
                    "endTime": string_property("Resolved RFC3339 end time.")
                }),
                &["telemetryType", "startTime", "endTime"],
            ),
        ),
        ToolSpec::new(
            "resolve_dataset",
            "Resolve dataset",
            "Validate an exact user-named or trusted-context dataset against the caller-visible dataset list.",
            object_schema(
                json!({
                    "query": string_property("User request or dataset search text."),
                    "selectedDataset": { "type": "string" },
                    "contextDataset": { "type": "string" },
                    "telemetryType": { "type": "string", "enum": ["logs", "metrics", "traces"] },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 20, "default": 5 }
                }),
                &["query"],
            ),
        ),
        ToolSpec::new(
            "resolve_time_range",
            "Resolve time range",
            "Resolve a user time expression into an absolute RFC3339 start and end time. A range that ends at now is returned with its end at the next minute boundary, so that it covers the current minute.",
            object_schema(
                json!({
                    "expression": string_property("User time expression, such as `last hour` or `today`."),
                    "timezone": { "type": "string", "default": "UTC" }
                }),
                &["expression"],
            ),
        ),
        ToolSpec::new(
            "get_dataset_schema",
            "Get dataset schema",
            "Get the full Arrow JSON schema by default, or request format=compact for tab-separated column names and types.",
            object_schema(
                json!({
                    "dataset": string_property("Dataset name."),
                    "format": { "type": "string", "enum": ["json", "compact"], "default": "json" }
                }),
                &["dataset"],
            ),
        ),
        ToolSpec::new(
            "get_dataset_info",
            "Get dataset info",
            "Get metadata for a dataset, including event times and storage configuration.",
            dataset_schema(),
        ),
        ToolSpec::new(
            "get_dataset_stats",
            "Get dataset stats",
            "Get event count, ingested bytes, and storage bytes for a dataset.",
            dataset_schema(),
        ),
        ToolSpec::new(
            "sample_events",
            "Sample recent events",
            "Return recent events from a dataset.",
            object_schema(
                json!({
                    "dataset": string_property("Dataset name."),
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100, "default": 10 },
                    "minutes": { "type": "integer", "minimum": 1, "maximum": 1440, "default": 60 },
                    "startTime": string_property("Optional explicit RFC3339 range start; provide with endTime."),
                    "endTime": string_property("Optional explicit RFC3339 range end; provide with startTime."),
                }),
                &["dataset"],
            ),
        ),
        ToolSpec::new(
            "get_log_context",
            "Get surrounding log context",
            "Fetch records around an exact anchor log row.",
            {
                let mut schema = object_schema(
                    json!({
                        "dataset": string_property("Dataset containing the anchor row."),
                        "pTimestamp": string_property("Exact p_timestamp from the anchor row."),
                        "log": string_property("Exact log value from the anchor row. Provide exactly one of log, body, or message."),
                        "body": string_property("Exact body value from the anchor row. Provide exactly one of log, body, or message."),
                        "message": string_property("Exact message value from the anchor row. Provide exactly one of log, body, or message."),
                        "contextWindow": { "type": "string" },
                        "contextStartTime": { "type": "string" },
                        "contextEndTime": { "type": "string" },
                        "conditions": { "type": "object", "additionalProperties": true },
                        "pageSize": { "type": "integer", "minimum": 1, "maximum": 500, "default": 100 },
                    }),
                    &["dataset", "pTimestamp"],
                );
                schema["oneOf"] = json!([
                    { "required": ["log"] },
                    { "required": ["body"] },
                    { "required": ["message"] }
                ]);
                schema
            },
        ),
        ToolSpec::new(
            "list_log_errors",
            "List log errors",
            "List grouped error, fatal, and exception log records from one logs dataset in a bounded time range.",
            object_schema(
                json!({
                    "dataset": string_property("One logs dataset."),
                    "startTime": string_property("RFC3339 range start."),
                    "endTime": string_property("RFC3339 range end."),
                    "limit": { "type": "integer", "minimum": 1, "maximum": 500, "default": 50 }
                }),
                &["dataset", "startTime", "endTime"],
            ),
        ),
        ToolSpec::new(
            "list_trace_errors",
            "List trace errors",
            "List failed and error spans from one traces dataset in a bounded time range.",
            object_schema(
                json!({
                    "dataset": string_property("One traces dataset."),
                    "startTime": string_property("RFC3339 range start."),
                    "endTime": string_property("RFC3339 range end."),
                    "limit": { "type": "integer", "minimum": 1, "maximum": 500, "default": 50 }
                }),
                &["dataset", "startTime", "endTime"],
            ),
        ),
        ToolSpec::new(
            "query_sql",
            "Run SQL query",
            "Execute a read-only SQL query over a time window.",
            object_schema(
                json!({
                    "query": string_property("Read-only DataFusion SQL SELECT."),
                    "startTime": string_property("Start of time window."),
                    "endTime": string_property("End of time window."),
                }),
                &["query", "startTime", "endTime"],
            ),
        ),
        ToolSpec::new(
            "list_alerts",
            "List alerts",
            "List alerts configured on this Parseable server.",
            empty_schema(),
        ),
        ToolSpec::new(
            "get_alert",
            "Get alert",
            "Get the full configuration for one alert.",
            alert_schema(),
        ),
        ToolSpec::new(
            "list_alert_tags",
            "List alert tags",
            "List tags used across alerts.",
            empty_schema(),
        ),
        ToolSpec::new(
            "list_alert_targets",
            "List alert targets",
            "List configured alert notification targets.",
            empty_schema(),
        ),
        ToolSpec::new(
            "get_alert_target",
            "Get alert target",
            "Get the configuration for one alert target.",
            target_schema(),
        ),
        ToolSpec::new(
            "get_traces",
            "Get traces",
            "List bounded traces or spans from one caller-visible trace dataset.",
            object_schema(
                json!({
                    "dataset": string_property("One trace dataset."),
                    "serviceName": { "type": "string" },
                    "startTime": string_property("RFC3339 range start."),
                    "endTime": string_property("RFC3339 range end."),
                    "limit": { "type": "integer", "minimum": 1, "maximum": 500, "default": 100 }
                }),
                &["dataset", "startTime", "endTime"],
            ),
        ),
        ToolSpec::new(
            "get_trace",
            "Get trace",
            "Get the bounded span details for one trace ID.",
            object_schema(
                json!({
                    "traceId": string_property("Trace ID."),
                    "dataset": string_property("One trace dataset."),
                    "startTime": string_property("RFC3339 range start."),
                    "endTime": string_property("RFC3339 range end.")
                }),
                &["traceId", "dataset", "startTime", "endTime"],
            ),
        ),
        ToolSpec::new(
            "get_trace_activity",
            "Get trace activity",
            "Return a bounded trace-activity time series using Parseable's canonical semantics: span_count is COUNT(DISTINCT span_span_id) and trace_count is COUNT(DISTINCT span_trace_id). Use this for span or trace volume, trends, charts, and service breakdowns instead of deriving counts from raw trace rows. Returns the exact executed SQL with its rows so clients can reuse it unchanged.",
            object_schema(
                json!({
                    "dataset": string_property("One traces dataset."),
                    "startTime": string_property("RFC3339 range start."),
                    "endTime": string_property("RFC3339 range end."),
                    "groupBy": { "type": "array", "maxItems": 5, "items": { "type": "string" }, "description": "Optional exact trace fields, such as service.name, used to split the activity series." },
                    "filters": { "type": "object", "description": "Optional exact trace-field filters.", "additionalProperties": true },
                    "bucketCount": { "type": "integer", "minimum": 1, "maximum": 100, "default": 60, "description": "Approximate number of time buckets." }
                }),
                &["dataset", "startTime", "endTime"],
            ),
        ),
        ToolSpec::new(
            "ping",
            "Ping Parseable server",
            "Check connectivity and server health.",
            empty_schema(),
        ),
        ToolSpec::new(
            "explain_query",
            "Explain SQL query plan",
            "Explain a read-only SQL query without executing it.",
            object_schema(
                json!({
                    "query": string_property("SQL SELECT to explain."),
                    "startTime": string_property("Start of time window."),
                    "endTime": string_property("End of time window."),
                }),
                &["query", "startTime", "endTime"],
            ),
        ),
        ToolSpec::new(
            "list_users",
            "List users",
            "List registered users.",
            empty_schema(),
        ),
        ToolSpec::new(
            "get_user",
            "Get user",
            "Get one user's profile, direct roles, group roles, and group membership.",
            object_schema(
                json!({ "userid": string_property("Exact user ID.") }),
                &["userid"],
            ),
        ),
        ToolSpec::new(
            "get_user_roles",
            "Get user roles",
            "Get roles assigned to a user.",
            object_schema(
                json!({ "userid": string_property("User ID.") }),
                &["userid"],
            ),
        ),
        ToolSpec::new(
            "list_roles",
            "List roles",
            "List roles defined on this Parseable server.",
            empty_schema(),
        ),
        ToolSpec::new(
            "get_role",
            "Get role",
            "Get the privileges assigned to a role.",
            object_schema(json!({ "name": string_property("Role name.") }), &["name"]),
        ),
        ToolSpec::new(
            "get_default_role",
            "Get default role",
            "Get the role assigned to new users by default.",
            empty_schema(),
        ),
        ToolSpec::new(
            "get_cluster_status",
            "Get cluster status",
            "List nodes and their status in a distributed deployment.",
            empty_schema(),
        ),
        ToolSpec::new(
            "get_cluster_metrics",
            "Get cluster metrics",
            "Get aggregated metrics for a distributed deployment.",
            empty_schema(),
        ),
        ToolSpec::new(
            "get_retention",
            "Get dataset retention policy",
            "Get the retention policy for a dataset.",
            dataset_schema(),
        ),
        ToolSpec::new(
            "get_hot_tier_config",
            "Get hot-tier configuration",
            "Get hot-tier configuration and utilization for a dataset.",
            dataset_schema(),
        ),
        ToolSpec::new(
            "list_filters",
            "List saved filters",
            "List saved filters visible to the caller.",
            empty_schema(),
        ),
        ToolSpec::new(
            "get_filter",
            "Get saved filter",
            "Get one saved filter by ID when visible to the caller.",
            object_schema(
                json!({ "id": string_property("Saved-filter ID.") }),
                &["id"],
            ),
        ),
        ToolSpec::new(
            "list_dashboard_tags",
            "List dashboard tags",
            "List unique dashboard tags in the caller's tenant.",
            empty_schema(),
        ),
        ToolSpec::new(
            "get_dashboard",
            "Get dashboard",
            "Retrieve one caller-visible dashboard with its tiles.",
            object_schema(
                json!({ "dashboardId": string_property("Dashboard ID.") }),
                &["dashboardId"],
            ),
        ),
        ToolSpec::new(
            "list_dashboards",
            "List dashboards",
            "List caller-visible dashboards with compact metadata.",
            object_schema(
                json!({
                    "query": { "type": "string" },
                    "after": { "type": "string", "description": "Opaque dashboard ID cursor returned by the previous page." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 500, "default": 100 }
                }),
                &[],
            ),
        ),
    ];
    tools.extend(crate::users::dashboard_tools::read_specs());
    tools
}

/// Effectful OSS tools retained in the canonical registry for internal agents.
/// Generic external invocation must not use this catalog until confirmation is
/// server-verifiable.
pub fn oss_action_tool_specs() -> Vec<ToolSpec> {
    let mut tools = vec![
        ToolSpec::new(
            "enable_alert",
            "Enable alert",
            "Enable a disabled alert.",
            alert_schema(),
        ),
        ToolSpec::new(
            "disable_alert",
            "Disable alert",
            "Disable an active alert.",
            alert_schema(),
        ),
        ToolSpec::new(
            "evaluate_alert",
            "Evaluate alert now",
            "Evaluate an alert immediately. This may trigger notifications.",
            alert_schema(),
        ),
        ToolSpec::new(
            "create_alert",
            "Create alert",
            "Create an alert from a complete Parseable alert specification.",
            object_schema(
                json!({ "spec": { "type": "object", "additionalProperties": true } }),
                &["spec"],
            ),
        ),
        ToolSpec::new(
            "create_alert_target",
            "Create alert target",
            "Create an alert notification target.",
            object_schema(
                json!({ "spec": { "type": "object", "additionalProperties": true } }),
                &["spec"],
            ),
        ),
        ToolSpec::new(
            "update_alert",
            "Update alert",
            "Update an alert using an explicit validated patch or complete replacement after confirmation.",
            object_schema(
                json!({
                    "alertId": string_property("Alert ID to update."),
                    "patch": { "type": "object", "additionalProperties": true, "description": "Explicit camelCase alert patch." },
                    "replacement": { "type": "object", "additionalProperties": true, "description": "Optional complete validated alert replacement." },
                    "idempotencyKey": string_property("Server-scoped idempotency key.")
                }),
                &["alertId", "idempotencyKey"],
            ),
        ),
        ToolSpec::new(
            "delete_alert",
            "Delete alert",
            "Delete one alert after explicit confirmation.",
            object_schema(
                json!({
                    "alertId": string_property("Alert ID to delete."),
                    "idempotencyKey": string_property("Server-scoped idempotency key.")
                }),
                &["alertId", "idempotencyKey"],
            ),
        ),
        ToolSpec::new(
            "update_alert_target",
            "Update alert target",
            "Update an alert target using an explicit patch or replacement after confirmation.",
            object_schema(
                json!({
                    "targetId": string_property("Alert-target ID."),
                    "patch": { "type": "object", "additionalProperties": true },
                    "replacement": { "type": "object", "additionalProperties": true },
                    "idempotencyKey": string_property("Server-scoped idempotency key.")
                }),
                &["targetId", "idempotencyKey"],
            ),
        ),
        ToolSpec::new(
            "delete_alert_target",
            "Delete alert target",
            "Delete one alert target after explicit confirmation.",
            object_schema(
                json!({
                    "targetId": string_property("Alert-target ID."),
                    "idempotencyKey": string_property("Server-scoped idempotency key.")
                }),
                &["targetId", "idempotencyKey"],
            ),
        ),
    ];
    tools.extend(crate::users::dashboard_tools::write_specs());
    tools
}

/// Canonical OSS catalog used by internal agents and imported by Enterprise.
pub fn oss_tool_specs() -> Vec<ToolSpec> {
    let mut tools = oss_read_tool_specs();
    tools.extend(oss_action_tool_specs());
    tools
}

pub fn is_oss_tool(name: &str) -> bool {
    oss_tool_specs().iter().any(|tool| tool.name == name)
}

pub fn is_oss_read_tool(name: &str) -> bool {
    oss_read_tool_specs().iter().any(|tool| tool.name == name)
}

pub fn registry_http_response(request: &HttpRequest, tools: Vec<Value>) -> HttpResponse {
    let payload = json!({ "tools": tools });
    let body = serde_json::to_string(&payload).expect("tool registry is JSON serializable");
    let etag = format!("\"{}\"", get_hash(&body));
    let cache_control = "private, max-age=300, must-revalidate";
    if request
        .headers()
        .get(IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
        == Some(etag.as_str())
    {
        return HttpResponse::NotModified()
            .insert_header((ETAG, etag))
            .insert_header((CACHE_CONTROL, cache_control))
            .finish();
    }

    HttpResponse::Ok()
        .insert_header((ETAG, etag))
        .insert_header((CACHE_CONTROL, cache_control))
        .content_type("application/json")
        .body(body)
}

/// Immutable schemas are shared across concurrent calls so rich dashboard
/// operation schemas are built once rather than allocated for every mutation.
pub fn external_tool_specs(writes_enabled: bool) -> impl Iterator<Item = &'static ToolSpec> {
    static READ: std::sync::LazyLock<Vec<ToolSpec>> = std::sync::LazyLock::new(oss_read_tool_specs);
    static WRITES: std::sync::LazyLock<Vec<ToolSpec>> =
        std::sync::LazyLock::new(crate::users::dashboard_tools::write_specs);
    READ.iter()
        .chain(WRITES.iter().filter(move |_| writes_enabled))
}

/// Root-level schema combinators that common LLM tool APIs reject in a tool's
/// input schema (Anthropic `input_schema`, OpenAI strict function schemas).
const ROOT_SCHEMA_COMBINATORS: [&str; 3] = ["oneOf", "anyOf", "allOf"];

/// The `inputSchema` advertised to external clients. Root-level combinators
/// are omitted so that one tool cannot break a client's whole tool list; the
/// catalog schema, including those combinators, is still enforced
/// server-side, and affected properties state the constraint in their
/// descriptions.
pub fn listed_input_schema(schema: &Value) -> Value {
    let mut schema = schema.clone();
    if let Some(object) = schema.as_object_mut() {
        for combinator in ROOT_SCHEMA_COMBINATORS {
            object.remove(combinator);
        }
    }
    schema
}

/// `GET /api/prism/v1/llm/tools/list`
pub async fn list_tool_registry(request: HttpRequest) -> HttpResponse {
    let tools = external_tool_specs(crate::users::dashboard_tools::writes_enabled(&request))
        .map(|tool| {
            let mut value = json!({
                "name": tool.name,
                "title": tool.title,
                "description": tool.description,
                "inputSchema": listed_input_schema(&tool.input_schema),
                "annotations": { "readOnlyHint": matches!(tool.effect(), ToolEffect::ReadOnly | ToolEffect::ExpensiveRead), "destructiveHint": tool.name == "delete_dashboard", "idempotentHint": crate::users::dashboard_tools::is_write(tool.name), "openWorldHint": false },
            });
            if let Some(schema) = crate::users::dashboard_tools::output_schema(tool.name) { value["outputSchema"] = schema; }
            value
        })
        .collect::<Vec<_>>();

    registry_http_response(&request, tools)
}

#[cfg(test)]
mod tests {
    use super::validate_tool_arguments;
    use std::collections::HashSet;

    use actix_web::{App, http::header, test, web};
    use serde_json::Value;

    use super::{
        ROOT_SCHEMA_COMBINATORS, ToolCallRequest, ToolCallResult, ToolEffect, external_tool_specs,
        is_oss_read_tool, list_tool_registry, listed_input_schema, oss_action_tool_specs,
        oss_read_tool_specs, oss_tool_specs,
    };

    #[actix_web::test]
    async fn oss_catalog_has_unique_names() {
        let tools = oss_tool_specs();
        let names = tools.iter().map(|tool| tool.name).collect::<HashSet<_>>();

        assert_eq!(tools.len(), 54);
        assert_eq!(tools.len(), names.len());
    }

    #[actix_web::test]
    async fn registry_api_returns_only_oss_tools() {
        let app =
            test::init_service(App::new().route("/tools/list", web::get().to(list_tool_registry)))
                .await;
        let response: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get().uri("/tools/list").to_request(),
        )
        .await;

        assert_eq!(
            response["tools"].as_array().unwrap().len(),
            oss_read_tool_specs().len()
        );
        assert_eq!(response["tools"][0]["name"], "list_datasets");
        assert_eq!(response["tools"][0]["inputSchema"]["type"], "object");
        assert!(oss_read_tool_specs().iter().all(|tool| matches!(
            tool.effect(),
            ToolEffect::ReadOnly | ToolEffect::ExpensiveRead
        )));
        assert!(
            response["tools"]
                .as_array()
                .unwrap()
                .iter()
                .all(|tool| tool["name"] != "create_alert")
        );
    }

    #[actix_web::test]
    async fn read_and_action_catalogs_are_structurally_separated() {
        let read_tools = oss_read_tool_specs();
        let action_tools = oss_action_tool_specs();

        assert_eq!(read_tools.len(), 41);
        assert_eq!(action_tools.len(), 13);
        assert!(read_tools.iter().all(|tool| matches!(
            tool.effect(),
            ToolEffect::ReadOnly | ToolEffect::ExpensiveRead
        )));
        assert!(action_tools.iter().all(|tool| matches!(
            tool.effect(),
            ToolEffect::Mutation | ToolEffect::ExternalSideEffect
        )));
        assert!(read_tools.iter().all(|tool| is_oss_read_tool(tool.name)));
        assert!(action_tools.iter().all(|tool| !is_oss_read_tool(tool.name)));
    }

    #[actix_web::test]
    async fn registry_api_supports_etag_revalidation() {
        let app =
            test::init_service(App::new().route("/tools/list", web::get().to(list_tool_registry)))
                .await;
        let first = test::call_service(
            &app,
            test::TestRequest::get().uri("/tools/list").to_request(),
        )
        .await;
        let etag = first.headers().get(header::ETAG).unwrap().clone();
        assert_eq!(
            first.headers().get(header::CACHE_CONTROL).unwrap(),
            "private, max-age=300, must-revalidate"
        );

        let second = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/tools/list")
                .insert_header((header::IF_NONE_MATCH, etag))
                .to_request(),
        )
        .await;
        assert_eq!(second.status(), actix_web::http::StatusCode::NOT_MODIFIED);
    }

    #[actix_web::test]
    async fn oss_catalog_excludes_enterprise_promql_tool() {
        assert!(
            oss_tool_specs()
                .iter()
                .all(|tool| tool.name != "query_promql")
        );
    }

    #[actix_web::test]
    async fn oss_catalog_exposes_list_log_errors() {
        let tool = oss_read_tool_specs()
            .into_iter()
            .find(|tool| tool.name == "list_log_errors")
            .expect("list_log_errors must be available in OSS");

        assert_eq!(tool.effect(), ToolEffect::ExpensiveRead);
        assert_eq!(tool.input_schema["properties"]["dataset"]["type"], "string");
        assert!(
            tool.input_schema["required"]
                .as_array()
                .unwrap()
                .contains(&serde_json::json!("dataset"))
        );
    }

    #[actix_web::test]
    async fn oss_catalog_exposes_list_trace_errors() {
        let tool = oss_read_tool_specs()
            .into_iter()
            .find(|tool| tool.name == "list_trace_errors")
            .expect("list_trace_errors must be available in OSS");

        assert_eq!(tool.effect(), ToolEffect::ExpensiveRead);
        assert_eq!(tool.input_schema["properties"]["dataset"]["type"], "string");
        assert!(
            tool.input_schema["required"]
                .as_array()
                .unwrap()
                .contains(&serde_json::json!("dataset"))
        );
    }

    #[actix_web::test]
    async fn oss_catalog_exposes_trace_activity() {
        let tool = oss_read_tool_specs()
            .into_iter()
            .find(|tool| tool.name == "get_trace_activity")
            .expect("get_trace_activity must be available in OSS");

        assert_eq!(tool.effect(), ToolEffect::ExpensiveRead);
        assert_eq!(tool.input_schema["properties"]["dataset"]["type"], "string");
        assert_eq!(tool.input_schema["properties"]["groupBy"]["maxItems"], 5);

        let range = serde_json::json!({
            "dataset": "traces",
            "startTime": "2026-10-22T00:00:00Z",
            "endTime": "2026-10-22T01:00:00Z"
        });
        assert!(tool.validate_arguments(&range).is_ok());
        let mut grouped = range.clone();
        grouped["groupBy"] = serde_json::json!(["service.name"]);
        grouped["filters"] = serde_json::json!({ "span_status_code": 2 });
        grouped["bucketCount"] = serde_json::json!(100);
        assert!(tool.validate_arguments(&grouped).is_ok());
        for (field, value) in [
            ("groupBy", serde_json::json!(["a", "b", "c", "d", "e", "f"])),
            ("groupBy", serde_json::json!([1])),
            ("bucketCount", serde_json::json!(0)),
            ("bucketCount", serde_json::json!(101)),
            ("unexpected", serde_json::json!(true)),
        ] {
            let mut invalid = range.clone();
            invalid[field] = value;
            assert!(tool.validate_arguments(&invalid).is_err(), "{field}");
        }
        for missing in ["dataset", "startTime", "endTime"] {
            let mut invalid = range.clone();
            invalid.as_object_mut().unwrap().remove(missing);
            assert!(tool.validate_arguments(&invalid).is_err(), "{missing}");
        }
    }

    #[actix_web::test]
    async fn registry_lists_trace_activity_as_read_only() {
        let app =
            test::init_service(App::new().route("/tools/list", web::get().to(list_tool_registry)))
                .await;
        let response: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get().uri("/tools/list").to_request(),
        )
        .await;
        let tool = response["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["name"] == "get_trace_activity")
            .expect("get_trace_activity must be externally listed");

        assert_eq!(tool["annotations"]["readOnlyHint"], true);
        assert_eq!(tool["annotations"]["destructiveHint"], false);
    }

    #[actix_web::test]
    async fn listed_tools_have_no_root_schema_combinators() {
        let app =
            test::init_service(App::new().route("/tools/list", web::get().to(list_tool_registry)))
                .await;
        let response: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get().uri("/tools/list").to_request(),
        )
        .await;
        let listed = response["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| {
                (
                    tool["name"].as_str().unwrap().to_owned(),
                    tool["inputSchema"].clone(),
                )
            })
            .chain(external_tool_specs(true).map(|tool| {
                (
                    tool.name.to_owned(),
                    listed_input_schema(&tool.input_schema),
                )
            }))
            .collect::<Vec<_>>();
        assert!(listed.iter().any(|(name, _)| name == "get_log_context"));
        for (name, schema) in &listed {
            assert_eq!(schema["type"], "object", "{name}");
            for combinator in ROOT_SCHEMA_COMBINATORS {
                assert!(
                    schema.get(combinator).is_none(),
                    "{name} lists root {combinator}"
                );
            }
        }

        // The catalog keeps the constraint for server-side validation, and the
        // listed property descriptions state it.
        let context = external_tool_specs(true)
            .find(|tool| tool.name == "get_log_context")
            .unwrap();
        assert!(context.input_schema.get("oneOf").is_some());
        let listed_context = listed_input_schema(&context.input_schema);
        for anchor in ["log", "body", "message"] {
            assert!(
                listed_context["properties"][anchor]["description"]
                    .as_str()
                    .unwrap()
                    .contains("exactly one of log, body, or message"),
                "{anchor}"
            );
        }
    }

    #[actix_web::test]
    async fn changed_read_tool_schemas_reject_out_of_contract_arguments() {
        let find = |name: &str| {
            oss_read_tool_specs()
                .into_iter()
                .find(|tool| tool.name == name)
                .unwrap()
        };
        let resolve = find("resolve_dataset");
        for invalid in [
            serde_json::json!({ "query": "x", "telemetryType": "events" }),
            serde_json::json!({ "query": "x", "limit": 0 }),
            serde_json::json!({ "query": "x", "limit": 21 }),
        ] {
            assert!(resolve.validate_arguments(&invalid).is_err(), "{invalid}");
        }

        let context = find("get_log_context");
        for anchor in ["log", "body", "message"] {
            assert!(
                context
                    .validate_arguments(&serde_json::json!({
                        "dataset": "logs",
                        "pTimestamp": "2026-10-22T00:00:00Z",
                        anchor: "failed"
                    }))
                    .is_ok(),
                "{anchor}"
            );
        }
        assert!(
            context
                .validate_arguments(&serde_json::json!({
                    "dataset": "logs",
                    "pTimestamp": "2026-10-22T00:00:00Z",
                    "log": "a",
                    "body": "b",
                    "message": "c"
                }))
                .is_err()
        );
        for invalid in [
            serde_json::json!({ "dataset": "logs", "pTimestamp": "2026-10-22T00:00:00Z" }),
            serde_json::json!({
                "dataset": "logs",
                "pTimestamp": "2026-10-22T00:00:00Z",
                "log": "a",
                "body": "b"
            }),
        ] {
            assert_eq!(
                context.validate_arguments(&invalid).unwrap_err(),
                "arguments must match exactly one allowed schema",
                "{invalid}"
            );
        }

        let sample = find("sample_events");
        assert!(
            sample
                .validate_arguments(&serde_json::json!({
                    "dataset": "logs",
                    "startTime": "2026-10-22T00:00:00Z",
                    "endTime": "2026-10-22T01:00:00Z"
                }))
                .is_ok()
        );
    }

    #[actix_web::test]
    async fn tool_call_defaults_to_empty_arguments() {
        let call: ToolCallRequest = serde_json::from_value(serde_json::json!({
            "name": "list_datasets"
        }))
        .unwrap();

        assert_eq!(call.arguments, serde_json::json!({}));
    }

    #[actix_web::test]
    async fn tool_schema_validation_rejects_missing_and_extra_arguments() {
        let schema_tool = oss_tool_specs()
            .into_iter()
            .find(|tool| tool.name == "get_dataset_schema")
            .unwrap();

        assert!(
            schema_tool
                .validate_arguments(&serde_json::json!({}))
                .is_err()
        );
        assert!(
            schema_tool
                .validate_arguments(&serde_json::json!({
                    "dataset": "logs",
                    "unexpected": true
                }))
                .is_err()
        );
        assert!(
            schema_tool
                .validate_arguments(&serde_json::json!({ "dataset": "logs" }))
                .is_ok()
        );
        for format in ["json", "compact"] {
            assert!(
                schema_tool
                    .validate_arguments(&serde_json::json!({
                        "dataset": "logs", "format": format
                    }))
                    .is_ok()
            );
        }
        for format in [
            serde_json::json!("xml"),
            serde_json::json!(null),
            serde_json::json!(1),
        ] {
            assert!(
                schema_tool
                    .validate_arguments(&serde_json::json!({
                        "dataset": "logs", "format": format
                    }))
                    .is_err()
            );
        }

        let resolve_tool = oss_tool_specs()
            .into_iter()
            .find(|tool| tool.name == "resolve_dataset")
            .unwrap();
        assert!(
            resolve_tool
                .validate_arguments(&serde_json::json!({
                    "query": "metrics",
                    "telemetryType": "metrics",
                    "limit": 10
                }))
                .is_ok()
        );

        let context_tool = oss_tool_specs()
            .into_iter()
            .find(|tool| tool.name == "get_log_context")
            .unwrap();
        assert!(
            context_tool
                .validate_arguments(&serde_json::json!({
                    "dataset": "logs",
                    "pTimestamp": "2026-10-22T00:00:00Z"
                }))
                .is_err()
        );
        assert!(
            context_tool
                .validate_arguments(&serde_json::json!({
                    "dataset": "logs",
                    "pTimestamp": "2026-10-22T00:00:00Z",
                    "message": "failed"
                }))
                .is_ok()
        );
        assert!(
            context_tool
                .validate_arguments(&serde_json::json!({
                    "dataset": "logs",
                    "pTimestamp": "2026-10-22T00:00:00Z",
                    "log": "failed",
                    "message": "failed"
                }))
                .is_err()
        );
    }

    #[actix_web::test]
    async fn schema_combinators_enforce_branches_and_sibling_constraints() {
        let schema = serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {"op": {"type": "string"}, "value": {}},
            "oneOf": [
                {"required": ["op", "value"], "properties": {"op": {"const": "add"}}},
                {"required": ["op"], "properties": {"op": {"const": "remove"}}}
            ]
        });
        for value in [
            serde_json::json!({"op":"add","value":1}),
            serde_json::json!({"op":"remove"}),
        ] {
            assert!(validate_tool_arguments(&schema, &value).is_ok());
        }
        for value in [
            serde_json::json!({"op":"add"}),
            serde_json::json!({"op":"unknown"}),
            serde_json::json!({"op":"remove","extra":1}),
        ] {
            assert!(validate_tool_arguments(&schema, &value).is_err());
        }
        for (schema, value) in [
            // Zero matching variants.
            (
                serde_json::json!({"oneOf":[{"type":"string"},{"type":"boolean"}]}),
                serde_json::json!(1),
            ),
            // Two matching variants.
            (serde_json::json!({"oneOf":[{},{}]}), serde_json::json!(1)),
        ] {
            assert_eq!(
                validate_tool_arguments(&schema, &value).unwrap_err(),
                "arguments must match exactly one allowed schema",
                "{schema}"
            );
        }
        assert!(
            validate_tool_arguments(
                &serde_json::json!({"anyOf":[{"type":"string"}],"maxLength":2}),
                &serde_json::json!("long")
            )
            .is_err()
        );
    }

    #[actix_web::test]
    async fn schema_type_unions_accept_any_listed_type() {
        let schema = serde_json::json!({ "type": ["string", "null"] });
        for value in [serde_json::json!("x"), serde_json::json!(null)] {
            assert!(validate_tool_arguments(&schema, &value).is_ok(), "{value}");
        }
        let error = validate_tool_arguments(&schema, &serde_json::json!(1)).unwrap_err();
        assert_eq!(error, "arguments must be a string or null");
        assert!(
            validate_tool_arguments(
                &serde_json::json!({ "type": "integer" }),
                &serde_json::json!(1.5)
            )
            .is_err()
        );
    }

    #[actix_web::test]
    async fn tool_results_use_mcp_call_tool_result_shape() {
        let result = serde_json::to_value(ToolCallResult::success(serde_json::json!({
            "rows": []
        })))
        .unwrap();

        assert_eq!(result["content"][0]["type"], "text");
        assert_eq!(
            result["structuredContent"]["result"]["rows"],
            serde_json::json!([])
        );
        assert!(
            !result["isError"]
                .as_bool()
                .expect("isError must be a boolean")
        );
    }
}

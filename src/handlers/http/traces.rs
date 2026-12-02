/*
 * Parseable Server (C) 2022 - 2025 Parseable, Inc.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 */

use actix_web::{
    HttpRequest, HttpResponse,
    http::{
        StatusCode,
        header::{HeaderMap, HeaderName, HeaderValue},
    },
    web::Json,
};
use arrow_array::RecordBatch;
use chrono::{DateTime, Duration, NaiveDateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::{error, warn};

use crate::{
    alerts::alerts_utils::get_filter_string,
    event::{DEFAULT_TIMESTAMP_KEY, format::LogSource},
    handlers::http::{
        cluster::send_query_request,
        middleware::{CLUSTER_SECRET, CLUSTER_SECRET_HEADER},
        query::{Query, QueryError, create_streams_for_distributed, get_records_and_fields},
    },
    option::Mode,
    parseable::{DEFAULT_TENANT, PARSEABLE, StreamNotFound},
    query::CountConditions,
    rbac::{Users, map::SessionKey},
    tenants::TENANT_METADATA,
    utils::{
        actix::extract_session_key_from_req,
        arrow::record_batches_to_json,
        get_tenant_id_from_request, get_user_from_request,
        header_parsing::ParseHeaderError,
        time::{TimeRange, parse_start_time_expression, parse_time_expression, truncate_to_minute},
        user_auth_for_datasets,
    },
};

const DEFAULT_TRACE_LIMIT: usize = 500;
const MAX_TRACE_LIMIT: usize = 1000;
const MAX_TRACE_DEPTH: usize = 100;
const TRACE_LIST_REQUIRED_FIELDS: &[&str] = &[
    "service.name",
    "span_name",
    "span_duration_ns",
    "span_trace_id",
    "span_span_id",
    "span_start_time_unix_nano",
    "span_start_time_unix_nano_epoch",
    "span_status_code",
    "span_parent_span_id",
];
const TRACE_DETAIL_REQUIRED_FIELDS: &[&str] = TRACE_LIST_REQUIRED_FIELDS;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TraceListRequest {
    pub dataset: String,
    pub service_name: Option<String>,
    pub start_time: String,
    pub end_time: String,
    pub sort_by: Option<TraceSortBy>,
    pub conditions: Option<CountConditions>,
    #[serde(alias = "option")]
    pub options: Option<TraceListOption>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TraceSortBy {
    #[default]
    MostRecent,
    LeastRecent,
    LongestFirst,
    ShortestFirst,
    MostSpans,
    LeastSpans,
}

impl TraceSortBy {
    fn order_by(self) -> (&'static str, &'static str) {
        match self {
            Self::MostRecent => ("span_start_time_unix_nano_epoch", "DESC"),
            Self::LeastRecent => ("span_start_time_unix_nano_epoch", "ASC"),
            Self::LongestFirst => ("span_duration_ns", "DESC"),
            Self::ShortestFirst => ("span_duration_ns", "ASC"),
            Self::MostSpans => ("total_span_count", "DESC"),
            Self::LeastSpans => ("total_span_count", "ASC"),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TraceListOption {
    Traces,
    ErrorSpans,
    #[default]
    Spans,
}

impl TraceListOption {
    fn result_filter(self) -> &'static str {
        match self {
            Self::Traces => "COALESCE(span_parent_span_id, '') = ''",
            Self::ErrorSpans => "error_count > 0 AND span_status_code = 2",
            Self::Spans => "1=1",
        }
    }

    fn count_filter(self, alias: &str) -> String {
        match self {
            Self::Traces => format!("COALESCE({alias}.\"span_parent_span_id\", '') = ''"),
            Self::ErrorSpans => format!("{alias}.\"span_status_code\" = 2"),
            Self::Spans => "1=1".to_string(),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TraceDetailRequest {
    pub dataset: String,
    pub trace_id: String,
    pub start_time: String,
    pub end_time: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct TraceListResponse {
    count: u64,
    offset: usize,
    limit: usize,
    records: Vec<Value>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct TraceDetailResponse {
    start_time: String,
    end_time: String,
    records: Vec<Value>,
}

#[derive(Debug, thiserror::Error)]
pub enum TraceError {
    #[error("Query error: {0}")]
    Query(#[from] QueryError),
    #[error("{0}")]
    TimeParse(String),
    #[error("{0}")]
    StreamNotFound(#[from] StreamNotFound),
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    Internal(String),
    #[error("Trace not found: {0}")]
    TraceNotFound(String),
}

impl TraceError {
    /// A malformed request header. The message never includes the value.
    pub(crate) fn invalid_header(error: ParseHeaderError) -> Self {
        Self::BadRequest(error.to_string())
    }
}

impl actix_web::ResponseError for TraceError {
    fn status_code(&self) -> StatusCode {
        match self {
            Self::Query(QueryError::Header(_)) => StatusCode::BAD_REQUEST,
            Self::Query(QueryError::HeaderBuild(e)) => actix_web::ResponseError::status_code(e),
            Self::Query(_) | Self::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::TimeParse(_) | Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::StreamNotFound(_) | Self::TraceNotFound(_) => StatusCode::NOT_FOUND,
        }
    }

    fn error_response(&self) -> HttpResponse {
        HttpResponse::build(self.status_code())
            .json(serde_json::json!({ "error": self.to_string() }))
    }
}

pub async fn list_traces(
    req: HttpRequest,
    Json(body): Json<TraceListRequest>,
) -> Result<HttpResponse, TraceError> {
    let tenant_id = get_tenant_id_from_request(&req).map_err(TraceError::invalid_header)?;
    let target = query_target(&req, &tenant_id)?;
    let response = list_traces_with_target(body, &tenant_id, target).await?;
    Ok(HttpResponse::Ok().json(response))
}

pub async fn list_traces_internal(
    body: TraceListRequest,
    tenant_id: &Option<String>,
    session_key: &SessionKey,
    query_auth: Option<HeaderMap>,
) -> Result<Value, TraceError> {
    let target = internal_query_target(session_key, query_auth)?;
    list_traces_with_target(body, tenant_id, target).await
}

async fn list_traces_with_target(
    body: TraceListRequest,
    tenant_id: &Option<String>,
    target: TraceQueryTarget,
) -> Result<Value, TraceError> {
    let limit = body.limit.unwrap_or(DEFAULT_TRACE_LIMIT);
    if limit == 0 || limit > MAX_TRACE_LIMIT {
        return Err(TraceError::BadRequest(format!(
            "limit must be between 1 and {MAX_TRACE_LIMIT}, got {limit}"
        )));
    }
    let offset = body.offset.unwrap_or(0);
    let service_name = body
        .service_name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty());
    if body.service_name.is_some() && service_name.is_none() {
        return Err(TraceError::BadRequest(
            "serviceName must not be empty when provided".to_string(),
        ));
    }

    authorize_trace_dataset(&target, &body.dataset, tenant_id).await?;
    create_streams_for_distributed(vec![body.dataset.clone()], tenant_id)
        .await
        .map_err(|error| TraceError::BadRequest(error.to_string()))?;
    let time_range = parse_time_range(&body.start_time, &body.end_time)?;
    let dataset_info =
        validate_trace_dataset(&body.dataset, tenant_id, TRACE_LIST_REQUIRED_FIELDS)?;
    let context = TraceSqlContext::new(
        &body.dataset,
        &dataset_info.time_column,
        &time_range,
        service_name,
    );
    let conditions = build_conditions_filter(body.conditions.as_ref())?;
    let option = body.options.unwrap_or_default();
    let sort_by = body.sort_by.unwrap_or_default();
    let query_range = trace_query_envelope(&time_range)?;
    let start_time = query_range.start.to_rfc3339();
    let end_time = query_range.end.to_rfc3339();

    let (records, count_records) = tokio::try_join!(
        execute_trace_query(
            "traces/list",
            target.clone(),
            build_trace_list_sql(&context, &conditions, option, sort_by, offset, limit),
            &start_time,
            &end_time,
            tenant_id,
        ),
        execute_trace_query(
            "traces/list/count",
            target,
            build_trace_count_sql(&context, &conditions, option),
            &start_time,
            &end_time,
            tenant_id,
        ),
    )?;
    let count = count_records
        .first()
        .and_then(|record| record.get("count"))
        .and_then(json_u64)
        .unwrap_or(0);

    Ok(serde_json::to_value(TraceListResponse {
        count,
        offset,
        limit,
        records,
    })
    .expect("trace list response is serializable"))
}

pub async fn get_trace_detail(
    req: HttpRequest,
    Json(body): Json<TraceDetailRequest>,
) -> Result<HttpResponse, TraceError> {
    let tenant_id = get_tenant_id_from_request(&req).map_err(TraceError::invalid_header)?;
    let target = query_target(&req, &tenant_id)?;
    let response = get_trace_detail_with_target(body, &tenant_id, target).await?;
    Ok(HttpResponse::Ok().json(response))
}

pub async fn get_trace_detail_internal(
    body: TraceDetailRequest,
    tenant_id: &Option<String>,
    session_key: &SessionKey,
    query_auth: Option<HeaderMap>,
) -> Result<Value, TraceError> {
    let target = internal_query_target(session_key, query_auth)?;
    get_trace_detail_with_target(body, tenant_id, target).await
}

async fn get_trace_detail_with_target(
    body: TraceDetailRequest,
    tenant_id: &Option<String>,
    target: TraceQueryTarget,
) -> Result<Value, TraceError> {
    let trace_id = body.trace_id.trim();
    if trace_id.is_empty() {
        return Err(TraceError::BadRequest("traceId is required".to_string()));
    }

    authorize_trace_dataset(&target, &body.dataset, tenant_id).await?;
    create_streams_for_distributed(vec![body.dataset.clone()], tenant_id)
        .await
        .map_err(|error| TraceError::BadRequest(error.to_string()))?;
    let discovery_range = parse_time_range(&body.start_time, &body.end_time)?;
    let dataset_info =
        validate_trace_dataset(&body.dataset, tenant_id, TRACE_DETAIL_REQUIRED_FIELDS)?;

    let query_range = trace_query_envelope(&discovery_range)?;
    let bounds = execute_trace_query(
        "traces/detail/bounds",
        target.clone(),
        build_trace_bounds_sql(
            &body.dataset,
            trace_id,
            &dataset_info.time_column,
            &discovery_range,
        ),
        &query_range.start.to_rfc3339(),
        &query_range.end.to_rfc3339(),
        tenant_id,
    )
    .await?;
    let bounds = bounds.first().ok_or_else(|| {
        TraceError::TraceNotFound(format!("{trace_id} in dataset '{}'", body.dataset))
    })?;
    let start_time = bounds
        .get("start_time")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            TraceError::TraceNotFound(format!("{trace_id} in dataset '{}'", body.dataset))
        })?;
    let end_time = bounds
        .get("end_time")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            TraceError::TraceNotFound(format!("{trace_id} in dataset '{}'", body.dataset))
        })?;
    let start_time = parse_timestamp(start_time)?;
    let end_time = parse_timestamp(end_time)?;

    let detail_end = trace_detail_query_end(end_time)?;
    let records = execute_trace_query(
        "traces/detail",
        target,
        build_trace_detail_sql(
            &body.dataset,
            trace_id,
            &dataset_info.time_column,
            dataset_info.has_event_name,
        ),
        &start_time.to_rfc3339(),
        &detail_end.to_rfc3339(),
        tenant_id,
    )
    .await?;

    Ok(serde_json::to_value(TraceDetailResponse {
        start_time: start_time.to_rfc3339(),
        end_time: end_time.to_rfc3339(),
        records,
    })
    .expect("trace detail response is serializable"))
}

// Keep the requested bounds exact. The generic query API intentionally rounds its
// transport range to minutes; SQL predicates must not inherit that rounding.
fn parse_time_range(start_time: &str, end_time: &str) -> Result<TimeRange, TraceError> {
    parse_time_range_at(start_time, end_time, Utc::now())
}

fn parse_time_range_at(
    start_time: &str,
    end_time: &str,
    now: DateTime<Utc>,
) -> Result<TimeRange, TraceError> {
    let start = parse_start_time_expression(start_time, now)
        .map_err(|error| TraceError::TimeParse(format!("Invalid start time: {error}")))?;
    let end = parse_time_expression(end_time, now)
        .map_err(|error| TraceError::TimeParse(format!("Invalid end time: {error}")))?;
    if start >= end {
        return Err(TraceError::TimeParse(
            "Start time must be before end time".to_string(),
        ));
    }
    Ok(TimeRange { start, end })
}

fn trace_query_envelope(range: &TimeRange) -> Result<TimeRange, TraceError> {
    let end = truncate_to_minute(range.end)
        .checked_add_signed(Duration::minutes(1))
        .ok_or_else(|| {
            TraceError::TimeParse("Query end time is outside the supported range".to_string())
        })?;
    Ok(TimeRange {
        start: truncate_to_minute(range.start),
        end,
    })
}

/// End of the detail query for a trace whose last span is at `last_span`: the
/// start of the minute after it. Query ranges are minute-aligned, so this
/// includes the minute holding the final span and nothing later. It is sent as
/// a minute boundary, which the query API takes as the bound; `last_span` plus
/// a minute, being off the boundary, would be rounded up to a further minute
/// when it is in the current minute or later.
fn trace_detail_query_end(last_span: DateTime<Utc>) -> Result<DateTime<Utc>, TraceError> {
    truncate_to_minute(last_span)
        .checked_add_signed(Duration::minutes(1))
        .ok_or_else(|| {
            TraceError::TimeParse("Query end time is outside the supported range".to_string())
        })
}

fn parse_timestamp(value: &str) -> Result<DateTime<Utc>, TraceError> {
    if let Ok(timestamp) = DateTime::parse_from_rfc3339(value) {
        return Ok(timestamp.with_timezone(&Utc));
    }
    for format in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"] {
        if let Ok(timestamp) = NaiveDateTime::parse_from_str(value, format) {
            return Ok(timestamp.and_utc());
        }
    }
    Err(TraceError::TimeParse(format!(
        "Invalid timestamp returned for trace: {value}"
    )))
}

fn build_conditions_filter(
    conditions: Option<&CountConditions>,
) -> Result<Option<String>, TraceError> {
    conditions
        .and_then(|conditions| conditions.conditions.as_ref())
        .map(get_filter_string)
        .transpose()
        .map_err(TraceError::BadRequest)
}

fn json_u64(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.as_i64().and_then(|value| value.try_into().ok()))
        .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
}

struct TraceDatasetInfo {
    time_column: String,
    has_event_name: bool,
}

fn validate_trace_dataset(
    dataset: &str,
    tenant_id: &Option<String>,
    required_fields: &[&str],
) -> Result<TraceDatasetInfo, TraceError> {
    let stream = PARSEABLE.get_stream(dataset, tenant_id)?;
    if !stream
        .get_log_source()
        .iter()
        .any(|source| source.log_source_format == LogSource::OtelTraces)
    {
        return Err(TraceError::BadRequest(format!(
            "Dataset '{dataset}' must have log source 'otel-traces'"
        )));
    }

    let time_column = stream
        .get_time_partition()
        .unwrap_or_else(|| DEFAULT_TIMESTAMP_KEY.to_string());
    let schema = stream.get_schema_raw();
    let mut missing: Vec<&str> = required_fields
        .iter()
        .filter(|field| !schema.contains_key::<str>(field))
        .copied()
        .collect();
    if !schema.contains_key(&time_column) {
        missing.push(&time_column);
    }
    if !missing.is_empty() {
        return Err(TraceError::BadRequest(format!(
            "Dataset '{dataset}' is missing required fields for the traces API: {}",
            missing.join(", ")
        )));
    }
    Ok(TraceDatasetInfo {
        time_column,
        has_event_name: schema.contains_key("event_name"),
    })
}

struct TraceSqlContext {
    table: String,
    time_column: String,
    start_time: String,
    end_time: String,
    service_name: Option<String>,
}

impl TraceSqlContext {
    fn new(
        dataset: &str,
        time_column: &str,
        time_range: &TimeRange,
        service_name: Option<&str>,
    ) -> Self {
        Self {
            table: quote_identifier(dataset),
            time_column: quote_identifier(time_column),
            start_time: time_range.start.to_rfc3339(),
            end_time: time_range.end.to_rfc3339(),
            service_name: service_name.map(escape_sql_string_literal),
        }
    }

    fn filter(&self, alias: &str) -> String {
        let prefix = if alias.is_empty() {
            String::default()
        } else {
            format!("{alias}.")
        };
        let mut filter = format!(
            "{prefix}{} >= TIMESTAMP '{}' AND {prefix}{} < TIMESTAMP '{}'",
            self.time_column, self.start_time, self.time_column, self.end_time
        );
        if let Some(service_name) = &self.service_name {
            filter.push_str(&format!(" AND {prefix}\"service.name\" = '{service_name}'"));
        }
        filter
    }
}

fn build_trace_source_filter(
    context: &TraceSqlContext,
    conditions: &Option<String>,
    alias: &str,
) -> String {
    let mut filter = format!(
        "{} AND {alias}.\"service.name\" IS NOT NULL",
        context.filter(alias)
    );
    if let Some(conditions) = conditions {
        filter.push_str(&format!(" AND ({conditions})"));
    }
    filter
}

fn build_trace_list_sql(
    context: &TraceSqlContext,
    conditions: &Option<String>,
    option: TraceListOption,
    sort_by: TraceSortBy,
    offset: usize,
    limit: usize,
) -> String {
    let table = &context.table;
    let source_filter = build_trace_source_filter(context, conditions, "t");
    let result_filter = option.result_filter();
    let (sort_column, sort_direction) = sort_by.order_by();
    format!(
        r#"WITH trace_stats AS (
  SELECT
    t."service.name",
    t."span_name",
    t."span_duration_ns",
    t."span_trace_id",
    t."span_span_id",
    t."span_start_time_unix_nano",
    t."span_start_time_unix_nano_epoch",
    MIN(t."p_timestamp") OVER (
      PARTITION BY t."span_trace_id", t."span_span_id"
    ) AS "p_timestamp",
    t."span_status_code",
    t."span_parent_span_id",
    COUNT(DISTINCT t."span_span_id") OVER (
      PARTITION BY t."span_trace_id"
    ) AS total_span_count,
    COUNT(DISTINCT CASE WHEN t."span_status_code" = 2 THEN t."span_span_id" END) OVER (
      PARTITION BY t."span_trace_id"
    ) AS error_count
  FROM {table} t
  WHERE {source_filter}
)
SELECT DISTINCT
  "service.name",
  "span_name",
  "span_duration_ns",
  "span_trace_id",
  "span_span_id",
  "span_start_time_unix_nano",
  "span_start_time_unix_nano_epoch",
  "p_timestamp",
  total_span_count,
  error_count
FROM trace_stats
WHERE {result_filter}
ORDER BY {sort_column} {sort_direction}, "span_start_time_unix_nano_epoch" DESC, "span_span_id" ASC
OFFSET {offset}
LIMIT {limit}"#
    )
}

fn build_trace_count_sql(
    context: &TraceSqlContext,
    conditions: &Option<String>,
    option: TraceListOption,
) -> String {
    let table = &context.table;
    let source_filter = build_trace_source_filter(context, conditions, "t");
    let option_filter = option.count_filter("t");
    format!(
        r#"SELECT COUNT(DISTINCT t."span_span_id") AS count
FROM {table} t
WHERE {source_filter} AND {option_filter}"#
    )
}

fn build_trace_bounds_sql(
    dataset: &str,
    trace_id: &str,
    time_column: &str,
    time_range: &TimeRange,
) -> String {
    let filter = TraceSqlContext::new(dataset, time_column, time_range, None).filter("");
    let table = quote_identifier(dataset);
    let trace_id = escape_sql_string_literal(trace_id);
    let time_column = quote_identifier(time_column);
    format!(
        r#"SELECT
  MIN({time_column}) AS start_time,
  MAX({time_column}) AS end_time
FROM {table}
WHERE "span_trace_id" = '{trace_id}' AND {filter}"#
    )
}

fn build_trace_detail_sql(
    dataset: &str,
    trace_id: &str,
    time_column: &str,
    has_event_name: bool,
) -> String {
    let table = quote_identifier(dataset);
    let trace_id = escape_sql_string_literal(trace_id);
    let time_column = quote_identifier(time_column);
    let event_name_projection = if has_event_name {
        "\"event_name\",\n    "
    } else {
        ""
    };
    let event_count_expr = if has_event_name {
        "SUM(CASE WHEN \"event_name\" IS NOT NULL THEN 1 ELSE 0 END)"
    } else {
        "0"
    };
    format!(
        r#"WITH RECURSIVE
trace_spans AS (
  SELECT
    "span_span_id",
    "span_parent_span_id",
    "service.name",
    "span_name",
    "span_duration_ns",
    "span_start_time_unix_nano",
    "span_start_time_unix_nano_epoch",
    "span_trace_id",
    "span_status_code",
    {event_name_projection}{time_column} AS p_timestamp
  FROM {table}
  WHERE "span_trace_id" = '{trace_id}'
),
deduped AS (
  SELECT
    "span_span_id",
    "span_parent_span_id",
    "service.name",
    "span_name",
    "span_duration_ns",
    "span_start_time_unix_nano",
    "span_start_time_unix_nano_epoch",
    "span_trace_id",
    CAST(MAX(CASE WHEN "span_status_code" = 2 THEN 1 ELSE 0 END) AS BOOLEAN) AS has_error,
    {event_count_expr} AS event_count,
    MIN("p_timestamp") AS p_timestamp
  FROM trace_spans
  GROUP BY
    "span_span_id",
    "span_parent_span_id",
    "service.name",
    "span_name",
    "span_duration_ns",
    "span_start_time_unix_nano",
    "span_start_time_unix_nano_epoch",
    "span_trace_id"
),
all_span_ids AS (
  SELECT DISTINCT "span_span_id" FROM deduped
),
span_hierarchy AS (
  SELECT "span_span_id", p_timestamp, 0 AS level
  FROM deduped
  WHERE COALESCE("span_parent_span_id", '') = ''
    OR "span_parent_span_id" NOT IN (SELECT "span_span_id" FROM all_span_ids)
  UNION ALL
  SELECT s."span_span_id", s.p_timestamp, sh.level + 1
  FROM deduped s
  INNER JOIN span_hierarchy sh ON s."span_parent_span_id" = sh."span_span_id"
  WHERE sh.level < {MAX_TRACE_DEPTH}
),
span_levels AS (
  SELECT "span_span_id", MIN(level) AS level
  FROM span_hierarchy
  GROUP BY "span_span_id"
)
SELECT
  d."span_span_id",
  d."span_parent_span_id",
  d."service.name",
  d."span_name",
  d."span_duration_ns",
  d."span_start_time_unix_nano",
  d."span_start_time_unix_nano_epoch",
  d."span_trace_id",
  d.has_error,
  sl.level,
  COUNT(*) OVER () AS total_span_count,
  d.event_count
FROM deduped d
INNER JOIN span_levels sl ON d."span_span_id" = sl."span_span_id"
ORDER BY sl.level, d."span_start_time_unix_nano""#
    )
}

/// Where a trace query runs, and for whom. The session is the requesting
/// user's on both: this node checks the dataset grant with it before it
/// loads or describes the dataset, whether or not a querier runs the SQL.
#[derive(Clone)]
enum TraceQueryTarget {
    Local(SessionKey),
    Remote(SessionKey, HeaderMap),
}

/// The caller must be allowed to query the dataset before this node loads
/// it, reads its schema, or says anything about its fields.
async fn authorize_trace_dataset(
    target: &TraceQueryTarget,
    dataset: &str,
    tenant_id: &Option<String>,
) -> Result<(), TraceError> {
    let (TraceQueryTarget::Local(session_key) | TraceQueryTarget::Remote(session_key, _)) = target;
    user_auth_for_datasets(
        &Users.get_permissions(session_key),
        &[dataset.to_owned()],
        tenant_id,
    )
    .await
    .map_err(|error| TraceError::Query(QueryError::ActixError(error)))
}

fn query_target(
    req: &HttpRequest,
    tenant_id: &Option<String>,
) -> Result<TraceQueryTarget, TraceError> {
    match PARSEABLE.options.mode {
        Mode::All | Mode::Query => Ok(TraceQueryTarget::Local(
            extract_session_key_from_req(req).map_err(QueryError::ActixError)?,
        )),
        Mode::Prism => Ok(TraceQueryTarget::Remote(
            extract_session_key_from_req(req).map_err(QueryError::ActixError)?,
            build_auth_headers(req, tenant_id)?,
        )),
        mode => Err(TraceError::BadRequest(format!(
            "Trace queries are not available in {mode:?} mode"
        ))),
    }
}

fn internal_query_target(
    session_key: &SessionKey,
    query_auth: Option<HeaderMap>,
) -> Result<TraceQueryTarget, TraceError> {
    match PARSEABLE.options.mode {
        Mode::All | Mode::Query => Ok(TraceQueryTarget::Local(session_key.clone())),
        Mode::Prism => query_auth
            .map(|query_auth| TraceQueryTarget::Remote(session_key.clone(), query_auth))
            .ok_or_else(|| {
                TraceError::Internal("Missing query-node authentication headers".to_string())
            }),
        mode => Err(TraceError::BadRequest(format!(
            "Trace queries are not available in {mode:?} mode"
        ))),
    }
}

async fn execute_trace_query(
    query_name: &'static str,
    target: TraceQueryTarget,
    sql: String,
    start_time: &str,
    end_time: &str,
    tenant_id: &Option<String>,
) -> Result<Vec<Value>, TraceError> {
    let request = Query {
        query: sql,
        start_time: start_time.to_string(),
        end_time: end_time.to_string(),
        send_null: true,
        fields: false,
        streaming: false,
        filter_tags: None,
    };

    match target {
        TraceQueryTarget::Local(credentials) => {
            let (records, fields) = get_records_and_fields(&request, &credentials, tenant_id)
                .await
                .map_err(|error| {
                    error!("traces/{query_name} query failed: {error:?}");
                    TraceError::Query(error)
                })?;
            local_trace_records(
                records.unwrap_or_default(),
                fields.unwrap_or_default(),
                request.send_null,
            )
        }
        TraceQueryTarget::Remote(_, auth) => {
            let (response, _) = send_query_request(Some(auth), &request, tenant_id)
                .await
                .map_err(|error| {
                    error!("traces/{query_name} query failed: {error:?}");
                    TraceError::Query(error)
                })?;
            if let Some(records) = response.as_array() {
                return Ok(records.clone());
            }
            if let Some(records) = response
                .as_object()
                .and_then(|object| object.get("records"))
                .and_then(Value::as_array)
            {
                return Ok(records.clone());
            }
            warn!(
                response_type = response_type(&response),
                "traces/{query_name} returned an unexpected response shape"
            );
            Err(TraceError::BadRequest(
                "Unexpected query response shape".to_string(),
            ))
        }
    }
}

fn local_trace_records(
    records: Vec<RecordBatch>,
    fields: Vec<String>,
    send_null: bool,
) -> Result<Vec<Value>, TraceError> {
    let mut json_records = record_batches_to_json(&records)
        .map_err(|error| TraceError::BadRequest(error.to_string()))?;
    if send_null {
        for map in &mut json_records {
            for field in &fields {
                if !map.contains_key(field) {
                    map.insert(field.clone(), Value::Null);
                }
            }
        }
    }
    Ok(json_records.into_iter().map(Value::Object).collect())
}

fn response_type(response: &Value) -> &'static str {
    match response {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn build_auth_headers(
    req: &HttpRequest,
    tenant_id: &Option<String>,
) -> Result<HeaderMap, TraceError> {
    let (_, hash) = CLUSTER_SECRET.get().ok_or_else(|| {
        TraceError::Internal(
            "P_CLUSTER_SECRET is required for distributed trace queries".to_string(),
        )
    })?;
    let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
    let mut headers = HeaderMap::new();
    if let Some(auth) = TENANT_METADATA.get_global_query_auth(tenant) {
        let value = HeaderValue::from_str(&auth).map_err(|_| {
            TraceError::Internal("Stored query authorization is invalid".to_string())
        })?;
        headers.insert(HeaderName::from_static("authorization"), value);
    }
    let secret = HeaderValue::from_str(hash)
        .map_err(|_| TraceError::Internal("P_CLUSTER_SECRET is invalid".to_string()))?;
    headers.insert(HeaderName::from_static(CLUSTER_SECRET_HEADER), secret);
    let tenant = HeaderValue::from_str(tenant)
        .map_err(|_| TraceError::Internal("Tenant ID is invalid".to_string()))?;
    headers.insert(HeaderName::from_static("intra-cluster-tenant"), tenant);
    let user = get_user_from_request(req)
        .map_err(|_| TraceError::Internal("Unable to identify requesting user".to_string()))?;
    let user = HeaderValue::from_str(&user)
        .map_err(|_| TraceError::Internal("Requesting user ID is invalid".to_string()))?;
    headers.insert(HeaderName::from_static("intra-cluster-userid"), user);
    Ok(headers)
}

fn quote_identifier(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

fn escape_sql_string_literal(value: &str) -> String {
    value.replace('\'', "''")
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    fn context(service_name: Option<&str>) -> TraceSqlContext {
        let range =
            TimeRange::parse_human_time("2026-01-01T00:00:00Z", "2026-01-01T01:00:00Z").unwrap();
        TraceSqlContext::new("traces", "p_timestamp", &range, service_name)
    }

    #[test]
    fn trace_detail_query_ends_at_the_minute_after_the_last_span() {
        let last_span = parse_timestamp("2026-01-01T12:34:20Z").unwrap();
        let end = trace_detail_query_end(last_span).unwrap();
        assert_eq!(end, parse_timestamp("2026-01-01T12:35:00Z").unwrap());
        assert_eq!(
            trace_detail_query_end(parse_timestamp("2026-01-01T12:34:00Z").unwrap()).unwrap(),
            end
        );

        // The query API scans up to that bound and no further, whether it
        // resolves the request in the last span's minute, in the minute after
        // it or much later.
        for now in [
            "2026-01-01T12:34:30Z",
            "2026-01-01T12:35:45Z",
            "2026-01-01T13:00:00Z",
        ] {
            let range = TimeRange::parse_query_time_at(
                "2026-01-01T12:30:00Z",
                &end.to_rfc3339(),
                parse_timestamp(now).unwrap(),
            )
            .unwrap();
            assert_eq!(range.end, end, "{now}");
        }
    }

    #[test]
    fn exact_trace_window_preserves_fractional_bounds() {
        let range =
            parse_time_range("2026-01-01T00:00:15.125Z", "2026-01-01T00:01:45.875Z").unwrap();
        assert_eq!(
            range.start,
            parse_timestamp("2026-01-01T00:00:15.125Z").unwrap()
        );
        assert_eq!(
            range.end,
            parse_timestamp("2026-01-01T00:01:45.875Z").unwrap()
        );
        assert!(parse_time_range("2026-01-01T00:00:45Z", "2026-01-01T00:00:15Z").is_err());
    }

    #[test]
    fn exact_trace_window_relative_bounds_share_now_and_envelope_covers_end_minute() {
        let now = parse_timestamp("2026-01-01T00:01:45.875Z").unwrap();
        for start in ["now-90s", "90s"] {
            let range = parse_time_range_at(start, "now", now).unwrap();
            assert_eq!(range.start, now - Duration::seconds(90));
            assert_eq!(range.end, now);
            let envelope = trace_query_envelope(&range).unwrap();
            assert_eq!(
                envelope.start,
                parse_timestamp("2026-01-01T00:00:00Z").unwrap()
            );
            assert_eq!(
                envelope.end,
                parse_timestamp("2026-01-01T00:02:00Z").unwrap()
            );
            // Existing generic query behavior remains minute-rounded.
            let generic =
                TimeRange::parse_human_time(&range.start.to_rfc3339(), &range.end.to_rfc3339())
                    .unwrap();
            assert_eq!(
                generic.end,
                parse_timestamp("2026-01-01T00:01:00Z").unwrap()
            );
        }
        assert!(parse_time_range_at("now", "now", now).is_err());
        assert!(parse_time_range_at("now", "now-1s", now).is_err());
        let aligned = parse_time_range("2026-01-01T00:00:00Z", "2026-01-01T00:01:00Z").unwrap();
        assert_eq!(
            trace_query_envelope(&aligned).unwrap().end,
            parse_timestamp("2026-01-01T00:02:00Z").unwrap()
        );
    }

    #[tokio::test]
    async fn exact_trace_window_list_and_count_execute_with_custom_time_column() {
        let session = SessionContext::new();
        let fixture = session
            .sql(
                r#"SELECT
            'checkout' AS "service.name", 'root' AS span_name, 1000 AS span_duration_ns,
            span_id AS span_trace_id, span_id AS span_span_id,
            CAST(observed AS TIMESTAMP) AS span_start_time_unix_nano,
            100 AS span_start_time_unix_nano_epoch,
            TIMESTAMP '2025-01-01' AS p_timestamp,
            CAST(observed AS TIMESTAMP) AS observed_at,
            1 AS span_status_code, '' AS span_parent_span_id
            FROM (VALUES
                ('before', '2026-01-01T00:00:15.124Z'),
                ('start', '2026-01-01T00:00:15.125Z'),
                ('ending-minute', '2026-01-01T00:01:30Z'),
                ('last', '2026-01-01T00:01:45.874Z'),
                ('end', '2026-01-01T00:01:45.875Z'),
                ('after', '2026-01-01T00:01:50Z')
            ) AS fixture(span_id, observed)"#,
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        session
            .register_batch("traces", fixture[0].clone())
            .unwrap();
        let range =
            parse_time_range("2026-01-01T00:00:15.125Z", "2026-01-01T00:01:45.875Z").unwrap();
        let context = TraceSqlContext::new("traces", "observed_at", &range, None);
        let sql = build_trace_list_sql(
            &context,
            &None,
            TraceListOption::Spans,
            TraceSortBy::MostRecent,
            0,
            500,
        );
        let batches = session.sql(&sql).await.unwrap().collect().await.unwrap();
        let rows = record_batches_to_json(&batches).unwrap();
        let ids: Vec<_> = rows
            .iter()
            .map(|row| row["span_span_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec!["ending-minute", "last", "start"]);
        let sql = build_trace_count_sql(&context, &None, TraceListOption::Spans);
        let batches = session.sql(&sql).await.unwrap().collect().await.unwrap();
        assert_eq!(
            record_batches_to_json(&batches).unwrap()[0]["count"].as_u64(),
            Some(3)
        );
    }

    #[test]
    fn trace_list_applies_filter_sort_and_pagination() {
        let sql = build_trace_list_sql(
            &context(Some("checkout")),
            &Some("\"deployment\" = 'prod'".to_string()),
            TraceListOption::ErrorSpans,
            TraceSortBy::MostSpans,
            20,
            10,
        );
        assert!(sql.contains("\"service.name\" = 'checkout'"));
        assert!(sql.contains("\"deployment\" = 'prod'"));
        assert!(sql.contains("error_count > 0 AND span_status_code = 2"));
        assert!(sql.contains("ORDER BY total_span_count DESC"));
        assert!(sql.contains("OFFSET 20\nLIMIT 10"));
    }

    #[test]
    fn trace_count_matches_selected_option() {
        let traces = build_trace_count_sql(&context(None), &None, TraceListOption::Traces);
        assert!(traces.contains("COUNT(DISTINCT t.\"span_span_id\") AS count"));
        assert!(traces.contains("COALESCE(t.\"span_parent_span_id\", '') = ''"));

        let errors = build_trace_count_sql(&context(None), &None, TraceListOption::ErrorSpans);
        assert!(errors.contains("t.\"span_status_code\" = 2"));
    }

    #[tokio::test]
    async fn trace_list_deduplicates_retries_before_sort_and_pagination() {
        let session = SessionContext::new();
        // A retry changes only ingestion time. Event rows repeat span fields too.
        // Neither should create extra list rows or consume a pagination slot.
        let fixture = session
            .sql(
                r#"SELECT
  service AS "service.name", name AS span_name, duration AS span_duration_ns,
  trace_id AS span_trace_id, span_id AS span_span_id,
  CAST(started AS TIMESTAMP) AS span_start_time_unix_nano,
  epoch AS span_start_time_unix_nano_epoch,
  CAST(ingested AS TIMESTAMP) AS p_timestamp,
  status AS span_status_code, parent_id AS span_parent_span_id
FROM (VALUES
  ('checkout', 'root', 1000, 'trace-a', 'root-a', '2026-01-01T00:10:00Z', 100, '2026-01-01T00:10:01Z', 1, ''),
  ('checkout', 'root', 1000, 'trace-a', 'root-a', '2026-01-01T00:10:00Z', 100, '2026-01-01T00:10:02Z', 1, ''),
  ('inventory', 'child', 100, 'trace-a', 'child-a', '2026-01-01T00:10:00Z', 101, '2026-01-01T00:10:01Z', 2, 'root-a'),
  ('inventory', 'child', 100, 'trace-a', 'child-a', '2026-01-01T00:10:00Z', 101, '2026-01-01T00:10:03Z', 2, 'root-a'),
  ('checkout', 'second root', 2000, 'trace-b', 'root-b', '2026-01-01T00:20:00Z', 200, '2026-01-01T00:20:01Z', 1, '')
) AS fixture(service, name, duration, trace_id, span_id, started, epoch, ingested, status, parent_id)"#,
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(fixture.len(), 1);
        session
            .register_batch("traces", fixture[0].clone())
            .unwrap();

        for (option, expected_count) in [
            (TraceListOption::Traces, 2),
            (TraceListOption::Spans, 3),
            (TraceListOption::ErrorSpans, 1),
        ] {
            let count_sql = build_trace_count_sql(&context(None), &None, option);
            let count = session
                .sql(&count_sql)
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let count = record_batches_to_json(&count).unwrap();
            assert_eq!(count[0]["count"].as_u64(), Some(expected_count));

            for sort in [
                TraceSortBy::MostRecent,
                TraceSortBy::LeastRecent,
                TraceSortBy::LongestFirst,
                TraceSortBy::ShortestFirst,
                TraceSortBy::MostSpans,
                TraceSortBy::LeastSpans,
            ] {
                let sql = build_trace_list_sql(&context(None), &None, option, sort, 0, 500);
                let records = session.sql(&sql).await.unwrap().collect().await.unwrap();
                let records = record_batches_to_json(&records).unwrap();
                assert_eq!(records.len() as u64, expected_count);
                let mut pages = Vec::new();
                for offset in 0..expected_count as usize {
                    let page_sql =
                        build_trace_list_sql(&context(None), &None, option, sort, offset, 1);
                    let page = session
                        .sql(&page_sql)
                        .await
                        .unwrap()
                        .collect()
                        .await
                        .unwrap();
                    pages.extend(record_batches_to_json(&page).unwrap());
                }
                assert_eq!(pages, records);
                if let Some(root) = records.iter().find(|row| row["span_span_id"] == "root-a") {
                    assert_eq!(
                        parse_timestamp(root["p_timestamp"].as_str().unwrap())
                            .unwrap()
                            .to_rfc3339(),
                        "2026-01-01T00:10:01+00:00"
                    );
                    assert_eq!(root["total_span_count"].as_u64(), Some(2));
                    assert_eq!(root["error_count"].as_u64(), Some(1));
                }
            }
        }
    }

    #[tokio::test]
    async fn exact_trace_window_discovery_excludes_spans_outside_window() {
        let session = SessionContext::new();
        let fixture = session
            .sql(
                r#"SELECT span_id AS span_trace_id, CAST(observed AS TIMESTAMP) AS observed_at
            FROM (VALUES
                ('inside', '2026-01-01T00:01:30Z'),
                ('before', '2026-01-01T00:00:15.124Z'),
                ('end', '2026-01-01T00:01:45.875Z')
            ) AS fixture(span_id, observed)"#,
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        session
            .register_batch("traces", fixture[0].clone())
            .unwrap();
        for (id, expected) in [("inside", true), ("before", false), ("end", false)] {
            let range =
                parse_time_range("2026-01-01T00:00:15.125Z", "2026-01-01T00:01:45.875Z").unwrap();
            let sql = build_trace_bounds_sql("traces", id, "observed_at", &range);
            let batches = session.sql(&sql).await.unwrap().collect().await.unwrap();
            let rows = record_batches_to_json(&batches).unwrap();
            assert_eq!(
                rows[0].get("start_time").is_some_and(Value::is_string),
                expected,
                "trace {id}: {rows:?}"
            );
        }
    }

    #[tokio::test]
    async fn trace_detail_preserves_expansion_around_exact_discovery() {
        let session = SessionContext::new();
        let fixture = session
            .sql(
                r#"SELECT
            'checkout' AS "service.name", 'root' AS span_name, 1000 AS span_duration_ns,
            'whole-trace' AS span_trace_id, span_id AS span_span_id,
            CAST(observed AS TIMESTAMP) AS span_start_time_unix_nano,
            100 AS span_start_time_unix_nano_epoch,
            CAST(observed AS TIMESTAMP) AS observed_at,
            1 AS span_status_code, '' AS span_parent_span_id
            FROM (VALUES
                ('before', '2026-01-01T00:01:14.999Z'),
                ('inside', '2026-01-01T00:01:30Z'),
                ('after', '2026-01-01T00:01:50Z')
            ) AS fixture(span_id, observed)"#,
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        session
            .register_batch("traces", fixture[0].clone())
            .unwrap();
        let range = parse_time_range("2026-01-01T00:01:15Z", "2026-01-01T00:01:45Z").unwrap();
        let sql = build_trace_bounds_sql("traces", "whole-trace", "observed_at", &range);
        let batches = session.sql(&sql).await.unwrap().collect().await.unwrap();
        let bounds = record_batches_to_json(&batches).unwrap();
        let start = parse_timestamp(bounds[0]["start_time"].as_str().unwrap()).unwrap();
        let end = parse_timestamp(bounds[0]["end_time"].as_str().unwrap()).unwrap();
        assert_eq!(start, parse_timestamp("2026-01-01T00:01:30Z").unwrap());
        assert_eq!(end, start);
        // Detail keeps the existing full minute expansion around discovered bounds.
        let expanded = TimeRange::parse_query_time(
            &start.to_rfc3339(),
            &trace_detail_query_end(end).unwrap().to_rfc3339(),
        )
        .unwrap();
        assert_eq!(
            expanded.end,
            parse_timestamp("2026-01-01T00:02:00Z").unwrap()
        );
        let sql = format!(
            "SELECT * FROM traces WHERE observed_at >= TIMESTAMP '{}' AND observed_at < TIMESTAMP '{}'",
            expanded.start.to_rfc3339(),
            expanded.end.to_rfc3339()
        );
        let expanded_batches = session.sql(&sql).await.unwrap().collect().await.unwrap();
        session.deregister_table("traces").unwrap();
        session
            .register_batch("traces", expanded_batches[0].clone())
            .unwrap();
        let sql = build_trace_detail_sql("traces", "whole-trace", "observed_at", false);
        let batches = session.sql(&sql).await.unwrap().collect().await.unwrap();
        assert_eq!(record_batches_to_json(&batches).unwrap().len(), 3);
    }

    #[test]
    fn trace_detail_sql_escapes_id_and_builds_hierarchy() {
        let bounds = build_trace_bounds_sql(
            "traces",
            "abc' OR 1=1 --",
            "observed_at",
            &parse_time_range("1h", "now").unwrap(),
        );
        assert!(bounds.contains("\"span_trace_id\" = 'abc'' OR 1=1 --'"));
        assert!(bounds.contains("MIN(\"observed_at\") AS start_time"));

        let detail = build_trace_detail_sql("traces", "abc", "observed_at", true);
        assert!(detail.contains("WITH RECURSIVE"));
        assert!(detail.contains("\"event_name\""));
        assert!(detail.contains("\"observed_at\" AS p_timestamp"));
        assert!(detail.contains("INNER JOIN span_hierarchy"));
        assert!(detail.contains(&format!("WHERE sh.level < {MAX_TRACE_DEPTH}")));
        assert!(detail.contains("COUNT(*) OVER () AS total_span_count"));
    }

    #[test]
    fn trace_detail_sql_omits_unavailable_event_name() {
        let detail = build_trace_detail_sql("traces", "abc", "p_timestamp", false);
        assert!(!detail.contains("\"event_name\""));
        assert!(detail.contains("0 AS event_count"));
    }

    #[test]
    fn trace_detail_request_requires_time_range() {
        let request: TraceDetailRequest = serde_json::from_value(serde_json::json!({
            "dataset": "traces",
            "traceId": "abc",
            "startTime": "1h",
            "endTime": "now"
        }))
        .unwrap();
        assert_eq!(request.start_time, "1h");
        assert_eq!(request.end_time, "now");

        assert!(
            serde_json::from_value::<TraceDetailRequest>(serde_json::json!({
                "dataset": "traces",
                "traceId": "abc"
            }))
            .is_err()
        );
    }

    #[test]
    fn trace_timestamp_parser_accepts_arrow_text_format() {
        let timestamp = parse_timestamp("2026-01-01 12:34:56.123").unwrap();
        assert_eq!(timestamp.to_rfc3339(), "2026-01-01T12:34:56.123+00:00");
    }

    #[test]
    fn dataset_name_is_quoted_as_identifier() {
        let range =
            TimeRange::parse_human_time("2026-01-01T00:00:00Z", "2026-01-01T01:00:00Z").unwrap();
        let context = TraceSqlContext::new("traces\"archive", "p_timestamp", &range, None);
        assert_eq!(context.table, "\"traces\"\"archive\"");
    }

    #[test]
    fn local_trace_records_respects_send_null_parity() {
        use arrow_array::{ArrayRef, StringArray};
        use std::sync::Arc;

        let batch = RecordBatch::try_from_iter(vec![
            (
                "span_span_id",
                Arc::new(StringArray::from(vec![Some("root"), Some("child")])) as ArrayRef,
            ),
            (
                "span_parent_span_id",
                Arc::new(StringArray::from(vec![None, Some("root")])) as ArrayRef,
            ),
        ])
        .unwrap();
        let fields = vec!["span_span_id".to_owned(), "span_parent_span_id".to_owned()];

        let with_nulls = local_trace_records(vec![batch.clone()], fields.clone(), true).unwrap();
        assert_eq!(
            with_nulls,
            vec![
                serde_json::json!({"span_span_id": "root", "span_parent_span_id": null}),
                serde_json::json!({"span_span_id": "child", "span_parent_span_id": "root"}),
            ]
        );

        let without_nulls = local_trace_records(vec![batch], fields, false).unwrap();
        assert_eq!(
            without_nulls,
            vec![
                serde_json::json!({"span_span_id": "root"}),
                serde_json::json!({"span_span_id": "child", "span_parent_span_id": "root"}),
            ]
        );
    }
}

#[cfg(test)]
mod header_error_tests {
    use actix_web::{ResponseError, http::header::HeaderValue, test::TestRequest};

    use super::*;
    use crate::handlers::TENANT_ID;
    use crate::utils::header_parsing::{HeaderBuildError, ParseHeaderError};

    #[test]
    fn nested_query_header_errors_keep_their_status() {
        assert_eq!(
            TraceError::Query(QueryError::Header(ParseHeaderError::InvalidTenantId)).status_code(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            TraceError::Query(QueryError::HeaderBuild(HeaderBuildError::Internal(
                "querier token"
            )))
            .status_code(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[actix_web::test]
    async fn list_traces_rejects_malformed_tenant_with_400() {
        let req = TestRequest::default()
            .insert_header((
                TENANT_ID,
                HeaderValue::from_bytes(b"t\xff").expect("obs-text is a valid header value"),
            ))
            .to_http_request();
        let body: TraceListRequest = serde_json::from_value(serde_json::json!({
            "dataset": "traces",
            "startTime": "1h",
            "endTime": "now"
        }))
        .expect("minimal trace list request");
        let Err(err) = list_traces(req, Json(body)).await else {
            panic!("malformed tenant must be rejected");
        };
        assert!(matches!(err, TraceError::BadRequest(_)));
        assert_eq!(err.status_code(), StatusCode::BAD_REQUEST);
    }
}

/// Trace list and detail check the caller's access to the dataset before
/// they load it or say anything about its fields.
#[cfg(test)]
mod dataset_grant_tests {
    use std::sync::Arc;

    use parking_lot::RwLock;
    use ulid::Ulid;

    use super::*;
    use crate::parseable::cold_load_attempted;
    use crate::rbac::map::{
        EphemeralSession, ROLES, Roles, SESSIONS, Sessions, TEST_SERIAL, USER_GROUPS, USERS,
        UserGroups,
    };
    use crate::rbac::role::{Action, ParseableResourceType, Permission};

    fn reader_of(stream: &str) -> SessionKey {
        crate::parseable::install_default_test_parseable();
        USERS.get_or_init(|| RwLock::new(crate::rbac::map::Users::default()));
        SESSIONS.get_or_init(|| RwLock::new(Sessions::default()));
        USER_GROUPS.get_or_init(|| RwLock::new(UserGroups::default()));
        ROLES.get_or_init(|| RwLock::new(Roles::default()));
        SessionKey::Ephemeral(Arc::new(EphemeralSession {
            id: Ulid::new(),
            userid: format!("trace-reader-{}", Ulid::new()).to_lowercase(),
            tenant: DEFAULT_TENANT.to_owned(),
            expires_at: Utc::now() + Duration::minutes(5),
            permissions: vec![Permission::Resource(
                Action::Query,
                Some(ParseableResourceType::Stream(stream.to_owned())),
            )],
        }))
    }

    #[tokio::test]
    async fn trace_list_and_detail_refuse_a_dataset_the_caller_cannot_query_before_loading_it() {
        let _serial = TEST_SERIAL.lock().await;
        let id = Ulid::new().to_string().to_lowercase();
        let granted = format!("tracesgranted{id}");
        let forbidden = format!("tracesforbidden{id}");
        let key = reader_of(&granted);

        let list: TraceListRequest = serde_json::from_value(serde_json::json!({
            "dataset": forbidden,
            "startTime": "2026-01-01T00:00:00Z",
            "endTime": "2026-01-01T01:00:00Z",
        }))
        .unwrap();
        let error = list_traces_internal(list, &None, &key, None)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("does not have access"),
            "{error}"
        );

        let detail: TraceDetailRequest = serde_json::from_value(serde_json::json!({
            "dataset": forbidden,
            "traceId": "0af7651916cd43dd8448eb211c80319c",
            "startTime": "2026-01-01T00:00:00Z",
            "endTime": "2026-01-01T01:00:00Z",
        }))
        .unwrap();
        let error = get_trace_detail_internal(detail, &None, &key, None)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("does not have access"),
            "{error}"
        );

        // Neither request loaded the dataset or learned whether it exists.
        assert!(!cold_load_attempted(&forbidden));
        assert!(!PARSEABLE.streams.contains(&forbidden, &None));
    }
}

/*
 * Parseable Server (C) 2022 - 2027 Parseable, Inc.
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
    rbac::map::SessionKey,
    tenants::TENANT_METADATA,
    utils::{
        actix::extract_session_key_from_req, arrow::record_batches_to_json,
        get_tenant_id_from_request, get_user_from_request, time::TimeRange,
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

impl actix_web::ResponseError for TraceError {
    fn status_code(&self) -> StatusCode {
        match self {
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
    let tenant_id = get_tenant_id_from_request(&req);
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
    let start_time = time_range.start.to_rfc3339();
    let end_time = time_range.end.to_rfc3339();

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
    let tenant_id = get_tenant_id_from_request(&req);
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

    create_streams_for_distributed(vec![body.dataset.clone()], tenant_id)
        .await
        .map_err(|error| TraceError::BadRequest(error.to_string()))?;
    let discovery_range = parse_time_range(&body.start_time, &body.end_time)?;
    let dataset_info =
        validate_trace_dataset(&body.dataset, tenant_id, TRACE_DETAIL_REQUIRED_FIELDS)?;

    let bounds = execute_trace_query(
        "traces/detail/bounds",
        target.clone(),
        build_trace_bounds_sql(&body.dataset, trace_id, &dataset_info.time_column),
        &discovery_range.start.to_rfc3339(),
        &discovery_range.end.to_rfc3339(),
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

    // Query end bounds are exclusive. Include the minute after the final span so
    // single-span traces and spans sharing the final timestamp are not truncated.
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
        &(end_time + Duration::minutes(1)).to_rfc3339(),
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

fn parse_time_range(start_time: &str, end_time: &str) -> Result<TimeRange, TraceError> {
    TimeRange::parse_human_time(start_time, end_time)
        .map_err(|error| TraceError::TimeParse(error.to_string()))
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
            "{prefix}{} >= TIMESTAMP '{}' AND {prefix}{} <= TIMESTAMP '{}'",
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

    if matches!(option, TraceListOption::Traces) {
        return format!(
            r#"WITH filtered_items AS (
  SELECT
    t."service.name",
    t."span_name",
    t."span_duration_ns",
    t."span_trace_id",
    t."span_span_id",
    t."span_start_time_unix_nano",
    t."span_start_time_unix_nano_epoch",
    t."p_timestamp",
    t."span_parent_span_id",
    COUNT(DISTINCT t."span_span_id") OVER (
      PARTITION BY t."span_trace_id"
    ) AS total_span_count
  FROM {table} t
  WHERE {source_filter}
),
matched_traces AS (
  SELECT *
  FROM filtered_items
  WHERE COALESCE("span_parent_span_id", '') = ''
),
paged_traces AS (
  SELECT DISTINCT
    "service.name",
    "span_name",
    "span_duration_ns",
    "span_trace_id",
    "span_span_id",
    "span_start_time_unix_nano",
    "span_start_time_unix_nano_epoch",
    "p_timestamp",
    total_span_count
  FROM matched_traces
  ORDER BY {sort_column} {sort_direction}, "span_start_time_unix_nano_epoch" DESC, "span_span_id" ASC
  OFFSET {offset}
  LIMIT {limit}
),
trace_errors AS (
  SELECT
    m."span_trace_id",
    COUNT(DISTINCT CASE WHEN s."span_status_code" = 2 THEN s."span_span_id" END) AS error_count
  FROM (
    SELECT DISTINCT "span_trace_id"
    FROM paged_traces
  ) m
  INNER JOIN {table} s ON s."span_trace_id" = m."span_trace_id"
  GROUP BY m."span_trace_id"
)
SELECT DISTINCT
  m."service.name",
  m."span_name",
  m."span_duration_ns",
  m."span_trace_id",
  m."span_span_id",
  m."span_start_time_unix_nano",
  m."span_start_time_unix_nano_epoch",
  m."p_timestamp",
  m.total_span_count,
  e.error_count
FROM paged_traces m
INNER JOIN trace_errors e ON e."span_trace_id" = m."span_trace_id"
ORDER BY {sort_column} {sort_direction}, "span_start_time_unix_nano_epoch" DESC, "span_span_id" ASC"#
        );
    }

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
    t."p_timestamp",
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

fn build_trace_bounds_sql(dataset: &str, trace_id: &str, time_column: &str) -> String {
    let table = quote_identifier(dataset);
    let trace_id = escape_sql_string_literal(trace_id);
    let time_column = quote_identifier(time_column);
    format!(
        r#"SELECT
  MIN({time_column}) AS start_time,
  MAX({time_column}) AS end_time
FROM {table}
WHERE "span_trace_id" = '{trace_id}'"#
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

#[derive(Clone)]
enum TraceQueryTarget {
    Local(SessionKey),
    Remote(HeaderMap),
}

fn query_target(
    req: &HttpRequest,
    tenant_id: &Option<String>,
) -> Result<TraceQueryTarget, TraceError> {
    match PARSEABLE.options.mode {
        Mode::All | Mode::Query => Ok(TraceQueryTarget::Local(
            extract_session_key_from_req(req).map_err(QueryError::ActixError)?,
        )),
        Mode::Prism => Ok(TraceQueryTarget::Remote(build_auth_headers(
            req, tenant_id,
        )?)),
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
        Mode::Prism => query_auth.map(TraceQueryTarget::Remote).ok_or_else(|| {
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
            let (records, _, _query_admission) =
                get_records_and_fields(&request, &credentials, tenant_id)
                    .await
                    .map_err(|error| {
                        error!("traces/{query_name} query failed: {error:?}");
                        TraceError::Query(error)
                    })?;
            let records = records.unwrap_or_default();
            let records = record_batches_to_json(&records)
                .map_err(|error| TraceError::BadRequest(error.to_string()))?;
            Ok(records.into_iter().map(Value::Object).collect())
        }
        TraceQueryTarget::Remote(auth) => {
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

    fn context(service_name: Option<&str>) -> TraceSqlContext {
        let range =
            TimeRange::parse_human_time("2026-01-01T00:00:00Z", "2026-01-01T01:00:00Z").unwrap();
        TraceSqlContext::new("traces", "p_timestamp", &range, service_name)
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
    fn trace_list_preserves_sub_minute_bounds() {
        let range =
            TimeRange::parse_human_time("2026-12-17T09:50:40.123Z", "2026-12-17T09:50:50.456Z")
                .unwrap();
        let context = TraceSqlContext::new("traces", "p_timestamp", &range, None);

        assert_eq!(
            context.filter("t"),
            "t.\"p_timestamp\" >= TIMESTAMP '2026-12-17T09:50:40.123+00:00' AND t.\"p_timestamp\" <= TIMESTAMP '2026-12-17T09:50:50.456+00:00'"
        );
    }

    #[tokio::test]
    async fn trace_list_calculates_errors_after_filtering_and_pagination() {
        use std::sync::Arc;

        use datafusion::{
            arrow::{
                array::{Int64Array, StringArray, TimestampMillisecondArray},
                datatypes::{DataType, Field, Schema, TimeUnit},
                record_batch::RecordBatch,
            },
            datasource::MemTable,
            prelude::SessionContext,
        };

        let timestamp = DateTime::parse_from_rfc3339("2026-01-01T00:30:00Z")
            .unwrap()
            .timestamp_millis();
        let schema = Arc::new(Schema::new(vec![
            Field::new("service.name", DataType::Utf8, false),
            Field::new("span_name", DataType::Utf8, false),
            Field::new("span_duration_ns", DataType::Int64, false),
            Field::new("span_trace_id", DataType::Utf8, false),
            Field::new("span_span_id", DataType::Utf8, false),
            Field::new("span_start_time_unix_nano", DataType::Utf8, false),
            Field::new("span_start_time_unix_nano_epoch", DataType::Int64, false),
            Field::new(
                "p_timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("span_status_code", DataType::Int64, false),
            Field::new("span_parent_span_id", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["svc"; 5])),
                Arc::new(StringArray::from(vec![
                    "root-a", "child-a", "child-a", "root-b", "child-b",
                ])),
                Arc::new(Int64Array::from(vec![600, 100, 100, 700, 100])),
                Arc::new(StringArray::from(vec![
                    "trace-a", "trace-a", "trace-a", "trace-b", "trace-b",
                ])),
                Arc::new(StringArray::from(vec![
                    "root-a", "error-a", "error-a", "root-b", "error-b",
                ])),
                Arc::new(StringArray::from(vec!["2026-01-01T00:30:00"; 5])),
                Arc::new(Int64Array::from(vec![300, 301, 301, 200, 201])),
                Arc::new(TimestampMillisecondArray::from(vec![timestamp; 5])),
                Arc::new(Int64Array::from(vec![0, 2, 2, 0, 2])),
                Arc::new(StringArray::from(vec![
                    "", "root-a", "root-a", "", "root-b",
                ])),
            ],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        let query_context = SessionContext::new();
        query_context
            .register_table("traces", Arc::new(table))
            .unwrap();

        let condition = "\"span_duration_ns\" >= 500".to_string();
        let sql = build_trace_list_sql(
            &context(None),
            &Some(condition.clone()),
            TraceListOption::Traces,
            TraceSortBy::MostRecent,
            0,
            1,
        );
        let batches = query_context
            .sql(&sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        let result = batches.iter().find(|batch| batch.num_rows() > 0).unwrap();
        let trace_ids = result
            .column_by_name("span_trace_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let total_span_counts = result
            .column_by_name("total_span_count")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let error_counts = result
            .column_by_name("error_count")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();

        assert_eq!(trace_ids.value(0), "trace-a");
        assert_eq!(total_span_counts.value(0), 1);
        assert_eq!(error_counts.value(0), 1);
        assert!(sql.find("LIMIT 1").unwrap() < sql.find("trace_errors AS").unwrap());
        assert_eq!(sql.matches(&condition).count(), 1);
    }

    #[test]
    fn trace_count_matches_selected_option() {
        let traces = build_trace_count_sql(&context(None), &None, TraceListOption::Traces);
        assert!(traces.contains("COUNT(DISTINCT t.\"span_span_id\") AS count"));
        assert!(traces.contains("COALESCE(t.\"span_parent_span_id\", '') = ''"));

        let errors = build_trace_count_sql(&context(None), &None, TraceListOption::ErrorSpans);
        assert!(errors.contains("t.\"span_status_code\" = 2"));
    }

    #[test]
    fn trace_detail_sql_escapes_id_and_builds_hierarchy() {
        let bounds = build_trace_bounds_sql("traces", "abc' OR 1=1 --", "observed_at");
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
}

// SPDX-License-Identifier: AGPL-3.0-or-later
//! Community PromQL HTTP API over existing OTLP metric datasets.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use actix_web::{HttpRequest, HttpResponse, ResponseError, Scope, http::StatusCode, web};
use arrow::buffer::{Buffer, NullBuffer, ScalarBuffer};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float16Array, Float32Array, Float64Array,
    GenericByteViewArray, Int8Array, Int16Array, Int32Array, Int64Array, LargeStringArray,
    RecordBatch, RecordBatchOptions, StringArray, StringViewArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array, timezone::Tz, types::ByteViewType,
};
use arrow_json::writer::{EncoderOptions, NullableEncoder, make_encoder};
use arrow_schema::{DataType, FieldRef, TimeUnit};
use chrono::{DateTime, NaiveDateTime, Utc};
use once_cell::sync::Lazy;
use serde_json::{Number, Value, json};
use tokio::sync::Semaphore;

use crate::event::format::LogSource;
use crate::handlers::http::middleware::RouteExt;
use crate::handlers::http::query::{Query, get_records_and_fields_for_authorized_query};
use crate::otel::metrics::OTEL_METRICS_KNOWN_FIELD_LIST;
use crate::parseable::PARSEABLE;
use crate::promql::{self, Labels, QueryPlan, Sample, Series};
use crate::rbac::{Users, role::Action};
use crate::utils::{
    actix::extract_session_key_from_req, get_tenant_id_from_request,
    header_parsing::ParseHeaderError, time::ceil_to_minute, user_auth_for_datasets,
};

const MAX_RANGE_MS: i64 = 31 * 24 * 60 * 60 * 1000;
const MAX_QUERY_BYTES: usize = 16 * 1024;
const MAX_BATCH_BYTES: usize = 64 * 1024 * 1024;
const REQUEST_CAPACITY: usize = 32;
const QUERY_CAPACITY: usize = 4;
const PREVIEW_REQUEST_CAPACITY: usize = 8;
const PREVIEW_QUERY_CAPACITY: usize = 2;
const ALERT_CAPACITY: usize = 2;
static REQUEST_SLOTS: Lazy<Arc<Semaphore>> =
    Lazy::new(|| Arc::new(Semaphore::new(REQUEST_CAPACITY)));
static QUERY_SLOTS: Lazy<Arc<Semaphore>> = Lazy::new(|| Arc::new(Semaphore::new(QUERY_CAPACITY)));
/// Previews have a separate request queue and may occupy at most two of the
/// four shared evaluator slots, leaving capacity for interactive queries.
static PREVIEW_REQUEST_SLOTS: Lazy<Arc<Semaphore>> =
    Lazy::new(|| Arc::new(Semaphore::new(PREVIEW_REQUEST_CAPACITY)));
static PREVIEW_QUERY_SLOTS: Lazy<Arc<Semaphore>> =
    Lazy::new(|| Arc::new(Semaphore::new(PREVIEW_QUERY_CAPACITY)));
/// Alerts evaluate in their own slots so dashboard load cannot starve them.
static ALERT_SLOTS: Lazy<Arc<Semaphore>> = Lazy::new(|| Arc::new(Semaphore::new(ALERT_CAPACITY)));

/// Path prefix of every PromQL route; all of them answer errors as [`ApiError`].
pub(crate) const SCOPE: &str = "/prometheus/api/v1";

pub fn scope() -> Scope {
    web::scope(SCOPE)
        .service(
            web::resource("/query")
                .route(web::get().to(instant_get).authorize(Action::Query))
                .route(web::post().to(instant_post).authorize(Action::Query)),
        )
        .service(
            web::resource("/query_range")
                .route(web::get().to(range_get).authorize(Action::Query))
                .route(web::post().to(range_post).authorize(Action::Query)),
        )
        .service(web::resource("/labels").route(web::get().to(labels_get).authorize(Action::Query)))
        .service(
            web::resource("/label/{name}/values")
                .route(web::get().to(label_values_get).authorize(Action::Query)),
        )
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ApiError {
    status: StatusCode,
    kind: &'static str,
    message: String,
}

impl ApiError {
    fn bad(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            kind: "bad_data",
            message: message.into(),
        }
    }
    fn execution(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            kind: "execution",
            message: message.into(),
        }
    }
    fn unavailable(kind: &'static str, message: &str) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            kind,
            message: message.into(),
        }
    }
    /// A malformed request header. The message never includes the value.
    pub(crate) fn invalid_header(error: ParseHeaderError) -> Self {
        Self::bad(error.to_string())
    }
    fn auth(error: actix_web::Error) -> Self {
        Self {
            status: error.as_response_error().status_code(),
            kind: "forbidden",
            message: error.to_string(),
        }
    }
}

impl ResponseError for ApiError {
    fn status_code(&self) -> StatusCode {
        self.status
    }
    fn error_response(&self) -> HttpResponse {
        HttpResponse::build(self.status)
            .json(json!({"status":"error","errorType":self.kind,"error":self.message}))
    }
}

async fn instant_get(req: HttpRequest) -> Result<HttpResponse, ApiError> {
    handle(req, None, false).await
}
async fn instant_post(req: HttpRequest, body: web::Bytes) -> Result<HttpResponse, ApiError> {
    handle(req, Some(body), false).await
}
async fn range_get(req: HttpRequest) -> Result<HttpResponse, ApiError> {
    handle(req, None, true).await
}
async fn range_post(req: HttpRequest, body: web::Bytes) -> Result<HttpResponse, ApiError> {
    handle(req, Some(body), true).await
}

/// Reject duplicate/unsupported options rather than silently changing query meaning.
fn parameters(req: &HttpRequest, body: Option<&[u8]>) -> Result<HashMap<String, String>, ApiError> {
    if req.query_string().len() + body.map_or(0, <[u8]>::len) > MAX_QUERY_BYTES {
        return Err(ApiError::bad("query parameters exceed 16 KiB"));
    }
    let mut params = HashMap::new();
    let mut insert = |bytes: &[u8]| -> Result<(), ApiError> {
        for (key, value) in url::form_urlencoded::parse(bytes) {
            if params
                .insert(key.into_owned(), value.into_owned())
                .is_some()
            {
                return Err(ApiError::bad("duplicate query parameter"));
            }
        }
        Ok(())
    };
    insert(req.query_string().as_bytes())?;
    if let Some(body) = body {
        let content_type = req
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if content_type.split(';').next().unwrap_or("").trim()
            != "application/x-www-form-urlencoded"
        {
            return Err(ApiError::bad(
                "POST requires application/x-www-form-urlencoded",
            ));
        }
        insert(body)?;
    }
    Ok(params)
}

fn timestamp_ms(value: &str) -> Result<i64, ApiError> {
    let ms = if let Ok(seconds) = value.parse::<f64>() {
        if !seconds.is_finite() {
            return Err(ApiError::bad("timestamp must be finite"));
        }
        let ms = (seconds * 1000.0).floor();
        if !(0.0..=253_402_300_799_000.0).contains(&ms) {
            return Err(ApiError::bad("timestamp must be between 1970 and 9999"));
        }
        ms as i64
    } else {
        DateTime::parse_from_rfc3339(value)
            .map_err(|_| ApiError::bad("expected Unix seconds or RFC3339 timestamp"))?
            .timestamp_millis()
    };
    if !(0..=253_402_300_799_000).contains(&ms) {
        return Err(ApiError::bad("timestamp must be between 1970 and 9999"));
    }
    Ok(ms)
}

fn duration_ms(value: &str) -> Result<i64, ApiError> {
    let seconds = match value.parse::<f64>() {
        Ok(seconds) => seconds,
        Err(_) => promql_parser::util::parse_duration(value)
            .map_err(|_| ApiError::bad("expected duration such as 15s or numeric seconds"))?
            .as_secs_f64(),
    };
    if !seconds.is_finite() || seconds < 0.001 || seconds > MAX_RANGE_MS as f64 / 1000.0 {
        return Err(ApiError::bad("duration must be between 1ms and 31d"));
    }
    Ok((seconds * 1000.0).round() as i64)
}

fn required<'a>(params: &'a HashMap<String, String>, key: &str) -> Result<&'a str, ApiError> {
    params
        .get(key)
        .filter(|s| !s.trim().is_empty())
        .map(String::as_str)
        .ok_or_else(|| ApiError::bad(format!("missing {key} parameter")))
}

fn dataset_from_request(
    req: &HttpRequest,
    params: &HashMap<String, String>,
) -> Result<String, ApiError> {
    let header = req
        .headers()
        .get("x-p-stream")
        .map(|value| {
            value
                .to_str()
                .map_err(|_| ApiError::bad("X-P-Stream must be valid UTF-8"))
        })
        .transpose()?;
    let parameter = params.get("stream").map(String::as_str);
    if header
        .zip(parameter)
        .is_some_and(|(header, parameter)| header != parameter)
    {
        return Err(ApiError::bad(
            "X-P-Stream and stream parameter must select the same dataset",
        ));
    }
    let dataset = header
        .or(parameter)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ApiError::bad("X-P-Stream header or stream parameter is required"))?;
    crate::validator::stream_name(dataset, crate::storage::StreamType::UserDefined)
        .map_err(|e| ApiError::bad(e.to_string()))?;
    Ok(dataset.to_owned())
}

async fn authorize_dataset(
    req: &HttpRequest,
    dataset: &str,
    tenant: &Option<String>,
) -> Result<(), ApiError> {
    let creds = extract_session_key_from_req(req).map_err(ApiError::auth)?;
    let permissions = Users.get_permissions(&creds);
    user_auth_for_datasets(&permissions, &[dataset.to_owned()], tenant)
        .await
        .map_err(ApiError::auth)?;
    crate::handlers::http::query::create_streams_for_distributed(vec![dataset.to_owned()], tenant)
        .await
        .map_err(|e| ApiError::execution(e.to_string()))
}

async fn labels_get(req: HttpRequest) -> Result<HttpResponse, ApiError> {
    metadata(req, None).await
}

async fn label_values_get(
    req: HttpRequest,
    name: web::Path<String>,
) -> Result<HttpResponse, ApiError> {
    metadata(req, Some(name.into_inner())).await
}

fn metadata_parameters(
    req: &HttpRequest,
) -> Result<(HashMap<String, String>, Vec<QueryPlan>), ApiError> {
    if req.query_string().len() > MAX_QUERY_BYTES {
        return Err(ApiError::bad("query parameters exceed 16 KiB"));
    }
    let mut params = HashMap::new();
    let mut selectors = Vec::new();
    for (key, value) in url::form_urlencoded::parse(req.query_string().as_bytes()) {
        if key == "match[]" {
            if selectors.len() >= 16 {
                return Err(ApiError::bad("at most 16 match[] selectors are allowed"));
            }
            let plan = QueryPlan::parse(&value).map_err(|e| ApiError::bad(e.to_string()))?;
            if !matches!(
                promql_parser::parser::parse(&value),
                Ok(promql_parser::parser::Expr::VectorSelector(_))
            ) {
                return Err(ApiError::bad("match[] must be an instant-vector selector"));
            }
            selectors.push(plan);
        } else if !["stream", "start", "end", "limit"].contains(&key.as_ref()) {
            return Err(ApiError::bad(format!(
                "unsupported metadata parameter: {key}"
            )));
        } else if params
            .insert(key.into_owned(), value.into_owned())
            .is_some()
        {
            return Err(ApiError::bad("duplicate query parameter"));
        }
    }
    Ok((params, selectors))
}

/// Metadata shares the query authorization and resource limits. It returns only
/// series this evaluator can query, so builders do not suggest unsupported types.
async fn metadata(req: HttpRequest, name: Option<String>) -> Result<HttpResponse, ApiError> {
    let (params, selectors) = metadata_parameters(&req)?;
    let dataset = dataset_from_request(&req, &params)?;
    let limit = params
        .get("limit")
        .map(|v| {
            v.parse::<usize>()
                .map_err(|_| ApiError::bad("limit must be a nonnegative integer"))
        })
        .transpose()?
        .unwrap_or(0);
    if limit > promql::MAX_SERIES {
        return Err(ApiError::bad("metadata limit cannot exceed 10000"));
    }
    let end = params
        .get("end")
        .map(|s| timestamp_ms(s))
        .transpose()?
        .unwrap_or_else(|| Utc::now().timestamp_millis());
    let start = params
        .get("start")
        .map(|s| timestamp_ms(s))
        .transpose()?
        .unwrap_or_else(|| end.saturating_sub(24 * 60 * 60 * 1000).max(0));
    if start > end || end - start > MAX_RANGE_MS {
        return Err(ApiError::bad(
            "metadata range must be ordered and at most 31d",
        ));
    }
    if name
        .as_ref()
        .is_some_and(|s| s.is_empty() || s.len() > 1024)
    {
        return Err(ApiError::bad("invalid label name"));
    }
    // Bound queued HTTP requests while allowing dashboard panels to share four
    // evaluation slots. Queue time counts against the request's total deadline.
    let _request_permit = REQUEST_SLOTS
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::unavailable("unavailable", "PromQL request queue is full"))?;
    let work = async {
        let tenant = get_tenant_id_from_request(&req).map_err(ApiError::invalid_header)?;
        authorize_dataset(&req, &dataset, &tenant).await?;
        let permit = QUERY_SLOTS.clone().acquire_owned().await.map_err(|_| {
            ApiError::unavailable("unavailable", "PromQL query service unavailable")
        })?;
        let plan = QueryPlan::parse("{__name__=~\".+\"}").expect("constant selector");
        let batches =
            load_batches(&plan, &dataset, &tenant, start, end, BatchPurpose::Metadata).await?;
        let body = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let values = discover_labels(&batches, &selectors, name.as_deref())?;
            let truncated = limit > 0 && values.len() > limit;
            let values: Vec<_> = values
                .into_iter()
                .take(if limit == 0 {
                    promql::MAX_SERIES
                } else {
                    limit
                })
                .collect();
            let mut response = json!({"status":"success", "data":values});
            if truncated {
                response["warnings"] = json!(["metadata results truncated to the requested limit"]);
            }
            serde_json::to_vec(&response).map_err(|e| ApiError::execution(e.to_string()))
        })
        .await
        .map_err(|_| ApiError::execution("PromQL metadata worker failed"))??;
        Ok(HttpResponse::Ok()
            .content_type("application/json")
            .body(body))
    };
    tokio::time::timeout(Duration::from_secs(30), work)
        .await
        .map_err(|_| ApiError::unavailable("timeout", "PromQL metadata query timed out"))?
}

fn discover_labels(
    batches: &[RecordBatch],
    selectors: &[QueryPlan],
    name: Option<&str>,
) -> Result<BTreeSet<String>, ApiError> {
    let mut result = BTreeSet::new();
    let mut work = 0usize;
    let matchers = selectors
        .iter()
        .flat_map(QueryPlan::selectors)
        .map(|s| s.matchers.len() + 1)
        .sum::<usize>()
        .max(1);
    let options = EncoderOptions::default();
    let mut scratch = Vec::new();
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let metric_name = find_str_column(batch, "metric_name");
        let metric_type = find_str_column(batch, "metric_type");
        let aggregation_temporality = find_numeric_column(batch, "aggregation_temporality");
        let mut label_cols = collect_label_columns(batch, &options)?;
        for row in 0..batch.num_rows() {
            let mt = metric_type.as_ref().and_then(|col| col.value_at(row));
            if mt != Some("gauge")
                && !(mt == Some("sum")
                    && aggregation_temporality
                        .as_ref()
                        .and_then(|col| col.value_at(row))
                        == Some(2.0))
            {
                continue;
            }
            let labels = metric_labels_at(&metric_name, &mut label_cols, row, &mut scratch)?;
            let bytes = labels
                .iter()
                .map(|(k, v)| k.len().saturating_add(v.len()).saturating_add(1))
                .sum::<usize>();
            work = work.saturating_add(bytes.saturating_mul(matchers));
            if work > 20_000_000 {
                return Err(ApiError::execution(
                    "metadata work limit exceeded; narrow the time range",
                ));
            }
            if !selectors.is_empty()
                && !selectors
                    .iter()
                    .flat_map(QueryPlan::selectors)
                    .any(|s| s.matches(&labels))
            {
                continue;
            }
            if let Some(name) = name {
                if let Some(value) = labels.get(name) {
                    result.insert(value.clone());
                }
            } else {
                result.extend(labels.into_keys());
            }
            if result.len() > promql::MAX_SERIES {
                return Err(ApiError::execution(
                    "metadata exceeds 10000 distinct values; narrow the query",
                ));
            }
        }
    }
    Ok(result)
}

async fn handle(
    req: HttpRequest,
    body: Option<web::Bytes>,
    range: bool,
) -> Result<HttpResponse, ApiError> {
    let params = parameters(&req, body.as_deref())?;
    for key in params.keys() {
        let allowed = if range {
            ["query", "start", "end", "step", "timeout", "stream"].as_slice()
        } else {
            ["query", "time", "timeout", "stream"].as_slice()
        };
        if !allowed.contains(&key.as_str()) {
            return Err(ApiError::bad(format!("unsupported parameter: {key}")));
        }
    }
    let plan = QueryPlan::parse(required(&params, "query")?).map_err(|e| match e {
        promql::PromqlError::Unsupported(_) => ApiError::execution(e.to_string()),
        _ => ApiError::bad(e.to_string()),
    })?;
    let (start, end, step) = if range {
        let start = timestamp_ms(required(&params, "start")?)?;
        let end = timestamp_ms(required(&params, "end")?)?;
        let step = duration_ms(required(&params, "step")?)?;
        if end < start || end - start > MAX_RANGE_MS {
            return Err(ApiError::bad("range must be ordered and at most 31d"));
        }
        if (end - start) / step + 1 > promql::MAX_STEPS as i64 {
            return Err(ApiError::bad("range exceeds maximum evaluation steps"));
        }
        (start, end, Some(step))
    } else {
        let time = params
            .get("time")
            .map(|v| timestamp_ms(v))
            .transpose()?
            .unwrap_or_else(|| Utc::now().timestamp_millis());
        (time, time, None)
    };
    if plan.required_history_ms() > MAX_RANGE_MS {
        return Err(ApiError::bad("selector history exceeds 31d"));
    }
    let timeout_ms = params
        .get("timeout")
        .map(|v| duration_ms(v))
        .transpose()?
        .unwrap_or(30_000)
        .min(30_000);
    let dataset = dataset_from_request(&req, &params)?;
    // Bound queued HTTP requests while allowing dashboard panels to share four
    // evaluation slots. Queue time counts against the request's total deadline.
    let _request_permit = REQUEST_SLOTS
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::unavailable("unavailable", "PromQL request queue is full"))?;
    let work = async {
        let tenant = get_tenant_id_from_request(&req).map_err(ApiError::invalid_header)?;
        authorize_dataset(&req, &dataset, &tenant).await?;
        let body = execute_query(
            &QUERY_SLOTS,
            plan,
            &dataset,
            &tenant,
            start,
            end,
            step,
            |data| {
                serde_json::to_vec(&json!({"status":"success", "data":data.into_json()}))
                    .map_err(|e| ApiError::execution(e.to_string()))
            },
        )
        .await?;
        Ok(HttpResponse::Ok()
            .content_type("application/json")
            .body(body))
    };
    tokio::time::timeout(Duration::from_millis(timeout_ms as u64), work)
        .await
        .map_err(|_| ApiError::unavailable("timeout", "PromQL query timed out"))?
}

fn admit_preview(slots: &Arc<Semaphore>) -> Result<tokio::sync::OwnedSemaphorePermit, ApiError> {
    slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::unavailable("unavailable", "PromQL preview request queue is full"))
}

/// In-process dashboard preview. Shares authorization and bounded evaluation
/// with the public endpoints, with separate admission and a two-slot budget.
pub(crate) async fn dashboard_query(
    req: &HttpRequest,
    dataset: &str,
    query: &str,
    start: i64,
    end: i64,
    step: Option<i64>,
) -> Result<Value, ApiError> {
    if query.len() > MAX_QUERY_BYTES {
        return Err(ApiError::bad("query exceeds 16 KiB"));
    }
    if start < 0 || end < start || end > 253_402_300_799_000 || end - start > MAX_RANGE_MS {
        return Err(ApiError::bad("range must be ordered and at most 31d"));
    }
    if step.is_some_and(|step| step <= 0 || (end - start) / step + 1 > promql::MAX_STEPS as i64) {
        return Err(ApiError::bad("invalid step or too many evaluation steps"));
    }
    let plan = QueryPlan::parse(query).map_err(|e| match e {
        promql::PromqlError::Unsupported(_) => ApiError::execution(e.to_string()),
        _ => ApiError::bad(e.to_string()),
    })?;
    if plan.required_history_ms() > MAX_RANGE_MS {
        return Err(ApiError::bad("selector history exceeds 31d"));
    }
    let dataset = dataset_from_request(req, &HashMap::from([("stream".into(), dataset.into())]))?;
    let _request_permit = admit_preview(&PREVIEW_REQUEST_SLOTS)?;
    tokio::time::timeout(Duration::from_secs(30), async {
        let tenant = get_tenant_id_from_request(req).map_err(ApiError::invalid_header)?;
        authorize_dataset(req, &dataset, &tenant).await?;
        let preview_permit = PREVIEW_QUERY_SLOTS
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| {
                ApiError::unavailable("unavailable", "PromQL preview service unavailable")
            })?;
        execute_query(
            &QUERY_SLOTS,
            plan,
            &dataset,
            &tenant,
            start,
            end,
            step,
            move |data| {
                // The finish closure moves into the blocking evaluator. Keep
                // this permit there too, so a caller timeout cannot release
                // preview capacity while its CPU work still occupies a slot.
                let _preview_permit = preview_permit;
                let result = data.into_json();
                if serde_json::to_vec(&result)
                    .map_err(|e| ApiError::execution(e.to_string()))?
                    .len()
                    > 1024 * 1024
                {
                    return Err(ApiError::execution(
                        "preview result exceeds 1 MiB; narrow the query",
                    ));
                }
                Ok(result)
            },
        )
        .await
    })
    .await
    .map_err(|_| ApiError::unavailable("timeout", "PromQL query timed out"))?
}

/// Shared storage/evaluation worker. Callers authorize the concrete dataset,
/// bound admission and apply a deadline before entering this service.
#[allow(clippy::too_many_arguments)]
async fn execute_query<T: Send + 'static>(
    slots: &Arc<Semaphore>,
    plan: QueryPlan,
    dataset: &str,
    tenant: &Option<String>,
    start: i64,
    end: i64,
    step: Option<i64>,
    finish: impl FnOnce(promql::QueryValue) -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    let permit =
        slots.clone().acquire_owned().await.map_err(|_| {
            ApiError::unavailable("unavailable", "PromQL query service unavailable")
        })?;
    let batches = load_batches(&plan, dataset, tenant, start, end, BatchPurpose::Query).await?;
    // Retain the execution permit through conversion and output construction,
    // even if the caller's timeout expires while this worker is running.
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        // Read typed columns directly from each Arrow batch without
        // intermediate JSON serialization or per-row serde_json maps.
        let mut grouped = BTreeMap::new();
        for batch in batches {
            group_rows(&plan, &mut grouped, &batch)?;
        }
        let series = finish_series(grouped)?;
        let data = match step {
            Some(step) => promql::evaluate_range(&plan, &series, start, end, step),
            None => promql::evaluate(&plan, &series, end),
        }
        .map_err(|e| ApiError::execution(e.to_string()))?;
        finish(data)
    })
    .await
    .map_err(|_| ApiError::execution("PromQL worker failed"))?
}

fn alert_query_plan(query: &str) -> Result<QueryPlan, String> {
    let plan = QueryPlan::parse(query).map_err(|e| e.to_string())?;
    if !plan.is_instant_vector() {
        return Err("PromQL alerts require an instant-vector expression".into());
    }
    if plan.required_history_ms() > MAX_RANGE_MS {
        return Err("selector history exceeds 31d".into());
    }
    Ok(plan)
}

pub(crate) fn validate_alert_expression(query: &str) -> Result<(), String> {
    alert_query_plan(query).map(|_| ())
}

fn alert_vector(data: promql::QueryValue) -> Result<Vec<(Labels, f64)>, ApiError> {
    let promql::QueryValue::Vector(samples) = data else {
        return Err(ApiError::execution(
            "PromQL alerts require an instant vector",
        ));
    };
    samples
        .into_iter()
        .map(|point| {
            if !point.sample.value.is_finite() {
                return Err(ApiError::execution(
                    "PromQL alert returned a non-finite value",
                ));
            }
            Ok((point.labels, point.sample.value))
        })
        .collect()
}

/// Why an alert evaluation produced no samples. `Busy` failures (no capacity
/// within the deadline) say nothing about the data, so callers may keep
/// pending state across them.
#[derive(Debug, thiserror::Error)]
pub(crate) enum AlertQueryError {
    #[error("{0}")]
    Busy(String),
    #[error("{0}")]
    Failed(String),
}

/// Evaluate an alert after its persisted execution identity has been authorized
/// for this dataset and tenant. Never call this with an untrusted dataset alone.
pub(crate) async fn execute_alert_instant(
    dataset: &str,
    query: &str,
    tenant: &Option<String>,
) -> Result<Vec<(Labels, f64)>, AlertQueryError> {
    if !matches!(
        PARSEABLE.options.mode,
        crate::option::Mode::All | crate::option::Mode::Query
    ) {
        return Err(AlertQueryError::Failed(
            "Community PromQL alerts require All or Query mode".into(),
        ));
    }
    let plan = alert_query_plan(query).map_err(AlertQueryError::Failed)?;
    // Alerts bypass interactive admission and wait for a dedicated slot, so a
    // busy dashboard cannot make a hold fail during the incident it watches.
    let work = async {
        crate::handlers::http::query::create_streams_for_distributed(
            vec![dataset.to_owned()],
            tenant,
        )
        .await
        .map_err(|e| ApiError::execution(e.to_string()))?;
        let now = Utc::now().timestamp_millis();
        execute_query(
            &ALERT_SLOTS,
            plan,
            dataset,
            tenant,
            now,
            now,
            None,
            alert_vector,
        )
        .await
    };
    tokio::time::timeout(Duration::from_secs(30), work)
        .await
        .map_err(|_| AlertQueryError::Busy("PromQL alert query timed out".into()))?
        .map_err(|e| match e.status {
            StatusCode::SERVICE_UNAVAILABLE => AlertQueryError::Busy(e.to_string()),
            _ => AlertQueryError::Failed(e.to_string()),
        })
}

fn sql_string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}
fn sql_ident(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}
/// Quoted OTLP names become equality matchers rather than selector names.
/// Push down only a necessary exact-name condition; Rust retains all matchers.
fn exact_metric_filter(plan: &QueryPlan) -> String {
    let names: Option<Vec<_>> = plan
        .selectors()
        .iter()
        .map(|selector| {
            selector.metric.as_deref().or_else(|| {
                selector.matchers.iter().find_map(|matcher| {
                    (matcher.name == "__name__"
                        && matches!(matcher.op, promql_parser::label::MatchOp::Equal))
                    .then_some(matcher.value.as_str())
                })
            })
        })
        .collect();
    match names {
        Some(names) if !names.is_empty() => format!(
            " AND \"metric_name\" IN ({})",
            names
                .into_iter()
                .map(sql_string)
                .collect::<Vec<_>>()
                .join(",")
        ),
        _ => String::new(),
    }
}

fn rfc3339(ms: i64) -> Result<String, ApiError> {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .map(|t| t.to_rfc3339())
        .ok_or_else(|| ApiError::bad("timestamp out of range"))
}

#[derive(Clone, Copy)]
enum BatchPurpose {
    Query,
    Metadata,
}

async fn load_batches(
    plan: &QueryPlan,
    dataset: &str,
    tenant: &Option<String>,
    start: i64,
    end: i64,
    purpose: BatchPurpose,
) -> Result<Vec<arrow_array::RecordBatch>, ApiError> {
    let stream = PARSEABLE
        .get_stream(dataset, tenant)
        .map_err(|e| ApiError::bad(e.to_string()))?;
    if !stream
        .get_log_source()
        .iter()
        .any(|source| source.log_source_format == LogSource::OtelMetrics)
    {
        return Err(ApiError::bad(
            "X-P-Stream must select an otel-metrics dataset",
        ));
    }
    if plan.selectors().is_empty() {
        return Ok(Vec::new());
    }
    let schema = stream.get_schema();
    if schema.fields().is_empty() {
        return Ok(Vec::new());
    }
    for name in ["metric_name", "time_unix_nano"] {
        if schema.field_with_name(name).is_err() {
            return Err(ApiError::execution(format!("dataset is missing {name}")));
        }
    }
    let metadata_only = matches!(purpose, BatchPurpose::Metadata);
    let from = start
        .saturating_sub(if metadata_only {
            0
        } else {
            plan.required_history_ms()
        })
        .max(0);
    let metric_filter = exact_metric_filter(plan);
    let exclusive_end = end + 1;
    // Discovery groups physical labels in SQL, so a busy stream with millions
    // of repeated samples does not exhaust the sample evaluator's input bound.
    let (projection, type_filter, row_limit) = if metadata_only {
        if schema.field_with_name("data_point_value").is_err() {
            return Ok(Vec::new());
        }
        if schema.field_with_name("metric_type").is_err() {
            return Err(ApiError::execution("dataset is missing metric_type"));
        }
        let fields = label_projection(
            &schema,
            &["metric_name", "metric_type", "aggregation_temporality"],
        );
        let types = if schema.field_with_name("aggregation_temporality").is_ok() {
            "(\"metric_type\" = 'gauge' OR (\"metric_type\" = 'sum' AND \"aggregation_temporality\" = 2))"
        } else {
            "\"metric_type\" = 'gauge'"
        };
        let flags = if schema.field_with_name("data_point_flags").is_ok() {
            " AND (COALESCE(CAST(\"data_point_flags\" AS BIGINT), 0) & 1) = 0"
        } else {
            ""
        };
        (
            format!("DISTINCT {fields}"),
            format!(" AND {types} AND \"data_point_value\" IS NOT NULL{flags}"),
            promql::MAX_SERIES,
        )
    } else {
        // Read only what sample evaluation uses; wide OTLP schemas also carry
        // exemplars, descriptions and histogram buckets.
        (
            label_projection(
                &schema,
                &[
                    "metric_name",
                    "metric_type",
                    "aggregation_temporality",
                    "data_point_flags",
                    "time_unix_nano",
                    "data_point_value",
                ],
            ),
            String::new(),
            promql::MAX_INPUT_SAMPLES,
        )
    };
    let query = format!(
        "SELECT {projection} FROM {} WHERE CAST(\"time_unix_nano\" AS TIMESTAMP) >= to_timestamp_millis({from}) AND CAST(\"time_unix_nano\" AS TIMESTAMP) < to_timestamp_millis({exclusive_end}){metric_filter}{type_filter} LIMIT {}",
        sql_ident(dataset),
        row_limit + 1
    );
    // The SQL API's automatic time predicate normally uses ingestion time.
    // Widen that predicate by the configured ingest delay to keep delayed
    // samples, or to the dataset's lifetime when the bound is disabled. The
    // explicit predicate above always filters by the original metric time.
    let time_partition = stream.get_time_partition();
    if time_partition
        .as_deref()
        .is_some_and(|name| name != "time_unix_nano")
    {
        return Err(ApiError::execution(
            "PromQL requires ingestion-time partitioning or time_unix_nano partitioning",
        ));
    }
    let partitioned_by_sample = time_partition.is_some();
    let created_at = stream
        .metadata
        .read()
        .map_err(|_| ApiError::execution("dataset metadata unavailable"))?
        .created_at
        .clone();
    let created_ms = DateTime::parse_from_rfc3339(&created_at)
        .map(|time| time.timestamp_millis().max(0))
        .unwrap_or(0);
    let (start_time, end_time) = sample_scan_bounds(
        from,
        end,
        created_ms,
        Utc::now().timestamp_millis(),
        PARSEABLE.options.promql_max_ingest_delay,
        partitioned_by_sample,
    )?;
    let request = Query {
        query,
        start_time,
        end_time,
        send_null: false,
        fields: false,
        streaming: false,
        filter_tags: None,
    };
    let (batches, _) =
        get_records_and_fields_for_authorized_query(&request, &[dataset.to_owned()], tenant)
            .await
            .map_err(|e| ApiError::execution(e.to_string()))?;
    let batches = batches.unwrap_or_default();
    admit_batches(batches, row_limit, MAX_BATCH_BYTES)
}

/// Enforce PromQL's row and memory admission bounds.
///
/// Sliced or filtered `StringViewArray` / `BinaryViewArray` columns retain full
/// backing data and view buffers from the decoded Parquet row group, so a naive
/// `get_array_memory_size()` sum can count unselected rows and shared buffers
/// many times over and falsely trip the 64 MiB limit on selective queries.
/// When the fast-path raw sum exceeds `max_bytes`, this checks logical bytes
/// first (rejecting genuinely oversized inputs without copying), compacts
/// bloated view columns to release dead backing buffers, and verifies the
/// deduplicated physical memory size remains within `max_bytes`.
fn admit_batches(
    mut batches: Vec<RecordBatch>,
    row_limit: usize,
    max_bytes: usize,
) -> Result<Vec<RecordBatch>, ApiError> {
    if batches.iter().map(RecordBatch::num_rows).sum::<usize>() > row_limit {
        return Err(ApiError::execution(
            "input sample/series limit exceeded; narrow the query or time range",
        ));
    }
    let raw_bytes: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
    if raw_bytes <= max_bytes {
        return Ok(batches);
    }

    let mut logical_bytes = 0usize;
    for batch in &batches {
        logical_bytes = logical_bytes.saturating_add(batch_logical_memory_size(batch));
        if logical_bytes > max_bytes {
            return Err(ApiError::execution(
                "input data exceeds 64 MiB; narrow the query",
            ));
        }
    }

    for batch in &mut batches {
        compact_bloated_view_columns(batch)?;
    }

    if batches_dedup_memory_size(&batches) > max_bytes {
        return Err(ApiError::execution(
            "input data exceeds 64 MiB; narrow the query",
        ));
    }
    Ok(batches)
}

fn byte_view_logical_memory_size<T: ByteViewType>(arr: &GenericByteViewArray<T>) -> usize {
    let live_views = arr.len().saturating_mul(std::mem::size_of::<u128>());
    let live_data = arr.total_buffer_bytes_used();
    let live_nulls = if arr.nulls().is_some() {
        arr.len().div_ceil(8)
    } else {
        0
    };
    std::mem::size_of::<GenericByteViewArray<T>>()
        .saturating_add(live_views)
        .saturating_add(live_data)
        .saturating_add(live_nulls)
}

fn batch_logical_memory_size(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|col| match col.data_type() {
            DataType::Utf8View => byte_view_logical_memory_size(
                col.as_any()
                    .downcast_ref::<StringViewArray>()
                    .expect("StringViewArray"),
            ),
            DataType::BinaryView => byte_view_logical_memory_size(
                col.as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .expect("BinaryViewArray"),
            ),
            _ => col.get_array_memory_size(),
        })
        .fold(0usize, usize::saturating_add)
}

fn compact_byte_view_array<T: ByteViewType>(
    arr: &GenericByteViewArray<T>,
) -> Result<Option<ArrayRef>, ApiError> {
    const MIN_COMPACT_BYTES: usize = 4096;
    let backing_capacity: usize = arr.data_buffers().iter().map(Buffer::capacity).sum();
    let views_capacity = arr.views().inner().capacity();
    let nulls_capacity = arr.nulls().map_or(0, |n| n.buffer().capacity());
    let live_data = arr.total_buffer_bytes_used();
    let live_views = arr.len().saturating_mul(std::mem::size_of::<u128>());
    let live_nulls = if arr.nulls().is_some() {
        arr.len().div_ceil(8)
    } else {
        0
    };

    let data_bloated = backing_capacity > MIN_COMPACT_BYTES && live_data <= backing_capacity / 2;
    let views_bloated = views_capacity > MIN_COMPACT_BYTES && live_views <= views_capacity / 2;
    let nulls_bloated = nulls_capacity > MIN_COMPACT_BYTES && live_nulls <= nulls_capacity / 2;
    if !data_bloated && !views_bloated && !nulls_bloated {
        return Ok(None);
    }

    let compact_nulls = || {
        arr.nulls().map(|n| {
            if nulls_bloated {
                NullBuffer::from_iter(n.iter())
            } else {
                n.clone()
            }
        })
    };

    let compacted = if live_data > 0 {
        let gc = arr.gc();
        if nulls_bloated {
            GenericByteViewArray::<T>::try_new(
                gc.views().clone(),
                gc.data_buffers().to_vec(),
                compact_nulls(),
            )
            .map_err(|e| ApiError::execution(e.to_string()))?
        } else {
            gc
        }
    } else if views_bloated || nulls_bloated {
        let views = if views_bloated {
            ScalarBuffer::from(arr.views().to_vec())
        } else {
            arr.views().clone()
        };
        GenericByteViewArray::<T>::try_new(views, Vec::new(), compact_nulls())
            .map_err(|e| ApiError::execution(e.to_string()))?
    } else {
        arr.gc()
    };

    Ok(Some(Arc::new(compacted) as ArrayRef))
}

fn compact_bloated_view_columns(batch: &mut RecordBatch) -> Result<(), ApiError> {
    let mut compacted_cols: Option<Vec<ArrayRef>> = None;
    for (idx, col) in batch.columns().iter().enumerate() {
        let replacement = match col.data_type() {
            DataType::Utf8View => compact_byte_view_array(
                col.as_any()
                    .downcast_ref::<StringViewArray>()
                    .expect("StringViewArray"),
            )?,
            DataType::BinaryView => compact_byte_view_array(
                col.as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .expect("BinaryViewArray"),
            )?,
            _ => None,
        };
        if let Some(new_col) = replacement {
            let cols = compacted_cols.get_or_insert_with(|| batch.columns().to_vec());
            cols[idx] = new_col;
        }
    }
    if let Some(cols) = compacted_cols {
        *batch = RecordBatch::try_new_with_options(
            batch.schema(),
            cols,
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )
        .map_err(|e| ApiError::execution(e.to_string()))?;
    }
    Ok(())
}

fn byte_view_dedup_memory_size<T: ByteViewType>(
    arr: &GenericByteViewArray<T>,
    seen_buffers: &mut HashSet<(usize, usize)>,
) -> usize {
    let mut sum = std::mem::size_of::<GenericByteViewArray<T>>();
    let mut add_buf = |buf: &Buffer| {
        let cap = buf.capacity();
        if cap > 0 && seen_buffers.insert((buf.data_ptr().as_ptr() as usize, cap)) {
            sum = sum.saturating_add(cap);
        }
    };
    for buf in arr.data_buffers() {
        add_buf(buf);
    }
    add_buf(arr.views().inner());
    if let Some(nulls) = arr.nulls() {
        add_buf(nulls.buffer());
    }
    sum
}

fn batches_dedup_memory_size(batches: &[RecordBatch]) -> usize {
    let mut seen_buffers = HashSet::new();
    let mut total = 0usize;
    for batch in batches {
        for col in batch.columns() {
            let size = match col.data_type() {
                DataType::Utf8View => byte_view_dedup_memory_size(
                    col.as_any()
                        .downcast_ref::<StringViewArray>()
                        .expect("StringViewArray"),
                    &mut seen_buffers,
                ),
                DataType::BinaryView => byte_view_dedup_memory_size(
                    col.as_any()
                        .downcast_ref::<BinaryViewArray>()
                        .expect("BinaryViewArray"),
                    &mut seen_buffers,
                ),
                _ => col.get_array_memory_size(),
            };
            total = total.saturating_add(size);
        }
    }
    total
}

/// `startTime` and `endTime` of the SQL scan that reads the samples timestamped
/// within `[from, end]`: that range itself when the dataset is partitioned by
/// sample time, and the ingestion window otherwise.
///
/// The query layer scans whole minutes. It truncates the start to its minute,
/// and takes an end on a minute boundary as the bound, so the end is rounded up
/// to the next boundary here. The scan then covers the window, including the
/// samples of the current minute when the window ends at `now`, however long
/// the request waits before it is resolved. An end inside a minute would be cut
/// back to the start of that minute once the minute is over. The SQL keeps its
/// own exact sample-time predicate.
fn sample_scan_bounds(
    from: i64,
    end: i64,
    created_ms: i64,
    now_ms: i64,
    delay_minutes: u64,
    partitioned_by_sample: bool,
) -> Result<(String, String), ApiError> {
    let (start, stop) = if partitioned_by_sample {
        (from, end.saturating_add(1))
    } else {
        ingestion_window(from, end, created_ms, now_ms, delay_minutes)
    };
    let stop = DateTime::<Utc>::from_timestamp_millis(stop)
        .and_then(ceil_to_minute)
        .ok_or_else(|| ApiError::bad("timestamp out of range"))?;
    Ok((rfc3339(start)?, stop.to_rfc3339()))
}

/// Ingestion-time window `[start, end)` that holds samples timestamped within
/// `[from, end]` when they arrive at most `delay_minutes` late (or early, from
/// producer clock skew). A zero delay scans the dataset's whole lifetime.
fn ingestion_window(
    from: i64,
    end: i64,
    created_ms: i64,
    now_ms: i64,
    delay_minutes: u64,
) -> (i64, i64) {
    let latest = now_ms.saturating_add(1000);
    if delay_minutes == 0 {
        return (created_ms, latest);
    }
    let delay = i64::try_from(delay_minutes)
        .unwrap_or(i64::MAX)
        .saturating_mul(60_000);
    let start = from.saturating_sub(delay).max(created_ms);
    let stop = end.saturating_add(1).saturating_add(delay).min(latest);
    // Keep a non-empty window for queries entirely before the dataset existed
    // or in the future; the explicit sample-time predicate still applies.
    (start.min(stop.saturating_sub(1)), stop)
}

/// Label columns plus the named known columns that exist in `schema`.
fn label_projection(schema: &arrow_schema::Schema, columns: &[&str]) -> String {
    schema
        .fields()
        .iter()
        .filter(|f| is_label_field(f.name()) || columns.contains(&f.name().as_str()))
        .map(|f| sql_ident(f.name()))
        .collect::<Vec<_>>()
        .join(", ")
}

fn sample_timestamp_str(text: &str) -> Result<i64, ApiError> {
    if let Ok(t) = DateTime::parse_from_rfc3339(text) {
        return Ok(t.timestamp_millis());
    }
    // Arrow timestamps without a timezone serialize without a trailing Z.
    NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f")
        .map(|t| t.and_utc().timestamp_millis())
        .map_err(|_| ApiError::execution("invalid metric timestamp"))
}

enum StrColumn<'a> {
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
}

impl<'a> StrColumn<'a> {
    fn from_array(array: &'a dyn Array) -> Option<Self> {
        match array.data_type() {
            DataType::Utf8 => array.as_any().downcast_ref::<StringArray>().map(Self::Utf8),
            DataType::LargeUtf8 => array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .map(Self::LargeUtf8),
            DataType::Utf8View => array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .map(Self::Utf8View),
            _ => None,
        }
    }

    #[inline]
    fn value_at(&self, row: usize) -> Option<&'a str> {
        match self {
            Self::Utf8(arr) => (!arr.is_null(row)).then(|| arr.value(row)),
            Self::LargeUtf8(arr) => (!arr.is_null(row)).then(|| arr.value(row)),
            Self::Utf8View(arr) => (!arr.is_null(row)).then(|| arr.value(row)),
        }
    }
}

fn find_str_column<'a>(batch: &'a RecordBatch, name: &str) -> Option<StrColumn<'a>> {
    batch
        .schema_ref()
        .index_of(name)
        .ok()
        .and_then(|idx| StrColumn::from_array(batch.column(idx).as_ref()))
}

enum NumericColumn<'a> {
    Float64(&'a Float64Array),
    Float32(&'a Float32Array),
    Float16(&'a Float16Array),
    Int64(&'a Int64Array),
    Int32(&'a Int32Array),
    Int16(&'a Int16Array),
    Int8(&'a Int8Array),
    UInt64(&'a UInt64Array),
    UInt32(&'a UInt32Array),
    UInt16(&'a UInt16Array),
    UInt8(&'a UInt8Array),
}

impl<'a> NumericColumn<'a> {
    fn from_array(array: &'a dyn Array) -> Option<Self> {
        match array.data_type() {
            DataType::Float64 => array
                .as_any()
                .downcast_ref::<Float64Array>()
                .map(Self::Float64),
            DataType::Float32 => array
                .as_any()
                .downcast_ref::<Float32Array>()
                .map(Self::Float32),
            DataType::Float16 => array
                .as_any()
                .downcast_ref::<Float16Array>()
                .map(Self::Float16),
            DataType::Int64 => array.as_any().downcast_ref::<Int64Array>().map(Self::Int64),
            DataType::Int32 => array.as_any().downcast_ref::<Int32Array>().map(Self::Int32),
            DataType::Int16 => array.as_any().downcast_ref::<Int16Array>().map(Self::Int16),
            DataType::Int8 => array.as_any().downcast_ref::<Int8Array>().map(Self::Int8),
            DataType::UInt64 => array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .map(Self::UInt64),
            DataType::UInt32 => array
                .as_any()
                .downcast_ref::<UInt32Array>()
                .map(Self::UInt32),
            DataType::UInt16 => array
                .as_any()
                .downcast_ref::<UInt16Array>()
                .map(Self::UInt16),
            DataType::UInt8 => array.as_any().downcast_ref::<UInt8Array>().map(Self::UInt8),
            _ => None,
        }
    }

    #[inline]
    fn value_at(&self, row: usize) -> Option<f64> {
        match self {
            Self::Float64(arr) => (!arr.is_null(row))
                .then(|| arr.value(row))
                .filter(|v| v.is_finite()),
            Self::Float32(arr) => (!arr.is_null(row))
                .then(|| f64::from(arr.value(row)))
                .filter(|v| v.is_finite()),
            Self::Float16(arr) => (!arr.is_null(row))
                .then(|| arr.value(row).to_f64())
                .filter(|v| v.is_finite()),
            Self::Int64(arr) => (!arr.is_null(row)).then(|| arr.value(row) as f64),
            Self::Int32(arr) => (!arr.is_null(row)).then(|| f64::from(arr.value(row))),
            Self::Int16(arr) => (!arr.is_null(row)).then(|| f64::from(arr.value(row))),
            Self::Int8(arr) => (!arr.is_null(row)).then(|| f64::from(arr.value(row))),
            Self::UInt64(arr) => (!arr.is_null(row)).then(|| arr.value(row) as f64),
            Self::UInt32(arr) => (!arr.is_null(row)).then(|| f64::from(arr.value(row))),
            Self::UInt16(arr) => (!arr.is_null(row)).then(|| f64::from(arr.value(row))),
            Self::UInt8(arr) => (!arr.is_null(row)).then(|| f64::from(arr.value(row))),
        }
    }
}

fn find_numeric_column<'a>(batch: &'a RecordBatch, name: &str) -> Option<NumericColumn<'a>> {
    batch
        .schema_ref()
        .index_of(name)
        .ok()
        .and_then(|idx| NumericColumn::from_array(batch.column(idx).as_ref()))
}

enum TimestampColumn<'a> {
    Second(&'a TimestampSecondArray),
    Millisecond(&'a TimestampMillisecondArray),
    Microsecond(&'a TimestampMicrosecondArray),
    Nanosecond(&'a TimestampNanosecondArray),
    Str(StrColumn<'a>),
    Invalid(&'a dyn Array),
}

impl<'a> TimestampColumn<'a> {
    fn try_from_batch(batch: &'a RecordBatch, name: &str) -> Result<Option<Self>, ApiError> {
        let Ok(idx) = batch.schema_ref().index_of(name) else {
            return Ok(None);
        };
        let array = batch.column(idx).as_ref();
        match array.data_type() {
            DataType::Timestamp(unit, tz) => {
                if let Some(tz) = tz {
                    tz.parse::<Tz>()
                        .map_err(|e| ApiError::execution(e.to_string()))?;
                }
                let col = match unit {
                    TimeUnit::Second => Self::Second(
                        array
                            .as_any()
                            .downcast_ref::<TimestampSecondArray>()
                            .expect("TimestampSecondArray"),
                    ),
                    TimeUnit::Millisecond => Self::Millisecond(
                        array
                            .as_any()
                            .downcast_ref::<TimestampMillisecondArray>()
                            .expect("TimestampMillisecondArray"),
                    ),
                    TimeUnit::Microsecond => Self::Microsecond(
                        array
                            .as_any()
                            .downcast_ref::<TimestampMicrosecondArray>()
                            .expect("TimestampMicrosecondArray"),
                    ),
                    TimeUnit::Nanosecond => Self::Nanosecond(
                        array
                            .as_any()
                            .downcast_ref::<TimestampNanosecondArray>()
                            .expect("TimestampNanosecondArray"),
                    ),
                };
                Ok(Some(col))
            }
            _ => {
                if let Some(str_col) = StrColumn::from_array(array) {
                    Ok(Some(Self::Str(str_col)))
                } else {
                    Ok(Some(Self::Invalid(array)))
                }
            }
        }
    }

    #[inline]
    fn value_at(&self, row: usize) -> Result<i64, ApiError> {
        let missing = || ApiError::execution("missing metric timestamp");
        let invalid = || ApiError::execution("invalid metric timestamp");
        match self {
            Self::Second(arr) => {
                if arr.is_null(row) {
                    return Err(missing());
                }
                DateTime::from_timestamp(arr.value(row), 0)
                    .map(|t| t.timestamp_millis())
                    .ok_or_else(invalid)
            }
            Self::Millisecond(arr) => {
                if arr.is_null(row) {
                    return Err(missing());
                }
                DateTime::from_timestamp_millis(arr.value(row))
                    .map(|t| t.timestamp_millis())
                    .ok_or_else(invalid)
            }
            Self::Microsecond(arr) => {
                if arr.is_null(row) {
                    return Err(missing());
                }
                DateTime::from_timestamp_micros(arr.value(row))
                    .map(|t| t.timestamp_millis())
                    .ok_or_else(invalid)
            }
            Self::Nanosecond(arr) => {
                if arr.is_null(row) {
                    return Err(missing());
                }
                Ok(DateTime::from_timestamp_nanos(arr.value(row)).timestamp_millis())
            }
            Self::Str(col) => sample_timestamp_str(col.value_at(row).ok_or_else(missing)?),
            Self::Invalid(arr) => {
                if arr.is_null(row) {
                    Err(missing())
                } else {
                    Err(invalid())
                }
            }
        }
    }
}

enum LabelColumn<'a> {
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
    Float64(&'a Float64Array),
    Int64(&'a Int64Array),
    UInt64(&'a UInt64Array),
    Int32(&'a Int32Array),
    UInt32(&'a UInt32Array),
    Int16(&'a Int16Array),
    UInt16(&'a UInt16Array),
    Int8(&'a Int8Array),
    UInt8(&'a UInt8Array),
    Boolean(&'a BooleanArray),
    Json(NullableEncoder<'a>),
}

impl<'a> LabelColumn<'a> {
    fn try_new(
        field: &'a FieldRef,
        array: &'a dyn Array,
        options: &'a EncoderOptions,
    ) -> Result<Self, ApiError> {
        Ok(match array.data_type() {
            DataType::Utf8 => Self::Utf8(array.as_any().downcast_ref::<StringArray>().unwrap()),
            DataType::LargeUtf8 => {
                Self::LargeUtf8(array.as_any().downcast_ref::<LargeStringArray>().unwrap())
            }
            DataType::Utf8View => {
                Self::Utf8View(array.as_any().downcast_ref::<StringViewArray>().unwrap())
            }
            DataType::Float64 => {
                Self::Float64(array.as_any().downcast_ref::<Float64Array>().unwrap())
            }
            DataType::Int64 => Self::Int64(array.as_any().downcast_ref::<Int64Array>().unwrap()),
            DataType::UInt64 => Self::UInt64(array.as_any().downcast_ref::<UInt64Array>().unwrap()),
            DataType::Int32 => Self::Int32(array.as_any().downcast_ref::<Int32Array>().unwrap()),
            DataType::UInt32 => Self::UInt32(array.as_any().downcast_ref::<UInt32Array>().unwrap()),
            DataType::Int16 => Self::Int16(array.as_any().downcast_ref::<Int16Array>().unwrap()),
            DataType::UInt16 => Self::UInt16(array.as_any().downcast_ref::<UInt16Array>().unwrap()),
            DataType::Int8 => Self::Int8(array.as_any().downcast_ref::<Int8Array>().unwrap()),
            DataType::UInt8 => Self::UInt8(array.as_any().downcast_ref::<UInt8Array>().unwrap()),
            DataType::Boolean => {
                Self::Boolean(array.as_any().downcast_ref::<BooleanArray>().unwrap())
            }
            _ => Self::Json(
                make_encoder(field, array, options)
                    .map_err(|e| ApiError::execution(e.to_string()))?,
            ),
        })
    }

    #[inline]
    fn value_at(&mut self, row: usize, scratch: &mut Vec<u8>) -> Result<Option<String>, ApiError> {
        match self {
            Self::Utf8(arr) => Ok((!arr.is_null(row))
                .then(|| arr.value(row))
                .filter(|s| !s.is_empty())
                .map(str::to_owned)),
            Self::LargeUtf8(arr) => Ok((!arr.is_null(row))
                .then(|| arr.value(row))
                .filter(|s| !s.is_empty())
                .map(str::to_owned)),
            Self::Utf8View(arr) => Ok((!arr.is_null(row))
                .then(|| arr.value(row))
                .filter(|s| !s.is_empty())
                .map(str::to_owned)),
            Self::Float64(arr) => Ok((!arr.is_null(row))
                .then(|| Number::from_f64(arr.value(row)).map(|n| n.to_string()))
                .flatten()),
            Self::Int64(arr) => Ok((!arr.is_null(row)).then(|| arr.value(row).to_string())),
            Self::UInt64(arr) => Ok((!arr.is_null(row)).then(|| arr.value(row).to_string())),
            Self::Int32(arr) => Ok((!arr.is_null(row)).then(|| arr.value(row).to_string())),
            Self::UInt32(arr) => Ok((!arr.is_null(row)).then(|| arr.value(row).to_string())),
            Self::Int16(arr) => Ok((!arr.is_null(row)).then(|| arr.value(row).to_string())),
            Self::UInt16(arr) => Ok((!arr.is_null(row)).then(|| arr.value(row).to_string())),
            Self::Int8(arr) => Ok((!arr.is_null(row)).then(|| arr.value(row).to_string())),
            Self::UInt8(arr) => Ok((!arr.is_null(row)).then(|| arr.value(row).to_string())),
            Self::Boolean(arr) => Ok((!arr.is_null(row))
                .then(|| if arr.value(row) { "true" } else { "false" }.to_owned())),
            Self::Json(encoder) => {
                if encoder.is_null(row) {
                    return Ok(None);
                }
                scratch.clear();
                encoder.encode(row, scratch);
                let value: Value = serde_json::from_slice(scratch)
                    .map_err(|e| ApiError::execution(e.to_string()))?;
                let label = match value {
                    Value::Null => return Ok(None),
                    Value::String(s) => s,
                    other => other.to_string(),
                };
                Ok((!label.is_empty()).then_some(label))
            }
        }
    }
}

fn collect_label_columns<'a>(
    batch: &'a RecordBatch,
    options: &'a EncoderOptions,
) -> Result<Vec<(&'a str, LabelColumn<'a>)>, ApiError> {
    let schema = batch.schema_ref();
    let mut cols = Vec::with_capacity(schema.fields().len());
    for (field, array) in schema.fields().iter().zip(batch.columns()) {
        if !is_label_field(field.name()) || matches!(field.data_type(), DataType::Null) {
            continue;
        }
        cols.push((
            field.name().as_str(),
            LabelColumn::try_new(field, array.as_ref(), options)?,
        ));
    }
    Ok(cols)
}

fn is_label_field(key: &str) -> bool {
    !OTEL_METRICS_KNOWN_FIELD_LIST.contains(&key)
        && !key.starts_with("exemplars_")
        && !matches!(
            key,
            "p_timestamp"
                | "p_tags"
                | "p_metadata"
                | "p_user_agent"
                | "p_src_ip"
                | "p_format"
                | "p_format_verified"
        )
}

fn metric_labels_at(
    metric_name: &Option<StrColumn<'_>>,
    label_cols: &mut [(&str, LabelColumn<'_>)],
    row: usize,
    scratch: &mut Vec<u8>,
) -> Result<Labels, ApiError> {
    let name = metric_name
        .as_ref()
        .and_then(|col| col.value_at(row))
        .ok_or_else(|| ApiError::execution("missing metric name"))?;
    let mut labels = Labels::new();
    for (key, col) in label_cols {
        if let Some(label) = col.value_at(row, scratch)? {
            // An absent label and an empty label have the same Prometheus identity.
            labels.insert((*key).to_owned(), label);
        }
    }
    labels.insert("__name__".to_owned(), name.to_owned());
    Ok(labels)
}

fn group_rows(
    plan: &QueryPlan,
    grouped: &mut BTreeMap<Labels, Vec<Sample>>,
    batch: &RecordBatch,
) -> Result<(), ApiError> {
    if batch.num_rows() == 0 {
        return Ok(());
    }
    let options = EncoderOptions::default();
    let metric_name = find_str_column(batch, "metric_name");
    let metric_type = find_str_column(batch, "metric_type");
    let aggregation_temporality = find_numeric_column(batch, "aggregation_temporality");
    let data_point_flags = find_numeric_column(batch, "data_point_flags");
    let time_unix_nano = TimestampColumn::try_from_batch(batch, "time_unix_nano")?;
    let data_point_value = find_numeric_column(batch, "data_point_value");
    let mut label_cols = collect_label_columns(batch, &options)?;
    let mut scratch = Vec::new();

    for row in 0..batch.num_rows() {
        let labels = metric_labels_at(&metric_name, &mut label_cols, row, &mut scratch)?;
        if !plan
            .selectors()
            .iter()
            .any(|selector| selector.matches(&labels))
        {
            continue;
        }
        let mt = metric_type
            .as_ref()
            .and_then(|col| col.value_at(row))
            .unwrap_or("");
        if !matches!(mt, "gauge" | "sum") {
            return Err(ApiError::execution(
                "only gauge and cumulative sum metrics are supported; histogram/summary translation is not implemented",
            ));
        }
        if mt == "sum"
            && aggregation_temporality
                .as_ref()
                .and_then(|col| col.value_at(row))
                != Some(2.0)
        {
            return Err(ApiError::execution(
                "sum metrics require cumulative aggregation temporality",
            ));
        }
        if data_point_flags
            .as_ref()
            .and_then(|col| col.value_at(row))
            .unwrap_or(0.0) as u32
            & 1
            != 0
        {
            return Err(ApiError::execution(
                "OTLP no-recorded-value/staleness markers are not supported",
            ));
        }
        let timestamp_ms = time_unix_nano
            .as_ref()
            .ok_or_else(|| ApiError::execution("missing metric timestamp"))?
            .value_at(row)?;
        let value = data_point_value
            .as_ref()
            .and_then(|col| col.value_at(row))
            .ok_or_else(|| ApiError::execution("metric is missing its numeric value"))?;
        grouped.entry(labels).or_default().push(Sample {
            timestamp_ms,
            value,
        });
        if grouped.len() > promql::MAX_SERIES {
            return Err(ApiError::execution("series limit exceeded"));
        }
    }
    Ok(())
}

fn finish_series(grouped: BTreeMap<Labels, Vec<Sample>>) -> Result<Vec<Series>, ApiError> {
    let mut series = Vec::with_capacity(grouped.len());
    for (labels, mut samples) in grouped {
        samples.sort_by_key(|sample| sample.timestamp_ms);
        if samples.windows(2).any(|pair| {
            pair[0].timestamp_ms == pair[1].timestamp_ms
                && pair[0].value.to_bits() != pair[1].value.to_bits()
        }) {
            return Err(ApiError::execution(
                "conflicting samples at the same millisecond in one series",
            ));
        }
        samples.dedup_by_key(|sample| sample.timestamp_ms);
        series.push(Series { labels, samples });
    }
    Ok(series)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saturated_preview_admission_preserves_browser_request_capacity() {
        // Use private pools so parallel HTTP/evaluator tests retain capacity.
        let preview = Arc::new(Semaphore::new(PREVIEW_REQUEST_CAPACITY));
        let browser = Arc::new(Semaphore::new(REQUEST_CAPACITY));
        let permits = (0..PREVIEW_REQUEST_CAPACITY)
            .map(|_| admit_preview(&preview).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            admit_preview(&preview).unwrap_err().message,
            "PromQL preview request queue is full"
        );
        let browser_permits = browser
            .try_acquire_many_owned(REQUEST_CAPACITY as u32)
            .unwrap();
        drop((browser_permits, permits));
    }

    #[test]
    fn preview_evaluation_budget_leaves_interactive_and_alert_capacity() {
        let preview = Arc::new(Semaphore::new(PREVIEW_QUERY_CAPACITY));
        let workers = Arc::new(Semaphore::new(QUERY_CAPACITY));
        let alerts = Arc::new(Semaphore::new(ALERT_CAPACITY));
        let previews = preview
            .clone()
            .try_acquire_many_owned(PREVIEW_QUERY_CAPACITY as u32)
            .unwrap();
        assert!(preview.try_acquire_owned().is_err());
        let preview_workers = workers
            .clone()
            .try_acquire_many_owned(PREVIEW_QUERY_CAPACITY as u32)
            .unwrap();
        let browser_workers = workers
            .try_acquire_many_owned((QUERY_CAPACITY - PREVIEW_QUERY_CAPACITY) as u32)
            .unwrap();
        let alerts = alerts
            .try_acquire_many_owned(ALERT_CAPACITY as u32)
            .unwrap();
        drop((alerts, browser_workers, preview_workers, previews));
    }

    #[test]
    fn ingestion_window_bounds_scan_by_delay() {
        const MIN: i64 = 60_000;
        let year = 365 * 24 * 60 * MIN;
        let now = year + 10 * MIN;
        // A 5m alert window on a year-old dataset scans about 2h, not a year.
        assert_eq!(
            ingestion_window(now - 5 * MIN, now, 0, now, 60),
            (now - 65 * MIN, now + 1000)
        );
        // Historical windows stretch only by the delay on each side.
        assert_eq!(
            ingestion_window(10 * MIN, 20 * MIN, 0, now, 60),
            (0, 80 * MIN + 1)
        );
        assert_eq!(
            ingestion_window(100 * MIN, 120 * MIN, 0, now, 60),
            (40 * MIN, 180 * MIN + 1)
        );
        // Zero keeps the full-lifetime scan.
        assert_eq!(
            ingestion_window(now - 5 * MIN, now, 7, now, 0),
            (7, now + 1000)
        );
        // Windows wholly outside the dataset's lifetime stay non-empty.
        let (start, end) = ingestion_window(MIN, 2 * MIN, year, now, 1);
        assert!(start < end);
        let (start, end) = ingestion_window(now + year, now + year, 0, now, 1);
        assert!(start < end);
    }

    #[test]
    fn sample_scan_ending_now_covers_the_current_minute() {
        use crate::utils::time::TimeRange;
        use chrono::TimeZone;

        const MIN: i64 = 60_000;
        let now = Utc.with_ymd_and_hms(2026, 8, 26, 12, 34, 45).unwrap()
            + chrono::Duration::milliseconds(123);
        let now_ms = now.timestamp_millis();
        let next_minute = Utc.with_ymd_and_hms(2026, 8, 26, 12, 35, 0).unwrap();

        // A query over the last five minutes, as instant, range and alert
        // evaluation issue it: by ingestion time with and without a delay
        // bound, and by sample time.
        for (delay_minutes, partitioned_by_sample) in [(60, false), (0, false), (60, true)] {
            let (start, end) = sample_scan_bounds(
                now_ms - 5 * MIN,
                now_ms,
                0,
                now_ms,
                delay_minutes,
                partitioned_by_sample,
            )
            .unwrap();
            assert_eq!(end, next_minute.to_rfc3339());

            // The query API resolves the scan at once, or after waiting for a
            // slot until the minute has rolled over.
            for waited_ms in [0, 400, 20_000] {
                let range = TimeRange::parse_query_time_at(
                    &start,
                    &end,
                    now + chrono::Duration::milliseconds(waited_ms),
                )
                .unwrap();

                assert_eq!(range.end, next_minute, "{start} to {end}");
                assert!(range.contains(now), "{start} to {end}");
                assert!(range.contains(now - chrono::Duration::minutes(5)));
            }
        }
    }

    #[test]
    fn sample_scan_covers_a_window_that_ends_inside_a_past_minute() {
        use crate::utils::time::TimeRange;
        use chrono::TimeZone;

        let now = Utc.with_ymd_and_hms(2026, 8, 26, 12, 25, 0).unwrap();
        // An instant query at 12:20:30 with a five-minute lookback, on a
        // dataset partitioned by sample time.
        let evaluated = Utc.with_ymd_and_hms(2026, 8, 26, 12, 20, 30).unwrap();
        let from = evaluated - chrono::Duration::minutes(5);

        let (start, end) = sample_scan_bounds(
            from.timestamp_millis(),
            evaluated.timestamp_millis(),
            0,
            now.timestamp_millis(),
            60,
            true,
        )
        .unwrap();
        let range = TimeRange::parse_query_time_at(&start, &end, now).unwrap();

        // Every sample the evaluator may read, up to the evaluation instant.
        assert!(range.contains(from));
        assert!(range.contains(evaluated));
        assert_eq!(
            range.end,
            Utc.with_ymd_and_hms(2026, 8, 26, 12, 21, 0).unwrap()
        );
    }

    #[test]
    fn alert_expression_contract_rejects_scalar_matrix_and_unsupported_work() {
        for query in [
            "up",
            "sum by (host) (up)",
            "rate(requests_total[5m])",
            "vector(1)",
        ] {
            assert!(validate_alert_expression(query).is_ok(), "{query}");
        }
        for query in ["1", "scalar(up)", "up[5m]", "up[32d]", "absent(up)"] {
            assert!(validate_alert_expression(query).is_err(), "{query}");
        }
    }

    #[test]
    fn alert_values_preserve_labels_and_empty_is_not_zero() {
        let plan = QueryPlan::parse("up").unwrap();
        let empty = promql::evaluate(&plan, &[], 1000).unwrap();
        assert!(alert_vector(empty).unwrap().is_empty());
        let labels = BTreeMap::from([("host".to_owned(), "one".to_owned())]);
        for value in [0.0, 12.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let vector = promql::QueryValue::Vector(vec![promql::InstantSample {
                labels: labels.clone(),
                sample: Sample {
                    timestamp_ms: 1000,
                    value,
                },
            }]);
            let result = alert_vector(vector);
            if value.is_finite() {
                assert_eq!(result.unwrap(), vec![(labels.clone(), value)]);
            } else {
                assert!(result.is_err());
            }
        }
    }
    use crate::utils::arrow::record_batches_to_json;
    use actix_web::test::TestRequest;
    use arrow_array::NullArray;
    use serde_json::Map;

    fn batches_to_series(
        plan: &QueryPlan,
        batches: &[RecordBatch],
    ) -> Result<Vec<Series>, ApiError> {
        let mut grouped = BTreeMap::new();
        for batch in batches {
            group_rows(plan, &mut grouped, batch)?;
        }
        finish_series(grouped)
    }

    fn metric_batch(
        metric_name: &str,
        metric_type: &str,
        aggregation_temporality: Option<i64>,
        time: &str,
        value: f64,
    ) -> RecordBatch {
        let mut cols: Vec<(&str, ArrayRef)> = vec![
            (
                "metric_name",
                Arc::new(StringArray::from(vec![metric_name])) as ArrayRef,
            ),
            (
                "metric_type",
                Arc::new(StringArray::from(vec![metric_type])) as ArrayRef,
            ),
            (
                "time_unix_nano",
                Arc::new(StringArray::from(vec![time])) as ArrayRef,
            ),
            (
                "data_point_value",
                Arc::new(Float64Array::from(vec![value])) as ArrayRef,
            ),
            (
                "p_timestamp",
                Arc::new(StringArray::from(vec!["ignored"])) as ArrayRef,
            ),
            ("job", Arc::new(StringArray::from(vec!["test"])) as ArrayRef),
            ("empty", Arc::new(StringArray::from(vec![""])) as ArrayRef),
            (
                "__series_hash_u64",
                Arc::new(UInt64Array::from(vec![123])) as ArrayRef,
            ),
        ];
        if let Some(temp) = aggregation_temporality {
            cols.push((
                "aggregation_temporality",
                Arc::new(Int64Array::from(vec![temp])) as ArrayRef,
            ));
        }
        RecordBatch::try_from_iter(cols).unwrap()
    }

    #[test]
    fn exact_otlp_names_are_pushed_down_without_changing_selector_semantics() {
        for query in ["up", "{__name__=\"up\"}", "{\"up\"}"] {
            assert_eq!(
                exact_metric_filter(&QueryPlan::parse(query).unwrap()),
                " AND \"metric_name\" IN ('up')"
            );
        }
        assert_eq!(
            exact_metric_filter(&QueryPlan::parse("{__name__=\"system.cpu.time\"}").unwrap()),
            " AND \"metric_name\" IN ('system.cpu.time')"
        );
        for query in [
            "{__name__=~\"up|down\"}",
            "up + {job=\"test\"}",
            "vector(1)",
        ] {
            assert!(exact_metric_filter(&QueryPlan::parse(query).unwrap()).is_empty());
        }
        assert_eq!(
            exact_metric_filter(&QueryPlan::parse("up + {__name__=\"down\"}").unwrap()),
            " AND \"metric_name\" IN ('up','down')"
        );
    }

    #[test]
    fn dataset_alias_and_conflicts_are_validated() {
        let req = TestRequest::with_uri("/?stream=metrics").to_http_request();
        let params = parameters(&req, None).unwrap();
        assert_eq!(dataset_from_request(&req, &params).unwrap(), "metrics");
        let conflict = TestRequest::default()
            .insert_header(("x-p-stream", "other"))
            .to_http_request();
        assert!(dataset_from_request(&conflict, &params).is_err());
        assert!(dataset_from_request(&req, &HashMap::new()).is_err());
    }

    #[test]
    fn metadata_selectors_and_label_discovery_are_scoped() {
        let req =
            TestRequest::with_uri("/?stream=metrics&limit=1000&match%5B%5D=up&match%5B%5D=down")
                .to_http_request();
        let (params, selectors) = metadata_parameters(&req).unwrap();
        assert_eq!(params["limit"], "1000");
        assert_eq!(selectors.len(), 2);
        let gauge = metric_batch("up", "gauge", None, "2026-01-01T00:00:00Z", 1.0);
        let histogram = metric_batch("hidden", "histogram", None, "2026-01-01T00:00:00Z", 1.0);
        let names =
            discover_labels(&[gauge.clone(), histogram], &selectors, Some("__name__")).unwrap();
        assert_eq!(names, BTreeSet::from(["up".to_owned()]));
        let labels = discover_labels(std::slice::from_ref(&gauge), &[], None).unwrap();
        assert_eq!(
            labels,
            BTreeSet::from(["__name__".to_owned(), "job".to_owned()])
        );
        let excluded = QueryPlan::parse("up{job=\"other\"}").unwrap();
        assert!(
            discover_labels(&[gauge], &[excluded], Some("job"))
                .unwrap()
                .is_empty()
        );
        for uri in ["/?match%5B%5D=sum(up)", "/?limit=1&limit=2", "/?unknown=1"] {
            assert!(metadata_parameters(&TestRequest::with_uri(uri).to_http_request()).is_err());
        }
    }

    #[test]
    fn times_are_validated_and_millisecond_precision() {
        assert_eq!(timestamp_ms("1.234").unwrap(), 1234);
        assert_eq!(timestamp_ms("1970-01-01T00:00:01.234Z").unwrap(), 1234);
        for invalid in ["NaN", "inf", "-1", "1e30", "tomorrow"] {
            assert!(timestamp_ms(invalid).is_err());
        }
        assert_eq!(duration_ms("1m30s").unwrap(), 90_000);
        for invalid in ["0", "-1", "NaN", "0.0001", "32d"] {
            assert!(duration_ms(invalid).is_err());
        }
    }

    #[test]
    fn form_and_query_duplicates_are_rejected() {
        let req = TestRequest::with_uri("/?query=up")
            .insert_header(("content-type", "application/x-www-form-urlencoded"))
            .to_http_request();
        assert!(parameters(&req, Some(b"query=down")).is_err());
        assert_eq!(parameters(&req, Some(b"time=1")).unwrap()["time"], "1");
    }

    #[test]
    fn series_identity_timestamps_and_duplicate_conflicts() {
        let plan = QueryPlan::parse("up").unwrap();
        let batches = vec![
            metric_batch("up", "gauge", None, "2026-01-01T00:00:00.123Z", 1.0),
            metric_batch("up", "gauge", None, "2026-01-01T00:00:00.123", 1.0),
        ];
        let series = batches_to_series(&plan, &batches).unwrap();
        assert_eq!(series.len(), 1);
        assert_eq!(series[0].samples.len(), 1);
        assert_eq!(series[0].labels.len(), 2);
        assert!(
            batches_to_series(
                &plan,
                &[
                    metric_batch("up", "gauge", None, "2026-01-01T00:00:00Z", 1.0),
                    metric_batch("up", "gauge", None, "2026-01-01T00:00:00Z", 2.0),
                ]
            )
            .is_err()
        );
    }

    #[test]
    fn unsupported_metric_types_are_not_silently_skipped() {
        let plan = QueryPlan::parse("up").unwrap();
        let histogram = metric_batch("up", "histogram", None, "2026-01-01T00:00:00Z", 1.0);
        assert!(batches_to_series(&plan, &[histogram]).is_err());
        let delta = metric_batch("up", "sum", Some(1), "2026-01-01T00:00:00Z", 1.0);
        assert!(batches_to_series(&plan, &[delta]).is_err());
    }

    fn legacy_metric_labels(row: &Map<String, Value>) -> Labels {
        let name = row.get("metric_name").and_then(Value::as_str).unwrap();
        let mut labels = Labels::new();
        for (key, value) in row {
            if !is_label_field(key) || value.is_null() {
                continue;
            }
            let label = match value {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            if !label.is_empty() {
                labels.insert(key.clone(), label);
            }
        }
        labels.insert("__name__".to_owned(), name.to_owned());
        labels
    }

    #[test]
    fn direct_arrow_promql_matches_legacy_label_stringification_and_timestamps() {
        let batch = RecordBatch::try_from_iter(vec![
            (
                "metric_name",
                Arc::new(StringViewArray::from(vec![
                    "http_requests",
                    "http_requests",
                ])) as ArrayRef,
            ),
            (
                "metric_type",
                Arc::new(LargeStringArray::from(vec!["sum", "gauge"])) as ArrayRef,
            ),
            (
                "aggregation_temporality",
                Arc::new(Int64Array::from(vec![Some(2), None])) as ArrayRef,
            ),
            (
                "time_unix_nano",
                Arc::new(TimestampNanosecondArray::from(vec![
                    1_767_225_600_123_000_000,
                    1_767_225_660_456_000_000,
                ])) as ArrayRef,
            ),
            (
                "data_point_value",
                Arc::new(Float64Array::from(vec![10.5, 20.0])) as ArrayRef,
            ),
            (
                "lbl_utf8",
                Arc::new(StringArray::from(vec![Some("api"), Some("")])) as ArrayRef,
            ),
            (
                "lbl_large",
                Arc::new(LargeStringArray::from(vec![Some("us-east"), None])) as ArrayRef,
            ),
            (
                "lbl_view",
                Arc::new(StringViewArray::from(vec![
                    Some("long-string-for-view-column"),
                    Some("short"),
                ])) as ArrayRef,
            ),
            (
                "lbl_f64",
                Arc::new(Float64Array::from(vec![Some(1.0), Some(f64::NAN)])) as ArrayRef,
            ),
            (
                "lbl_neg_zero",
                Arc::new(Float64Array::from(vec![Some(-0.0), Some(2.5)])) as ArrayRef,
            ),
            (
                "lbl_i64",
                Arc::new(Int64Array::from(vec![Some(-42), None])) as ArrayRef,
            ),
            (
                "lbl_u64",
                Arc::new(UInt64Array::from(vec![Some(9001), Some(0)])) as ArrayRef,
            ),
            (
                "lbl_bool",
                Arc::new(BooleanArray::from(vec![Some(true), Some(false)])) as ArrayRef,
            ),
            ("lbl_null", Arc::new(NullArray::new(2)) as ArrayRef),
            (
                "lbl_ts",
                Arc::new(TimestampMillisecondArray::from(vec![
                    Some(1_767_225_600_000),
                    None,
                ])) as ArrayRef,
            ),
        ])
        .unwrap();

        let json_rows = record_batches_to_json(std::slice::from_ref(&batch)).unwrap();
        let expected_labels: Vec<Labels> = json_rows.iter().map(legacy_metric_labels).collect();

        let plan = QueryPlan::parse("http_requests").unwrap();
        let series = batches_to_series(&plan, std::slice::from_ref(&batch)).unwrap();
        let actual_labels: Vec<Labels> = series.iter().map(|s| s.labels.clone()).collect();
        let mut sorted_expected = expected_labels.clone();
        sorted_expected.sort();
        assert_eq!(actual_labels, sorted_expected);

        // Verify Float64 label formatting specifically matches serde_json Value::to_string()
        assert_eq!(
            expected_labels[0].get("lbl_f64").map(String::as_str),
            Some("1.0")
        );
        assert_eq!(
            expected_labels[0].get("lbl_neg_zero").map(String::as_str),
            Some("-0.0")
        );
        assert!(!expected_labels[1].contains_key("lbl_f64"));

        // Verify timestamps in milliseconds
        let mut by_labels: BTreeMap<Labels, Vec<Sample>> = BTreeMap::new();
        for s in series {
            by_labels.insert(s.labels, s.samples);
        }
        assert_eq!(
            by_labels[&expected_labels[0]][0].timestamp_ms,
            1_767_225_600_123
        );
        assert_eq!(
            by_labels[&expected_labels[1]][0].timestamp_ms,
            1_767_225_660_456
        );

        // Verify discover_labels agrees with legacy labels
        let expected_keys: BTreeSet<String> = expected_labels
            .iter()
            .flat_map(|l| l.keys().cloned())
            .collect();
        assert_eq!(
            discover_labels(std::slice::from_ref(&batch), &[], None).unwrap(),
            expected_keys
        );
        let expected_u64_vals: BTreeSet<String> = expected_labels
            .iter()
            .filter_map(|l| l.get("lbl_u64").cloned())
            .collect();
        assert_eq!(
            discover_labels(&[batch], &[], Some("lbl_u64")).unwrap(),
            expected_u64_vals
        );
    }

    #[test]
    fn projection_keeps_labels_and_requested_columns_only() {
        use arrow_schema::{DataType, Field, Schema};
        let schema = Schema::new(
            [
                "metric_name",
                "metric_description",
                "exemplars",
                "data_point_bucket_counts",
                "p_timestamp",
                "job",
                "data_point_value",
            ]
            .map(|name| Field::new(name, DataType::Utf8, true))
            .to_vec(),
        );
        assert_eq!(
            label_projection(&schema, &["metric_name", "data_point_value", "absent"]),
            "\"metric_name\", \"job\", \"data_point_value\""
        );
    }

    #[test]
    fn sql_literals_and_identifiers_are_escaped() {
        assert_eq!(sql_string("it's"), "'it''s'");
        assert_eq!(sql_ident("a\"b"), "\"a\"\"b\"");
    }

    #[test]
    fn admit_batches_compacts_sliced_view_arrays_and_rejects_oversized_inputs() {
        const TEST_LIMIT: usize = 64 * 1024; // 64 KiB for fast, deterministic unit tests

        // 1. Multiple selective slices from a single large StringViewArray backing buffer.
        let large_values: Vec<String> = (0..1024)
            .map(|i| format!("long-label-value-{i:04}-{}", "x".repeat(64)))
            .collect();
        let big_view = Arc::new(StringViewArray::from(large_values)) as ArrayRef;
        let big_batch = RecordBatch::try_from_iter(vec![("label", big_view)]).unwrap();
        let shared_slices: Vec<RecordBatch> = (0..20).map(|i| big_batch.slice(i * 10, 2)).collect();
        let raw_shared: usize = shared_slices
            .iter()
            .map(RecordBatch::get_array_memory_size)
            .sum();
        assert!(
            raw_shared > TEST_LIMIT,
            "fixture raw size {raw_shared} must exceed test limit {TEST_LIMIT}"
        );
        let admitted = admit_batches(shared_slices, 1000, TEST_LIMIT).unwrap();
        assert_eq!(admitted.len(), 20);
        let compacted_bytes: usize = admitted
            .iter()
            .map(RecordBatch::get_array_memory_size)
            .sum();
        assert!(
            compacted_bytes <= TEST_LIMIT,
            "compacted size {compacted_bytes} should be under {TEST_LIMIT}"
        );
        let first_col = admitted[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(
            first_col.value(0),
            format!("long-label-value-0000-{}", "x".repeat(64))
        );

        // 2. Selective slices from distinct large StringViewArray buffers (simulating
        //    many Parquet row groups where each retains a full backing buffer).
        let distinct_slices: Vec<RecordBatch> = (0..8)
            .map(|g| {
                let vals: Vec<String> = (0..256)
                    .map(|i| format!("group-{g:02}-row-{i:03}-{}", "y".repeat(64)))
                    .collect();
                let batch = RecordBatch::try_from_iter(vec![(
                    "label",
                    Arc::new(StringViewArray::from(vals)) as ArrayRef,
                )])
                .unwrap();
                batch.slice(0, 2)
            })
            .collect();
        let raw_distinct: usize = distinct_slices
            .iter()
            .map(RecordBatch::get_array_memory_size)
            .sum();
        assert!(raw_distinct > TEST_LIMIT);
        let admitted_distinct = admit_batches(distinct_slices, 1000, TEST_LIMIT).unwrap();
        assert_eq!(admitted_distinct.len(), 8);
        assert!(
            admitted_distinct
                .iter()
                .map(RecordBatch::get_array_memory_size)
                .sum::<usize>()
                <= TEST_LIMIT
        );

        // 3. Inline-only sliced StringViewArray with a bloated views buffer.
        let inline_vals: Vec<&str> = vec!["short"; 4096];
        let inline_batch = RecordBatch::try_from_iter(vec![(
            "tag",
            Arc::new(StringViewArray::from(inline_vals)) as ArrayRef,
        )])
        .unwrap();
        let inline_slices: Vec<RecordBatch> =
            (0..10).map(|i| inline_batch.slice(i * 10, 2)).collect();
        assert!(
            inline_slices
                .iter()
                .map(RecordBatch::get_array_memory_size)
                .sum::<usize>()
                > TEST_LIMIT
        );
        let admitted_inline = admit_batches(inline_slices, 1000, TEST_LIMIT).unwrap();
        assert!(
            admitted_inline
                .iter()
                .map(RecordBatch::get_array_memory_size)
                .sum::<usize>()
                <= TEST_LIMIT
        );

        // 4. Non-bloated slices sharing one backing buffer (each slice uses >50% of
        //    a buffer smaller than the limit, so raw sum exceeds limit while unique
        //    physical & logical bytes stay within the limit).
        let medium_vals: Vec<String> = (0..200)
            .map(|i| format!("med-{i:03}-{}", "m".repeat(120)))
            .collect();
        let medium_batch = RecordBatch::try_from_iter(vec![(
            "label",
            Arc::new(StringViewArray::from(medium_vals)) as ArrayRef,
        )])
        .unwrap();
        // Two overlapping halves that together stay <= TEST_LIMIT logically (~48 KiB)
        // and share one ~28 KiB physical backing buffer, while raw sum exceeds TEST_LIMIT.
        let half_a = medium_batch.slice(0, 120);
        let half_b = medium_batch.slice(80, 120);
        let medium_limit = medium_batch.get_array_memory_size() + 24 * 1024;
        assert!(half_a.get_array_memory_size() + half_b.get_array_memory_size() > medium_limit);
        assert!(admit_batches(vec![half_a, half_b], 1000, medium_limit).is_ok());

        // 5. Sliced BinaryViewArray also compacts cleanly.
        let bin_vals: Vec<Vec<u8>> = (0..512).map(|_| vec![0xab; 128]).collect();
        let bin_refs: Vec<&[u8]> = bin_vals.iter().map(Vec::as_slice).collect();
        let bin_batch = RecordBatch::try_from_iter(vec![(
            "payload",
            Arc::new(BinaryViewArray::from(bin_refs)) as ArrayRef,
        )])
        .unwrap();
        let bin_slices: Vec<RecordBatch> = (0..4).map(|i| bin_batch.slice(i * 4, 2)).collect();
        assert!(
            bin_slices
                .iter()
                .map(RecordBatch::get_array_memory_size)
                .sum::<usize>()
                > TEST_LIMIT
        );
        assert!(admit_batches(bin_slices, 1000, TEST_LIMIT).is_ok());

        // 6. Genuinely oversized StringViewArray is still rejected.
        let oversized_vals: Vec<String> = (0..1024)
            .map(|i| format!("big-{i:04}-{}", "z".repeat(128)))
            .collect();
        let oversized_batch = RecordBatch::try_from_iter(vec![(
            "label",
            Arc::new(StringViewArray::from(oversized_vals)) as ArrayRef,
        )])
        .unwrap();
        let err = admit_batches(vec![oversized_batch], 10_000, TEST_LIMIT).unwrap_err();
        assert_eq!(err.message, "input data exceeds 64 MiB; narrow the query");

        // 7. Duplicate-view amplification (many slices referencing the same buffer
        //    so logical bytes exceed the limit) is still rejected.
        let repeated_slices: Vec<RecordBatch> = (0..8).map(|_| medium_batch.clone()).collect();
        let err = admit_batches(repeated_slices, 10_000, TEST_LIMIT).unwrap_err();
        assert_eq!(err.message, "input data exceeds 64 MiB; narrow the query");
    }
}

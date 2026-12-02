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

use crate::event::error::EventError;
use crate::handlers::http::fetch_schema;
use crate::metastore::MetastoreError;
use crate::option::Mode;
use crate::rbac::map::SessionKey;
use actix_web::http::StatusCode;
use actix_web::http::header::ContentType;
use actix_web::web::{self, Json};
use actix_web::{Either, FromRequest, HttpRequest, HttpResponse, Responder};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use arrow_array::{
    Array, BooleanArray, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, UInt8Array, UInt16Array,
    UInt32Array, UInt64Array,
};
use arrow_json::writer::{EncoderOptions, NullableEncoder, make_encoder};
use arrow_schema::DataType;
use bytes::Bytes;
use chrono::Utc;
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionState;
use datafusion::sql::sqlparser::parser::ParserError;
use futures::stream::once;
use futures::{Stream, StreamExt, future};
use futures_util::Future;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value, json};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;
use tokio::task::JoinSet;
use tracing::{error, info, warn};

use crate::event::{DEFAULT_TIMESTAMP_KEY, commit_schema};
use crate::metrics::{QUERY_EXECUTE_TIME, increment_query_calls_by_date};
use crate::parseable::{DEFAULT_TENANT, PARSEABLE, StreamNotFound};
use crate::query::error::ExecuteError;
use crate::query::{
    CountsRecord, CountsRequest, QUERY_SESSION, Query as LogicalQuery, ReadOnlySql, execute,
};
use crate::rbac::Users;
use crate::response::QueryResponse;
use crate::storage::ObjectStorageError;
use crate::utils::actix::extract_session_key_from_req;
use crate::utils::header_parsing::{HeaderBuildError, ParseHeaderError};
use crate::utils::time::{TimeParseError, TimeRange, parse_time_expression};
use crate::utils::{get_tenant_id_from_request, user_auth_for_datasets};

pub const TIME_ELAPSED_HEADER: &str = "p-time-elapsed";

/// Maximum number of bins accepted by the manifest-based counts path.
const MAX_COUNTS_BINS: u64 = 10_000;

/// Mirrors the default bin sizing used by `CountsRequest::get_bounds` when
/// `numBins` is omitted.
fn default_counts_bins(total_minutes: u64) -> u64 {
    if total_minutes <= 60 * 5 {
        // till 5 hours, 1 bin = 1 min
        total_minutes
    } else if total_minutes <= 60 * 24 {
        // till 1 day, 1 bin = 5 min
        total_minutes.div_ceil(5)
    } else if total_minutes <= 60 * 24 * 10 {
        // till 10 days, 1 bin = 1 hour
        total_minutes.div_ceil(60)
    } else {
        // > 10 days, 1 bin = 1 day
        total_minutes.div_ceil(1440)
    }
}

/// Returns an explicit bin count only when the server-derived default would
/// fall outside the accepted range. In-range defaults are left to
/// `get_bounds` so existing bin layouts are unchanged; out-of-range defaults
/// are clamped so callers that omit `numBins` are never rejected for it.
fn clamped_default_counts_bins(total_minutes: u64) -> Option<u64> {
    let num_bins = default_counts_bins(total_minutes);
    (!(1..=MAX_COUNTS_BINS).contains(&num_bins)).then(|| num_bins.clamp(1, MAX_COUNTS_BINS))
}

/// Computes a clamped default bin count for a counts request that omitted
/// `numBins`. Unparseable or inverted ranges are left untouched so the
/// existing error handling in `get_bin_density` still applies.
fn clamped_default_counts_bins_for_range(start_time: &str, end_time: &str) -> Option<u64> {
    let time_range = TimeRange::parse_human_time(start_time, end_time).ok()?;
    let total_minutes = time_range
        .end
        .signed_duration_since(time_range.start)
        .num_minutes();
    if total_minutes < 0 {
        return None;
    }
    clamped_default_counts_bins(total_minutes as u64)
}

/// Query Request through http endpoint.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct Query {
    pub query: String,
    pub start_time: String,
    pub end_time: String,
    #[serde(default)]
    pub send_null: bool,
    #[serde(skip)]
    pub fields: bool,
    #[serde(skip)]
    pub streaming: bool,
    #[serde(skip)]
    pub filter_tags: Option<Vec<String>>,
}

/// A function to execute the query and fetch QueryResponse
/// This won't look in the cache
/// TODO: Improve this function and make this a part of the query API
pub async fn get_records_and_fields(
    query_request: &Query,
    creds: &SessionKey,
    tenant_id: &Option<String>,
) -> Result<(Option<Vec<RecordBatch>>, Option<Vec<String>>), QueryError> {
    let time_range =
        TimeRange::parse_query_time(&query_request.start_time, &query_request.end_time)?;
    // Parsed once: the statement that passes the read-only policy is the one
    // whose tables are authorized and the one that is planned.
    let sql = ReadOnlySql::parse(&query_request.query)?;
    let tables = sql.stream_names_for_tenant(tenant_id)?;

    // The grant is checked before any stream is loaded, refreshed or planned,
    // so a caller without access cannot make this node load a dataset.
    let permissions = Users.get_permissions(creds);
    user_auth_for_datasets(&permissions, &tables, tenant_id).await?;

    // check or load streams in memory
    create_streams_for_distributed(tables.clone(), tenant_id).await?;

    // The planner session is taken only once the statement is known to be
    // a read the caller may run.
    let mut session_state = QUERY_SESSION.get_ctx().state();
    session_state
        .config_mut()
        .options_mut()
        .catalog
        .default_schema = tenant_id.as_deref().unwrap_or("public").to_owned();

    let query: LogicalQuery = into_query(query_request, sql, &session_state, time_range).await?;

    let (records, fields) = execute(query, false, tenant_id).await?;

    let records = match records {
        Either::Left(vec_rb) => vec_rb,
        Either::Right(_) => {
            return Err(QueryError::CustomError("Reject streaming response".into()));
        }
    };

    Ok((Some(records), Some(fields)))
}

/// Executes a query after the caller has already loaded and authorized the streams.
///
/// This keeps structured APIs that fan out into multiple internal SQL queries from repeating
/// distributed stream loading and RBAC checks for every generated query.
pub async fn get_records_and_fields_for_authorized_query(
    query_request: &Query,
    authorized_tables: &[String],
    tenant_id: &Option<String>,
) -> Result<(Option<Vec<RecordBatch>>, Option<Vec<String>>), QueryError> {
    let time_range =
        TimeRange::parse_query_time(&query_request.start_time, &query_request.end_time)?;
    let sql = ReadOnlySql::parse(&query_request.query)?;
    let tables = sql.stream_names_for_tenant(tenant_id)?;
    if tables
        .iter()
        .any(|table| !authorized_tables.contains(table))
    {
        return Err(QueryError::Unauthorized);
    }

    // The planner session is taken only once the statement is known to be
    // a read the caller may run.
    let mut session_state = QUERY_SESSION.get_ctx().state();
    session_state
        .config_mut()
        .options_mut()
        .catalog
        .default_schema = tenant_id.as_deref().unwrap_or("public").to_owned();

    let query: LogicalQuery = into_query(query_request, sql, &session_state, time_range).await?;
    let (records, fields) = execute(query, false, tenant_id).await?;

    let records = match records {
        Either::Left(vec_rb) => vec_rb,
        Either::Right(_) => {
            return Err(QueryError::CustomError("Reject streaming response".into()));
        }
    };

    Ok((Some(records), Some(fields)))
}

pub async fn query(req: HttpRequest, query_request: Query) -> Result<HttpResponse, QueryError> {
    let tenant_id = get_tenant_id_from_request(&req)?;
    let creds = extract_session_key_from_req(&req)?;
    query_internal(query_request, &creds, &tenant_id).await
}

/// Shared query implementation for HTTP handlers and in-process callers.
pub async fn query_internal(
    query_request: Query,
    creds: &SessionKey,
    tenant_id: &Option<String>,
) -> Result<HttpResponse, QueryError> {
    let time_range =
        TimeRange::parse_query_time(&query_request.start_time, &query_request.end_time)?;
    // Parsed once: the statement that passes the read-only policy is the one
    // whose tables are authorized and the one that is planned.
    let sql = ReadOnlySql::parse(&query_request.query)?;
    let tables = sql.stream_names_for_tenant(tenant_id)?;

    // The grant is checked before any stream is loaded, refreshed or planned,
    // so a caller without access cannot make this node load a dataset.
    let permissions = Users.get_permissions(creds);
    user_auth_for_datasets(&permissions, &tables, tenant_id).await?;

    // check or load streams in memory
    create_streams_for_distributed(tables.clone(), tenant_id).await?;
    // The planner session is taken only once the statement is known to be
    // a read the caller may run.
    let mut session_state = QUERY_SESSION.get_ctx().state();
    session_state
        .config_mut()
        .options_mut()
        .catalog
        .default_schema = tenant_id.as_deref().unwrap_or("public").to_owned();

    let query: LogicalQuery = into_query(&query_request, sql, &session_state, time_range).await?;
    let time = Instant::now();

    // Track billing metrics for query calls
    let current_date = chrono::Utc::now().date_naive().to_string();
    increment_query_calls_by_date(
        &current_date,
        tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
    );

    // if the query is `select count(*) from <dataset>` over a range that is
    // wholly published, we use the `get_bin_density` method to get the count of
    // records from the manifests instead of executing the query using datafusion.
    // A range that can still have rows in staging is executed, so that the
    // count agrees with the rows a `select *` over the same range returns.
    if let Some(column_name) = query.manifest_count_column() {
        let table = tables
            .first()
            .ok_or_else(|| QueryError::MalformedQuery("No table name found in query"))?;
        return handle_count_query(
            &query_request,
            &query.time_range,
            table,
            column_name,
            time,
            tenant_id,
        )
        .await;
    }

    // if the query request has streaming = false (default)
    // we use datafusion's `execute` method to get the records
    if !query_request.streaming {
        return handle_non_streaming_query(query, tables, &query_request, time, tenant_id).await;
    }

    // if the query request has streaming = true
    // we use datafusion's `execute_stream` method to get the records
    handle_streaming_query(query, tables, &query_request, time, tenant_id).await
}

/// Handles count queries (e.g., `SELECT COUNT(*) FROM <dataset-name>`)
///
/// Instead of executing the query through DataFusion, this function uses the
/// `CountsRequest::get_bin_density` method to quickly retrieve the count of records
/// in the specified dataset and time range. It reads manifests only, so the
/// caller uses it only for ranges that cannot have rows in staging
/// (`Query::manifest_count_column`).
///
/// # Arguments
/// - `query_request`: The original query request from the client.
/// - `time_range`: The range the query resolved to, which is the range counted.
/// - `table_name`: The name of the table/dataset to count records in.
/// - `column_name`: The column being counted (usually `*`).
/// - `time`: The timer for measuring query execution time.
///
/// # Returns
/// - `HttpResponse` with the count result as JSON, including fields if requested.
async fn handle_count_query(
    query_request: &Query,
    time_range: &TimeRange,
    table_name: &str,
    column_name: &str,
    time: Instant,
    tenant_id: &Option<String>,
) -> Result<HttpResponse, QueryError> {
    let counts_req = CountsRequest {
        stream: table_name.to_string(),
        start_time: time_range.start.to_rfc3339(),
        end_time: time_range.end.to_rfc3339(),
        num_bins: Some(1),
        conditions: None,
    };
    let count_records = counts_req.get_bin_density(tenant_id).await?;
    let count = count_records[0].count;
    let response = if query_request.fields {
        json!({
            "fields": [column_name],
            "records": [json!({column_name: count})]
        })
    } else {
        serde_json::Value::Array(vec![json!({column_name: count})])
    };

    let total_time = format!("{:?}", time.elapsed());
    let time = time.elapsed().as_secs_f64();

    QUERY_EXECUTE_TIME
        .with_label_values(&[table_name, tenant_id.as_deref().unwrap_or(DEFAULT_TENANT)])
        .observe(time);

    Ok(HttpResponse::Ok()
        .insert_header((TIME_ELAPSED_HEADER, total_time.as_str()))
        .json(response))
}

/// The dataset a query's execution time is recorded under: the first table it
/// reads. A read that names no table (`SELECT 1`, `VALUES (1)`) is served like
/// any other and recorded under an empty name, which no dataset can have.
fn metrics_table_label(tables: &[String]) -> String {
    tables.first().cloned().unwrap_or_default()
}

/// Handles standard (non-streaming) queries, returning all results in a single JSON response.
///
/// Executes the logical query using DataFusion's batch execution, collects all results,
/// and serializes them into a single JSON object. The response includes the records,
/// field names, and other metadata as specified in the query request.
///
/// # Arguments
/// - `query`: The logical query to execute.
/// - `table_name`: The name of the table/dataset being queried.
/// - `query_request`: The original query request from the client.
/// - `time`: The timer for measuring query execution time.
///
/// # Returns
/// - `HttpResponse` with the full query result as a JSON object.
async fn handle_non_streaming_query(
    query: LogicalQuery,
    table_name: Vec<String>,
    query_request: &Query,
    time: Instant,
    tenant_id: &Option<String>,
) -> Result<HttpResponse, QueryError> {
    let first_table_name = metrics_table_label(&table_name);
    let (records, fields) = execute(query, query_request.streaming, tenant_id).await?;
    let records = match records {
        Either::Left(rbs) => rbs,
        Either::Right(_) => {
            return Err(QueryError::MalformedQuery(
                "Expected batch results, got stream",
            ));
        }
    };
    let total_time = format!("{:?}", time.elapsed());
    let time = time.elapsed().as_secs_f64();

    QUERY_EXECUTE_TIME
        .with_label_values(&[
            &first_table_name,
            tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
        ])
        .observe(time);
    info!("Returning query results");
    let response = QueryResponse {
        records,
        fields,
        fill_null: query_request.send_null,
        with_fields: query_request.fields,
    }
    .to_json_bytes()?;
    Ok(HttpResponse::Ok()
        .insert_header((TIME_ELAPSED_HEADER, total_time.as_str()))
        .content_type(ContentType::json())
        .body(response))
}

/// Handles streaming queries, returning results as newline-delimited JSON (NDJSON).
///
/// Executes the logical query using DataFusion's streaming execution. If the `fields`
/// flag is set, the first chunk of the response contains the field names as a JSON object.
/// Each subsequent chunk contains a record batch as a JSON object, separated by newlines.
/// This allows clients to start processing results before the entire query completes.
///
/// # Arguments
/// - `query`: The logical query to execute.
/// - `table_name`: The name of the table/dataset being queried.
/// - `query_request`: The original query request from the client.
/// - `time`: The timer for measuring query execution time.
///
/// # Returns
/// - `HttpResponse` streaming the query results as NDJSON, optionally prefixed with the fields array.
async fn handle_streaming_query(
    query: LogicalQuery,
    table_name: Vec<String>,
    query_request: &Query,
    time: Instant,
    tenant_id: &Option<String>,
) -> Result<HttpResponse, QueryError> {
    let first_table_name = metrics_table_label(&table_name);
    let (records_stream, fields) = execute(query, query_request.streaming, tenant_id).await?;
    let records_stream = match records_stream {
        Either::Left(_) => {
            return Err(QueryError::MalformedQuery(
                "Expected stream results, got batch",
            ));
        }
        Either::Right(stream) => stream,
    };
    let total_time = format!("{:?}", time.elapsed());
    let time = time.elapsed().as_secs_f64();
    QUERY_EXECUTE_TIME
        .with_label_values(&[
            &first_table_name,
            tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
        ])
        .observe(time);

    let send_null = query_request.send_null;
    let with_fields = query_request.fields;

    let stream = if with_fields {
        // send the fields json as an initial chunk
        let fields_json = serde_json::json!({
            "fields": fields
        })
        .to_string();

        // stream the records without fields
        let mut batch_processor = create_batch_processor(send_null);
        let records_stream = records_stream.map(move |batch_result| {
            let batch_result = batch_result.map_err(QueryError::from);
            batch_processor(batch_result)
        });

        // Combine the initial fields chunk with the records stream
        let fields_chunk = once(future::ok::<_, actix_web::Error>(Bytes::from(format!(
            "{fields_json}\n"
        ))));
        Box::pin(fields_chunk.chain(records_stream))
            as Pin<Box<dyn Stream<Item = Result<Bytes, actix_web::Error>>>>
    } else {
        let mut batch_processor = create_batch_processor(send_null);
        let stream = records_stream
            .map(move |batch_result| batch_processor(batch_result.map_err(QueryError::from)));
        Box::pin(stream) as Pin<Box<dyn Stream<Item = Result<Bytes, actix_web::Error>>>>
    };

    Ok(HttpResponse::Ok()
        .content_type("application/x-ndjson")
        .insert_header((TIME_ELAPSED_HEADER, total_time.as_str()))
        .streaming(stream))
}

fn create_batch_processor(
    send_null: bool,
) -> impl FnMut(Result<RecordBatch, QueryError>) -> Result<Bytes, actix_web::Error> {
    move |batch_result| match batch_result {
        Ok(batch) => {
            let response = QueryResponse {
                records: vec![batch],
                fields: Vec::new(),
                fill_null: send_null,
                with_fields: false,
            }
            .to_json_bytes()
            .map_err(|e| {
                error!("Failed to parse record batch into JSON: {}", e);
                actix_web::error::ErrorInternalServerError(e)
            })?;
            let mut response = response;
            response.push(b'\n');
            Ok(Bytes::from(response))
        }
        Err(e) => Err(actix_web::error::ErrorInternalServerError(e)),
    }
}

pub async fn get_counts(
    req: HttpRequest,
    counts_request: Json<CountsRequest>,
) -> Result<impl Responder, QueryError> {
    let mut body = counts_request.into_inner();
    if body.conditions.is_some() {
        // The SQL/grouped counts path derives its bin interval from the time
        // range and never reads numBins, so values it ignores are not rejected.
        body.num_bins = None;
    } else {
        body.validate_num_bins()?;
    }

    let creds = extract_session_key_from_req(&req)?;
    let permissions = Users.get_permissions(&creds);
    let tenant_id = get_tenant_id_from_request(&req)?;
    // does user have access to table?
    user_auth_for_datasets(&permissions, std::slice::from_ref(&body.stream), &tenant_id).await?;
    // Track billing metrics for query calls
    let current_date = chrono::Utc::now().date_naive().to_string();
    increment_query_calls_by_date(
        &current_date,
        tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
    );
    // if the user has given a sql query (counts call with filters applied), then use this flow
    // this could include filters or group by
    if body.conditions.is_some() {
        let group_by_cols: Vec<String> = body
            .conditions
            .as_ref()
            .and_then(|c| c.group_by.as_ref())
            .cloned()
            .unwrap_or_default();
        let has_groups = !group_by_cols.is_empty();

        let time_partition = PARSEABLE
            .get_stream(&body.stream, &tenant_id)?
            .get_time_partition()
            .unwrap_or_else(|| DEFAULT_TIMESTAMP_KEY.into());

        let sql = body.get_df_sql(time_partition).await?;

        let query_request = Query {
            query: sql,
            start_time: body.start_time,
            end_time: body.end_time,
            send_null: true,
            fields: true,
            streaming: false,
            filter_tags: None,
        };

        let creds = extract_session_key_from_req(&req)?;

        let (records, _) = get_records_and_fields(&query_request, &creds, &tenant_id).await?;

        if let Some(records) = records {
            let counts = counts_records_from_batches(&records, &group_by_cols)?;

            let mut fields = Vec::with_capacity(3 + group_by_cols.len());
            fields.push("start_time".to_owned());
            fields.push("end_time".to_owned());
            fields.push("count".to_owned());
            if has_groups {
                fields.extend(group_by_cols);
            }

            return Ok(web::Json(CountsApiResponse {
                fields,
                records: counts,
            }));
        } else {
            return Err(QueryError::CustomError(
                "No data returned for counts SQL".into(),
            ));
        }
    }

    if body.num_bins.is_none() {
        // The caller did not send numBins; clamp an out-of-range server
        // default instead of rejecting the request for a parameter it omitted.
        body.num_bins = clamped_default_counts_bins_for_range(&body.start_time, &body.end_time);
    }

    let records = body.get_bin_density(&tenant_id).await?;
    Ok(web::Json(CountsApiResponse {
        fields: vec![
            "start_time".to_owned(),
            "end_time".to_owned(),
            "count".to_owned(),
        ],
        records: CountsApiRecords::Plain(records),
    }))
}

#[derive(Debug, Serialize)]
struct CountsApiResponse {
    fields: Vec<String>,
    records: CountsApiRecords,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
enum CountsApiRecords {
    Plain(Vec<CountsRecord>),
    Grouped(Vec<Map<String, Value>>),
}

enum CountsTimeColumn<'a> {
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
    Formatted(&'a dyn Array, ArrayFormatter<'a>),
}

impl<'a> CountsTimeColumn<'a> {
    fn try_new(array: &'a dyn Array, col_name: &str) -> Result<Self, QueryError> {
        match array.data_type() {
            DataType::Utf8 => Ok(Self::Utf8(
                array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("Utf8 array"),
            )),
            DataType::LargeUtf8 => Ok(Self::LargeUtf8(
                array
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .expect("LargeUtf8 array"),
            )),
            DataType::Utf8View => Ok(Self::Utf8View(
                array
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .expect("Utf8View array"),
            )),
            data_type if data_type.is_temporal() => {
                let options = FormatOptions::new().with_display_error(true);
                let formatter = ArrayFormatter::try_new(array, &options)
                    .map_err(|e| QueryError::CustomError(e.to_string()))?;
                Ok(Self::Formatted(array, formatter))
            }
            data_type => Err(QueryError::CustomError(format!(
                "Invalid data type {data_type} for counts column '{col_name}'"
            ))),
        }
    }

    fn format_utc_offset(&self, row: usize, col_name: &str) -> Result<String, QueryError> {
        let missing = || QueryError::CustomError(format!("Null '{col_name}' in counts result"));
        match self {
            Self::Utf8(arr) => {
                if arr.is_null(row) {
                    return Err(missing());
                }
                Ok(append_utc_offset(arr.value(row)))
            }
            Self::LargeUtf8(arr) => {
                if arr.is_null(row) {
                    return Err(missing());
                }
                Ok(append_utc_offset(arr.value(row)))
            }
            Self::Utf8View(arr) => {
                if arr.is_null(row) {
                    return Err(missing());
                }
                Ok(append_utc_offset(arr.value(row)))
            }
            Self::Formatted(arr, formatter) => {
                if arr.is_null(row) {
                    return Err(missing());
                }
                let mut out = String::with_capacity(32);
                write!(&mut out, "{}+00:00", formatter.value(row))
                    .map_err(|e| QueryError::CustomError(e.to_string()))?;
                Ok(out)
            }
        }
    }
}

#[inline]
fn append_utc_offset(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 6);
    out.push_str(value);
    out.push_str("+00:00");
    out
}

enum CountsU64Column<'a> {
    UInt64(&'a UInt64Array),
    UInt32(&'a UInt32Array),
    UInt16(&'a UInt16Array),
    UInt8(&'a UInt8Array),
    Int64(&'a Int64Array),
    Int32(&'a Int32Array),
    Int16(&'a Int16Array),
    Int8(&'a Int8Array),
}

impl<'a> CountsU64Column<'a> {
    fn try_new(array: &'a dyn Array) -> Result<Self, QueryError> {
        match array.data_type() {
            DataType::UInt64 => Ok(Self::UInt64(
                array
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .expect("UInt64"),
            )),
            DataType::UInt32 => Ok(Self::UInt32(
                array
                    .as_any()
                    .downcast_ref::<UInt32Array>()
                    .expect("UInt32"),
            )),
            DataType::UInt16 => Ok(Self::UInt16(
                array
                    .as_any()
                    .downcast_ref::<UInt16Array>()
                    .expect("UInt16"),
            )),
            DataType::UInt8 => Ok(Self::UInt8(
                array.as_any().downcast_ref::<UInt8Array>().expect("UInt8"),
            )),
            DataType::Int64 => Ok(Self::Int64(
                array.as_any().downcast_ref::<Int64Array>().expect("Int64"),
            )),
            DataType::Int32 => Ok(Self::Int32(
                array.as_any().downcast_ref::<Int32Array>().expect("Int32"),
            )),
            DataType::Int16 => Ok(Self::Int16(
                array.as_any().downcast_ref::<Int16Array>().expect("Int16"),
            )),
            DataType::Int8 => Ok(Self::Int8(
                array.as_any().downcast_ref::<Int8Array>().expect("Int8"),
            )),
            data_type => Err(QueryError::CustomError(format!(
                "Invalid data type {data_type} for counts column 'count'"
            ))),
        }
    }

    fn value_at(&self, row: usize) -> Result<u64, QueryError> {
        let invalid = || QueryError::CustomError("Invalid 'count' value in counts result".into());
        match self {
            Self::UInt64(arr) => (!arr.is_null(row))
                .then(|| arr.value(row))
                .ok_or_else(invalid),
            Self::UInt32(arr) => (!arr.is_null(row))
                .then(|| u64::from(arr.value(row)))
                .ok_or_else(invalid),
            Self::UInt16(arr) => (!arr.is_null(row))
                .then(|| u64::from(arr.value(row)))
                .ok_or_else(invalid),
            Self::UInt8(arr) => (!arr.is_null(row))
                .then(|| u64::from(arr.value(row)))
                .ok_or_else(invalid),
            Self::Int64(arr) => (!arr.is_null(row))
                .then(|| u64::try_from(arr.value(row)).ok())
                .flatten()
                .ok_or_else(invalid),
            Self::Int32(arr) => (!arr.is_null(row))
                .then(|| u64::try_from(arr.value(row)).ok())
                .flatten()
                .ok_or_else(invalid),
            Self::Int16(arr) => (!arr.is_null(row))
                .then(|| u64::try_from(arr.value(row)).ok())
                .flatten()
                .ok_or_else(invalid),
            Self::Int8(arr) => (!arr.is_null(row))
                .then(|| u64::try_from(arr.value(row)).ok())
                .flatten()
                .ok_or_else(invalid),
        }
    }
}

enum CountsGroupColumn<'a> {
    Null,
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
    Boolean(&'a BooleanArray),
    Int8(&'a Int8Array),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt8(&'a UInt8Array),
    UInt16(&'a UInt16Array),
    UInt32(&'a UInt32Array),
    UInt64(&'a UInt64Array),
    Float64(&'a Float64Array),
    Encoded(NullableEncoder<'a>),
}

impl<'a> CountsGroupColumn<'a> {
    fn try_new(
        field: &'a arrow_schema::FieldRef,
        array: &'a dyn Array,
        options: &'a EncoderOptions,
    ) -> Result<Self, QueryError> {
        Ok(match array.data_type() {
            DataType::Null => Self::Null,
            DataType::Utf8 => Self::Utf8(array.as_any().downcast_ref::<StringArray>().unwrap()),
            DataType::LargeUtf8 => {
                Self::LargeUtf8(array.as_any().downcast_ref::<LargeStringArray>().unwrap())
            }
            DataType::Utf8View => {
                Self::Utf8View(array.as_any().downcast_ref::<StringViewArray>().unwrap())
            }
            DataType::Boolean => {
                Self::Boolean(array.as_any().downcast_ref::<BooleanArray>().unwrap())
            }
            DataType::Int8 => Self::Int8(array.as_any().downcast_ref::<Int8Array>().unwrap()),
            DataType::Int16 => Self::Int16(array.as_any().downcast_ref::<Int16Array>().unwrap()),
            DataType::Int32 => Self::Int32(array.as_any().downcast_ref::<Int32Array>().unwrap()),
            DataType::Int64 => Self::Int64(array.as_any().downcast_ref::<Int64Array>().unwrap()),
            DataType::UInt8 => Self::UInt8(array.as_any().downcast_ref::<UInt8Array>().unwrap()),
            DataType::UInt16 => Self::UInt16(array.as_any().downcast_ref::<UInt16Array>().unwrap()),
            DataType::UInt32 => Self::UInt32(array.as_any().downcast_ref::<UInt32Array>().unwrap()),
            DataType::UInt64 => Self::UInt64(array.as_any().downcast_ref::<UInt64Array>().unwrap()),
            DataType::Float64 => {
                Self::Float64(array.as_any().downcast_ref::<Float64Array>().unwrap())
            }
            _ => Self::Encoded(make_encoder(field, array, options).map_err(anyhow::Error::from)?),
        })
    }

    fn value_at(&mut self, row: usize, scratch: &mut Vec<u8>) -> Result<Option<Value>, QueryError> {
        Ok(match self {
            Self::Null => None,
            Self::Utf8(arr) => {
                (!arr.is_null(row)).then(|| Value::String(arr.value(row).to_owned()))
            }
            Self::LargeUtf8(arr) => {
                (!arr.is_null(row)).then(|| Value::String(arr.value(row).to_owned()))
            }
            Self::Utf8View(arr) => {
                (!arr.is_null(row)).then(|| Value::String(arr.value(row).to_owned()))
            }
            Self::Boolean(arr) => (!arr.is_null(row)).then(|| Value::Bool(arr.value(row))),
            Self::Int8(arr) => {
                (!arr.is_null(row)).then(|| Value::Number(Number::from(arr.value(row))))
            }
            Self::Int16(arr) => {
                (!arr.is_null(row)).then(|| Value::Number(Number::from(arr.value(row))))
            }
            Self::Int32(arr) => {
                (!arr.is_null(row)).then(|| Value::Number(Number::from(arr.value(row))))
            }
            Self::Int64(arr) => {
                (!arr.is_null(row)).then(|| Value::Number(Number::from(arr.value(row))))
            }
            Self::UInt8(arr) => {
                (!arr.is_null(row)).then(|| Value::Number(Number::from(arr.value(row))))
            }
            Self::UInt16(arr) => {
                (!arr.is_null(row)).then(|| Value::Number(Number::from(arr.value(row))))
            }
            Self::UInt32(arr) => {
                (!arr.is_null(row)).then(|| Value::Number(Number::from(arr.value(row))))
            }
            Self::UInt64(arr) => {
                (!arr.is_null(row)).then(|| Value::Number(Number::from(arr.value(row))))
            }
            Self::Float64(arr) => (!arr.is_null(row))
                .then(|| Number::from_f64(arr.value(row)).map_or(Value::Null, Value::Number)),
            Self::Encoded(encoder) => {
                if encoder.is_null(row) {
                    None
                } else {
                    scratch.clear();
                    encoder.encode(row, scratch);
                    Some(serde_json::from_slice(scratch)?)
                }
            }
        })
    }
}

fn counts_records_from_batches(
    records: &[RecordBatch],
    group_by_cols: &[String],
) -> Result<CountsApiRecords, QueryError> {
    let total_rows: usize = records.iter().map(RecordBatch::num_rows).sum();
    if group_by_cols.is_empty() {
        let mut out = Vec::with_capacity(total_rows);
        for batch in records {
            if batch.num_rows() == 0 {
                continue;
            }
            let schema = batch.schema();
            let start_idx = schema
                .index_of("_bin_start_time_")
                .or_else(|_| schema.index_of("start_time"))
                .map_err(|_| QueryError::CustomError("Missing start_time column".into()))?;
            let end_idx = schema
                .index_of("_bin_end_time_")
                .or_else(|_| schema.index_of("end_time"))
                .map_err(|_| QueryError::CustomError("Missing end_time column".into()))?;
            let count_idx = schema
                .index_of("count")
                .map_err(|_| QueryError::CustomError("Missing count column".into()))?;

            let start_col =
                CountsTimeColumn::try_new(batch.column(start_idx).as_ref(), "start_time")?;
            let end_col = CountsTimeColumn::try_new(batch.column(end_idx).as_ref(), "end_time")?;
            let count_col = CountsU64Column::try_new(batch.column(count_idx).as_ref())?;

            for row in 0..batch.num_rows() {
                out.push(CountsRecord {
                    start_time: start_col.format_utc_offset(row, "start_time")?,
                    end_time: end_col.format_utc_offset(row, "end_time")?,
                    count: count_col.value_at(row)?,
                });
            }
        }
        return Ok(CountsApiRecords::Plain(out));
    }

    let options = EncoderOptions::default();
    let mut scratch = Vec::new();
    let mut out = Vec::with_capacity(total_rows);
    for batch in records {
        if batch.num_rows() == 0 {
            continue;
        }
        let schema = batch.schema_ref();
        let start_idx = schema
            .index_of("_bin_start_time_")
            .or_else(|_| schema.index_of("start_time"))
            .map_err(|_| QueryError::CustomError("Missing start_time column".into()))?;
        let end_idx = schema
            .index_of("_bin_end_time_")
            .or_else(|_| schema.index_of("end_time"))
            .map_err(|_| QueryError::CustomError("Missing end_time column".into()))?;
        let count_idx = schema
            .index_of("count")
            .map_err(|_| QueryError::CustomError("Missing count column".into()))?;

        let start_col = CountsTimeColumn::try_new(batch.column(start_idx).as_ref(), "start_time")?;
        let end_col = CountsTimeColumn::try_new(batch.column(end_idx).as_ref(), "end_time")?;
        let count_col = CountsU64Column::try_new(batch.column(count_idx).as_ref())?;

        let mut group_readers = Vec::with_capacity(group_by_cols.len());
        for col_name in group_by_cols {
            if let Ok(idx) = schema.index_of(col_name) {
                let reader = CountsGroupColumn::try_new(
                    &schema.fields()[idx],
                    batch.column(idx).as_ref(),
                    &options,
                )?;
                group_readers.push((col_name.as_str(), reader));
            }
        }

        for row in 0..batch.num_rows() {
            let mut map = Map::with_capacity(3 + group_readers.len());
            map.insert(
                "start_time".to_owned(),
                Value::String(start_col.format_utc_offset(row, "start_time")?),
            );
            map.insert(
                "end_time".to_owned(),
                Value::String(end_col.format_utc_offset(row, "end_time")?),
            );
            map.insert(
                "count".to_owned(),
                Value::Number(Number::from(count_col.value_at(row)?)),
            );
            for (col_name, reader) in &mut group_readers {
                if let Some(val) = reader.value_at(row, &mut scratch)? {
                    map.insert((*col_name).to_owned(), val);
                }
            }
            out.push(map);
        }
    }
    Ok(CountsApiRecords::Grouped(out))
}

pub async fn update_schema_when_distributed(
    tables: &Vec<String>,
    tenant_id: &Option<String>,
) -> Result<(), EventError> {
    // if the mode is query or prism, we need to update the schema in memory
    // no need to commit schema to storage
    // as the schema is read from memory everytime
    if PARSEABLE.options.mode == Mode::Query || PARSEABLE.options.mode == Mode::Prism {
        for table in tables {
            if let Ok(new_schema) = fetch_schema(table, tenant_id).await {
                commit_schema(table, Arc::new(new_schema), tenant_id)?;
            }
        }
    }
    Ok(())
}

/// Create streams for querier if they do not exist
/// get list of streams from memory and storage
/// create streams for memory from storage if they do not exist
pub async fn create_streams_for_distributed(
    streams: Vec<String>,
    tenant_id: &Option<String>,
) -> Result<(), QueryError> {
    // A stream that's already resident in memory but flagged `deleting`
    // must reject the query outright. Checked unconditionally, since this
    // function backs every query-side call site (ad-hoc queries, alerts,
    // saved query context, traces), not just the querier's own reload path.
    for stream_name in &streams {
        if PARSEABLE.streams.contains(stream_name, tenant_id)
            && let Ok(stream) = PARSEABLE.get_stream(stream_name, tenant_id)
            && stream.is_deleting()
        {
            return Err(QueryError::StreamNotFound(StreamNotFound(
                stream_name.clone(),
            )));
        }
    }

    let mut join_set = JoinSet::new();
    for stream_name in streams {
        let id = tenant_id.to_owned();
        join_set.spawn(async move {
            let result = PARSEABLE
                .create_stream_and_schema_from_storage(&stream_name, &id)
                .await;

            if let Err(e) = &result {
                warn!("Failed to create stream '{}': {}", stream_name, e);
            }

            (stream_name, result)
        });
    }

    while let Some(result) = join_set.join_next().await {
        if let Err(join_error) = result {
            warn!("Task join error: {}", join_error);
        }
    }

    Ok(())
}

impl FromRequest for Query {
    type Error = actix_web::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self, Self::Error>>>>;

    fn from_request(req: &HttpRequest, payload: &mut actix_web::dev::Payload) -> Self::Future {
        let query = Json::<Query>::from_request(req, payload);
        let params = web::Query::<HashMap<String, bool>>::from_request(req, payload)
            .into_inner()
            .map(|x| x.0)
            .unwrap_or_default();

        let fut = async move {
            let mut query = query.await?.into_inner();
            // format output json to include field names
            query.fields = params.get("fields").cloned().unwrap_or(false);

            if !query.send_null {
                query.send_null = params.get("sendNull").cloned().unwrap_or(false);
            }

            if !query.streaming {
                query.streaming = params.get("streaming").cloned().unwrap_or(false);
            }

            Ok(query)
        };

        Box::pin(fut)
    }
}

/// Plans `sql`, the statement already parsed from `query.query` and checked
/// by the read-only policy, so the SQL text is not parsed a second time.
pub async fn into_query(
    query: &Query,
    sql: ReadOnlySql,
    session_state: &SessionState,
    time_range: TimeRange,
) -> Result<LogicalQuery, QueryError> {
    if query.query.is_empty() {
        return Err(QueryError::EmptyQuery);
    }

    if query.start_time.is_empty() {
        return Err(QueryError::EmptyStartTime);
    }

    if query.end_time.is_empty() {
        return Err(QueryError::EmptyEndTime);
    }
    let raw_logical_plan = sql.into_logical_plan(session_state).await?;

    Ok(crate::query::Query {
        raw_logical_plan,
        time_range,
        filter_tag: query.filter_tags.clone(),
    })
}

/// unused for now, might need it in the future
#[allow(unused)]
fn transform_query_for_ingestor(query: &Query) -> Option<Query> {
    if query.query.is_empty() {
        return None;
    }

    if query.start_time.is_empty() {
        return None;
    }

    if query.end_time.is_empty() {
        return None;
    }

    let end_time = parse_time_expression(&query.end_time, Utc::now()).ok()?;

    let start_time = end_time - chrono::Duration::minutes(1);
    // when transforming the query, the ingestors are forced to return an array of values
    let q = Query {
        query: query.query.clone(),
        fields: false,
        filter_tags: query.filter_tags.clone(),
        send_null: query.send_null,
        start_time: start_time.to_rfc3339(),
        end_time: end_time.to_rfc3339(),
        streaming: query.streaming,
    };

    Some(q)
}

#[derive(Debug, thiserror::Error)]
pub enum QueryError {
    #[error("Query cannot be empty")]
    EmptyQuery,
    #[error("Start time cannot be empty")]
    EmptyStartTime,
    #[error("End time cannot be empty")]
    EmptyEndTime,
    #[error("Error while parsing provided time range: {0}")]
    TimeParse(#[from] TimeParseError),
    #[error("Unauthorized")]
    Unauthorized,
    #[error("Datafusion Error: {0}")]
    Datafusion(#[from] DataFusionError),
    #[error("Execution Error: {0}")]
    Execute(#[from] ExecuteError),
    #[error("ObjectStorage Error: {0}")]
    ObjectStorage(#[from] ObjectStorageError),
    #[error("Event Error: {0}")]
    EventError(#[from] EventError),
    #[error("Error: {0}")]
    MalformedQuery(&'static str),
    #[allow(unused)]
    #[error(
        r#"Error: Failed to Parse Record Batch into Json
Description: {0}"#
    )]
    JsonParse(String),
    #[error("Error: {0}")]
    ActixError(#[from] actix_web::Error),
    #[error("Error: {0}")]
    Anyhow(#[from] anyhow::Error),
    #[error("Error: {0}")]
    StreamNotFound(#[from] StreamNotFound),
    #[error("SerdeJsonError: {0}")]
    SerdeJsonError(#[from] serde_json::Error),
    #[error("CustomError: {0}")]
    CustomError(String),
    #[error("No available queriers found")]
    NoAvailableQuerier,
    #[error("{0}")]
    ParserError(#[from] ParserError),
    #[error(transparent)]
    MetastoreError(#[from] MetastoreError),
    #[error("{0}")]
    Header(#[from] ParseHeaderError),
    #[error("{0}")]
    HeaderBuild(#[from] HeaderBuildError),
}

impl actix_web::ResponseError for QueryError {
    fn status_code(&self) -> StatusCode {
        match self {
            QueryError::JsonParse(_) => StatusCode::INTERNAL_SERVER_ERROR,
            QueryError::Execute(e) => e.status_code(),
            QueryError::MetastoreError(e) => e.status_code(),
            QueryError::ObjectStorage(e) => match e {
                ObjectStorageError::MetastoreUnavailable(_)
                | ObjectStorageError::StreamDeleting => e.http_status(),
                _ => StatusCode::BAD_REQUEST,
            },
            QueryError::Header(_) => StatusCode::BAD_REQUEST,
            QueryError::HeaderBuild(e) => actix_web::ResponseError::status_code(e),
            _ => StatusCode::BAD_REQUEST,
        }
    }

    fn error_response(&self) -> actix_web::HttpResponse<actix_web::body::BoxBody> {
        actix_web::HttpResponse::build(self.status_code())
            .insert_header(ContentType::plaintext())
            .body(self.to_string())
    }
}

impl From<reqwest::Error> for QueryError {
    fn from(value: reqwest::Error) -> Self {
        QueryError::Anyhow(anyhow::Error::msg(value.to_string()))
    }
}

#[cfg(test)]
mod response_tests {
    use super::*;
    use crate::utils::arrow::record_batches_to_json;
    use actix_web::{ResponseError, body::to_bytes, http::header::CONTENT_TYPE};
    use arrow_array::{ArrayRef, Float64Array, TimestampMillisecondArray};

    #[actix_web::test]
    async fn counts_reject_invalid_num_bins_with_bad_request_before_stream_access() {
        let app = actix_web::test::init_service(
            actix_web::App::new().route("/counts", web::post().to(get_counts)),
        )
        .await;

        // Only the manifest-based (unfiltered) path uses numBins, so only it
        // rejects out-of-range values.
        for num_bins in [0, 10_001, 1_000_000_000, u64::MAX] {
            let payload = json!({
                "stream": "logs",
                "startTime": "2024-01-01T00:00:00Z",
                "endTime": "2024-01-01T01:00:00Z",
                "numBins": num_bins,
            });
            let request = actix_web::test::TestRequest::post()
                .uri("/counts")
                .set_json(payload)
                .to_request();
            let response = actix_web::test::call_service(&app, request).await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(
                response.headers().get(CONTENT_TYPE).unwrap(),
                "text/plain; charset=utf-8"
            );
            assert_eq!(
                actix_web::test::read_body(response).await.as_ref(),
                b"CustomError: numBins must be between 1 and 10000 (inclusive)"
            );
        }
    }

    #[test]
    fn counts_default_bins_are_clamped_instead_of_rejected() {
        // In-range defaults are left to get_bounds unchanged.
        assert_eq!(clamped_default_counts_bins(60), None);
        assert_eq!(clamped_default_counts_bins(60 * 24 * 10), None);
        assert_eq!(clamped_default_counts_bins(MAX_COUNTS_BINS * 1440), None);
        // Out-of-range defaults are clamped into the accepted range.
        assert_eq!(clamped_default_counts_bins(0), Some(1));
        assert_eq!(
            clamped_default_counts_bins(MAX_COUNTS_BINS * 1440 + 1),
            Some(MAX_COUNTS_BINS)
        );
        // A ~30 year range without numBins no longer fails on numBins.
        assert_eq!(
            clamped_default_counts_bins_for_range("2000-01-01T00:00:00Z", "2030-01-01T00:00:00Z"),
            Some(MAX_COUNTS_BINS)
        );
        assert_eq!(
            clamped_default_counts_bins_for_range("2024-01-01T00:00:00Z", "2024-01-01T01:00:00Z"),
            None
        );
    }

    #[test]
    fn streaming_batch_bytes_preserve_legacy_rows_and_newline() {
        let batch = RecordBatch::try_from_iter(vec![
            (
                "text",
                Arc::new(StringArray::from(vec![Some("quote\"\n雪"), None])) as ArrayRef,
            ),
            (
                "float",
                Arc::new(Float64Array::from(vec![-0.0, 1.2345678901234567])) as ArrayRef,
            ),
        ])
        .unwrap();
        // Streaming has no requested field list, even when send_null is set.
        for send_null in [false, true] {
            let mut processor = create_batch_processor(send_null);
            for batch in [batch.clone(), batch.slice(0, 0), batch.slice(1, 1)] {
                let expected = QueryResponse {
                    records: vec![batch.clone()],
                    fields: Vec::new(),
                    fill_null: send_null,
                    with_fields: false,
                }
                .to_json()
                .unwrap();
                assert_eq!(
                    processor(Ok(batch)).unwrap().as_ref(),
                    format!("{expected}\n").as_bytes()
                );
            }
        }
    }

    #[actix_web::test]
    async fn streaming_errors_preserve_status_and_body() {
        let mut processor = create_batch_processor(false);
        let error = processor(Err(QueryError::MalformedQuery("stream failed"))).unwrap_err();
        let response = error.error_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            to_bytes(response.into_body()).await.unwrap().as_ref(),
            b"Error: stream failed"
        );

        // An Arrow encoder error must still become the same internal stream
        // error rather than yielding a partial JSON chunk.
        let batch = RecordBatch::try_from_iter(vec![(
            "timestamp",
            Arc::new(TimestampMillisecondArray::from(vec![0]).with_timezone("invalid timezone"))
                as ArrayRef,
        )])
        .unwrap();
        let response = QueryResponse {
            records: vec![batch.clone()],
            fields: Vec::new(),
            fill_null: false,
            with_fields: false,
        };
        let expected = response.to_json().unwrap_err().to_string();
        assert_eq!(response.to_json_bytes().unwrap_err().to_string(), expected);
        let error = processor(Ok(batch)).unwrap_err();
        let response = error.error_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            to_bytes(response.into_body()).await.unwrap().as_ref(),
            expected.as_bytes()
        );
    }

    #[actix_web::test]
    async fn query_errors_keep_plaintext_framing() {
        // Authorization and query failures continue to use QueryError's
        // existing response path, independent of success-body serialization.
        for (error, expected) in [
            (QueryError::Unauthorized, "Unauthorized"),
            (QueryError::EmptyQuery, "Query cannot be empty"),
        ] {
            let response = error.error_response();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(
                response.headers().get(CONTENT_TYPE).unwrap(),
                "text/plain; charset=utf-8"
            );
            assert_eq!(
                to_bytes(response.into_body()).await.unwrap().as_ref(),
                expected.as_bytes()
            );
        }
    }

    /// Reference implementation reproducing the old 4-hop `/counts` conversion.
    fn legacy_counts_records(
        records: &[RecordBatch],
        group_by_cols: &[String],
    ) -> Result<Vec<Value>, QueryError> {
        let json_records = record_batches_to_json(records)?;
        let raw_records: Vec<Value> = json_records.into_iter().map(Value::Object).collect();
        let counts_records: Vec<CountsRecord> =
            serde_json::from_value(serde_json::to_value(&raw_records)?)?;
        let start_time: ArrayRef = Arc::new(StringArray::from_iter_values(
            counts_records
                .iter()
                .map(|v| format!("{}+00:00", v.start_time)),
        ));
        let end_time: ArrayRef = Arc::new(StringArray::from_iter_values(
            counts_records
                .iter()
                .map(|v| format!("{}+00:00", v.end_time)),
        ));
        let count: ArrayRef = Arc::new(UInt64Array::from_iter_values(
            counts_records.iter().map(|v| v.count),
        ));
        let batch = RecordBatch::try_from_iter(vec![
            ("start_time", start_time),
            ("end_time", end_time),
            ("count", count),
        ])
        .map_err(|e| QueryError::CustomError(e.to_string()))?;
        let json_records = record_batches_to_json(&[batch])?;
        let counts: Vec<Value> = json_records.into_iter().map(Value::Object).collect();
        if !group_by_cols.is_empty() {
            Ok(counts
                .into_iter()
                .enumerate()
                .map(|(i, mut record)| {
                    if let (Value::Object(rec), Some(Value::Object(raw_obj))) =
                        (&mut record, raw_records.get(i))
                    {
                        for col in group_by_cols {
                            if let Some(val) = raw_obj.get(col) {
                                rec.insert(col.clone(), val.clone());
                            }
                        }
                    }
                    record
                })
                .collect())
        } else {
            Ok(counts)
        }
    }

    #[test]
    fn counts_direct_reader_matches_legacy_for_plain_and_grouped_batches() {
        let batch1 = RecordBatch::try_from_iter(vec![
            (
                "_bin_start_time_",
                Arc::new(StringViewArray::from(vec![
                    "2024-01-01T00:00:00",
                    "2024-01-01T00:01:00",
                ])) as ArrayRef,
            ),
            (
                "_bin_end_time_",
                Arc::new(TimestampMillisecondArray::from(vec![
                    1_704_067_260_000,
                    1_704_067_320_000,
                ])) as ArrayRef,
            ),
            ("count", Arc::new(Int64Array::from(vec![42, 7])) as ArrayRef),
            (
                "host",
                Arc::new(StringArray::from(vec![Some("web-1"), None])) as ArrayRef,
            ),
            (
                "status",
                Arc::new(Int64Array::from(vec![Some(200), Some(500)])) as ArrayRef,
            ),
            (
                "ratio",
                Arc::new(Float64Array::from(vec![Some(0.5), Some(f64::NAN)])) as ArrayRef,
            ),
            (
                "ok",
                Arc::new(BooleanArray::from(vec![Some(true), None])) as ArrayRef,
            ),
            (
                "ts_group",
                Arc::new(TimestampMillisecondArray::from(vec![
                    Some(1_704_067_200_000),
                    None,
                ])) as ArrayRef,
            ),
        ])
        .unwrap();
        let batch2 = RecordBatch::try_from_iter(vec![
            (
                "_bin_start_time_",
                Arc::new(LargeStringArray::from(vec!["2024-01-01T00:02:00"])) as ArrayRef,
            ),
            (
                "_bin_end_time_",
                Arc::new(StringArray::from(vec!["2024-01-01T00:03:00"])) as ArrayRef,
            ),
            ("count", Arc::new(UInt64Array::from(vec![99])) as ArrayRef),
            (
                "host",
                Arc::new(StringViewArray::from(vec![Some("web-2")])) as ArrayRef,
            ),
            (
                "status",
                Arc::new(UInt32Array::from(vec![Some(404)])) as ArrayRef,
            ),
            (
                "ratio",
                Arc::new(Float64Array::from(vec![None])) as ArrayRef,
            ),
            (
                "ok",
                Arc::new(BooleanArray::from(vec![Some(false)])) as ArrayRef,
            ),
            (
                "ts_group",
                Arc::new(TimestampMillisecondArray::from(vec![Some(
                    1_704_067_320_000,
                )])) as ArrayRef,
            ),
        ])
        .unwrap();

        let batches = vec![batch1.slice(0, 0), batch1, batch2];

        // Plain counts (no groupBy)
        let actual_plain =
            serde_json::to_vec(&counts_records_from_batches(&batches, &[]).unwrap()).unwrap();
        let expected_plain =
            serde_json::to_vec(&legacy_counts_records(&batches, &[]).unwrap()).unwrap();
        assert_eq!(actual_plain, expected_plain);

        // Grouped counts including missing/null/float-NaN/temporal columns
        let groups = vec![
            "host".to_owned(),
            "status".to_owned(),
            "ratio".to_owned(),
            "ok".to_owned(),
            "ts_group".to_owned(),
            "absent".to_owned(),
        ];
        let actual_grouped =
            serde_json::to_vec(&counts_records_from_batches(&batches, &groups).unwrap()).unwrap();
        let expected_grouped =
            serde_json::to_vec(&legacy_counts_records(&batches, &groups).unwrap()).unwrap();
        assert_eq!(actual_grouped, expected_grouped);

        // Empty batches
        let empty: Vec<RecordBatch> = Vec::new();
        assert_eq!(
            serde_json::to_vec(&counts_records_from_batches(&empty, &[]).unwrap()).unwrap(),
            b"[]"
        );
        assert_eq!(
            serde_json::to_vec(&counts_records_from_batches(&empty, &groups).unwrap()).unwrap(),
            b"[]"
        );

        // Negative count must fail
        let bad = RecordBatch::try_from_iter(vec![
            (
                "_bin_start_time_",
                Arc::new(StringArray::from(vec!["2024-01-01T00:00:00"])) as ArrayRef,
            ),
            (
                "_bin_end_time_",
                Arc::new(StringArray::from(vec!["2024-01-01T00:01:00"])) as ArrayRef,
            ),
            ("count", Arc::new(Int64Array::from(vec![-1])) as ArrayRef),
        ])
        .unwrap();
        assert!(counts_records_from_batches(&[bad], &[]).is_err());
    }
}

#[cfg(test)]
mod header_error_tests {
    use actix_web::{ResponseError, http::header::HeaderValue, test::TestRequest};

    use super::*;
    use crate::handlers::TENANT_ID;

    #[test]
    fn header_errors_map_to_expected_status() {
        assert_eq!(
            QueryError::from(ParseHeaderError::InvalidTenantId).status_code(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            QueryError::from(HeaderBuildError::Input(ParseHeaderError::InvalidTenantId))
                .status_code(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            QueryError::from(HeaderBuildError::Internal("querier token")).status_code(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[actix_web::test]
    async fn query_rejects_malformed_tenant() {
        let req = TestRequest::default()
            .insert_header((
                TENANT_ID,
                HeaderValue::from_bytes(b"t\xff").expect("obs-text is a valid header value"),
            ))
            .to_http_request();
        let query_request = Query {
            query: "SELECT 1".to_owned(),
            start_time: "1h".to_owned(),
            end_time: "now".to_owned(),
            send_null: false,
            fields: false,
            streaming: false,
            filter_tags: None,
        };
        let Err(err) = query(req, query_request).await else {
            panic!("malformed tenant must be rejected");
        };
        assert!(matches!(
            err,
            QueryError::Header(ParseHeaderError::InvalidTenantId)
        ));
    }
}

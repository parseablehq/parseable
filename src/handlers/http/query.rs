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

use crate::event::error::EventError;
use crate::handlers::http::fetch_schema;
use crate::metastore::MetastoreError;
use crate::option::Mode;
use crate::rbac::map::SessionKey;
use crate::utils::arrow::record_batches_to_json;
use actix_web::http::StatusCode;
use actix_web::http::header::ContentType;
use actix_web::web::{self, Json};
use actix_web::{Either, FromRequest, HttpRequest, HttpResponse, Responder};
use arrow_array::{ArrayRef, RecordBatch, StringArray, UInt64Array};
use bytes::Bytes;
use chrono::Utc;
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionState;
use datafusion::sql::sqlparser::parser::ParserError;
use futures::stream::once;
use futures::{Stream, StreamExt, future};
use futures_util::Future;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;
use tokio::task::JoinSet;
use tracing::{error, info, warn};

use crate::event::{DEFAULT_TIMESTAMP_KEY, commit_schema};
use crate::metrics::{QUERY_EXECUTE_TIME, increment_query_calls_by_date};
use crate::parseable::{DEFAULT_TENANT, PARSEABLE, StreamNotFound};
use crate::query::error::ExecuteError;
use crate::query::{
    CountsRecord, CountsRequest, QUERY_SESSION, Query as LogicalQuery, QueryAdmissionGuard,
    execute, resolve_stream_names, verify_read_only_plan,
};
use crate::rbac::Users;
use crate::rbac::policy::{
    MandatoryQueryFilters, mandatory_filters_for_session,
    validate_conditions_against_mandatory_filters,
};
use crate::response::QueryResponse;
use crate::storage::ObjectStorageError;
use crate::utils::actix::extract_session_key_from_req;
use crate::utils::time::{TimeParseError, TimeRange, parse_time_expression};
use crate::utils::{get_tenant_id_from_request, user_auth_for_datasets};

pub const TIME_ELAPSED_HEADER: &str = "p-time-elapsed";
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
) -> Result<
    (
        Option<Vec<RecordBatch>>,
        Option<Vec<String>>,
        Arc<QueryAdmissionGuard>,
    ),
    QueryError,
> {
    let mut session_state = QUERY_SESSION.get_ctx().state();
    let time_range =
        TimeRange::parse_human_time(&query_request.start_time, &query_request.end_time)?;
    let tables = resolve_stream_names(&query_request.query)?;
    // check or load streams in memory
    create_streams_for_distributed(tables.clone(), tenant_id).await?;

    session_state
        .config_mut()
        .options_mut()
        .catalog
        .default_schema = tenant_id.as_deref().unwrap_or("public").to_owned();

    let permissions = Users.get_permissions(creds);

    user_auth_for_datasets(&permissions, &tables, tenant_id).await?;
    let mandatory_filters =
        mandatory_filters_for_session(creds, tenant_id, &tables).map_err(QueryError::RowPolicy)?;
    let query: LogicalQuery =
        into_query(query_request, &session_state, time_range, mandatory_filters).await?;

    let (records, fields, query_admission) = execute(query, false, tenant_id).await?;

    let records = match records {
        Either::Left(vec_rb) => vec_rb,
        Either::Right(_) => {
            return Err(QueryError::CustomError("Reject streaming response".into()));
        }
    };

    Ok((Some(records), Some(fields), query_admission))
}

/// Executes a query after the caller has already loaded and authorized the streams.
///
/// This keeps structured APIs that fan out into multiple internal SQL queries from repeating
/// distributed stream loading and RBAC checks for every generated query.
pub async fn get_records_and_fields_for_authorized_query(
    query_request: &Query,
    authorized_tables: &[String],
    creds: &SessionKey,
    tenant_id: &Option<String>,
) -> Result<
    (
        Option<Vec<RecordBatch>>,
        Option<Vec<String>>,
        Arc<QueryAdmissionGuard>,
    ),
    QueryError,
> {
    get_records_and_fields_for_prechecked_query(
        query_request,
        authorized_tables,
        Some(creds),
        tenant_id,
    )
    .await
}

/// Executes a server-owned query after its streams were authorized when the job was created.
pub async fn get_records_and_fields_for_trusted_query(
    query_request: &Query,
    authorized_tables: &[String],
    tenant_id: &Option<String>,
) -> Result<
    (
        Option<Vec<RecordBatch>>,
        Option<Vec<String>>,
        Arc<QueryAdmissionGuard>,
    ),
    QueryError,
> {
    get_records_and_fields_for_prechecked_query(query_request, authorized_tables, None, tenant_id)
        .await
}

async fn get_records_and_fields_for_prechecked_query(
    query_request: &Query,
    authorized_tables: &[String],
    creds: Option<&SessionKey>,
    tenant_id: &Option<String>,
) -> Result<
    (
        Option<Vec<RecordBatch>>,
        Option<Vec<String>>,
        Arc<QueryAdmissionGuard>,
    ),
    QueryError,
> {
    let mut session_state = QUERY_SESSION.get_ctx().state();
    let time_range =
        TimeRange::parse_human_time(&query_request.start_time, &query_request.end_time)?;
    let tables = resolve_stream_names(&query_request.query)?;
    if tables
        .iter()
        .any(|table| !authorized_tables.contains(table))
    {
        return Err(QueryError::Unauthorized);
    }

    session_state
        .config_mut()
        .options_mut()
        .catalog
        .default_schema = tenant_id.as_deref().unwrap_or("public").to_owned();

    let mandatory_filters = match creds {
        Some(creds) => mandatory_filters_for_session(creds, tenant_id, &tables)
            .map_err(QueryError::RowPolicy)?,
        None => MandatoryQueryFilters::default(),
    };
    let query: LogicalQuery =
        into_query(query_request, &session_state, time_range, mandatory_filters).await?;
    let (records, fields, query_admission) = execute(query, false, tenant_id).await?;

    let records = match records {
        Either::Left(vec_rb) => vec_rb,
        Either::Right(_) => {
            return Err(QueryError::CustomError("Reject streaming response".into()));
        }
    };

    Ok((Some(records), Some(fields), query_admission))
}

pub async fn query(req: HttpRequest, query_request: Query) -> Result<HttpResponse, QueryError> {
    let tenant_id = get_tenant_id_from_request(&req);
    let creds = extract_session_key_from_req(&req)?;
    query_internal(query_request, &creds, &tenant_id).await
}

/// Shared query implementation for HTTP handlers and in-process callers.
pub async fn query_internal(
    query_request: Query,
    creds: &SessionKey,
    tenant_id: &Option<String>,
) -> Result<HttpResponse, QueryError> {
    let mut session_state = QUERY_SESSION.get_ctx().state();
    let time_range =
        TimeRange::parse_human_time(&query_request.start_time, &query_request.end_time)?;
    let tables = resolve_stream_names(&query_request.query)?;
    // check or load streams in memory
    create_streams_for_distributed(tables.clone(), tenant_id).await?;
    session_state
        .config_mut()
        .options_mut()
        .catalog
        .default_schema = tenant_id.as_deref().unwrap_or("public").to_owned();

    let permissions = Users.get_permissions(creds);

    user_auth_for_datasets(&permissions, &tables, tenant_id).await?;
    let mandatory_filters =
        mandatory_filters_for_session(creds, tenant_id, &tables).map_err(QueryError::RowPolicy)?;
    let query: LogicalQuery = into_query(
        &query_request,
        &session_state,
        time_range,
        mandatory_filters,
    )
    .await?;
    let time = Instant::now();

    // Track billing metrics for query calls
    let current_date = chrono::Utc::now().date_naive().to_string();
    increment_query_calls_by_date(
        &current_date,
        tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
    );

    // if the query is `select count(*) from <dataset>`
    // we use the `get_bin_density` method to get the count of records in the dataset
    // instead of executing the query using datafusion
    if query.time_range.start < query.time_range.end
        && query.time_range.is_minute_aligned()
        && let Some(column_name) = query.is_logical_plan_count_without_filters()
    {
        let table = tables
            .first()
            .ok_or_else(|| QueryError::MalformedQuery("No table name found in query"))?;
        return handle_count_query(&query_request, table, column_name, time, tenant_id).await;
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
/// in the specified dataset and time range.
///
/// # Arguments
/// - `query_request`: The original query request from the client.
/// - `table_name`: The name of the table/dataset to count records in.
/// - `column_name`: The column being counted (usually `*`).
/// - `time`: The timer for measuring query execution time.
///
/// # Returns
/// - `HttpResponse` with the count result as JSON, including fields if requested.
async fn handle_count_query(
    query_request: &Query,
    table_name: &str,
    column_name: &str,
    time: Instant,
    tenant_id: &Option<String>,
) -> Result<HttpResponse, QueryError> {
    let counts_req = CountsRequest {
        stream: table_name.to_string(),
        start_time: query_request.start_time.clone(),
        end_time: query_request.end_time.clone(),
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
    let first_table_name = table_name
        .first()
        .ok_or(QueryError::MalformedQuery("No table name found in query"))?;
    let (records, fields, _query_admission) =
        execute(query, query_request.streaming, tenant_id).await?;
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
            first_table_name,
            tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
        ])
        .observe(time);
    let response = QueryResponse {
        records,
        fields,
        fill_null: query_request.send_null,
        with_fields: query_request.fields,
    }
    .to_json()?;
    Ok(HttpResponse::Ok()
        .insert_header((TIME_ELAPSED_HEADER, total_time.as_str()))
        .json(response))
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
    let first_table_name = table_name
        .first()
        .ok_or(QueryError::MalformedQuery("No table name found in query"))?;
    let (records_stream, fields, query_admission) =
        execute(query, query_request.streaming, tenant_id).await?;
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
            first_table_name,
            tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
        ])
        .observe(time);

    let with_fields = query_request.fields;

    let stream = if with_fields {
        // send the fields json as an initial chunk
        let fields_json = serde_json::json!({
            "fields": fields
        })
        .to_string();

        // stream the records without fields
        let mut batch_processor = create_batch_processor();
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
        let mut batch_processor = create_batch_processor();
        let stream = records_stream
            .map(move |batch_result| batch_processor(batch_result.map_err(QueryError::from)));
        Box::pin(stream) as Pin<Box<dyn Stream<Item = Result<Bytes, actix_web::Error>>>>
    };

    let stream = AdmissionGuardedHttpStream {
        inner: stream,
        _query_admission: query_admission,
    };

    Ok(HttpResponse::Ok()
        .content_type("application/x-ndjson")
        .insert_header((TIME_ELAPSED_HEADER, total_time.as_str()))
        .streaming(stream))
}

struct AdmissionGuardedHttpStream<S> {
    inner: S,
    _query_admission: Arc<QueryAdmissionGuard>,
}

impl<S: Stream + Unpin> Stream for AdmissionGuardedHttpStream<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

fn create_batch_processor()
-> impl FnMut(Result<RecordBatch, QueryError>) -> Result<Bytes, actix_web::Error> {
    move |batch_result| match batch_result {
        Ok(batch) => {
            info!("Returning query results");
            // Keep Arrow's encoded bytes rather than parsing and serializing them again.
            let mut writer = arrow_json::ArrayWriter::new(Vec::new());
            writer
                .write(&batch)
                .and_then(|_| writer.finish())
                .map_err(|e| {
                    error!("Failed to serialize record batch to JSON: {}", e);
                    actix_web::error::ErrorInternalServerError(e)
                })?;
            let mut response = writer.into_inner();
            response.push(b'\n');
            Ok(Bytes::from(response))
        }
        Err(e) => Err(actix_web::error::ErrorInternalServerError(e)),
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{BooleanArray, Decimal128Array, Float64Array, Int64Array};
    use arrow_schema::Schema;

    use super::*;

    #[test]
    fn streaming_batch_preserves_nulls_and_newline() {
        let batch = RecordBatch::try_from_iter([
            (
                "message",
                Arc::new(StringArray::from(vec!["first \"quoted\"\n", "snowman ☃"])) as ArrayRef,
            ),
            (
                "nullable",
                Arc::new(StringArray::from(vec![None, Some("present\tvalue")])) as ArrayRef,
            ),
            ("count", Arc::new(Int64Array::from(vec![7, 0])) as ArrayRef),
            (
                "active",
                Arc::new(BooleanArray::from(vec![true, false])) as ArrayRef,
            ),
        ])
        .unwrap();
        let response = create_batch_processor()(Ok(batch.clone())).unwrap();

        for send_null in [false, true] {
            let expected = QueryResponse {
                records: vec![batch.clone()],
                fields: Vec::new(),
                fill_null: send_null,
                with_fields: false,
            }
            .to_json()
            .unwrap();
            assert_eq!(response.as_ref(), format!("{expected}\n").as_bytes());
        }
        assert_eq!(
            serde_json::from_slice::<Value>(&response).unwrap(),
            json!([
                {"message": "first \"quoted\"\n", "count": 7, "active": true},
                {"message": "snowman ☃", "nullable": "present\tvalue", "count": 0, "active": false},
            ])
        );
    }

    #[test]
    fn streaming_batch_keeps_arrow_numbers() {
        let batch = RecordBatch::try_from_iter([
            (
                "float",
                Arc::new(Float64Array::from(vec![1e300])) as ArrayRef,
            ),
            (
                "decimal",
                Arc::new(
                    Decimal128Array::from(vec![94_680_000_000_i128])
                        .with_precision_and_scale(20, 10)
                        .unwrap(),
                ) as ArrayRef,
            ),
        ])
        .unwrap();
        let response = create_batch_processor()(Ok(batch)).unwrap();
        assert_eq!(
            response.as_ref(),
            b"[{\"float\":1.0e300,\"decimal\":9.4680000000}]\n"
        );
    }

    #[test]
    fn streaming_batch_handles_empty_batches_and_errors() {
        let mut process_batch = create_batch_processor();
        let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
        assert_eq!(process_batch(Ok(batch)).unwrap().as_ref(), b"[]\n");
        let error = process_batch(Err(QueryError::CustomError("query failed".into()))).unwrap_err();
        assert_eq!(
            error.as_response_error().status_code(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[test]
    fn row_policy_rejections_have_a_clear_forbidden_response() {
        let error = QueryError::from(ExecuteError::Unauthorized(
            "the query requests a disallowed value".into(),
        ));

        assert!(matches!(&error, QueryError::RowPolicy(_)));
        assert_eq!(
            error.to_string(),
            "Query blocked by RLS policy: the query requests a disallowed value"
        );
        assert_eq!(
            actix_web::ResponseError::status_code(&error),
            StatusCode::FORBIDDEN
        );
    }
}

async fn get_filtered_counts(
    body: &CountsRequest,
    creds: &SessionKey,
    tenant_id: &Option<String>,
) -> Result<web::Json<Value>, QueryError> {
    let group_by_cols = body
        .conditions
        .as_ref()
        .and_then(|conditions| conditions.group_by.as_ref())
        .cloned()
        .unwrap_or_default();
    let has_groups = !group_by_cols.is_empty();
    let time_partition = PARSEABLE
        .get_stream(&body.stream, tenant_id)?
        .get_time_partition()
        .unwrap_or_else(|| DEFAULT_TIMESTAMP_KEY.into());
    let sql = if body.conditions.is_some() {
        body.get_df_sql(time_partition).await?
    } else {
        body.get_policy_df_sql(time_partition).await?
    };
    let query_request = Query {
        query: sql,
        start_time: body.start_time.clone(),
        end_time: body.end_time.clone(),
        send_null: true,
        fields: true,
        streaming: false,
        filter_tags: None,
    };
    let (records, _, _query_admission) =
        get_records_and_fields(&query_request, creds, tenant_id).await?;
    let records =
        records.ok_or_else(|| QueryError::CustomError("No data returned for counts SQL".into()))?;
    let json_records = record_batches_to_json(&records)?;
    let raw_records = json_records
        .into_iter()
        .map(Value::Object)
        .collect::<Vec<_>>();
    let counts_records: Vec<CountsRecord> =
        serde_json::from_value(serde_json::to_value(&raw_records)?)?;
    let start_time: ArrayRef = Arc::new(StringArray::from_iter_values(
        counts_records
            .iter()
            .map(|record| format!("{}+00:00", record.start_time)),
    ));
    let end_time: ArrayRef = Arc::new(StringArray::from_iter_values(
        counts_records
            .iter()
            .map(|record| format!("{}+00:00", record.end_time)),
    ));
    let count: ArrayRef = Arc::new(UInt64Array::from_iter_values(
        counts_records.iter().map(|record| record.count),
    ));
    let batch = RecordBatch::try_from_iter(vec![
        ("start_time", start_time),
        ("end_time", end_time),
        ("count", count),
    ])
    .map_err(|error| QueryError::CustomError(error.to_string()))?;
    let counts = record_batches_to_json(&[batch])?
        .into_iter()
        .map(Value::Object)
        .collect::<Vec<_>>();
    let counts = if has_groups {
        counts
            .into_iter()
            .enumerate()
            .map(|(index, mut record)| {
                if let (Value::Object(count), Some(Value::Object(raw))) =
                    (&mut record, raw_records.get(index))
                {
                    for column in &group_by_cols {
                        if let Some(value) = raw.get(column) {
                            count.insert(column.clone(), value.clone());
                        }
                    }
                }
                record
            })
            .collect()
    } else {
        counts
    };
    let mut fields = vec!["start_time", "end_time", "count"];
    fields.extend(group_by_cols.iter().map(String::as_str));

    Ok(web::Json(json!({
        "fields": fields,
        "records": counts,
    })))
}

/// Return count bins without bypassing row-level policy enforcement.
///
/// Manifest counts are safe only when the caller has unrestricted access. Restricted callers
/// execute an aggregate query so mandatory scan filters are applied before rows are counted.
pub async fn get_policy_aware_counts(
    body: &CountsRequest,
    creds: &SessionKey,
    tenant_id: &Option<String>,
) -> Result<Vec<CountsRecord>, QueryError> {
    if body.conditions.is_some() {
        return Err(QueryError::CustomError(
            "policy-aware count records do not support count conditions".to_string(),
        ));
    }
    let mandatory_filters =
        mandatory_filters_for_session(creds, tenant_id, std::slice::from_ref(&body.stream))
            .map_err(QueryError::RowPolicy)?;
    if mandatory_filters.is_empty() {
        return body.get_bin_density(tenant_id).await;
    }

    let time_partition = PARSEABLE
        .get_stream(&body.stream, tenant_id)?
        .get_time_partition()
        .unwrap_or_else(|| DEFAULT_TIMESTAMP_KEY.into());
    let query_request = Query {
        query: body.get_policy_df_sql(time_partition).await?,
        start_time: body.start_time.clone(),
        end_time: body.end_time.clone(),
        send_null: true,
        fields: true,
        streaming: false,
        filter_tags: None,
    };
    let (records, _, _query_admission) =
        get_records_and_fields(&query_request, creds, tenant_id).await?;
    let records =
        records.ok_or_else(|| QueryError::CustomError("No data returned for counts SQL".into()))?;
    let mut counts: Vec<CountsRecord> =
        serde_json::from_value(serde_json::to_value(record_batches_to_json(&records)?)?)?;
    for count in &mut counts {
        count.start_time.push_str("+00:00");
        count.end_time.push_str("+00:00");
    }
    Ok(counts)
}

pub async fn get_counts(
    req: HttpRequest,
    counts_request: Json<CountsRequest>,
) -> Result<impl Responder, QueryError> {
    let creds = extract_session_key_from_req(&req)?;
    let permissions = Users.get_permissions(&creds);
    let tenant_id = get_tenant_id_from_request(&req);
    let body = counts_request.into_inner();

    // does user have access to table?
    user_auth_for_datasets(&permissions, std::slice::from_ref(&body.stream), &tenant_id).await?;
    create_streams_for_distributed(vec![body.stream.clone()], &tenant_id).await?;
    let mandatory_filters =
        mandatory_filters_for_session(&creds, &tenant_id, std::slice::from_ref(&body.stream))
            .map_err(QueryError::RowPolicy)?;
    if let Some(conditions) = body
        .conditions
        .as_ref()
        .and_then(|conditions| conditions.conditions.as_ref())
    {
        let schema = PARSEABLE.get_stream(&body.stream, &tenant_id)?.get_schema();
        validate_conditions_against_mandatory_filters(
            &body.stream,
            conditions,
            schema.as_ref(),
            &mandatory_filters,
        )
        .map_err(QueryError::RowPolicy)?;
    }
    let has_mandatory_filters = !mandatory_filters.is_empty();
    // Track billing metrics for query calls
    let current_date = chrono::Utc::now().date_naive().to_string();
    increment_query_calls_by_date(
        &current_date,
        tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
    );
    // if the user has given a sql query (counts call with filters applied), then use this flow
    // this could include filters or group by
    if body.conditions.is_some() || has_mandatory_filters {
        return get_filtered_counts(&body, &creds, &tenant_id).await;
    }

    let mut records = body.get_bin_density(&tenant_id).await?;
    // Only standalone reads staging, so only it can fill the recent bins.
    if PARSEABLE.options.mode == Mode::All {
        let added_current = body.push_current_bin(&mut records);
        let (creds, tenant) = (&creds, &tenant_id);
        let recount = body.recount_staging_tail(&tenant_id, &mut records, |query| async move {
            let (batches, _, _admission) = get_records_and_fields(&query, creds, tenant).await?;
            Ok(record_batches_to_json(&batches.unwrap_or_default())?
                .into_iter()
                .map(Value::Object)
                .collect())
        });
        if let Err(err) = recount.await {
            warn!("counts staging tail failed, using manifest counts: {err}");
            if added_current {
                records.pop();
            }
        }
    }
    let res = json!({
        "fields": vec!["start_time", "end_time", "count"],
        "records": records,
    });
    Ok(web::Json(res))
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
    // Reconcile completed deletions before reloading distributed streams.
    for stream_name in &streams {
        if let Ok(stream) = PARSEABLE.get_stream(stream_name, tenant_id)
            && stream.is_deleting()
        {
            if PARSEABLE.options.mode == Mode::Query {
                crate::storage::object_storage::evict_deleted_query_stream(
                    PARSEABLE.storage.get_object_store().as_ref(),
                    &PARSEABLE.streams,
                    &crate::handlers::http::modal::query::querier_logstream::CREATE_STREAM_LOCK,
                    stream_name,
                    tenant_id,
                )
                .await?;
            }
            if PARSEABLE
                .get_stream(stream_name, tenant_id)
                .is_ok_and(|stream| stream.is_deleting())
            {
                return Err(QueryError::StreamNotFound(StreamNotFound(
                    stream_name.clone(),
                )));
            }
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

pub async fn into_query(
    query: &Query,
    session_state: &SessionState,
    time_range: TimeRange,
    mandatory_filters: crate::rbac::policy::MandatoryQueryFilters,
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
    let raw_logical_plan = session_state.create_logical_plan(&query.query).await?;
    verify_read_only_plan(&raw_logical_plan)?;

    Ok(crate::query::Query {
        raw_logical_plan,
        time_range,
        filter_tag: query.filter_tags.clone(),
        mandatory_filters,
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
    Execute(ExecuteError),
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
    #[error("Query blocked by RLS policy: {0}")]
    RowPolicy(String),
    #[error("No available queriers found")]
    NoAvailableQuerier,
    #[error("{0}")]
    ParserError(#[from] ParserError),
    #[error(transparent)]
    MetastoreError(#[from] MetastoreError),
}

impl actix_web::ResponseError for QueryError {
    fn status_code(&self) -> StatusCode {
        match self {
            QueryError::JsonParse(_) => StatusCode::INTERNAL_SERVER_ERROR,
            QueryError::Execute(e) => e.status_code(),
            QueryError::RowPolicy(_) => StatusCode::FORBIDDEN,
            QueryError::MetastoreError(e) => e.status_code(),
            _ => StatusCode::BAD_REQUEST,
        }
    }

    fn error_response(&self) -> actix_web::HttpResponse<actix_web::body::BoxBody> {
        actix_web::HttpResponse::build(self.status_code())
            .insert_header(ContentType::plaintext())
            .body(self.to_string())
    }
}

impl From<ExecuteError> for QueryError {
    fn from(value: ExecuteError) -> Self {
        match value {
            ExecuteError::Unauthorized(message) => Self::RowPolicy(message),
            error => Self::Execute(error),
        }
    }
}

impl From<reqwest::Error> for QueryError {
    fn from(value: reqwest::Error) -> Self {
        QueryError::Anyhow(anyhow::Error::msg(value.to_string()))
    }
}

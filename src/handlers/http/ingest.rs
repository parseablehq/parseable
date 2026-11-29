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

use std::collections::{HashMap, HashSet};

use actix_web::http::StatusCode;
use actix_web::web::{self, Json, Path};
use actix_web::{
    HttpRequest, HttpResponse,
    http::header::{ContentType, HeaderMap},
};
use arrow_array::RecordBatch;
use bytes::Bytes;
use chrono::Utc;
use once_cell::sync::Lazy;
use rayon::{ThreadPool, ThreadPoolBuilder};
use tokio::sync::oneshot;
use tracing::error;

use crate::event::error::EventError;
use crate::event::format::known_schema::{self, KNOWN_SCHEMA_LIST};
use crate::event::format::{self, EventFormat, LogSource, LogSourceEntry};
use crate::event::{self, FORMAT_KEY, USER_AGENT_KEY};
use crate::handlers::http::modal::utils::ingest_utils::{
    ingest_helper, otel_response, process_otel_content, validate_stream_for_ingestion,
};
use crate::handlers::{
    DATASET_TAGS_KEY, DatasetTag, EXTRACT_LOG_KEY, LOG_SOURCE_KEY, STREAM_NAME_HEADER_KEY,
    TELEMETRY_TYPE_KEY, TelemetryType, parse_ingest_dataset_tags,
    validate_agent_observability_constraints,
};
use crate::metadata::SchemaVersion;
use crate::metastore::MetastoreError;
use crate::option::Mode;
use crate::otel::logs::OTEL_LOG_KNOWN_FIELD_LIST;
use crate::otel::metrics::OTEL_METRICS_KNOWN_FIELD_LIST;
use crate::otel::traces::OTEL_TRACES_KNOWN_FIELD_LIST;
use crate::parseable::{PARSEABLE, StreamNotFound};
use crate::storage::{ObjectStorageError, StreamType};
use crate::utils::get_tenant_id_from_request;
use crate::utils::header_parsing::{ParseHeaderError, optional_header_str};
use crate::utils::json::{flatten::JsonFlattenError, strict::StrictValue};

use super::logstream::error::{CreateStreamError, StreamError};
use super::modal::utils::ingest_utils::{flatten_and_push_logs, get_custom_fields_from_header};
use super::users::dashboards::DashboardError;
use super::users::filters::FiltersError;

pub static INGESTION_THREADPOOL: Lazy<ThreadPool> = Lazy::new(|| {
    ThreadPoolBuilder::new()
        .build()
        .expect("Unable to create Rayon thread pool")
});

/// The dataset tags an ingestion request names in `X-P-Dataset-Tags`, for the
/// dataset it creates when the dataset does not exist yet: a comma-separated
/// list in which unknown names are dropped. Unlike an explicit stream creation,
/// only the first names of a long list are read, and nothing is logged per name.
///
/// Refused when it tags data that is not traces as `agent-observability`.
///
/// Only called for a request that is about to create its dataset. An existing
/// dataset keeps the tags it has, so for it the header is not read at all:
/// the same headers sent with every signal (one exporter configuration for
/// logs, metrics and traces) do not fail the signals a tag is not meant for.
pub fn dataset_tags_from_headers(
    headers: &HeaderMap,
    log_source: &LogSource,
) -> Result<Vec<DatasetTag>, PostError> {
    let dataset_tags = headers
        .get(DATASET_TAGS_KEY)
        .and_then(|value| value.to_str().ok())
        .map(parse_ingest_dataset_tags)
        .unwrap_or_default();

    if dataset_tags.contains(&DatasetTag::AgentObservability) {
        validate_agent_observability_constraints(std::slice::from_ref(log_source))
            .map_err(|message| PostError::Invalid(anyhow::anyhow!(message)))?;
    }

    Ok(dataset_tags)
}

/// Whether `stream_name` is a registered internal stream of the tenant. Same
/// answer as membership in `list_internal_streams`, with one map lookup and
/// one metadata read lock instead of one per stream of the tenant.
fn is_internal_stream(stream_name: &str, tenant_id: &Option<String>) -> bool {
    PARSEABLE
        .get_stream(stream_name, tenant_id)
        .is_ok_and(|stream| stream.get_stream_type() == StreamType::Internal)
}

// Handler for POST /api/v1/ingest
// ingests events by extracting stream name from header
// creates if stream does not exist
pub async fn ingest(
    req: HttpRequest,
    Json(json): Json<StrictValue>,
) -> Result<HttpResponse, PostError> {
    let Some(stream_name) = optional_header_str(req.headers(), STREAM_NAME_HEADER_KEY)? else {
        return Err(PostError::Header(ParseHeaderError::MissingStreamName));
    };
    let stream_name = stream_name.to_owned();
    let tenant_id = get_tenant_id_from_request(&req)?;
    // One stream lookup answers the internal-stream question directly; building
    // the tenant's list of internal stream names would lock every stream's
    // metadata on every request.
    if is_internal_stream(&stream_name, &tenant_id) {
        return Err(PostError::InternalStream(stream_name));
    }

    let log_source = req
        .headers()
        .get(LOG_SOURCE_KEY)
        .and_then(|h| h.to_str().ok())
        .map_or(LogSource::default(), LogSource::from);

    let telemetry_type = req
        .headers()
        .get(TELEMETRY_TYPE_KEY)
        .and_then(|h| h.to_str().ok())
        .map_or(TelemetryType::default(), TelemetryType::from);

    let extract_log = req.headers().get(EXTRACT_LOG_KEY).and_then(|h| {
        h.to_str()
            .ok()
            .map_or_else(|| None, |h| Some(h.to_string()))
    });

    if matches!(
        log_source,
        LogSource::OtelLogs | LogSource::OtelMetrics | LogSource::OtelTraces
    ) {
        error!(
            "Ingestion failed for stream {stream_name}: OTEL log sources are not supported on /api/v1/ingest endpoint"
        );
        return Err(PostError::OtelNotSupported(stream_name));
    }

    let mut p_custom_fields = get_custom_fields_from_header(&req);
    let mut json = json.into_inner();

    let fields = match &log_source {
        LogSource::Custom(src) => KNOWN_SCHEMA_LIST.extract_from_inline_log(
            &mut json,
            &mut p_custom_fields,
            src,
            extract_log.as_deref(),
        )?,
        _ => HashSet::new(),
    };

    let log_source_entry = LogSourceEntry::new(log_source.clone(), fields);

    PARSEABLE
        .create_stream_if_not_exists_with(
            &stream_name,
            StreamType::UserDefined,
            None,
            vec![log_source_entry.clone()],
            telemetry_type,
            &tenant_id,
            || dataset_tags_from_headers(req.headers(), &log_source),
            vec![],
        )
        .await
        .map_err(|e| {
            error!("Ingestion failed for stream {stream_name}: {e}");
            e
        })?;

    // if stream exists, fetch the stream log source
    // return error if the stream log source is otel traces or otel metrics
    validate_stream_for_ingestion(&stream_name, &log_source, &tenant_id).map_err(|e| {
        error!("Ingestion failed for stream {stream_name}: {e}");
        e
    })?;
    let stream = PARSEABLE.get_stream(&stream_name, &tenant_id)?;

    PARSEABLE
        .add_update_log_source(&stream_name, log_source_entry, &tenant_id)
        .await
        .map_err(|e| {
            error!("Ingestion failed for stream {stream_name}: {e}");
            e
        })?;

    let time_partition = stream.get_time_partition();

    let (s, r) = oneshot::channel();
    rayon::spawn(move || {
        let res = ingest_helper(
            stream_name,
            tenant_id,
            log_source,
            telemetry_type,
            p_custom_fields,
            json,
            time_partition,
        );
        let _ = s.send(res);
    });

    if let Err(e) = r.await.map_err(|e| PostError::CustomError(e.to_string()))? {
        Err(e)
    } else {
        Ok(HttpResponse::Ok().finish())
    }
}

pub async fn ingest_internal_stream(
    stream_name: String,
    body: Bytes,
    tenant_id: &Option<String>,
) -> Result<(), PostError> {
    let size: usize = body.len();
    let json: StrictValue = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => {
            error!("Ingestion failed for stream {stream_name}: malformed JSON in request body");
            return Err(PostError::SerdeError(e));
        }
    };
    let schema = PARSEABLE
        .get_stream(&stream_name, tenant_id)?
        .get_schema_raw();
    let mut p_custom_fields = HashMap::new();
    p_custom_fields.insert(USER_AGENT_KEY.to_string(), "parseable".to_string());
    p_custom_fields.insert(FORMAT_KEY.to_string(), LogSource::Json.to_string());
    // For internal streams, use old schema
    format::json::Event::new(json.into_inner(), Utc::now())
        .into_event(
            stream_name,
            size as u64,
            &schema,
            false,
            None,
            None,
            SchemaVersion::V0,
            StreamType::Internal,
            &p_custom_fields,
            TelemetryType::Logs,
            tenant_id,
            true,
        )?
        .process()?;

    Ok(())
}

// Common validation and setup for OTEL ingestion. The endpoint determines the log source, so
// clients do not need to provide x-p-log-source. A stream this creates gets `dataset_tags`
// and the tags the request names in `X-P-Dataset-Tags`.
pub async fn setup_otel_stream(
    req: &HttpRequest,
    log_source: LogSource,
    known_fields: &[&str],
    telemetry_type: TelemetryType,
    dataset_tags: Vec<DatasetTag>,
    dataset_labels: Vec<String>,
) -> Result<(String, LogSource, LogSourceEntry, Option<String>), PostError> {
    let Some(stream_name) = optional_header_str(req.headers(), STREAM_NAME_HEADER_KEY)? else {
        return Err(PostError::Header(ParseHeaderError::MissingStreamName));
    };

    let stream_name = stream_name.to_owned();

    let log_source_entry = LogSourceEntry::new(
        log_source.clone(),
        known_fields.iter().map(|&s| s.to_string()).collect(),
    );

    let tenant_id = get_tenant_id_from_request(req)?;
    // The OTLP endpoints authorize `Action::Ingest` against the header stream,
    // and `check_auth` matches any stream-scoped permission against internal
    // streams, so refuse them here exactly like the `/api/v1/ingest` and
    // `/api/v1/logstream/{name}` handlers do. One stream lookup answers this
    // directly instead of locking every stream of the tenant to list the
    // internal stream names.
    if is_internal_stream(&stream_name, &tenant_id) {
        return Err(PostError::InternalStream(stream_name));
    }
    PARSEABLE
        .create_stream_if_not_exists_with(
            &stream_name,
            StreamType::UserDefined,
            None,
            vec![log_source_entry.clone()],
            telemetry_type,
            &tenant_id,
            // The caller's tags, and those the request names in its header
            || {
                let mut tags = dataset_tags;
                for tag in dataset_tags_from_headers(req.headers(), &log_source)? {
                    if !tags.contains(&tag) {
                        tags.push(tag);
                    }
                }
                Ok(tags)
            },
            dataset_labels,
        )
        .await?;
    let mut time_partition = None;
    // Validate stream compatibility
    if let Ok(stream) = PARSEABLE.get_stream(&stream_name, &tenant_id) {
        match log_source {
            LogSource::OtelLogs => {
                // For logs, reject if stream is metrics or traces
                stream
                    .get_log_source()
                    .iter()
                    .find(|&stream_log_source_entry| {
                        stream_log_source_entry.log_source_format != LogSource::OtelTraces
                            && stream_log_source_entry.log_source_format != LogSource::OtelMetrics
                    })
                    .ok_or(PostError::IncorrectLogFormat(stream_name.clone()))?;
            }
            LogSource::OtelMetrics | LogSource::OtelTraces => {
                // For metrics/traces, only allow same type
                stream
                    .get_log_source()
                    .iter()
                    .find(|&stream_log_source_entry| {
                        stream_log_source_entry.log_source_format == log_source
                    })
                    .ok_or(PostError::IncorrectLogFormat(stream_name.clone()))?;
            }
            _ => {}
        }

        time_partition = stream.get_time_partition();
    }

    PARSEABLE
        .add_update_log_source(&stream_name, log_source_entry.clone(), &tenant_id)
        .await?;

    Ok((stream_name, log_source, log_source_entry, time_partition))
}

// Handler for POST /v1/logs to ingest OTEL logs
// ingests events by extracting stream name from header
// creates if stream does not exist
pub async fn handle_otel_logs_ingestion(
    req: HttpRequest,
    body: web::Bytes,
) -> Result<HttpResponse, PostError> {
    let (stream_name, log_source, ..) = setup_otel_stream(
        &req,
        LogSource::OtelLogs,
        &OTEL_LOG_KNOWN_FIELD_LIST,
        TelemetryType::Logs,
        vec![],
        vec![],
    )
    .await
    .map_err(|e| {
        error!("OTEL logs ingestion failed: {e}");
        e
    })?;

    let ingested =
        process_otel_content(&req, body, &stream_name, &log_source, TelemetryType::Logs).await?;

    Ok(otel_response(&req, TelemetryType::Logs, &ingested))
}

// Handler for POST /v1/metrics to ingest OTEL metrics
// ingests events by extracting stream name from header
// creates if stream does not exist
pub async fn handle_otel_metrics_ingestion(
    req: HttpRequest,
    body: web::Bytes,
) -> Result<HttpResponse, PostError> {
    let (stream_name, log_source, ..) = setup_otel_stream(
        &req,
        LogSource::OtelMetrics,
        &OTEL_METRICS_KNOWN_FIELD_LIST,
        TelemetryType::Metrics,
        vec![],
        vec![],
    )
    .await
    .map_err(|e| {
        error!("OTEL metrics ingestion failed: {e}");
        e
    })?;

    let ingested = process_otel_content(
        &req,
        body,
        &stream_name,
        &log_source,
        TelemetryType::Metrics,
    )
    .await?;

    Ok(otel_response(&req, TelemetryType::Metrics, &ingested))
}

// Handler for POST /v1/traces to ingest OTEL traces
// ingests events by extracting stream name from header
// creates if stream does not exist
pub async fn handle_otel_traces_ingestion(
    req: HttpRequest,
    body: web::Bytes,
) -> Result<HttpResponse, PostError> {
    let (stream_name, log_source, ..) = setup_otel_stream(
        &req,
        LogSource::OtelTraces,
        &OTEL_TRACES_KNOWN_FIELD_LIST,
        TelemetryType::Traces,
        vec![],
        vec![],
    )
    .await
    .map_err(|e| {
        error!("OTEL traces ingestion failed: {e}");
        e
    })?;

    let ingested =
        process_otel_content(&req, body, &stream_name, &log_source, TelemetryType::Traces).await?;

    Ok(otel_response(&req, TelemetryType::Traces, &ingested))
}

// Handler for POST /api/v1/logstream/{logstream}
// only ingests events into the specified logstream
// fails if the logstream does not exist
pub async fn post_event(
    req: HttpRequest,
    logstream: Path<String>,
    Json(json): Json<StrictValue>,
) -> Result<HttpResponse, PostError> {
    let stream_name = logstream.into_inner();
    let tenant_id = get_tenant_id_from_request(&req)?;
    // One stream lookup instead of locking every stream of the tenant to list
    // the internal stream names.
    if is_internal_stream(&stream_name, &tenant_id) {
        return Err(PostError::InternalStream(stream_name));
    }
    if !PARSEABLE.streams.contains(&stream_name, &tenant_id) {
        // For distributed deployments, if the stream not found in memory map,
        // check if it exists in the storage
        // create stream and schema from storage
        if PARSEABLE.options.mode != Mode::All {
            match PARSEABLE
                .create_stream_and_schema_from_storage(&stream_name, &tenant_id)
                .await
            {
                Ok(true) => {}
                Ok(false) => return Err(StreamNotFound(stream_name.clone()).into()),
                Err(e) => return Err(e.into()),
            }
        } else {
            return Err(StreamNotFound(stream_name.clone()).into());
        }
    }

    let log_source = req
        .headers()
        .get(LOG_SOURCE_KEY)
        .and_then(|h| h.to_str().ok())
        .map_or(LogSource::default(), LogSource::from);

    let extract_log = req
        .headers()
        .get(EXTRACT_LOG_KEY)
        .and_then(|h| h.to_str().ok());
    let mut p_custom_fields = get_custom_fields_from_header(&req);
    let mut json = json.into_inner();
    match &log_source {
        LogSource::OtelLogs | LogSource::OtelMetrics | LogSource::OtelTraces => {
            error!(
                "Ingestion failed for stream {stream_name}: OTEL log sources are not supported on /api/v1/logstream endpoint"
            );
            return Err(PostError::OtelNotSupported(stream_name));
        }
        LogSource::Custom(src) => {
            if let Err(e) = KNOWN_SCHEMA_LIST.extract_from_inline_log(
                &mut json,
                &mut p_custom_fields,
                src,
                extract_log,
            ) {
                error!("Ingestion failed for stream {stream_name}: {e}");
                return Err(e.into());
            }
        }
        _ => {}
    }

    // if stream exists, fetch the stream log source
    // return error if the stream log source is otel traces or otel metrics or otel logs
    if let Err(e) = validate_stream_for_ingestion(&stream_name, &log_source, &tenant_id) {
        error!("Ingestion failed for stream {stream_name}: {e}");
        return Err(e);
    }

    if let Err(e) = flatten_and_push_logs(
        json,
        &stream_name,
        &log_source,
        &p_custom_fields,
        None,
        TelemetryType::Logs,
        &tenant_id,
    ) {
        error!("Ingestion failed for stream {stream_name}: {e}");
        return Err(e);
    }

    Ok(HttpResponse::Ok().finish())
}

pub async fn push_logs_unchecked(
    batches: RecordBatch,
    stream_name: &str,
) -> Result<event::Event, PostError> {
    let unchecked_event = event::Event {
        rb: batches,
        stream_name: stream_name.to_string(),
        origin_format: "json",
        origin_size: 0,
        parsed_timestamp: Utc::now().naive_utc(),
        time_partition: None,
        is_first_event: true,                    // NOTE: Maybe should be false
        custom_partition_values: HashMap::new(), // should be an empty map for unchecked push
        stream_type: StreamType::UserDefined,
        telemetry_type: TelemetryType::Logs,
        tenant_id: None,
    };
    unchecked_event.process_unchecked()?;

    Ok(unchecked_event)
}

#[derive(Debug, thiserror::Error)]
pub enum PostError {
    #[error("{0}")]
    StreamNotFound(#[from] StreamNotFound),
    #[error("Could not deserialize into JSON object, {0}")]
    SerdeError(#[from] serde_json::Error),
    #[error("Header Error: {0}")]
    Header(#[from] ParseHeaderError),
    #[error("Event Error: {0}")]
    Event(#[source] EventError),
    #[error("Invalid Request: {0}")]
    Invalid(#[from] anyhow::Error),
    #[error("{0}")]
    CreateStream(#[from] CreateStreamError),
    #[allow(unused)]
    #[error("Error: {0}")]
    CustomError(String),
    #[error("Error: {0}")]
    NetworkError(#[from] reqwest::Error),
    #[error("ObjectStorageError: {0}")]
    ObjectStorageError(#[from] ObjectStorageError),
    #[error("Error: {0}")]
    FiltersError(#[from] FiltersError),
    #[error("Error: {0}")]
    DashboardError(#[from] DashboardError),
    #[error("Error: {0}")]
    StreamError(#[from] StreamError),
    #[error("Error: {0}")]
    JsonFlattenError(#[from] JsonFlattenError),
    #[error(
        "Ingestion failed for stream {0}. Use the endpoints `/v1/logs` for otel logs, `/v1/metrics` for otel metrics and `/v1/traces` for otel traces"
    )]
    OtelNotSupported(String),
    #[error("The stream {0} is reserved for internal use and cannot be ingested into")]
    InternalStream(String),
    #[error("Ingestion is not allowed in Query mode")]
    IngestionNotAllowed,
    #[error("Missing field for time partition in json: {0}")]
    MissingTimePartition(String),
    #[error("{0}")]
    KnownFormat(#[from] known_schema::Error),
    #[error(
        "Ingestion is not allowed to stream {0} as it is already associated with a different OTEL format"
    )]
    IncorrectLogFormat(String),
    #[error(
        "Failed to ingest events in dataset {0}. Total number of fields {1} exceeds the permissible limit of {2}. We recommend creating a new dataset beyond {2} for better query performance."
    )]
    FieldsCountLimitExceeded(String, usize, usize),
    #[error("Invalid query parameter")]
    InvalidQueryParameter,
    #[error("Missing query parameter")]
    MissingQueryParameter,
    #[error(transparent)]
    MetastoreError(#[from] MetastoreError),
    #[error("Stream {0} is being deleted, please retry after some time")]
    StreamBeingDeleted(String),
}

impl From<EventError> for PostError {
    fn from(err: EventError) -> Self {
        match err {
            // A client error, so it must not surface as a generic event failure
            EventError::FieldsCountLimitExceeded(stream_name, count, limit) => {
                PostError::FieldsCountLimitExceeded(stream_name, count, limit)
            }
            err => PostError::Event(err),
        }
    }
}

impl actix_web::ResponseError for PostError {
    fn status_code(&self) -> StatusCode {
        use PostError::*;
        match self {
            SerdeError(_)
            | Header(_)
            | Invalid(_)
            | InternalStream(_)
            | IngestionNotAllowed
            | MissingTimePartition(_)
            | KnownFormat(_)
            | IncorrectLogFormat(_)
            | FieldsCountLimitExceeded(_, _, _)
            | InvalidQueryParameter
            | MissingQueryParameter
            | CreateStream(CreateStreamError::StreamNameValidation(_))
            | StreamError(super::logstream::error::StreamError::Header(_))
            | DashboardError(super::users::dashboards::DashboardError::Header(_))
            | OtelNotSupported(_) => StatusCode::BAD_REQUEST,

            StreamError(super::logstream::error::StreamError::HeaderBuild(e)) => {
                actix_web::ResponseError::status_code(e)
            }

            JsonFlattenError(e) if e.is_limit_exceeded() => StatusCode::BAD_REQUEST,

            ObjectStorageError(e) => e.http_status(),
            CreateStream(CreateStreamError::Storage { err, .. }) => err.http_status(),
            StreamError(super::logstream::error::StreamError::Storage(
                e @ (crate::storage::ObjectStorageError::MetastoreUnavailable(_)
                | crate::storage::ObjectStorageError::StreamDeleting),
            )) => e.http_status(),
            Event(_) | CreateStream(_) | CustomError(_) | NetworkError(_) | DashboardError(_)
            | FiltersError(_) | StreamError(_) | JsonFlattenError(_) => {
                StatusCode::INTERNAL_SERVER_ERROR
            }

            StreamNotFound(_) => StatusCode::NOT_FOUND,

            StreamBeingDeleted(_) => StatusCode::CONFLICT,

            MetastoreError(e) => e.status_code(),
        }
    }

    fn error_response(&self) -> actix_web::HttpResponse<actix_web::body::BoxBody> {
        match self {
            PostError::MetastoreError(metastore_error) => {
                actix_web::HttpResponse::build(metastore_error.status_code())
                    .insert_header(ContentType::json())
                    .json(metastore_error.to_detail())
            }
            _ => actix_web::HttpResponse::build(self.status_code())
                .insert_header(ContentType::plaintext())
                .body(self.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {

    use arrow::datatypes::Int64Type;
    use arrow_array::{ArrayRef, Float64Array, Int64Array, ListArray, StringArray};
    use arrow_schema::{DataType, Field};
    use chrono::Utc;
    use serde_json::json;
    use std::{collections::HashMap, sync::Arc};

    use crate::{
        event::format::{EventFormat, json},
        metadata::SchemaVersion,
    };

    trait TestExt {
        fn as_int64_arr(&self) -> Option<&Int64Array>;
        fn as_float64_arr(&self) -> Option<&Float64Array>;
        fn as_utf8_arr(&self) -> Option<&StringArray>;
    }

    impl TestExt for ArrayRef {
        fn as_int64_arr(&self) -> Option<&Int64Array> {
            self.as_any().downcast_ref()
        }

        fn as_float64_arr(&self) -> Option<&Float64Array> {
            self.as_any().downcast_ref()
        }

        fn as_utf8_arr(&self) -> Option<&StringArray> {
            self.as_any().downcast_ref()
        }
    }

    fn fields_to_map(iter: impl Iterator<Item = Field>) -> HashMap<String, Arc<Field>> {
        iter.map(|x| (x.name().clone(), Arc::new(x))).collect()
    }

    #[test]
    fn basic_object_into_rb() {
        let json = json!({
            "c": 4.23,
            "a": 1,
            "b": "hello",
        });

        let (rb, _) = json::Event::new(json, Utc::now())
            .into_recordbatch(
                &HashMap::default(),
                false,
                None,
                SchemaVersion::V0,
                &HashMap::new(),
                true,
            )
            .unwrap();

        assert_eq!(rb.num_rows(), 1);
        assert_eq!(rb.num_columns(), 4);
        assert_eq!(
            rb.column_by_name("a").unwrap().as_int64_arr().unwrap(),
            &Int64Array::from_iter([1])
        );
        assert_eq!(
            rb.column_by_name("b").unwrap().as_utf8_arr().unwrap(),
            &StringArray::from_iter_values(["hello"])
        );
        assert_eq!(
            rb.column_by_name("c").unwrap().as_float64_arr().unwrap(),
            &Float64Array::from_iter([4.23])
        );
    }

    #[test]
    fn basic_object_with_null_into_rb() {
        let json = json!({
            "a": 1,
            "b": "hello",
            "c": null
        });

        let (rb, _) = json::Event::new(json, Utc::now())
            .into_recordbatch(
                &HashMap::default(),
                false,
                None,
                SchemaVersion::V0,
                &HashMap::new(),
                true,
            )
            .unwrap();

        assert_eq!(rb.num_rows(), 1);
        assert_eq!(rb.num_columns(), 3);
        assert_eq!(
            rb.column_by_name("a").unwrap().as_int64_arr().unwrap(),
            &Int64Array::from_iter([1])
        );
        assert_eq!(
            rb.column_by_name("b").unwrap().as_utf8_arr().unwrap(),
            &StringArray::from_iter_values(["hello"])
        );
    }

    #[test]
    fn basic_object_derive_schema_into_rb() {
        let json = json!({
            "a": 1,
            "b": "hello",
        });

        let schema = fields_to_map(
            [
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Utf8, true),
                Field::new("c", DataType::Float64, true),
            ]
            .into_iter(),
        );

        let (rb, _) = json::Event::new(json, Utc::now())
            .into_recordbatch(
                &schema,
                false,
                None,
                SchemaVersion::V0,
                &HashMap::new(),
                true,
            )
            .unwrap();

        assert_eq!(rb.num_rows(), 1);
        assert_eq!(rb.num_columns(), 3);
        assert_eq!(
            rb.column_by_name("a").unwrap().as_int64_arr().unwrap(),
            &Int64Array::from_iter([1])
        );
        assert_eq!(
            rb.column_by_name("b").unwrap().as_utf8_arr().unwrap(),
            &StringArray::from_iter_values(["hello"])
        );
    }

    #[test]
    fn basic_object_schema_mismatch() {
        let json = json!({
            "a": 1,
            "b": 1, // type mismatch
        });

        let schema = fields_to_map(
            [
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Utf8, true),
                Field::new("c", DataType::Float64, true),
            ]
            .into_iter(),
        );

        assert!(
            json::Event::new(json, Utc::now())
                .into_recordbatch(
                    &schema,
                    false,
                    None,
                    SchemaVersion::V0,
                    &HashMap::new(),
                    true
                )
                .is_ok() // schema will have new field called b_int64 and the original b will be ignored since it has type mismatch
        );
    }

    #[test]
    fn empty_object() {
        let json = json!({});

        let schema = fields_to_map(
            [
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Utf8, true),
                Field::new("c", DataType::Float64, true),
            ]
            .into_iter(),
        );

        let (rb, _) = json::Event::new(json, Utc::now())
            .into_recordbatch(
                &schema,
                false,
                None,
                SchemaVersion::V0,
                &HashMap::new(),
                true,
            )
            .unwrap();

        assert_eq!(rb.num_rows(), 1);
        assert_eq!(rb.num_columns(), 1);
    }

    #[test]
    fn array_into_recordbatch_inffered_schema() {
        let json = json!([
            {
                "b": "hello",
            },
            {
                "b": "hello",
                "a": 1,
                "c": 1
            },
            {
                "a": 1,
                "b": "hello",
                "c": null
            },
        ]);

        let (rb, _) = json::Event::new(json, Utc::now())
            .into_recordbatch(
                &HashMap::default(),
                false,
                None,
                SchemaVersion::V0,
                &HashMap::new(),
                true,
            )
            .unwrap();

        assert_eq!(rb.num_rows(), 3);
        assert_eq!(rb.num_columns(), 4);

        let schema = rb.schema();
        let fields = &schema.fields;

        assert_eq!(&*fields[1], &Field::new("a", DataType::Int64, true));
        assert_eq!(&*fields[2], &Field::new("b", DataType::Utf8, true));
        assert_eq!(&*fields[3], &Field::new("c", DataType::Int64, true));

        assert_eq!(
            rb.column_by_name("a").unwrap().as_int64_arr().unwrap(),
            &Int64Array::from(vec![None, Some(1), Some(1)])
        );
        assert_eq!(
            rb.column_by_name("b").unwrap().as_utf8_arr().unwrap(),
            &StringArray::from(vec![Some("hello"), Some("hello"), Some("hello"),])
        );
        assert_eq!(
            rb.column_by_name("c").unwrap().as_int64_arr().unwrap(),
            &Int64Array::from(vec![None, Some(1), None])
        );
    }

    #[test]
    fn arr_with_null_into_rb() {
        let json = json!([
            {
                "c": null,
                "b": "hello",
                "a": null
            },
            {
                "a": 1,
                "c": 1.22,
                "b": "hello"
            },
            {
                "b": "hello",
                "a": 1,
                "c": null
            },
        ]);

        let (rb, _) = json::Event::new(json, Utc::now())
            .into_recordbatch(
                &HashMap::default(),
                false,
                None,
                SchemaVersion::V0,
                &HashMap::new(),
                true,
            )
            .unwrap();

        assert_eq!(rb.num_rows(), 3);
        assert_eq!(rb.num_columns(), 4);
        assert_eq!(
            rb.column_by_name("a").unwrap().as_int64_arr().unwrap(),
            &Int64Array::from(vec![None, Some(1), Some(1)])
        );
        assert_eq!(
            rb.column_by_name("b").unwrap().as_utf8_arr().unwrap(),
            &StringArray::from(vec![Some("hello"), Some("hello"), Some("hello"),])
        );
        assert_eq!(
            rb.column_by_name("c").unwrap().as_float64_arr().unwrap(),
            &Float64Array::from(vec![None, Some(1.22), None,])
        );
    }

    #[test]
    fn arr_with_null_derive_schema_into_rb() {
        let json = json!([
            {
                "c": null,
                "b": "hello",
                "a": null
            },
            {
                "a": 1,
                "c": 1.22,
                "b": "hello"
            },
            {
                "b": "hello",
                "a": 1,
                "c": null
            },
        ]);

        let schema = fields_to_map(
            [
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Utf8, true),
                Field::new("c", DataType::Float64, true),
            ]
            .into_iter(),
        );

        let (rb, _) = json::Event::new(json, Utc::now())
            .into_recordbatch(
                &schema,
                false,
                None,
                SchemaVersion::V0,
                &HashMap::new(),
                true,
            )
            .unwrap();

        assert_eq!(rb.num_rows(), 3);
        assert_eq!(rb.num_columns(), 4);
        assert_eq!(
            rb.column_by_name("a").unwrap().as_int64_arr().unwrap(),
            &Int64Array::from(vec![None, Some(1), Some(1)])
        );
        assert_eq!(
            rb.column_by_name("b").unwrap().as_utf8_arr().unwrap(),
            &StringArray::from(vec![Some("hello"), Some("hello"), Some("hello"),])
        );
        assert_eq!(
            rb.column_by_name("c").unwrap().as_float64_arr().unwrap(),
            &Float64Array::from(vec![None, Some(1.22), None,])
        );
    }

    #[test]
    fn arr_schema_mismatch_auto_routes_to_typed_sibling() {
        // Storage has c: Float64. Record 2 has c: 1 (int). In V0, ints aren't
        // compatible with Float64, so the per-record rename routes that record
        // to a c_int64 sibling column. Record 1's c: 1.24 stays in c.
        let json = json!([
            { "a": null, "b": "hello", "c": 1.24 },
            { "a": 1,    "b": "hello", "c": 1 },
            { "a": 1,    "b": "hello", "c": null },
        ]);

        let schema = fields_to_map(
            [
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Utf8, true),
                Field::new("c", DataType::Float64, true),
            ]
            .into_iter(),
        );

        let (rb, _) = json::Event::new(json, Utc::now())
            .into_recordbatch(
                &schema,
                false,
                None,
                SchemaVersion::V0,
                &HashMap::new(),
                true,
            )
            .expect("batch should succeed via per-record type rename");

        assert_eq!(rb.num_rows(), 3);
        // Original c keeps the float; the int got routed to c_int64.
        assert!(rb.column_by_name("c").is_some());
        assert!(rb.column_by_name("c_int64").is_some());
    }

    #[test]
    fn arr_obj_with_nested_type() {
        let json = json!([
            {
                "a": 1,
                "b": "hello",
            },
            {
                "a": 1,
                "b": "hello",
            },
            {
                "a": 1,
                "b": "hello",
                "c_a": [1],
            },
            {
                "a": 1,
                "b": "hello",
                "c_a": [1],
                "c_b": [2],
            },
        ]);

        let (rb, _) = json::Event::new(json, Utc::now())
            .into_recordbatch(
                &HashMap::default(),
                false,
                None,
                SchemaVersion::V0,
                &HashMap::new(),
                true,
            )
            .unwrap();
        assert_eq!(rb.num_rows(), 4);
        assert_eq!(rb.num_columns(), 5);
        assert_eq!(
            rb.column_by_name("a").unwrap().as_int64_arr().unwrap(),
            &Int64Array::from(vec![Some(1), Some(1), Some(1), Some(1)])
        );
        assert_eq!(
            rb.column_by_name("b").unwrap().as_utf8_arr().unwrap(),
            &StringArray::from(vec![
                Some("hello"),
                Some("hello"),
                Some("hello"),
                Some("hello")
            ])
        );

        assert_eq!(
            rb.column_by_name("c_a")
                .unwrap()
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap(),
            &ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
                None,
                None,
                Some(vec![Some(1i64)]),
                Some(vec![Some(1)])
            ])
        );

        assert_eq!(
            rb.column_by_name("c_b")
                .unwrap()
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap(),
            &ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
                None,
                None,
                None,
                Some(vec![Some(2i64)])
            ])
        );
    }

    #[test]
    fn arr_obj_with_nested_type_v1() {
        let json = json!([
            {
                "a": 1,
                "b": "hello",
            },
            {
                "a": 1,
                "b": "hello",
            },
            {
                "a": 1,
                "b": "hello",
                "c_a": 1,
            },
            {
                "a": 1,
                "b": "hello",
                "c_a": 1,
                "c_b": 2,
            },
        ]);

        let (rb, _) = json::Event::new(json, Utc::now())
            .into_recordbatch(
                &HashMap::default(),
                false,
                None,
                SchemaVersion::V1,
                &HashMap::new(),
                true,
            )
            .unwrap();

        assert_eq!(rb.num_rows(), 4);
        assert_eq!(rb.num_columns(), 5);
        assert_eq!(
            rb.column_by_name("a").unwrap().as_float64_arr().unwrap(),
            &Float64Array::from(vec![Some(1.0), Some(1.0), Some(1.0), Some(1.0)])
        );
        assert_eq!(
            rb.column_by_name("b").unwrap().as_utf8_arr().unwrap(),
            &StringArray::from(vec![
                Some("hello"),
                Some("hello"),
                Some("hello"),
                Some("hello")
            ])
        );

        assert_eq!(
            rb.column_by_name("c_a").unwrap().as_float64_arr().unwrap(),
            &Float64Array::from(vec![None, None, Some(1.0), Some(1.0)])
        );

        assert_eq!(
            rb.column_by_name("c_b").unwrap().as_float64_arr().unwrap(),
            &Float64Array::from(vec![None, None, None, Some(2.0)])
        );
    }

    #[test]
    fn field_limit_event_error_is_bad_request() {
        use actix_web::{ResponseError, http::StatusCode};

        use super::PostError;
        use crate::event::error::EventError;

        let err = PostError::from(EventError::FieldsCountLimitExceeded(
            "logs".to_owned(),
            1001,
            1000,
        ));

        assert!(matches!(
            &err,
            PostError::FieldsCountLimitExceeded(name, 1001, 1000) if name == "logs"
        ));
        assert_eq!(err.status_code(), StatusCode::BAD_REQUEST);
        let message = err.to_string();
        assert!(message.contains("logs"), "{message}");
        assert!(message.contains("1001"), "{message}");
        assert!(message.contains("1000"), "{message}");
    }

    #[test]
    fn other_event_errors_stay_server_errors() {
        use actix_web::{ResponseError, http::StatusCode};
        use arrow_schema::ArrowError;

        use super::PostError;
        use crate::{event::error::EventError, parseable::StagingError};

        let err = PostError::from(EventError::Staging(StagingError::Arrow(
            ArrowError::SchemaError("conflict".to_owned()),
        )));

        assert!(matches!(err, PostError::Event(EventError::Staging(_))));
        assert_eq!(err.status_code(), StatusCode::INTERNAL_SERVER_ERROR);
        assert!(std::error::Error::source(&err).is_some());
    }

    #[test]
    fn flatten_limit_errors_are_bad_requests() {
        use actix_web::{ResponseError, http::StatusCode};

        use super::PostError;
        use crate::utils::json::flatten::JsonFlattenError;

        for limit in [
            JsonFlattenError::RowsPerEventLimitExceeded(1000),
            JsonFlattenError::RowsPerRequestLimitExceeded(10_000),
            JsonFlattenError::BytesPerRequestLimitExceeded(64),
        ] {
            let message = limit.to_string();
            let error = PostError::JsonFlattenError(limit);
            assert_eq!(error.status_code(), StatusCode::BAD_REQUEST);
            assert!(error.to_string().contains(&message));
        }
        // Limit errors from the JSON and Kinesis paths arrive wrapped in anyhow
        let error = PostError::Invalid(JsonFlattenError::RowsPerEventLimitExceeded(1).into());
        assert_eq!(error.status_code(), StatusCode::BAD_REQUEST);
        // Other flatten errors keep their status
        assert_eq!(
            PostError::JsonFlattenError(JsonFlattenError::ExpectedObjectInArray).status_code(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }
}

#[cfg(test)]
mod header_error_tests {
    use actix_web::{
        ResponseError,
        http::{StatusCode, header::HeaderValue},
        test::TestRequest,
        web::Json,
    };

    use super::*;
    use crate::handlers::TENANT_ID;
    use crate::utils::header_parsing::HeaderBuildError;

    fn non_ascii() -> HeaderValue {
        HeaderValue::from_bytes(b"name\xff").expect("obs-text is a valid header value")
    }

    fn empty_body() -> Json<StrictValue> {
        Json(serde_json::from_str("{}").expect("empty object is strict JSON"))
    }

    #[actix_web::test]
    async fn ingest_rejects_non_ascii_stream_header_with_400() {
        let req = TestRequest::default()
            .insert_header((STREAM_NAME_HEADER_KEY, non_ascii()))
            .to_http_request();
        let err = ingest(req, empty_body()).await.unwrap_err();
        assert!(matches!(
            err,
            PostError::Header(ParseHeaderError::InvalidValue)
        ));
        assert_eq!(err.status_code(), StatusCode::BAD_REQUEST);
    }

    #[actix_web::test]
    async fn ingest_missing_stream_header_is_still_missing() {
        let req = TestRequest::default().to_http_request();
        let err = ingest(req, empty_body()).await.unwrap_err();
        assert!(matches!(
            err,
            PostError::Header(ParseHeaderError::MissingStreamName)
        ));
    }

    #[actix_web::test]
    async fn ingest_rejects_malformed_tenant_with_400() {
        let req = TestRequest::default()
            .insert_header((STREAM_NAME_HEADER_KEY, "app"))
            .insert_header((TENANT_ID, non_ascii()))
            .to_http_request();
        let err = ingest(req, empty_body()).await.unwrap_err();
        assert!(matches!(
            err,
            PostError::Header(ParseHeaderError::InvalidTenantId)
        ));
        assert_eq!(err.status_code(), StatusCode::BAD_REQUEST);
    }

    #[actix_web::test]
    async fn post_event_rejects_malformed_tenant_with_400() {
        let req = TestRequest::default()
            .insert_header((TENANT_ID, non_ascii()))
            .to_http_request();
        let err = post_event(req, Path::from("app".to_owned()), empty_body())
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            PostError::Header(ParseHeaderError::InvalidTenantId)
        ));
    }

    #[actix_web::test]
    async fn setup_otel_stream_rejects_bad_stream_and_tenant_headers() {
        let req = TestRequest::default()
            .insert_header((STREAM_NAME_HEADER_KEY, non_ascii()))
            .to_http_request();
        let Err(err) = setup_otel_stream(
            &req,
            LogSource::OtelLogs,
            &[],
            TelemetryType::Logs,
            vec![],
            vec![],
        )
        .await
        else {
            panic!("bad header must be rejected");
        };
        assert!(matches!(
            err,
            PostError::Header(ParseHeaderError::InvalidValue)
        ));

        let req = TestRequest::default()
            .insert_header((STREAM_NAME_HEADER_KEY, "otel"))
            .insert_header((TENANT_ID, non_ascii()))
            .to_http_request();
        let Err(err) = setup_otel_stream(
            &req,
            LogSource::OtelLogs,
            &[],
            TelemetryType::Logs,
            vec![],
            vec![],
        )
        .await
        else {
            panic!("bad header must be rejected");
        };
        assert!(matches!(
            err,
            PostError::Header(ParseHeaderError::InvalidTenantId)
        ));
    }

    #[test]
    fn nested_header_errors_keep_their_status() {
        let stream_header =
            PostError::StreamError(StreamError::Header(ParseHeaderError::InvalidTenantId));
        assert_eq!(stream_header.status_code(), StatusCode::BAD_REQUEST);

        let stream_input = PostError::StreamError(StreamError::HeaderBuild(
            HeaderBuildError::Input(ParseHeaderError::InvalidTenantId),
        ));
        assert_eq!(stream_input.status_code(), StatusCode::BAD_REQUEST);

        let stream_internal = PostError::StreamError(StreamError::HeaderBuild(
            HeaderBuildError::Internal("user id"),
        ));
        assert_eq!(
            stream_internal.status_code(),
            StatusCode::INTERNAL_SERVER_ERROR
        );

        let dashboard_header =
            PostError::DashboardError(DashboardError::Header(ParseHeaderError::InvalidTenantId));
        assert_eq!(dashboard_header.status_code(), StatusCode::BAD_REQUEST);

        // unrelated nested errors keep their existing 500 mapping
        let other = PostError::StreamError(StreamError::UninitializedLogstream);
        assert_eq!(other.status_code(), StatusCode::INTERNAL_SERVER_ERROR);
    }
}

#[cfg(test)]
mod otel_internal_stream_tests {
    use std::sync::Arc;

    use actix_web::test::TestRequest;

    use super::*;
    use crate::metadata::LogStreamMetadata;
    use crate::option::Mode;
    use crate::parseable::{DEFAULT_TENANT, Stream};

    /// Registers an internal stream in the live server state, as `pmeta` and
    /// `pstats` exist in a real deployment.
    fn register_internal_stream(name: &str) {
        let staging = tempfile::tempdir_in(concat!(env!("CARGO_MANIFEST_DIR"), "/target"))
            .expect("a temporary staging directory")
            .keep();
        let options = Arc::new(crate::cli::Options {
            local_staging_path: staging,
            mode: Mode::All,
            ..crate::cli::Options::default()
        });
        let metadata = LogStreamMetadata {
            stream_type: StreamType::Internal,
            // A pre-existing non-OTEL log source, so the OTLP handler's
            // log-source compatibility check passes and the write would
            // proceed past it.
            log_source: vec![LogSourceEntry::new(LogSource::Json, HashSet::new())],
            ..LogStreamMetadata::default()
        };
        let stream = Stream::new(options, name, metadata, None, &None);
        PARSEABLE
            .streams
            .write()
            .unwrap()
            .entry(DEFAULT_TENANT.to_owned())
            .or_default()
            .insert(name.to_owned(), stream);
    }

    /// `POST /v1/logs`, `/v1/metrics` and `/v1/traces` all stage their writes
    /// through `setup_otel_stream`, which must refuse internal streams exactly
    /// like the `/api/v1/ingest` and `/api/v1/logstream/{name}` handlers do.
    #[tokio::test]
    async fn otel_ingestion_rejects_internal_streams() {
        crate::parseable::install_default_test_parseable();
        register_internal_stream("pmeta");
        assert!(
            PARSEABLE
                .streams
                .list_internal_streams(&None)
                .contains(&"pmeta".to_owned()),
            "the internal stream fixture must be registered"
        );

        let req = TestRequest::default()
            .insert_header((STREAM_NAME_HEADER_KEY, "pmeta"))
            .to_http_request();

        let result = setup_otel_stream(
            &req,
            LogSource::OtelLogs,
            &OTEL_LOG_KNOWN_FIELD_LIST,
            TelemetryType::Logs,
            vec![],
            vec![],
        )
        .await;

        assert!(
            matches!(result, Err(PostError::InternalStream(ref name)) if name == "pmeta"),
            "ingesting into an internal stream via the OTLP endpoints must be rejected, got {result:?}"
        );
    }

    /// The single-stream check agrees with membership in the tenant's list of
    /// internal streams, for internal, user-defined, missing streams and
    /// unknown tenants.
    #[test]
    fn single_stream_internal_check_matches_internal_stream_list() {
        crate::parseable::install_default_test_parseable();
        register_internal_stream("pstats_single_check");
        let staging = tempfile::tempdir_in(concat!(env!("CARGO_MANIFEST_DIR"), "/target"))
            .expect("a temporary staging directory")
            .keep();
        let options = Arc::new(crate::cli::Options {
            local_staging_path: staging,
            mode: Mode::All,
            ..crate::cli::Options::default()
        });
        let user = Stream::new(
            options,
            "user_single_check",
            LogStreamMetadata::default(),
            None,
            &None,
        );
        PARSEABLE
            .streams
            .write()
            .unwrap()
            .entry(DEFAULT_TENANT.to_owned())
            .or_default()
            .insert("user_single_check".to_owned(), user);

        let tenant_none = None;
        let tenant_unknown = Some("no_such_tenant_single_check".to_owned());
        for tenant in [&tenant_none, &tenant_unknown] {
            let listed = PARSEABLE.streams.list_internal_streams(tenant);
            for name in [
                "pstats_single_check",
                "user_single_check",
                "missing_single_check",
            ] {
                assert_eq!(
                    is_internal_stream(name, tenant),
                    listed.iter().any(|listed| listed == name),
                    "{name} with tenant {tenant:?}"
                );
            }
        }
        assert!(is_internal_stream("pstats_single_check", &None));
        assert!(!is_internal_stream("user_single_check", &None));
        assert!(!is_internal_stream("missing_single_check", &None));
    }

    /// Documents the enabling half of the finding: `check_auth` treats any
    /// stream-scoped permission as a match for an internal stream (the clause
    /// was added for *reading* internal datasets in upstream commit 651f067c,
    /// but it applies to every action, including Ingest). This is why the
    /// ingestion handlers must refuse internal streams themselves, and why a
    /// role scoped to a single user stream must never be the only protection.
    #[test]
    fn check_auth_matches_stream_scoped_permissions_against_internal_streams() {
        use crate::rbac::map::{
            ROLES, Roles, SESSIONS, SessionKey, Sessions, USER_GROUPS, USERS, UserGroups,
            mut_roles, mut_users, sessions,
        };
        use crate::rbac::role::ParseableResourceType;
        use crate::rbac::role::model::{DefaultPrivilege, Role};
        use crate::rbac::user::{Basic, User, UserType};
        use parking_lot::RwLock;
        use ulid::Ulid;

        crate::parseable::install_default_test_parseable();
        register_internal_stream("pmeta");

        let _serial = crate::rbac::map::TEST_SERIAL.blocking_lock();
        USERS.get_or_init(|| RwLock::new(crate::rbac::map::Users::default()));
        SESSIONS.get_or_init(|| RwLock::new(Sessions::default()));
        USER_GROUPS.get_or_init(|| RwLock::new(UserGroups::default()));
        ROLES.get_or_init(|| RwLock::new(Roles::default()));
        mut_roles()
            .entry(DEFAULT_TENANT.to_owned())
            .or_default()
            .insert(
                "scoped-ingester".to_owned(),
                Role::create_user_role(vec![DefaultPrivilege::Ingestor {
                    resource: Some(ParseableResourceType::Stream("app-logs".to_owned())),
                }]),
            );

        let user = User {
            ty: UserType::Native(Basic {
                username: format!("scoped-{}", Ulid::new()).to_lowercase(),
                password_hash: "unused-in-this-test".to_owned(),
                email: None,
            }),
            roles: HashSet::from(["scoped-ingester".to_owned()]),
            user_groups: HashSet::new(),
            tenant: None,
            protected: false,
        };
        mut_users().insert(user.clone());
        let key = SessionKey::SessionId(Ulid::new());
        crate::rbac::Users.new_session(&user, key.clone(), chrono::TimeDelta::minutes(5));

        let response =
            sessions().check_auth(&key, crate::rbac::role::Action::Ingest, Some("pmeta"), None);

        assert_eq!(
            response,
            Some(crate::rbac::Response::Authorized),
            "documents the over-grant: a role scoped to `app-logs` authorizes ingest on the internal stream `pmeta`"
        );
    }
}

#[cfg(test)]
mod dataset_tag_tests {
    use actix_web::ResponseError;
    use actix_web::http::header::{CONTENT_TYPE, HeaderName, HeaderValue};
    use actix_web::test::TestRequest;

    use super::*;

    fn tags_header(value: &'static str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_static(DATASET_TAGS_KEY),
            HeaderValue::from_static(value),
        );
        headers
    }

    fn sorted(mut tags: Vec<DatasetTag>) -> Vec<String> {
        tags.sort_by_key(|tag| tag.to_string());
        tags.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn dataset_tags_from_headers_accepts_agent_observability_for_traces() {
        let tags =
            dataset_tags_from_headers(&tags_header("agent-observability"), &LogSource::OtelTraces)
                .unwrap();
        assert_eq!(tags, vec![DatasetTag::AgentObservability]);
    }

    #[test]
    fn dataset_tags_from_headers_rejects_agent_observability_for_other_sources() {
        for log_source in [
            LogSource::OtelMetrics,
            LogSource::OtelLogs,
            LogSource::Json,
            LogSource::Custom("nginx".into()),
        ] {
            // Alone, or among tags that are allowed for the source
            for header in ["agent-observability", "apm, agent-observability"] {
                let error = dataset_tags_from_headers(&tags_header(header), &log_source)
                    .expect_err("only traces may be tagged agent-observability");
                assert!(matches!(error, PostError::Invalid(_)), "{log_source}");
                assert_eq!(error.status_code(), StatusCode::BAD_REQUEST);
                assert_eq!(
                    error.to_string(),
                    "Invalid Request: Dataset with tag 'agent-observability' must have log source 'otel-traces'"
                );
            }
        }
    }

    #[test]
    fn dataset_tags_from_headers_accepts_unrestricted_tags() {
        let tags =
            dataset_tags_from_headers(&tags_header("k8s-observability"), &LogSource::OtelLogs)
                .unwrap();
        assert_eq!(tags, vec![DatasetTag::K8sObservability]);

        // Several, repeated, spaced, with one unknown name: read as stream creation reads them
        let tags = dataset_tags_from_headers(
            &tags_header("apm, service-map,apm,not-a-tag,"),
            &LogSource::OtelMetrics,
        )
        .unwrap();
        assert_eq!(sorted(tags), ["apm", "service-map"]);
    }

    #[test]
    fn dataset_tags_from_headers_defaults_to_empty() {
        let tags = dataset_tags_from_headers(&HeaderMap::new(), &LogSource::OtelLogs).unwrap();
        assert!(tags.is_empty());
    }

    fn new_stream_name(prefix: &str) -> String {
        format!("{prefix}{}", ulid::Ulid::new()).to_lowercase()
    }

    /// An OTLP request with no telemetry in it: the stream is set up, nothing is staged.
    fn otel_request(stream: &str, tags: Option<&str>) -> HttpRequest {
        let mut request = TestRequest::default()
            .insert_header((STREAM_NAME_HEADER_KEY, stream))
            .insert_header((CONTENT_TYPE, "application/json"));
        if let Some(tags) = tags {
            request = request.insert_header((DATASET_TAGS_KEY, tags));
        }
        request.to_http_request()
    }

    fn stream_tags(stream: &str) -> Option<Vec<String>> {
        PARSEABLE
            .get_stream(stream, &None)
            .ok()
            .map(|stream| sorted(stream.get_dataset_tags()))
    }

    const SIGNALS: [&str; 3] = ["logs", "metrics", "traces"];

    /// The handler of `/v1/logs`, `/v1/metrics` or `/v1/traces`
    async fn otel_ingest(
        signal: &str,
        req: HttpRequest,
        body: web::Bytes,
    ) -> Result<HttpResponse, PostError> {
        match signal {
            "logs" => handle_otel_logs_ingestion(req, body).await,
            "metrics" => handle_otel_metrics_ingestion(req, body).await,
            "traces" => handle_otel_traces_ingestion(req, body).await,
            signal => unreachable!("no OTLP route for {signal}"),
        }
    }

    #[tokio::test]
    async fn otlp_routes_create_the_stream_with_the_tags_of_the_request() {
        crate::parseable::install_default_test_parseable();
        for signal in SIGNALS {
            let stream = new_stream_name(&format!("tags{signal}"));
            let request = otel_request(&stream, Some("k8s-observability, apm"));

            let response = otel_ingest(signal, request, web::Bytes::from_static(b"{}"))
                .await
                .unwrap_or_else(|error| panic!("{signal}: {error}"));

            assert_eq!(response.status(), StatusCode::OK, "{signal}");
            assert_eq!(
                stream_tags(&stream).as_deref(),
                Some(&["apm".to_owned(), "k8s-observability".to_owned()][..]),
                "{signal}"
            );
        }

        // Traces may be tagged as agent observability
        let stream = new_stream_name("tagsagent");
        let request = otel_request(&stream, Some("agent-observability"));
        handle_otel_traces_ingestion(request, web::Bytes::from_static(b"{}"))
            .await
            .unwrap();
        assert_eq!(
            stream_tags(&stream).as_deref(),
            Some(&["agent-observability".to_owned()][..])
        );

        // Without the header the stream is created without tags, as before
        let stream = new_stream_name("tagsnone");
        handle_otel_logs_ingestion(otel_request(&stream, None), web::Bytes::from_static(b"{}"))
            .await
            .unwrap();
        assert_eq!(stream_tags(&stream).as_deref(), Some(&[][..]));
    }

    #[tokio::test]
    async fn otlp_routes_refuse_to_create_a_logs_or_metrics_stream_tagged_agent_observability() {
        crate::parseable::install_default_test_parseable();
        for signal in ["logs", "metrics"] {
            let stream = new_stream_name(&format!("tagsrefused{signal}"));
            let request = otel_request(&stream, Some("apm,agent-observability"));

            let error = otel_ingest(signal, request, web::Bytes::from_static(b"{}"))
                .await
                .expect_err("the tag is only for traces");

            assert!(matches!(error, PostError::Invalid(_)), "{signal}: {error}");
            assert_eq!(error.status_code(), StatusCode::BAD_REQUEST, "{signal}");
            // Refused before the stream is created
            assert_eq!(stream_tags(&stream), None, "{signal}");
        }
    }

    /// Two first requests for one stream: the one that does not get to create
    /// it must not be refused for its tags, since the stream exists by the
    /// time it is answered.
    #[tokio::test]
    async fn a_first_request_that_loses_the_creation_is_not_refused_for_its_tags() {
        crate::parseable::install_default_test_parseable();
        for signal in ["logs", "metrics"] {
            let stream = new_stream_name(&format!("tagsraced{signal}"));
            // The log source a completed first request leaves on the stream
            let (log_source, known_fields) = match signal {
                "logs" => (LogSource::OtelLogs, &OTEL_LOG_KNOWN_FIELD_LIST[..]),
                _ => (LogSource::OtelMetrics, &OTEL_METRICS_KNOWN_FIELD_LIST[..]),
            };
            // Another request is creating the stream
            let creating = crate::parseable::hold_stream_creation(&stream, &None).await;
            let request = otel_request(&stream, Some("agent-observability"));
            let late = otel_ingest(signal, request, web::Bytes::from_static(b"{}"));
            tokio::pin!(late);
            assert!(
                futures::poll!(late.as_mut()).is_pending(),
                "{signal}: answered before the creation in progress finished"
            );

            // It finishes, and registers the stream it created
            PARSEABLE.streams.get_or_create(
                PARSEABLE.options.clone(),
                stream.clone(),
                crate::metadata::LogStreamMetadata {
                    log_source: vec![LogSourceEntry::new(
                        log_source,
                        known_fields.iter().map(|field| field.to_string()).collect(),
                    )],
                    ..Default::default()
                },
                None,
                &None,
            );
            drop(creating);

            let response = late
                .await
                .unwrap_or_else(|error| panic!("{signal}: {error}"));
            assert_eq!(response.status(), StatusCode::OK, "{signal}");
            assert_eq!(stream_tags(&stream).as_deref(), Some(&[][..]), "{signal}");
        }
    }

    /// One exporter configuration often sends the same headers with logs,
    /// metrics and traces. The tag has no effect on a stream that exists, so
    /// it must not fail the request either.
    #[tokio::test]
    async fn an_existing_logs_or_metrics_stream_accepts_requests_tagged_agent_observability() {
        crate::parseable::install_default_test_parseable();
        for signal in ["logs", "metrics"] {
            let stream = new_stream_name(&format!("tagsexisting{signal}"));
            let empty = || web::Bytes::from_static(b"{}");
            otel_ingest(signal, otel_request(&stream, Some("apm")), empty())
                .await
                .unwrap();

            for tags in [
                "agent-observability",
                "agent-observability,k8s-observability",
            ] {
                let response = otel_ingest(signal, otel_request(&stream, Some(tags)), empty())
                    .await
                    .unwrap_or_else(|error| panic!("{signal}, {tags}: {error}"));
                assert_eq!(response.status(), StatusCode::OK, "{signal}, {tags}");
                assert_eq!(
                    stream_tags(&stream).as_deref(),
                    Some(&["apm".to_owned()][..]),
                    "{signal}, {tags}"
                );
            }
        }
    }

    #[tokio::test]
    async fn ingesting_into_an_existing_stream_keeps_its_tags() {
        crate::parseable::install_default_test_parseable();
        let stream = new_stream_name("tagskept");
        let send = |tags: Option<&'static str>| {
            handle_otel_traces_ingestion(
                otel_request(&stream, tags),
                web::Bytes::from_static(b"{}"),
            )
        };
        send(Some("agent-observability")).await.unwrap();
        let created = stream_tags(&stream);
        assert_eq!(
            created.as_deref(),
            Some(&["agent-observability".to_owned()][..])
        );

        // Other tags, no tags and an empty header leave the stream as created
        for tags in [Some("k8s-observability,apm"), None, Some("")] {
            send(tags).await.unwrap();
            assert_eq!(stream_tags(&stream), created, "{tags:?}");
        }
    }

    /// `/api/v1/ingest` creates the stream named in `X-P-Stream`. The body here
    /// is not what the log source expects, so the request fails once the stream
    /// exists and nothing is staged.
    #[tokio::test]
    async fn header_named_ingest_creates_the_stream_with_the_tags_of_the_request() {
        crate::parseable::install_default_test_parseable();
        let body = || Json(serde_json::from_str::<StrictValue>("{}").unwrap());
        let request = |stream: &str, tags: &'static str| {
            TestRequest::default()
                .insert_header((STREAM_NAME_HEADER_KEY, stream))
                .insert_header((LOG_SOURCE_KEY, "kinesis"))
                .insert_header((DATASET_TAGS_KEY, tags))
                .to_http_request()
        };

        let stream = new_stream_name("tagsingest");
        let error = ingest(request(&stream, "database-observability"), body())
            .await
            .expect_err("an empty object is not a Kinesis message");
        assert!(matches!(error, PostError::SerdeError(_)), "{error}");
        assert_eq!(
            stream_tags(&stream).as_deref(),
            Some(&["database-observability".to_owned()][..])
        );

        // The route does not take traces, so it never creates a stream with this tag
        let refused = new_stream_name("tagsingestrefused");
        let error = ingest(request(&refused, "agent-observability"), body())
            .await
            .expect_err("the tag is only for traces");
        assert!(matches!(error, PostError::Invalid(_)), "{error}");
        assert_eq!(error.status_code(), StatusCode::BAD_REQUEST);
        assert_eq!(stream_tags(&refused), None);

        // For the stream that exists the header is not read: the request gets
        // as far as its body, and the stream keeps its tags
        let error = ingest(request(&stream, "agent-observability"), body())
            .await
            .expect_err("an empty object is not a Kinesis message");
        assert!(matches!(error, PostError::SerdeError(_)), "{error}");
        assert_eq!(
            stream_tags(&stream).as_deref(),
            Some(&["database-observability".to_owned()][..])
        );
    }
}

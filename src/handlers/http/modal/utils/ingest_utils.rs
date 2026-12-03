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

use actix_web::http::header::{CONTENT_TYPE, USER_AGENT};
use actix_web::mime::Mime;
use actix_web::{HttpRequest, HttpResponse, web};
use chrono::Utc;
#[cfg(test)]
use opentelemetry_proto::tonic::collector::{
    logs::v1::ExportLogsServiceRequest, metrics::v1::ExportMetricsServiceRequest,
    trace::v1::ExportTraceServiceRequest,
};
use opentelemetry_proto::tonic::{
    logs::v1::{LogsData, ResourceLogs},
    metrics::v1::{MetricsData, ResourceMetrics},
    trace::v1::{ResourceSpans, TracesData},
};
#[cfg(test)]
use prost::Message as _;
use rayon::prelude::*;
use serde_json::Value;
use std::collections::HashMap;
use tokio::sync::oneshot;
use tracing::{error, instrument, warn};

use crate::{
    event::{
        DEFAULT_TIMESTAMP_KEY, FORMAT_KEY, SOURCE_IP_KEY, USER_AGENT_KEY, commit_ingested_schemas,
        error::EventError,
        format::{EventFormat, LogSource, json},
    },
    handlers::http::max_event_payload_size,
    handlers::{
        CONTENT_TYPE_JSON, CONTENT_TYPE_PROTOBUF, EXTRACT_LOG_KEY, LOG_SOURCE_KEY,
        STREAM_NAME_HEADER_KEY, TelemetryType,
        http::{
            ingest::PostError,
            kinesis::{Message, flatten_kinesis_logs},
        },
    },
    metrics::{
        increment_logs_collected_by_date, increment_metrics_collected_by_date,
        increment_traces_collected_by_date,
    },
    otel::{
        json_fast::OtelJsonBody,
        logs::flatten_logs_into,
        metrics::flatten_metrics_into,
        otel_utils::deserialize_otel_json,
        protobuf_stream::{
            Outline, Signal, StreamError, count_points, flatten_request, max_record_bytes, outline,
            refusal,
        },
        sink::{
            CHUNK_LIMITS, ChunkLimits, EXPANSION_CEILING_FACTOR, EXPANSION_FACTOR, LogChunker,
            LogRow, MIN_EXPANDED_BYTES, MetricChunkRow, MetricChunker, RowSink, Staged,
            TraceChunker, TraceRow, log_record_batch, max_expanded_bytes, metric_record_batch,
            trace_record_batch,
        },
        traces::flatten_traces_into,
    },
    parseable::{DEFAULT_TENANT, IngestSnapshot, PARSEABLE, Stream, StreamRef},
    storage::StreamType,
    utils::{
        get_tenant_id_from_request,
        json::{
            convert_array_to_object_with_len,
            flatten::{FlattenBudget, FlattenLimits, convert_to_array},
        },
    },
};

const IGNORE_HEADERS: [&str; 3] = [STREAM_NAME_HEADER_KEY, LOG_SOURCE_KEY, EXTRACT_LOG_KEY];
// Fields the server fills in for every record. `x-p-` headers must not set them:
// `x-p-p_timestamp` would inject a second `p_timestamp` column next to the
// server's, and `x-p-p_src_ip` would replace the recorded source address.
const RESERVED_CUSTOM_FIELD_KEYS: [&str; 4] = [
    DEFAULT_TIMESTAMP_KEY,
    USER_AGENT_KEY,
    SOURCE_IP_KEY,
    FORMAT_KEY,
];
const MAX_CUSTOM_FIELDS: usize = 10;
const MAX_FIELD_VALUE_LENGTH: usize = 100;

pub fn ingest_helper(
    stream_name: String,
    tenant_id: Option<String>,
    log_source: LogSource,
    telemetry_type: TelemetryType,
    p_custom_fields: HashMap<String, String>,
    json: Value,
    time_partition: Option<String>,
) -> Result<(), PostError> {
    if let Err(e) = flatten_and_push_logs(
        json,
        &stream_name,
        &log_source,
        &p_custom_fields,
        time_partition,
        telemetry_type,
        &tenant_id,
    ) {
        error!("Ingestion failed for stream {stream_name}: {e}");
        return Err(e);
    }

    Ok(())
}

/// Like `ingest_helper_with_stream`, preparing non-partitioned events (including
/// schema commit and parallel IPC pre-encoding) on the caller's CPU thread so
/// the async HTTP handler can await `Stream::push_async` without holding a Rayon
/// worker in `PushQueue`. Returns `Ok(None)` when the path already staged
/// synchronously (e.g. Kinesis, OTEL, or grouped custom-partitioned batches).
#[allow(clippy::too_many_arguments)]
pub(crate) fn prepare_json_push_with_stream(
    stream: StreamRef,
    tenant_id: &Option<String>,
    log_source: &LogSource,
    telemetry_type: TelemetryType,
    p_custom_fields: &HashMap<String, String>,
    json: Value,
    time_partition: Option<String>,
) -> Result<Option<Vec<crate::event::PreparedEventPush>>, PostError> {
    let res = match log_source {
        LogSource::Kinesis
        | LogSource::OtelLogs
        | LogSource::OtelTraces
        | LogSource::OtelMetrics => {
            flatten_and_push_logs_with_stream(
                json,
                stream.clone(),
                log_source,
                p_custom_fields,
                time_partition,
                telemetry_type,
                tenant_id,
            )?;
            Ok(None)
        }
        _ => {
            let snapshot = stream.ingest_snapshot();
            verify_dataset_fields_count_value(&stream.stream_name, snapshot.schema.len())?;
            let mut budget = FlattenBudget::new(FlattenLimits::from_config());
            let staging = Staging::from_stream(stream.clone(), tenant_id);
            let mut prepared = Vec::new();
            stage_json_with_snapshot(
                StageInto {
                    tenant_id: staging.tenant_id,
                    stream: &staging.stream,
                    grouped: staging.grouped,
                    p_timestamp: staging.p_timestamp,
                },
                snapshot,
                json,
                log_source,
                p_custom_fields,
                time_partition,
                telemetry_type,
                &mut budget,
                StageOutput::PrepareAsync(&mut prepared),
            )?;
            Ok((!prepared.is_empty()).then_some(prepared))
        }
    };
    res.inspect_err(|e| error!("Ingestion failed for stream {}: {e}", stream.stream_name))
}

/// Like `ingest_helper`, using an already-resolved stream handle instead of
/// re-looking up `PARSEABLE.streams`.
#[allow(clippy::too_many_arguments)]
pub fn ingest_helper_with_stream(
    stream: StreamRef,
    tenant_id: Option<String>,
    log_source: LogSource,
    telemetry_type: TelemetryType,
    p_custom_fields: HashMap<String, String>,
    json: Value,
    time_partition: Option<String>,
) -> Result<(), PostError> {
    if let Err(e) = flatten_and_push_logs_with_stream(
        json,
        stream.clone(),
        &log_source,
        &p_custom_fields,
        time_partition,
        telemetry_type,
        &tenant_id,
    ) {
        error!("Ingestion failed for stream {}: {e}", stream.stream_name);
        return Err(e);
    }

    Ok(())
}

// Common content processing for OTEL ingestion
pub async fn process_otel_content(
    req: &HttpRequest,
    body: web::Bytes,
    stream_name: &str,
    log_source: &LogSource,
    telemetry_type: TelemetryType,
) -> Result<OtelIngested, PostError> {
    let p_custom_fields = get_otel_custom_fields_from_header(req, log_source);
    let content_type = req
        .headers()
        .get("Content-Type")
        .and_then(|h| h.to_str().ok())
        .map(str::to_owned);
    let tenant_id = get_tenant_id_from_request(req)?;
    let (s, r) = oneshot::channel();
    let stream_name = stream_name.to_string();
    let log_source = log_source.clone();

    crate::utils::cpu_pool::try_spawn_ingest(move || {
        let r = handle_otel_ingestion(
            body,
            p_custom_fields,
            stream_name,
            log_source,
            telemetry_type,
            content_type,
            tenant_id,
        );
        let _ = s.send(r);
    })
    .map_err(|e| PostError::Overloaded(e.to_string()))?;

    r.await.map_err(|e| PostError::CustomError(e.to_string()))?
}

/// How an OTEL export request that was not refused was ingested
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OtelIngested {
    /// Every record was staged
    Full,
    /// Only some records were staged: a client error stopped the request after
    /// at least one chunk of its rows was staged
    Partial {
        /// Log records, data points or spans not staged
        rejected: i64,
        /// Why the rest was not staged
        message: String,
    },
}

/// Response for an OTEL export request that was not refused. OTLP/HTTP
/// answers in the encoding of the request: for protobuf that is an
/// `Export*ServiceResponse`, whose full-success form encodes to zero bytes.
/// JSON requests keep the empty response they always had when ingested in
/// full. A partial success sets `partial_success` (OTLP/HTTP requires status
/// 200 for it), in the request's own encoding.
pub fn otel_response(
    req: &HttpRequest,
    telemetry_type: TelemetryType,
    ingested: &OtelIngested,
) -> HttpResponse {
    let protobuf = req
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .and_then(classify_otel_content_type)
        == Some(OtelContentType::Protobuf);
    let mut response = HttpResponse::Ok();
    if protobuf {
        response.content_type(CONTENT_TYPE_PROTOBUF);
    }
    match ingested {
        OtelIngested::Full => response.finish(),
        OtelIngested::Partial { rejected, message } => {
            if !protobuf {
                response.content_type(CONTENT_TYPE_JSON);
            }
            response.body(partial_success_body(
                telemetry_type,
                *rejected,
                message,
                protobuf,
            ))
        }
    }
}

/// The `Export*ServiceResponse` of a partial success, encoded
fn partial_success_body(
    telemetry_type: TelemetryType,
    rejected: i64,
    message: &str,
    protobuf: bool,
) -> Vec<u8> {
    use opentelemetry_proto::tonic::collector::{
        logs::v1::{ExportLogsPartialSuccess, ExportLogsServiceResponse},
        metrics::v1::{ExportMetricsPartialSuccess, ExportMetricsServiceResponse},
        trace::v1::{ExportTracePartialSuccess, ExportTraceServiceResponse},
    };
    fn encode<M: prost::Message + serde::Serialize>(message: M, protobuf: bool) -> Vec<u8> {
        if protobuf {
            message.encode_to_vec()
        } else {
            serde_json::to_vec(&message).expect("OTLP responses serialise")
        }
    }
    let error_message = message.to_string();
    match telemetry_type {
        TelemetryType::Metrics => encode(
            ExportMetricsServiceResponse {
                partial_success: Some(ExportMetricsPartialSuccess {
                    rejected_data_points: rejected,
                    error_message,
                }),
            },
            protobuf,
        ),
        TelemetryType::Traces => encode(
            ExportTraceServiceResponse {
                partial_success: Some(ExportTracePartialSuccess {
                    rejected_spans: rejected,
                    error_message,
                }),
            },
            protobuf,
        ),
        _ => encode(
            ExportLogsServiceResponse {
                partial_success: Some(ExportLogsPartialSuccess {
                    rejected_log_records: rejected,
                    error_message,
                }),
            },
            protobuf,
        ),
    }
}

/// Payload encodings accepted by the OTEL HTTP endpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OtelContentType {
    Json,
    Protobuf,
}

/// Classifies a raw `Content-Type` header value by its media-type essence
/// (`type/subtype`) only. Everything from the first `;` onwards is ignored,
/// including malformed parameter text, so `application/json; charset=utf-8`
/// is treated as JSON. Only HTTP optional whitespace (SP/HTAB) around the
/// essence is trimmed; type and subtype are compared case-insensitively.
/// Structured-syntax suffixes such as `application/otlp+json` are not aliases.
fn classify_otel_content_type(content_type: &str) -> Option<OtelContentType> {
    let essence = content_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim_matches([' ', '\t']);
    let mime: Mime = essence.parse().ok()?;
    match mime.essence_str() {
        CONTENT_TYPE_JSON => Some(OtelContentType::Json),
        CONTENT_TYPE_PROTOBUF => Some(OtelContentType::Protobuf),
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_otel_ingestion(
    body: web::Bytes,
    p_custom_fields: HashMap<String, String>,
    stream_name: String,
    log_source: LogSource,
    telemetry_type: TelemetryType,
    content_type: Option<String>,
    tenant_id: Option<String>,
) -> Result<OtelIngested, PostError> {
    let target = OtelTarget {
        stream_name: &stream_name,
        log_source: &log_source,
        p_custom_fields: &p_custom_fields,
        telemetry_type,
        tenant_id: &tenant_id,
    };
    match content_type {
        Some(content_type) => match classify_otel_content_type(&content_type) {
            Some(OtelContentType::Json) => {
                let decoded = OtelJsonBody::parse(&body, target.log_source).inspect_err(|_| {
                    error!(
                        "Ingestion failed for stream {stream_name}: malformed JSON in request body"
                    );
                })?;
                ingest_otel_json_body(decoded, body.len(), &target).inspect_err(|e| {
                    error!("Ingestion failed for stream {stream_name}: {e}");
                })
            }
            Some(OtelContentType::Protobuf) => {
                flatten_and_push_otel_protobuf(body, &target, || ProtobufOptions {
                    max_payload: max_event_payload_size(),
                    flatten_exemplars: PARSEABLE.options.otel_flatten_exemplars,
                })
                .inspect_err(|e| {
                    error!("Ingestion failed for stream {stream_name}: {e}");
                })
            }
            None => {
                error!(
                    "Ingestion failed for stream {stream_name}: Unsupported Content-Type: {content_type}. Expected application/json or application/x-protobuf"
                );
                Err(PostError::Invalid(anyhow::anyhow!(
                    "Ingestion failed for stream {stream_name}: Unsupported Content-Type: {content_type}. Expected application/json or application/x-protobuf"
                )))
            }
        },
        None => {
            error!(
                "Ingestion failed for stream {stream_name}: Missing Content-Type header. Expected application/json or application/x-protobuf"
            );
            Err(PostError::Invalid(anyhow::anyhow!(
                "Ingestion failed for stream {stream_name}: Missing Content-Type header. Expected application/json or application/x-protobuf"
            )))
        }
    }
}

/// Where the rows of one OTEL request are staged
struct OtelTarget<'a> {
    stream_name: &'a str,
    log_source: &'a LogSource,
    p_custom_fields: &'a HashMap<String, String>,
    telemetry_type: TelemetryType,
    tenant_id: &'a Option<String>,
}

/// The resources of a decoded OTLP request, from either encoding
#[derive(Debug, Clone, Copy)]
enum OtelResources<'a> {
    Logs(&'a [ResourceLogs]),
    Metrics(&'a [ResourceMetrics]),
    Traces(&'a [ResourceSpans]),
}

impl OtelResources<'_> {
    /// What a partial success counts as rejected, for the whole request: log
    /// records, data points or spans
    fn total(&self) -> u64 {
        let count = |n: usize| n as u64;
        match self {
            Self::Logs(resources) => resources
                .iter()
                .flat_map(|r| &r.scope_logs)
                .map(|s| count(s.log_records.len()))
                .sum(),
            Self::Metrics(resources) => resources
                .iter()
                .flat_map(|r| &r.scope_metrics)
                .flat_map(|s| &s.metrics)
                .map(|metric| {
                    use opentelemetry_proto::tonic::metrics::v1::metric::Data;
                    count(match &metric.data {
                        Some(Data::Gauge(m)) => m.data_points.len(),
                        Some(Data::Sum(m)) => m.data_points.len(),
                        Some(Data::Histogram(m)) => m.data_points.len(),
                        Some(Data::ExponentialHistogram(m)) => m.data_points.len(),
                        Some(Data::Summary(m)) => m.data_points.len(),
                        None => 0,
                    })
                })
                .sum(),
            Self::Traces(resources) => resources
                .iter()
                .flat_map(|r| &r.scope_spans)
                .map(|s| count(s.spans.len()))
                .sum(),
        }
    }

    /// Leaf records of the request: log records, metrics or spans. A request
    /// without any has no rows.
    fn records(&self) -> u64 {
        let count = |n: usize| n as u64;
        match self {
            Self::Logs(resources) => resources
                .iter()
                .flat_map(|r| &r.scope_logs)
                .map(|s| count(s.log_records.len()))
                .sum(),
            Self::Metrics(resources) => resources
                .iter()
                .flat_map(|r| &r.scope_metrics)
                .map(|s| count(s.metrics.len()))
                .sum(),
            Self::Traces(resources) => resources
                .iter()
                .flat_map(|r| &r.scope_spans)
                .map(|s| count(s.spans.len()))
                .sum(),
        }
    }

    /// Hands the rows of the request to `sink`, one at a time
    fn flatten_into<S: RowSink + ?Sized>(
        &self,
        budget: &mut FlattenBudget,
        flatten_exemplars: bool,
        sink: &mut S,
    ) -> Result<(), S::Error> {
        match self {
            Self::Logs(resources) => flatten_logs_into(resources, budget, sink),
            Self::Metrics(resources) => flatten_metrics_into(resources, flatten_exemplars, sink),
            Self::Traces(resources) => flatten_traces_into(resources, sink),
        }
    }

    fn signal(&self) -> Signal {
        match self {
            Self::Logs(_) => Signal::Logs,
            Self::Metrics(_) => Signal::Metrics,
            Self::Traces(_) => Signal::Traces,
        }
    }
}

/// The refusal of a request whose rows hold more than `max` estimated bytes in all
fn expansion_error(max: u64) -> PostError {
    PostError::Invalid(anyhow::anyhow!(
        "The rows of the request take more than the {max} bytes allowed ({EXPANSION_FACTOR} times the length of its body, at least {MIN_EXPANDED_BYTES} and at most {EXPANSION_CEILING_FACTOR} times the payload limit). Split the batch into smaller requests, or send fewer resource, scope and span attributes per record"
    ))
}

/// Limits of staging one OTEL request
#[derive(Debug, Clone, Copy)]
struct StageLimits {
    chunk: ChunkLimits,
    /// Estimated row bytes the request may stage in all, see `max_expanded_bytes`
    max_expanded: u64,
    flatten: FlattenLimits,
}

impl StageLimits {
    /// The limits of staging a request whose body (decompressed) is `body_len`
    /// bytes, under a payload limit of `max_payload` bytes
    fn for_body(body_len: usize, max_payload: usize, flatten: FlattenLimits) -> Self {
        Self {
            chunk: CHUNK_LIMITS,
            max_expanded: max_expanded_bytes(body_len, max_payload),
            flatten,
        }
    }
}

/// Flattens one OTEL request and hands its rows to `stage` in chunks (see
/// `Chunker`), so that they are never all held at once. The rows passed on are
/// counted against `limits.max_expanded` as they go: the chunk that would pass
/// it is refused with `expansion_error`, like any other chunk `stage` refuses.
/// Stops at the first error. Needs no server state.
///
/// Each chunk is staged as an event of its own, so its column types are inferred
/// against the schema the stream has then, which includes what the chunk before
/// it committed. When the type of a value changes between the records of a
/// request cut into several chunks, the value can land in a differently named
/// column than if the request were staged as one batch: `{"x": true}` then
/// `{"x": "on"}` give `x` (Boolean) and `x_utf8` in two chunks, but `x` (Utf8)
/// and `x_bool` in one. That is exactly what two separate requests give. A
/// request that fits in one chunk is staged as one batch.
#[cfg(test)]
fn stage_otel_rows(
    limits: StageLimits,
    flatten: impl FnOnce(
        &mut FlattenBudget,
        &mut dyn RowSink<Error = PostError>,
    ) -> Result<(), PostError>,
    stage: impl FnMut(Vec<Value>) -> Result<(), PostError>,
) -> (Result<(), PostError>, Staged) {
    // The JSON log bodies of every record of the request share one budget
    let mut budget = FlattenBudget::new(limits.flatten);
    let mut chunker = crate::otel::sink::Chunker::new(limits.chunk, bounded_stage(limits, stage));
    let result = flatten(&mut budget, &mut chunker).and_then(|()| chunker.finish());
    let staged = chunker.staged();
    (result, staged)
}

fn bounded_stage<R>(
    limits: StageLimits,
    mut stage: impl FnMut(Vec<R>) -> Result<(), PostError>,
) -> impl FnMut(Vec<R>, usize) -> Result<(), PostError> {
    let mut expanded = 0u64;
    move |rows, bytes| {
        expanded = expanded.saturating_add(bytes as u64);
        if expanded > limits.max_expanded {
            return Err(expansion_error(limits.max_expanded));
        }
        stage(rows)
    }
}

fn stage_otel_logs(
    limits: StageLimits,
    flatten: impl FnOnce(
        &mut FlattenBudget,
        &mut dyn RowSink<Error = PostError>,
    ) -> Result<(), PostError>,
    stage: impl FnMut(Vec<LogRow>) -> Result<(), PostError>,
) -> (Result<(), PostError>, Staged) {
    let mut budget = FlattenBudget::new(limits.flatten);
    let mut sink = LogChunker::new(limits.chunk, bounded_stage(limits, stage));
    let result = flatten(&mut budget, &mut sink).and_then(|()| sink.chunks.finish());
    (result, sink.chunks.staged())
}

fn stage_otel_metrics(
    limits: StageLimits,
    flatten: impl FnOnce(
        &mut FlattenBudget,
        &mut dyn RowSink<Error = PostError>,
    ) -> Result<(), PostError>,
    stage: impl FnMut(Vec<MetricChunkRow>) -> Result<(), PostError>,
) -> (Result<(), PostError>, Staged) {
    let mut budget = FlattenBudget::new(limits.flatten);
    let mut sink = MetricChunker::new(limits.chunk, bounded_stage(limits, stage));
    let result = flatten(&mut budget, &mut sink).and_then(|()| sink.chunks.finish());
    (result, sink.chunks.staged())
}

fn stage_otel_traces(
    limits: StageLimits,
    flatten: impl FnOnce(
        &mut FlattenBudget,
        &mut dyn RowSink<Error = PostError>,
    ) -> Result<(), PostError>,
    stage: impl FnMut(Vec<TraceRow>) -> Result<(), PostError>,
) -> (Result<(), PostError>, Staged) {
    let mut budget = FlattenBudget::new(limits.flatten);
    let mut sink = TraceChunker::new(limits.chunk, bounded_stage(limits, stage));
    let result = flatten(&mut budget, &mut sink).and_then(|()| sink.chunks.finish());
    (result, sink.chunks.staged())
}

/// The answer to an OTEL request that `stage_otel_rows` staged as `staged`.
///
/// Before any chunk is staged, errors are returned as they are. Once at least
/// one chunk is staged, the request stopped at the first failing chunk:
/// - a client error (status 4xx: a schema conflict, the field count limit, a
///   flatten limit, the expansion cap, a protobuf record that does not decode
///   or is too large) becomes a partial success that reports every record not
///   staged in full as rejected, answered with status 200 as OTLP/HTTP requires.
///   `total` gives the rejected unit for the whole request (log records, data
///   points or spans), and is only asked for here;
/// - a server error keeps its 5xx status, and the chunks already staged stay
///   staged. OTLP/HTTP exporters retry only 429, 502, 503 and 504: after a 500
///   (most staging errors) the client counts the whole batch as failed and does
///   not send it again, so the rows staged are kept but counted as not delivered;
///   after a 503 (some object storage errors) it sends the whole request again,
///   and the rows of the chunks already staged are staged twice.
fn otel_outcome(
    signal: Signal,
    stream_name: &str,
    result: Result<(), PostError>,
    staged: &Staged,
    total: impl FnOnce() -> u64,
) -> Result<OtelIngested, PostError> {
    match result {
        Ok(()) => Ok(OtelIngested::Full),
        Err(error)
            if staged.chunks > 0
                && actix_web::ResponseError::status_code(&error).is_client_error() =>
        {
            let staged_units = match signal {
                Signal::Metrics => staged.points,
                Signal::Logs | Signal::Traces => staged.records,
            };
            let rejected = total().saturating_sub(staged_units) as i64;
            warn!(
                "Ingestion into stream {stream_name} stopped after {} rows: {error}. {rejected} records rejected",
                staged.rows
            );
            Ok(OtelIngested::Partial {
                rejected,
                message: error.to_string(),
            })
        }
        Err(error) => Err(error),
    }
}

/// Stages the rows of one OTEL request of `records` leaf records (log records,
/// metrics or spans), whose body is `body_len` bytes, in chunks into its stream,
/// see `stage_otel_rows` and `otel_outcome`. The caller has checked the dataset
/// field count (`verify_otel_fields_count`). A request without records has no
/// rows, and is answered without the stream.
fn ingest_otel_rows(
    signal: Signal,
    target: &OtelTarget<'_>,
    body_len: usize,
    records: u64,
    flatten: impl FnOnce(
        &mut FlattenBudget,
        &mut dyn RowSink<Error = PostError>,
    ) -> Result<(), PostError>,
    total: impl FnOnce() -> u64,
) -> Result<OtelIngested, PostError> {
    ingest_otel_rows_with_stream(signal, target, None, body_len, records, flatten, total)
}

fn ingest_otel_rows_with_stream(
    signal: Signal,
    target: &OtelTarget<'_>,
    stream: Option<StreamRef>,
    body_len: usize,
    records: u64,
    flatten: impl FnOnce(
        &mut FlattenBudget,
        &mut dyn RowSink<Error = PostError>,
    ) -> Result<(), PostError>,
    total: impl FnOnce() -> u64,
) -> Result<OtelIngested, PostError> {
    if records == 0 {
        return Ok(OtelIngested::Full);
    }
    let tenant_str = target.tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
    let limits = StageLimits::for_body(
        body_len,
        max_event_payload_size(),
        FlattenLimits::from_config(),
    );
    let mut staging = match stream {
        Some(stream) => Staging::from_stream(stream, target.tenant_id),
        None => Staging::new(target.stream_name, target.tenant_id)?,
    };
    let (result, staged) = match signal {
        Signal::Logs => {
            stage_otel_logs(limits, flatten, |rows| staging.push_log_chunk(rows, target))
        }
        Signal::Metrics => stage_otel_metrics(limits, flatten, |rows| {
            staging.push_metric_chunk(rows, target)
        }),
        Signal::Traces => stage_otel_traces(limits, flatten, |rows| {
            staging.push_trace_chunk(rows, target)
        }),
    };
    if result.is_ok() || staged.chunks > 0 {
        count_collected(signal, staged.records, tenant_str);
    }
    otel_outcome(signal, target.stream_name, result, &staged, total)
}

/// `ingest_otel_rows` for a request decoded whole (OTLP JSON)
fn ingest_otel_resources_with_stream(
    resources: OtelResources<'_>,
    body_len: usize,
    target: &OtelTarget<'_>,
    stream: Option<StreamRef>,
) -> Result<OtelIngested, PostError> {
    let flatten_exemplars = PARSEABLE.options.otel_flatten_exemplars;
    ingest_otel_rows_with_stream(
        resources.signal(),
        target,
        stream,
        body_len,
        resources.records(),
        |budget, sink| resources.flatten_into(budget, flatten_exemplars, sink),
        || resources.total(),
    )
}

/// Counts for `tenant_id` the leaf records (log records, spans, metrics) whose rows
/// were all staged
fn count_collected(signal: Signal, records: u64, tenant_id: &str) {
    if records == 0 {
        return;
    }
    let date = Utc::now().date_naive().to_string();
    match signal {
        Signal::Logs => increment_logs_collected_by_date(records, &date, tenant_id),
        Signal::Metrics => increment_metrics_collected_by_date(records, &date, tenant_id),
        Signal::Traces => increment_traces_collected_by_date(records, &date, tenant_id),
    }
}

fn ingest_otel_json_body(
    body: OtelJsonBody,
    body_len: usize,
    target: &OtelTarget<'_>,
) -> Result<OtelIngested, PostError> {
    match body {
        OtelJsonBody::Logs(logs) => {
            verify_otel_fields_count(target.stream_name, target.tenant_id)?;
            ingest_otel_resources_with_stream(
                OtelResources::Logs(&logs.resource_logs),
                body_len,
                target,
                None,
            )
        }
        OtelJsonBody::Value(json) => ingest_otel_json(json, body_len, target),
    }
}

/// The OTEL arms of `handle_otel_ingestion` for a JSON body of `body_len` bytes.
/// The dataset field count is checked before the body is decoded into a request.
fn ingest_otel_json(
    json: Value,
    body_len: usize,
    target: &OtelTarget<'_>,
) -> Result<OtelIngested, PostError> {
    ingest_otel_json_with_stream(json, body_len, target, None)
}

fn ingest_otel_json_with_stream(
    json: Value,
    body_len: usize,
    target: &OtelTarget<'_>,
    stream: Option<StreamRef>,
) -> Result<OtelIngested, PostError> {
    let normalise = PARSEABLE.options.normalise_otel_payload;
    // `{}` is the JSON encoding of an empty request, which the generated types
    // refuse for the collection it leaves out; it has no rows
    let empty = |json: &Value| -> Result<bool, PostError> {
        if let Some(stream) = &stream {
            verify_dataset_fields_count_on_stream(stream)?;
        } else {
            verify_otel_fields_count(target.stream_name, target.tenant_id)?;
        }
        Ok(json.as_object().is_some_and(|fields| fields.is_empty()))
    };
    match target.log_source {
        LogSource::OtelLogs | LogSource::OtelMetrics | LogSource::OtelTraces if empty(&json)? => {
            Ok(OtelIngested::Full)
        }
        LogSource::OtelLogs => {
            let logs: LogsData = deserialize_otel_json(json, normalise)?;
            ingest_otel_resources_with_stream(
                OtelResources::Logs(&logs.resource_logs),
                body_len,
                target,
                stream,
            )
        }
        LogSource::OtelMetrics => {
            let metrics: MetricsData = deserialize_otel_json(json, normalise)?;
            ingest_otel_resources_with_stream(
                OtelResources::Metrics(&metrics.resource_metrics),
                body_len,
                target,
                stream,
            )
        }
        LogSource::OtelTraces => {
            let traces: TracesData = deserialize_otel_json(json, normalise)?;
            ingest_otel_resources_with_stream(
                OtelResources::Traces(&traces.resource_spans),
                body_len,
                target,
                stream,
            )
        }
        other => Err(PostError::Invalid(anyhow::anyhow!(
            "OTLP ingestion requires an OTLP log source, got {other}"
        ))),
    }
}

/// An OTLP/HTTP export request decoded from its protobuf encoding, whole (as the
/// tests compare against; ingestion decodes one record at a time)
#[cfg(test)]
#[derive(Debug)]
enum OtelProtobufRequest {
    Logs(ExportLogsServiceRequest),
    Metrics(ExportMetricsServiceRequest),
    Traces(ExportTraceServiceRequest),
}

/// Why an OTLP protobuf body could not be decoded.
#[derive(Debug, thiserror::Error)]
enum OtelProtobufError {
    // prost's message already starts with "failed to decode Protobuf message"
    #[error(transparent)]
    Decode(#[from] prost::DecodeError),
    #[error("Protobuf OTLP ingestion requires an OTLP log source, got {0}")]
    NotOtel(LogSource),
}

#[cfg(test)]
impl OtelProtobufRequest {
    /// Decodes the export request that `log_source` selects. The whole body is
    /// decoded before any row is built, so a body that fails to decode yields
    /// no rows. A body cut between two top-level entries is still a valid, shorter
    /// request: the HTTP layer, not this decoder, detects a truncated transfer.
    fn decode(body: &[u8], log_source: &LogSource) -> Result<Self, OtelProtobufError> {
        match log_source {
            LogSource::OtelLogs => Ok(Self::Logs(ExportLogsServiceRequest::decode(body)?)),
            LogSource::OtelMetrics => Ok(Self::Metrics(ExportMetricsServiceRequest::decode(body)?)),
            LogSource::OtelTraces => Ok(Self::Traces(ExportTraceServiceRequest::decode(body)?)),
            other => Err(OtelProtobufError::NotOtel(other.clone())),
        }
    }

    /// Flattens into the same rows the JSON encoding of this request produces,
    /// all at once
    #[cfg(test)]
    fn flatten(
        &self,
        tenant_id: &str,
        budget: &mut FlattenBudget,
    ) -> Result<Vec<Value>, crate::utils::json::flatten::JsonFlattenError> {
        match self {
            Self::Logs(message) => {
                crate::otel::logs::flatten_otel_protobuf(message, tenant_id, budget)
            }
            Self::Metrics(message) => Ok(crate::otel::metrics::flatten_otel_metrics_protobuf(
                message, tenant_id,
            )),
            Self::Traces(message) => Ok(crate::otel::traces::flatten_otel_traces_protobuf(
                message, tenant_id,
            )),
        }
    }
}

/// What the protobuf path needs from the server configuration, read by the caller
/// so that a body that does not decode is refused before the configuration is
#[derive(Debug, Clone, Copy)]
struct ProtobufOptions {
    /// `P_MAX_EVENT_PAYLOAD_SIZE`, which caps the decoded size of one record
    max_payload: usize,
    flatten_exemplars: bool,
}

/// Protobuf counterpart of `ingest_otel_json`. The body is read one leaf record
/// at a time (`protobuf_stream`): `outline` first walks the levels above the
/// records, so a body broken there is refused before anything is staged (and
/// before the configuration is read), then every record is decoded once, its rows
/// handed over in chunks, and dropped. So the decoded request is never held whole.
/// A record that does not decode, or would be too large once decoded, is a client
/// error met while staging: a partial success once chunks were staged. The body
/// size is capped by the `PayloadConfig` of the OTEL routes.
fn flatten_and_push_otel_protobuf(
    body: web::Bytes,
    target: &OtelTarget<'_>,
    options: impl FnOnce() -> ProtobufOptions,
) -> Result<OtelIngested, PostError> {
    let (signal, outline, options) = outline_otel_protobuf(&body, target, options)?;
    verify_otel_fields_count(target.stream_name, target.tenant_id)?;
    ingest_otel_rows(
        signal,
        target,
        body.len(),
        outline.records,
        |budget, sink| flatten_otel_protobuf(&body, signal, &options, target, budget, sink),
        || protobuf_total(&body, signal, &outline),
    )
}

/// The signal and outline of a protobuf body, and the options to read it with,
/// read only once the body is known to be a request (see `refusal`)
fn outline_otel_protobuf(
    body: &web::Bytes,
    target: &OtelTarget<'_>,
    options: impl FnOnce() -> ProtobufOptions,
) -> Result<(Signal, Outline, ProtobufOptions), PostError> {
    let signal = match target.log_source {
        LogSource::OtelLogs => Signal::Logs,
        LogSource::OtelMetrics => Signal::Metrics,
        LogSource::OtelTraces => Signal::Traces,
        other => {
            return Err(stream_error(
                target,
                OtelProtobufError::NotOtel(other.clone()).to_string(),
            ));
        }
    };
    match outline(body, signal) {
        Ok(outline) => Ok((signal, outline, options())),
        Err(error) => {
            let error = refusal(body, signal, error, || {
                max_record_bytes(options().max_payload)
            });
            Err(from_stream_error(target, error.widen()))
        }
    }
}

/// Hands the rows of a protobuf body that passed `outline` to `sink`
fn flatten_otel_protobuf(
    body: &web::Bytes,
    signal: Signal,
    options: &ProtobufOptions,
    target: &OtelTarget<'_>,
    budget: &mut FlattenBudget,
    sink: &mut dyn RowSink<Error = PostError>,
) -> Result<(), PostError> {
    flatten_request(
        body,
        signal,
        max_record_bytes(options.max_payload),
        budget,
        options.flatten_exemplars,
        sink,
    )
    .map_err(|e| from_stream_error(target, e))
}

/// `flatten_and_push_otel_protobuf` without the server: the rows are handed to
/// `stage` under `limits` instead of being staged into a stream. For tests,
/// which must not touch `PARSEABLE`.
#[cfg(test)]
fn stage_otel_protobuf(
    body: web::Bytes,
    target: &OtelTarget<'_>,
    options: ProtobufOptions,
    limits: StageLimits,
    mut stage: impl FnMut(Vec<Value>) -> Result<(), PostError>,
) -> (Result<OtelIngested, PostError>, Staged) {
    let (signal, outline, options) = match outline_otel_protobuf(&body, target, || options) {
        Ok(read) => read,
        Err(error) => return (Err(error), Staged::default()),
    };
    let (result, staged) = if signal == Signal::Logs {
        stage_otel_logs(
            limits,
            |budget, sink| flatten_otel_protobuf(&body, signal, &options, target, budget, sink),
            |rows| stage(rows.into_iter().map(LogRow::into_json).collect()),
        )
    } else {
        stage_otel_rows(
            limits,
            |budget, sink| flatten_otel_protobuf(&body, signal, &options, target, budget, sink),
            stage,
        )
    };
    let outcome = otel_outcome(signal, target.stream_name, result, &staged, || {
        protobuf_total(&body, signal, &outline)
    });
    (outcome, staged)
}

/// `ingest_otel_resources` without the server, see `stage_otel_protobuf`
#[cfg(test)]
fn stage_otel_resources(
    resources: OtelResources<'_>,
    flatten_exemplars: bool,
    limits: StageLimits,
    stage: impl FnMut(Vec<Value>) -> Result<(), PostError>,
) -> (Result<OtelIngested, PostError>, Staged) {
    let (result, staged) = stage_otel_rows(
        limits,
        |budget, sink| resources.flatten_into(budget, flatten_exemplars, sink),
        stage,
    );
    let outcome = otel_outcome(resources.signal(), "test", result, &staged, || {
        resources.total()
    });
    (outcome, staged)
}

/// What a partial success of a protobuf request counts as rejected, for the whole
/// request: its records from the outline, or its data points read from the wire
fn protobuf_total(body: &web::Bytes, signal: Signal, outline: &Outline) -> u64 {
    match signal {
        Signal::Metrics => count_points(body),
        Signal::Logs | Signal::Traces => outline.records,
    }
}

fn stream_error(target: &OtelTarget<'_>, error: String) -> PostError {
    PostError::Invalid(anyhow::anyhow!(
        "Ingestion failed for stream {}: {error}",
        target.stream_name
    ))
}

/// A decode error or an oversized record is a client error (400): the same text
/// whole-request decoding gave for a body that does not decode
fn from_stream_error(target: &OtelTarget<'_>, error: StreamError<PostError>) -> PostError {
    match error {
        StreamError::Decode(e) => stream_error(target, OtelProtobufError::Decode(e).to_string()),
        StreamError::RecordTooLarge { leaf, limit } => stream_error(
            target,
            format!(
                "one {leaf:?} of the request would take more than {limit} bytes of memory once decoded (16 times P_MAX_EVENT_PAYLOAD_SIZE). Split it into smaller records"
            ),
        ),
        StreamError::Consumer(e) => e,
    }
}

#[instrument(
    name = "flatten_and_push_logs",
    level = "info",
    skip(
        json,
        log_source,
        p_custom_fields,
        time_partition,
        telemetry_type,
        tenant_id
    ),
    fields(stream_name)
)]
pub fn flatten_and_push_logs(
    json: Value,
    stream_name: &str,
    log_source: &LogSource,
    p_custom_fields: &HashMap<String, String>,
    time_partition: Option<String>,
    telemetry_type: TelemetryType,
    tenant_id: &Option<String>,
) -> Result<(), PostError> {
    if matches!(
        log_source,
        LogSource::OtelLogs | LogSource::OtelTraces | LogSource::OtelMetrics
    ) {
        let target = OtelTarget {
            stream_name,
            log_source,
            p_custom_fields,
            telemetry_type,
            tenant_id,
        };
        // The body's length, as the expansion cap counts it, is that of the
        // JSON text of the value
        let body_len = json_value_byte_size(&json) as usize;
        if let OtelIngested::Partial { message, .. } = ingest_otel_json(json, body_len, &target)? {
            return Err(PostError::Invalid(anyhow::Error::msg(message)));
        }
        return Ok(());
    }

    let stream = PARSEABLE.get_stream(stream_name, tenant_id)?;
    flatten_and_push_logs_with_stream(
        json,
        stream,
        log_source,
        p_custom_fields,
        time_partition,
        telemetry_type,
        tenant_id,
    )
}

#[instrument(
    name = "flatten_and_push_logs",
    level = "info",
    skip(
        json,
        stream,
        log_source,
        p_custom_fields,
        time_partition,
        telemetry_type,
        tenant_id
    ),
    fields(stream_name = %stream.stream_name)
)]
#[allow(clippy::too_many_arguments)]
pub fn flatten_and_push_logs_with_stream(
    json: Value,
    stream: StreamRef,
    log_source: &LogSource,
    p_custom_fields: &HashMap<String, String>,
    time_partition: Option<String>,
    telemetry_type: TelemetryType,
    tenant_id: &Option<String>,
) -> Result<(), PostError> {
    match log_source {
        LogSource::Kinesis => {
            verify_dataset_fields_count_on_stream(&stream)?;
            // Shared by every event of this request
            let mut budget = FlattenBudget::new(FlattenLimits::from_config());
            //custom flattening required for Amazon Kinesis
            let message: Message = serde_json::from_value(json)?;
            let flattened_kinesis_data = flatten_kinesis_logs(message, &mut budget)?;
            let record = convert_to_array(flattened_kinesis_data)?;
            push_logs_with_stream(
                stream,
                record,
                log_source,
                p_custom_fields,
                time_partition,
                telemetry_type,
                tenant_id,
                &mut budget,
            )?;
        }
        // Only reached through `handle_otel_ingestion`, which answers partial
        // successes itself; here they fail the request
        LogSource::OtelLogs | LogSource::OtelTraces | LogSource::OtelMetrics => {
            let stream_name = stream.stream_name.clone();
            let target = OtelTarget {
                stream_name: &stream_name,
                log_source,
                p_custom_fields,
                telemetry_type,
                tenant_id,
            };
            // The body's length, as the expansion cap counts it, is that of the
            // JSON text of the value
            let body_len = json_value_byte_size(&json) as usize;
            if let OtelIngested::Partial { message, .. } =
                ingest_otel_json_with_stream(json, body_len, &target, Some(stream))?
            {
                return Err(PostError::Invalid(anyhow::Error::msg(message)));
            }
        }
        _ => {
            // Take the ingest snapshot once and validate the dataset field count
            // against it before flattening, avoiding a second metadata read lock.
            let snapshot = stream.ingest_snapshot();
            verify_dataset_fields_count_value(&stream.stream_name, snapshot.schema.len())?;
            let mut budget = FlattenBudget::new(FlattenLimits::from_config());
            Staging::from_stream(stream, tenant_id).push_with_budget_and_snapshot(
                json,
                log_source,
                p_custom_fields,
                time_partition,
                telemetry_type,
                &mut budget,
                snapshot,
            )?;
        }
    }

    Ok(())
}

#[instrument(
    name = "push_logs",
    level = "info",
    skip(
        json,
        log_source,
        p_custom_fields,
        time_partition,
        telemetry_type,
        tenant_id,
        budget
    ),
    fields(stream_name, record_count = tracing::field::Empty)
)]
// `budget` is shared with the other parts of the request, so it can not be folded into them
#[allow(clippy::too_many_arguments)]
#[cfg_attr(feature = "hotpath", hotpath::measure)]
pub fn push_logs(
    stream_name: &str,
    json: Value,
    log_source: &LogSource,
    p_custom_fields: &HashMap<String, String>,
    time_partition: Option<String>,
    telemetry_type: TelemetryType,
    tenant_id: &Option<String>,
    budget: &mut FlattenBudget,
) -> Result<(), PostError> {
    Staging::new(stream_name, tenant_id)?.push_with_budget(
        json,
        log_source,
        p_custom_fields,
        time_partition,
        telemetry_type,
        budget,
    )
}

#[instrument(
    name = "push_logs",
    level = "info",
    skip(
        stream,
        json,
        log_source,
        p_custom_fields,
        time_partition,
        telemetry_type,
        tenant_id,
        budget
    ),
    fields(stream_name = %stream.stream_name, record_count = tracing::field::Empty)
)]
#[allow(clippy::too_many_arguments)]
#[cfg_attr(feature = "hotpath", hotpath::measure)]
pub fn push_logs_with_stream(
    stream: StreamRef,
    json: Value,
    log_source: &LogSource,
    p_custom_fields: &HashMap<String, String>,
    time_partition: Option<String>,
    telemetry_type: TelemetryType,
    tenant_id: &Option<String>,
    budget: &mut FlattenBudget,
) -> Result<(), PostError> {
    Staging::from_stream(stream, tenant_id).push_with_budget(
        json,
        log_source,
        p_custom_fields,
        time_partition,
        telemetry_type,
        budget,
    )
}

/// The stream one request is staged into, looked up once, and what every part of
/// the request shares: its ingestion time (`p_timestamp`) and whether it uses the
/// grouped path. A request can be staged in several parts (chunks); each part
/// reads the stream's current schema, so it sees the fields the parts before it
/// added, as a later request would.
pub struct Staging<'a> {
    tenant_id: &'a Option<String>,
    stream: StreamRef,
    grouped: bool,
    p_timestamp: chrono::DateTime<Utc>,
    /// Flattening budget of the parts, shared by all of them
    budget: FlattenBudget,
}

impl<'a> Staging<'a> {
    pub fn new(stream_name: &str, tenant_id: &'a Option<String>) -> Result<Self, PostError> {
        let stream = PARSEABLE.get_stream(stream_name, tenant_id)?;
        Ok(Self::from_stream(stream, tenant_id))
    }

    pub fn from_stream(stream: StreamRef, tenant_id: &'a Option<String>) -> Self {
        // Snapshot at request entry. A subscriber attaching later receives ordered
        // single-row slices from the grouped path.
        let grouped = use_partitioned_ingest_batching(
            PARSEABLE.options.partitioned_ingest_batching,
            PARSEABLE.options.mode,
            &crate::livetail::LIVETAIL,
            tenant_id.as_deref(),
            &stream.stream_name,
        );
        Self {
            tenant_id,
            stream,
            grouped,
            p_timestamp: Utc::now(),
            budget: FlattenBudget::new(FlattenLimits::from_config()),
        }
    }

    fn push_log_chunk(
        &mut self,
        rows: Vec<LogRow>,
        target: &OtelTarget<'_>,
    ) -> Result<(), PostError> {
        let snapshot = self.stream.ingest_snapshot();
        let into = StageInto {
            stream: &self.stream,
            tenant_id: self.tenant_id,
            grouped: self.grouped,
            p_timestamp: self.p_timestamp,
        };
        if snapshot.custom_partition.is_none()
            && let Some((batch, origin_size)) =
                log_record_batch(&rows, &snapshot.schema, snapshot.schema_version)
            && let Ok(batch) = crate::utils::arrow::add_parseable_fields(
                batch,
                self.p_timestamp,
                target.p_custom_fields,
                &snapshot.schema,
            )
        {
            return stage_batch(
                into,
                batch,
                origin_size,
                false,
                target.p_custom_fields,
                target.telemetry_type,
                StageOutput::Sync,
            );
        }
        stage_json_with_snapshot(
            into,
            snapshot,
            Value::Array(rows.into_iter().map(LogRow::into_json).collect()),
            target.log_source,
            target.p_custom_fields,
            None,
            target.telemetry_type,
            &mut self.budget,
            StageOutput::Sync,
        )
    }

    fn push_metric_chunk(
        &mut self,
        rows: Vec<MetricChunkRow>,
        target: &OtelTarget<'_>,
    ) -> Result<(), PostError> {
        let snapshot = self.stream.ingest_snapshot();
        let into = StageInto {
            stream: &self.stream,
            tenant_id: self.tenant_id,
            grouped: self.grouped,
            p_timestamp: self.p_timestamp,
        };
        if snapshot.custom_partition.is_none()
            && let Some((batch, origin_size)) =
                metric_record_batch(&rows, &snapshot.schema, snapshot.schema_version)
            && let Ok(batch) = crate::utils::arrow::add_parseable_fields(
                batch,
                self.p_timestamp,
                target.p_custom_fields,
                &snapshot.schema,
            )
        {
            return stage_batch(
                into,
                batch,
                origin_size,
                false,
                target.p_custom_fields,
                target.telemetry_type,
                StageOutput::Sync,
            );
        }
        stage_json_with_snapshot(
            into,
            snapshot,
            Value::Array(rows.into_iter().map(MetricChunkRow::into_json).collect()),
            target.log_source,
            target.p_custom_fields,
            None,
            target.telemetry_type,
            &mut self.budget,
            StageOutput::Sync,
        )
    }

    fn push_trace_chunk(
        &mut self,
        rows: Vec<TraceRow>,
        target: &OtelTarget<'_>,
    ) -> Result<(), PostError> {
        let snapshot = self.stream.ingest_snapshot();
        let into = StageInto {
            stream: &self.stream,
            tenant_id: self.tenant_id,
            grouped: self.grouped,
            p_timestamp: self.p_timestamp,
        };
        if snapshot.custom_partition.is_none()
            && let Some((batch, origin_size)) =
                trace_record_batch(&rows, &snapshot.schema, snapshot.schema_version)
            && let Ok(batch) = crate::utils::arrow::add_parseable_fields(
                batch,
                self.p_timestamp,
                target.p_custom_fields,
                &snapshot.schema,
            )
        {
            return stage_batch(
                into,
                batch,
                origin_size,
                false,
                target.p_custom_fields,
                target.telemetry_type,
                StageOutput::Sync,
            );
        }
        stage_json_with_snapshot(
            into,
            snapshot,
            Value::Array(rows.into_iter().map(TraceRow::into_json).collect()),
            target.log_source,
            target.p_custom_fields,
            None,
            target.telemetry_type,
            &mut self.budget,
            StageOutput::Sync,
        )
    }

    /// Stages one part of the request, charging its flattening to the budget
    /// all parts share
    pub fn push(
        &mut self,
        json: Value,
        log_source: &LogSource,
        p_custom_fields: &HashMap<String, String>,
        time_partition: Option<String>,
        telemetry_type: TelemetryType,
    ) -> Result<(), PostError> {
        let Self {
            tenant_id,
            stream,
            grouped,
            p_timestamp,
            budget,
        } = self;
        stage_json(
            StageInto {
                tenant_id,
                stream,
                grouped: *grouped,
                p_timestamp: *p_timestamp,
            },
            json,
            log_source,
            p_custom_fields,
            time_partition,
            telemetry_type,
            budget,
        )
    }

    fn push_with_budget(
        self,
        json: Value,
        log_source: &LogSource,
        p_custom_fields: &HashMap<String, String>,
        time_partition: Option<String>,
        telemetry_type: TelemetryType,
        budget: &mut FlattenBudget,
    ) -> Result<(), PostError> {
        stage_json(
            StageInto {
                tenant_id: self.tenant_id,
                stream: &self.stream,
                grouped: self.grouped,
                p_timestamp: self.p_timestamp,
            },
            json,
            log_source,
            p_custom_fields,
            time_partition,
            telemetry_type,
            budget,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn push_with_budget_and_snapshot(
        self,
        json: Value,
        log_source: &LogSource,
        p_custom_fields: &HashMap<String, String>,
        time_partition: Option<String>,
        telemetry_type: TelemetryType,
        budget: &mut FlattenBudget,
        snapshot: IngestSnapshot,
    ) -> Result<(), PostError> {
        stage_json_with_snapshot(
            StageInto {
                tenant_id: self.tenant_id,
                stream: &self.stream,
                grouped: self.grouped,
                p_timestamp: self.p_timestamp,
            },
            snapshot,
            json,
            log_source,
            p_custom_fields,
            time_partition,
            telemetry_type,
            budget,
            StageOutput::Sync,
        )
    }
}

/// What `stage_json` takes from a `Staging`
struct StageInto<'a> {
    tenant_id: &'a Option<String>,
    stream: &'a StreamRef,
    grouped: bool,
    p_timestamp: chrono::DateTime<Utc>,
}

enum StageOutput<'a> {
    Sync,
    PrepareAsync(&'a mut Vec<crate::event::PreparedEventPush>),
}

fn stage_batch(
    into: StageInto<'_>,
    rb: arrow_array::RecordBatch,
    origin_size: u64,
    is_first_event: bool,
    p_custom_fields: &HashMap<String, String>,
    telemetry_type: TelemetryType,
    output: StageOutput<'_>,
) -> Result<(), PostError> {
    let StageInto {
        stream,
        tenant_id,
        p_timestamp,
        ..
    } = into;
    let stream_name = &stream.stream_name;
    // This path builds its batch without `into_event`, which counts for
    // the others.
    crate::utils::arrow::count_custom_fields_not_applied(
        &rb,
        p_custom_fields,
        stream_name,
        tenant_id,
    );

    let event = crate::event::Event {
        rb,
        stream_name: stream_name.to_owned(),
        origin_format: "json",
        origin_size,
        is_first_event,
        parsed_timestamp: p_timestamp.naive_utc(),
        time_partition: None,
        custom_partition_values: HashMap::new(),
        stream_type: StreamType::UserDefined,
        telemetry_type,
        tenant_id: tenant_id.to_owned(),
    };
    match output {
        StageOutput::Sync => event.process_on_stream(stream)?,
        StageOutput::PrepareAsync(prepared) => {
            prepared.push(event.prepare_for_async_push_on_stream(
                stream,
                PARSEABLE.options.dataset_fields_allowed_limit,
            )?);
        }
    }
    Ok(())
}

/// Stages one part of a request
fn stage_json(
    into: StageInto<'_>,
    json: Value,
    log_source: &LogSource,
    p_custom_fields: &HashMap<String, String>,
    time_partition: Option<String>,
    telemetry_type: TelemetryType,
    budget: &mut FlattenBudget,
) -> Result<(), PostError> {
    // One metadata read lock for everything below; the schema map is shared
    // with other requests while it is unchanged instead of deep-cloned.
    let snapshot = into.stream.ingest_snapshot();
    stage_json_with_snapshot(
        into,
        snapshot,
        json,
        log_source,
        p_custom_fields,
        time_partition,
        telemetry_type,
        budget,
        StageOutput::Sync,
    )
}

#[allow(clippy::too_many_arguments)]
fn stage_json_with_snapshot(
    into: StageInto<'_>,
    snapshot: IngestSnapshot,
    json: Value,
    log_source: &LogSource,
    p_custom_fields: &HashMap<String, String>,
    time_partition: Option<String>,
    telemetry_type: TelemetryType,
    budget: &mut FlattenBudget,
    output: StageOutput<'_>,
) -> Result<(), PostError> {
    let StageInto {
        tenant_id,
        stream,
        grouped,
        p_timestamp,
    } = into;
    let stream_name = stream.stream_name.as_str();
    let time_partition_limit = snapshot.time_partition_limit;
    let static_schema_flag = snapshot.static_schema_flag;
    let custom_partition = snapshot.custom_partition;
    let schema_version = snapshot.schema_version;
    let schema = snapshot.schema;
    let infer_timestamp = snapshot.infer_timestamp;

    let (data, exact_json_len) = convert_array_to_object_with_len(
        json,
        time_partition.as_ref(),
        time_partition_limit,
        custom_partition.as_ref(),
        schema_version,
        log_source,
        budget,
    )?;

    if data.is_empty() {
        return Err(PostError::Invalid(anyhow::Error::msg(
            "Empty data object received",
        )));
    }

    // Batch path: one schema inference + one decoder for the entire batch.
    // When custom partitions are set, different records may need different
    // partition keys, so fall back to per-record processing.
    if custom_partition.is_none() && time_partition.is_none() {
        // process_non_partitioned returns vec![Value::Array([...])], a single
        // element wrapping the whole batch. Unwrap it to avoid double-nesting.
        let json_batch = data.into_iter().next().unwrap();
        let origin_size = exact_json_len.unwrap_or_else(|| json_value_byte_size(&json_batch));

        let (rb, is_first_event) = (json::Event {
            json: json_batch,
            p_timestamp,
        })
        .into_recordbatch(
            &schema,
            static_schema_flag,
            time_partition.as_ref(),
            schema_version,
            p_custom_fields,
            infer_timestamp,
        )?;
        stage_batch(
            into,
            rb,
            origin_size,
            is_first_event,
            p_custom_fields,
            telemetry_type,
            output,
        )?;
    } else if !grouped {
        // Per-record path for custom-partitioned streams; stay sequential for
        // small/medium batches so concurrent requests don't wake the global Rayon pool.
        let convert_one = |json| {
            let origin_size = json_value_byte_size(&json);
            (json::Event { json, p_timestamp }).into_event(
                stream_name.to_owned(),
                origin_size,
                &schema,
                static_schema_flag,
                custom_partition.as_ref(),
                time_partition.as_ref(),
                schema_version,
                StreamType::UserDefined,
                p_custom_fields,
                telemetry_type,
                tenant_id,
                infer_timestamp,
            )
        };
        let events: Result<Vec<_>, _> = if data.len() >= 512 {
            data.into_par_iter().map(convert_one).collect()
        } else {
            data.into_iter().map(convert_one).collect()
        };
        let events = events.map_err(PostError::Invalid)?;
        // Check the union of all events' fields against the limit and commit
        // it under one write lock before processing any event. The fields are
        // then reserved, so processing cannot fail on the limit partway through
        // (leaving earlier events staged) even if concurrent requests add
        // fields meanwhile.
        let schemas: Vec<_> = events
            .iter()
            .map(|event| (event.rb.schema(), event.is_first_event))
            .collect();
        let committed = commit_ingested_schemas(
            stream_name,
            &stream.metadata,
            &schemas,
            PARSEABLE.options.dataset_fields_allowed_limit,
        )?;
        if committed && !static_schema_flag {
            stream
                .stage_schema_file(stream.get_schema().as_ref().clone())
                .map_err(EventError::from)?;
        }
        match output {
            StageOutput::Sync => {
                for event in events {
                    event.process_without_field_limit_on_stream(stream)?;
                }
            }
            StageOutput::PrepareAsync(prepared) => {
                for event in events {
                    prepared.push(event.prepare_for_async_push_on_stream(stream, usize::MAX)?);
                }
            }
        }
    } else {
        let records = data
            .into_iter()
            .map(|json| {
                let size = json_value_byte_size(&json);
                (json, size)
            })
            .collect();
        let events = json::Event::partitioned_events(
            records,
            p_timestamp,
            stream_name,
            &schema,
            static_schema_flag,
            custom_partition.as_ref(),
            time_partition.as_ref(),
            schema_version,
            p_custom_fields,
            telemetry_type,
            tenant_id,
            infer_timestamp,
            // Query-mode user ingestion has a single, unsegmented memory
            // buffer, whose global input order must also remain unchanged.
            PARSEABLE.options.mode != crate::option::Mode::Query,
        )
        .map_err(PostError::Invalid)?;
        // Check the union of all events' fields against the limit and commit
        // it under one write lock before processing any event. The fields are
        // then reserved, so processing cannot fail on the limit partway through
        // (leaving earlier events staged) even if concurrent requests add
        // fields meanwhile.
        let schemas: Vec<_> = events
            .iter()
            .map(|event| (event.rb.schema(), event.is_first_event))
            .collect();
        let committed = commit_ingested_schemas(
            stream_name,
            &stream.metadata,
            &schemas,
            PARSEABLE.options.dataset_fields_allowed_limit,
        )?;
        if committed && !static_schema_flag {
            stream
                .stage_schema_file(stream.get_schema().as_ref().clone())
                .map_err(EventError::from)?;
        }
        events.process()?;
    }
    Ok(())
}

fn use_partitioned_ingest_batching(
    enabled: bool,
    mode: crate::option::Mode,
    tail: &crate::livetail::LiveTail,
    tenant_id: Option<&str>,
    stream_name: &str,
) -> bool {
    enabled && mode != crate::option::Mode::Query && !tail.has_subscribers(tenant_id, stream_name)
}

/// Byte length of `value` as compact JSON, exactly `json_byte_size(value)`, by
/// walking the value instead of serializing it (see `json_compact_len`).
pub fn json_value_byte_size(value: &Value) -> u64 {
    crate::utils::json::flatten::json_compact_len(value)
}

/// Zero-allocation JSON byte size counter.
/// Uses serde_json::to_writer with a writer that only counts bytes.
/// Exact for values that always serialize, such as a `Value` or a struct of strings and
/// numbers, which is what it is used for.
pub fn json_byte_size(value: &(impl serde::Serialize + ?Sized)) -> u64 {
    struct CountingWriter(u64);
    impl std::io::Write for CountingWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len() as u64;
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = CountingWriter(0);
    // serde_json::to_writer won't fail on those
    let _ = serde_json::to_writer(&mut counter, value);
    counter.0
}

pub fn get_custom_fields_from_header(req: &HttpRequest) -> HashMap<String, String> {
    let user_agent = req
        .headers()
        .get(USER_AGENT)
        .and_then(|a| a.to_str().ok())
        .unwrap_or_default();

    let source_ip = req
        .peer_addr()
        .map(|address| address.ip().to_string())
        .unwrap_or_else(|| "unknown".to_string());
    let mut p_custom_fields = HashMap::new();
    p_custom_fields.insert(USER_AGENT_KEY.to_string(), user_agent.to_string());
    p_custom_fields.insert(SOURCE_IP_KEY.to_string(), source_ip);

    // Iterate through headers and add custom fields
    for (header_name, header_value) in req.headers().iter() {
        // Check if we've reached the maximum number of custom fields
        if p_custom_fields.len() >= MAX_CUSTOM_FIELDS {
            warn!(
                "Maximum number of custom fields ({}) reached, ignoring remaining headers",
                MAX_CUSTOM_FIELDS
            );
            break;
        }

        let header_name = header_name.as_str();
        if header_name.starts_with("x-p-")
            && !IGNORE_HEADERS.contains(&header_name)
            && let Ok(value) = header_value.to_str()
        {
            let key = header_name.trim_start_matches("x-p-");
            if key.is_empty() {
                warn!(
                    "Ignoring header with empty key after prefix: {}",
                    header_name
                );
            } else if RESERVED_CUSTOM_FIELD_KEYS.contains(&key) {
                warn!("Ignoring header for reserved field: {}", header_name);
            } else {
                // Truncate value if it exceeds the maximum length
                let truncated_value = if value.len() > MAX_FIELD_VALUE_LENGTH {
                    warn!(
                        "Header value for '{}' exceeds maximum length, truncating",
                        header_name
                    );
                    &value[..MAX_FIELD_VALUE_LENGTH]
                } else {
                    value
                };
                p_custom_fields.insert(key.to_string(), truncated_value.to_string());
            }
        }

        if header_name == LOG_SOURCE_KEY
            && let Ok(value) = header_value.to_str()
        {
            p_custom_fields.insert(FORMAT_KEY.to_string(), value.to_string());
        }
    }

    p_custom_fields
}

pub fn get_otel_custom_fields_from_header(
    req: &HttpRequest,
    log_source: &LogSource,
) -> HashMap<String, String> {
    let mut custom_fields = get_custom_fields_from_header(req);
    custom_fields.insert(FORMAT_KEY.to_string(), log_source.to_string());
    custom_fields
}

/// `verify_dataset_fields_count` for an OTEL request, which may be answered
/// without its stream: a stream that does not exist has no fields to count.
/// Staging a chunk of a request that has rows needs the stream, and fails there
/// as before (404).
fn verify_otel_fields_count(
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<(), PostError> {
    match verify_dataset_fields_count(stream_name, tenant_id) {
        Err(PostError::StreamNotFound(_)) => Ok(()),
        checked => checked,
    }
}

pub fn verify_dataset_fields_count_on_stream(stream: &Stream) -> Result<(), PostError> {
    verify_dataset_fields_count_value(&stream.stream_name, stream.get_schema_len())
}

fn verify_dataset_fields_count_value(
    stream_name: &str,
    fields_count: usize,
) -> Result<(), PostError> {
    let limit = PARSEABLE.options.dataset_fields_allowed_limit;
    let dataset_fields_warn_threshold = 0.8 * limit as f64;
    // Check if the fields count exceeds the warn threshold
    if fields_count > dataset_fields_warn_threshold as usize {
        tracing::trace!(
            "Dataset {0} has {1} fields, which exceeds the warning threshold of {2}. Ingestion will not be possible after reaching {3} fields. We recommend creating a new dataset.",
            stream_name,
            fields_count,
            dataset_fields_warn_threshold as usize,
            limit
        );
    }
    // Check if the fields count exceeds the limit
    // Return an error if the fields count exceeds the limit
    if fields_count > limit {
        let error =
            PostError::FieldsCountLimitExceeded(stream_name.to_string(), fields_count, limit);
        tracing::error!("{}", error);
        // Return an error if the fields count exceeds the limit
        return Err(error);
    }
    Ok(())
}

fn verify_dataset_fields_count(
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<(), PostError> {
    let stream = PARSEABLE.get_stream(stream_name, tenant_id)?;
    verify_dataset_fields_count_on_stream(&stream)
}

/// Validates a stream handle for ingestion under a single `metadata.read()`
/// lock with zero `Vec<LogSourceEntry>` or `String` clones on the happy path.
pub fn validate_stream_ref_for_ingestion(
    stream: &Stream,
    log_source: &LogSource,
) -> Result<(), PostError> {
    let metadata = stream.metadata.read().expect(crate::LOCK_EXPECT);

    if metadata.deleting {
        return Err(PostError::StreamBeingDeleted(stream.stream_name.clone()));
    }

    // Validate that the stream's log source is compatible
    let mut has_non_metric_trace = false;
    let mut has_otel_logs = false;
    for entry in &metadata.log_source {
        if entry.log_source_format != LogSource::OtelTraces
            && entry.log_source_format != LogSource::OtelMetrics
        {
            has_non_metric_trace = true;
        }
        if entry.log_source_format == LogSource::OtelLogs {
            has_otel_logs = true;
        }
    }

    if !has_non_metric_trace {
        return Err(PostError::IncorrectLogFormat(stream.stream_name.clone()));
    }

    // If stream has OtelLogs as log source, only allow OtelLogs ingestion
    if has_otel_logs && *log_source != LogSource::OtelLogs {
        return Err(PostError::IncorrectLogFormat(stream.stream_name.clone()));
    }

    // Check for time partition
    if metadata.time_partition.is_some() {
        return Err(PostError::Invalid(anyhow::anyhow!(
            "Ingestion with time partition is not supported in Parseable OSS"
        )));
    }

    Ok(())
}

pub fn validate_stream_for_ingestion(
    stream_name: &str,
    log_source: &LogSource,
    tenant_id: &Option<String>,
) -> Result<(), PostError> {
    let stream = PARSEABLE.get_stream(stream_name, tenant_id)?;
    validate_stream_ref_for_ingestion(&stream, log_source)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::otel::{logs::flatten_otel_logs, traces::flatten_otel_traces};
    use actix_web::test::TestRequest;

    #[test]
    fn partitioned_batching_defaults_to_per_record_and_falls_back_for_subscribers() {
        use crate::{
            cli::{Cli, StorageOptions},
            option::Mode,
        };
        use clap::Parser;
        let StorageOptions::Local(args) = Cli::try_parse_from(["parseable", "local-store", "/tmp"])
            .unwrap()
            .storage
        else {
            panic!("expected local store")
        };
        let tail = crate::livetail::LiveTail::default();
        assert!(!args.options.partitioned_ingest_batching);
        assert!(!use_partitioned_ingest_batching(
            args.options.partitioned_ingest_batching,
            Mode::All,
            &tail,
            None,
            "test"
        ));
        assert!(use_partitioned_ingest_batching(
            true,
            Mode::All,
            &tail,
            None,
            "test"
        ));
        assert!(!use_partitioned_ingest_batching(
            true,
            Mode::Query,
            &tail,
            None,
            "test"
        ));
        let receiver = tail.new_pipe("subscriber".into(), None, "test".into());
        assert!(!use_partitioned_ingest_batching(
            true,
            Mode::All,
            &tail,
            None,
            "test"
        ));
        // Another stream or another tenant with the same stream name is unaffected.
        assert!(use_partitioned_ingest_batching(
            true,
            Mode::All,
            &tail,
            None,
            "other"
        ));
        assert!(use_partitioned_ingest_batching(
            true,
            Mode::All,
            &tail,
            Some("acme"),
            "test"
        ));
        drop(receiver);
        assert!(use_partitioned_ingest_batching(
            true,
            Mode::All,
            &tail,
            None,
            "test"
        ));
    }

    #[test]
    fn test_get_custom_fields_from_header_with_custom_fields() {
        let req = TestRequest::default()
            .insert_header((USER_AGENT, "TestUserAgent"))
            .insert_header(("x-p-environment", "dev"))
            .to_http_request();

        let custom_fields = get_custom_fields_from_header(&req);

        assert_eq!(custom_fields.get(USER_AGENT_KEY).unwrap(), "TestUserAgent");
        assert_eq!(custom_fields.get("environment").unwrap(), "dev");
    }

    #[test]
    fn test_get_custom_fields_from_header_with_ignored_headers() {
        let req = TestRequest::default()
            .insert_header((USER_AGENT, "TestUserAgent"))
            .insert_header((STREAM_NAME_HEADER_KEY, "teststream"))
            .to_http_request();

        let custom_fields = get_custom_fields_from_header(&req);

        assert_eq!(custom_fields.get(USER_AGENT_KEY).unwrap(), "TestUserAgent");
        assert!(!custom_fields.contains_key(STREAM_NAME_HEADER_KEY));
    }

    #[test]
    fn test_get_custom_fields_from_header_with_format_key() {
        let req = TestRequest::default()
            .insert_header((USER_AGENT, "TestUserAgent"))
            .insert_header((LOG_SOURCE_KEY, "otel-logs"))
            .to_http_request();

        let custom_fields = get_custom_fields_from_header(&req);

        assert_eq!(custom_fields.get(USER_AGENT_KEY).unwrap(), "TestUserAgent");
        assert_eq!(custom_fields.get(FORMAT_KEY).unwrap(), "otel-logs");
    }

    #[test]
    fn test_otel_custom_fields_use_endpoint_log_source() {
        let req = TestRequest::default().to_http_request();
        let custom_fields = get_otel_custom_fields_from_header(&req, &LogSource::OtelMetrics);
        assert_eq!(custom_fields.get(FORMAT_KEY).unwrap(), "otel-metrics");

        let req = TestRequest::default()
            .insert_header((LOG_SOURCE_KEY, "otel-traces"))
            .to_http_request();
        let custom_fields = get_otel_custom_fields_from_header(&req, &LogSource::OtelMetrics);
        assert_eq!(custom_fields.get(FORMAT_KEY).unwrap(), "otel-metrics");
    }

    #[test]
    fn test_get_custom_fields_empty_header_after_prefix() {
        let req = TestRequest::default()
            .insert_header(("x-p-", "empty"))
            .to_http_request();

        let custom_fields = get_custom_fields_from_header(&req);

        assert_eq!(custom_fields.len(), 2);
        assert_eq!(custom_fields.get(USER_AGENT_KEY).unwrap(), "");
        assert_eq!(custom_fields.get(SOURCE_IP_KEY).unwrap(), "unknown");
    }

    #[test]
    fn test_classify_otel_content_type_by_essence_only() {
        use OtelContentType::{Json, Protobuf};

        let cases: &[(&str, Option<OtelContentType>)] = &[
            // bare media types
            ("application/json", Some(Json)),
            ("application/x-protobuf", Some(Protobuf)),
            // charset parameter, plain and quoted
            ("application/json; charset=utf-8", Some(Json)),
            ("application/json;charset=utf-8", Some(Json)),
            ("application/json; charset=\"utf-8\"", Some(Json)),
            // unknown and multiple parameters
            ("application/json; foo=bar", Some(Json)),
            ("application/json; charset=utf-8; foo=bar", Some(Json)),
            // type/subtype are case-insensitive
            ("APPLICATION/JSON", Some(Json)),
            ("Application/Json; Charset=UTF-8", Some(Json)),
            // outer SP/HTAB around the whole value
            ("  application/json  ", Some(Json)),
            ("\tapplication/json\t", Some(Json)),
            // SP/HTAB around the parameter separator
            ("application/json ; charset=utf-8", Some(Json)),
            ("application/json\t;\tcharset=utf-8", Some(Json)),
            (" \tapplication/json \t; charset=utf-8", Some(Json)),
            // malformed parameter text is ignored (essence-only validation)
            ("application/json;", Some(Json)),
            ("application/json;;", Some(Json)),
            ("application/json; charset", Some(Json)),
            ("application/json; charset=", Some(Json)),
            ("application/json; charset=\"utf-8", Some(Json)),
            ("application/json; =utf-8", Some(Json)),
            ("application/json; a b c", Some(Json)),
            // parameterised and case-varied protobuf still classifies as protobuf
            ("application/x-protobuf; charset=utf-8", Some(Protobuf)),
            ("Application/X-Protobuf", Some(Protobuf)),
            ("APPLICATION/X-PROTOBUF ; proto=foo", Some(Protobuf)),
            // whitespace inside the essence is rejected
            ("application /json", None),
            ("application/ json", None),
            ("application\t/json", None),
            ("application/js on", None),
            // malformed essences
            ("", None),
            ("   ", None),
            (";charset=utf-8", None),
            ("application", None),
            ("application/", None),
            ("/json", None),
            ("application/json/extra", None),
            ("\"application/json\"", None),
            // unsupported media types and suffix aliases
            ("*/*", None),
            ("text/plain", None),
            ("application/xml", None),
            ("application/protobuf", None),
            ("application/jsonl", None),
            ("application/otlp+json", None),
            ("application/vnd.api+json", None),
        ];

        for (input, expected) in cases {
            assert_eq!(
                classify_otel_content_type(input),
                *expected,
                "classification of {input:?}"
            );
        }
    }

    #[test]
    fn scalar_logs_and_rows_report_the_same_partial_success_at_the_byte_limit() {
        use crate::otel::sink::row_bytes;
        use opentelemetry_proto::tonic::logs::v1::{LogRecord, ScopeLogs};
        let record = LogRecord {
            time_unix_nano: 1,
            observed_time_unix_nano: u64::MAX,
            ..Default::default()
        };
        let resources = [ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: vec![record; 5],
                ..Default::default()
            }],
            ..Default::default()
        }];
        let mut rows = vec![];
        flatten_logs_into(
            &resources,
            &mut FlattenBudget::new(FlattenLimits::DEFAULT),
            &mut rows,
        )
        .unwrap();
        let two_rows = 2 * row_bytes(rows[0].as_object().unwrap());
        let limits = StageLimits {
            chunk: ChunkLimits {
                rows: usize::MAX,
                bytes: two_rows,
            },
            max_expanded: two_rows as u64,
            flatten: FlattenLimits::DEFAULT,
        };
        let old = stage_otel_rows(
            limits,
            |b, s| flatten_logs_into(&resources, b, s),
            |_| Ok(()),
        );
        let direct = stage_otel_logs(
            limits,
            |b, s| flatten_logs_into(&resources, b, s),
            |rows| {
                assert!(rows.iter().all(|r| matches!(r, LogRow::Scalar(_))));
                Ok(())
            },
        );
        assert_eq!(direct.1, old.1);
        assert_eq!(direct.1.records, 2);
        let outcome =
            |(result, staged)| otel_outcome(Signal::Logs, "logs", result, &staged, || 5).unwrap();
        let partial = outcome(direct);
        assert!(matches!(partial, OtelIngested::Partial { rejected: 3, .. }));
        assert_eq!(partial, outcome(old));
    }

    const OTEL_TEST_STREAM: &str = "otel-content-type-test";
    const OTEL_SIGNALS: [(TelemetryType, LogSource); 3] = [
        (TelemetryType::Logs, LogSource::OtelLogs),
        (TelemetryType::Metrics, LogSource::OtelMetrics),
        (TelemetryType::Traces, LogSource::OtelTraces),
    ];

    // Malformed JSON body: an accepted JSON content type fails in serde
    // before any PARSEABLE/storage access, so no global state is needed.
    async fn run_otel_content(
        content_type: Option<actix_web::http::header::HeaderValue>,
        telemetry_type: TelemetryType,
        log_source: &LogSource,
    ) -> PostError {
        let mut req = TestRequest::default();
        if let Some(value) = content_type {
            req = req.insert_header((actix_web::http::header::CONTENT_TYPE, value));
        }
        let req = req.to_http_request();
        process_otel_content(
            &req,
            web::Bytes::from_static(b"{not valid json"),
            OTEL_TEST_STREAM,
            log_source,
            telemetry_type,
        )
        .await
        .expect_err("malformed body or rejected content type must fail")
    }

    async fn assert_bad_request_body(err: &PostError, expected_body: &str) {
        use actix_web::ResponseError;

        assert_eq!(err.status_code(), actix_web::http::StatusCode::BAD_REQUEST);
        let resp = err.error_response();
        assert_eq!(resp.status(), actix_web::http::StatusCode::BAD_REQUEST);
        assert_eq!(
            resp.headers()
                .get(actix_web::http::header::CONTENT_TYPE)
                .unwrap(),
            "text/plain; charset=utf-8"
        );
        let body = actix_web::body::to_bytes(resp.into_body()).await.unwrap();
        assert_eq!(std::str::from_utf8(&body).unwrap(), expected_body);
    }

    fn header(value: &'static str) -> Option<actix_web::http::header::HeaderValue> {
        Some(actix_web::http::header::HeaderValue::from_static(value))
    }

    #[tokio::test]
    async fn test_process_otel_content_accepts_parameterised_json() {
        let accepted = [
            "application/json",
            "application/json; charset=utf-8",
            "application/json; charset=\"utf-8\"",
            "Application/JSON ; foo=bar; charset=utf-8",
            "\tapplication/json\t;\tcharset=utf-8",
            "application/json; charset=\"unterminated",
        ];
        for (telemetry_type, log_source) in OTEL_SIGNALS {
            for value in accepted {
                let err = run_otel_content(header(value), telemetry_type, &log_source).await;
                assert!(
                    matches!(err, PostError::SerdeError(_)),
                    "{log_source} with {value:?} should reach JSON decoding, got {err:?}"
                );
                let expected = err.to_string();
                assert!(expected.starts_with("Could not deserialize into JSON object, "));
                assert_bad_request_body(&err, &expected).await;
            }
        }
    }

    #[tokio::test]
    async fn test_process_otel_content_missing_or_non_text_content_type() {
        let non_text =
            actix_web::http::header::HeaderValue::from_bytes(b"application/json\xff").unwrap();
        for (telemetry_type, log_source) in OTEL_SIGNALS {
            for content_type in [None, Some(non_text.clone())] {
                let err = run_otel_content(content_type, telemetry_type, &log_source).await;
                assert!(matches!(err, PostError::Invalid(_)), "{err:?}");
                assert_bad_request_body(
                    &err,
                    &format!(
                        "Invalid Request: Ingestion failed for stream {OTEL_TEST_STREAM}: Missing Content-Type header. Expected application/json or application/x-protobuf"
                    ),
                )
                .await;
            }
        }
    }

    #[tokio::test]
    async fn test_process_otel_content_unsupported_reports_original_value() {
        let unsupported = [
            "text/plain; charset=utf-8",
            "application/otlp+json",
            "application /json; charset=utf-8",
            "  Application/XML ; q=1",
            "",
        ];
        for (telemetry_type, log_source) in OTEL_SIGNALS {
            for value in unsupported {
                let err = run_otel_content(header(value), telemetry_type, &log_source).await;
                assert!(matches!(err, PostError::Invalid(_)), "{err:?}");
                assert_bad_request_body(
                    &err,
                    &format!(
                        "Invalid Request: Ingestion failed for stream {OTEL_TEST_STREAM}: Unsupported Content-Type: {value}. Expected application/json or application/x-protobuf"
                    ),
                )
                .await;
            }
        }
    }

    #[tokio::test]
    async fn test_process_otel_content_protobuf_variants_reach_protobuf_decoding() {
        let protobuf = [
            "application/x-protobuf",
            "application/x-protobuf; charset=utf-8",
            "Application/X-Protobuf",
            " APPLICATION/X-PROTOBUF\t;proto=foo",
        ];
        for (telemetry_type, log_source) in OTEL_SIGNALS {
            for value in protobuf {
                // The shared malformed body is not a protobuf message either, so this
                // fails in the decoder before any PARSEABLE/storage access
                let err = run_otel_content(header(value), telemetry_type, &log_source).await;
                assert!(matches!(err, PostError::Invalid(_)), "{err:?}");
                let expected = err.to_string();
                assert!(
                    expected.starts_with(&format!(
                        "Invalid Request: Ingestion failed for stream {OTEL_TEST_STREAM}: failed to decode Protobuf message: "
                    )),
                    "{log_source} with {value:?}: {expected}"
                );
                assert_bad_request_body(&err, &expected).await;
            }
        }
    }

    #[test]
    fn otel_full_success_response_answers_in_the_request_encoding() {
        use actix_web::http::header::CONTENT_TYPE;

        for (request_type, response_type) in [
            (
                Some("application/x-protobuf"),
                Some("application/x-protobuf"),
            ),
            (
                Some("Application/X-Protobuf; charset=utf-8"),
                Some("application/x-protobuf"),
            ),
            (Some("application/json"), None),
            (None, None),
        ] {
            let mut req = TestRequest::default();
            if let Some(value) = request_type {
                req = req.insert_header((CONTENT_TYPE, value));
            }
            let resp = otel_response(
                &req.to_http_request(),
                TelemetryType::Logs,
                &OtelIngested::Full,
            );
            assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
            assert_eq!(
                resp.headers()
                    .get(CONTENT_TYPE)
                    .map(|v| v.to_str().unwrap()),
                response_type,
                "request content type {request_type:?}"
            );
        }
    }

    #[actix_web::test]
    async fn otel_partial_success_is_answered_in_the_request_encoding() {
        use actix_web::body::MessageBody;
        use actix_web::http::header::CONTENT_TYPE;
        use opentelemetry_proto::tonic::collector::{
            logs::v1::ExportLogsServiceResponse, metrics::v1::ExportMetricsServiceResponse,
            trace::v1::ExportTraceServiceResponse,
        };

        let partial = OtelIngested::Partial {
            rejected: 7,
            message: "schema conflict".to_string(),
        };
        let body = |request_type: &str, telemetry_type| {
            let req = TestRequest::default()
                .insert_header((CONTENT_TYPE, request_type))
                .to_http_request();
            let resp = otel_response(&req, telemetry_type, &partial);
            assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
            let content_type = resp
                .headers()
                .get(CONTENT_TYPE)
                .map(|v| v.to_str().unwrap().to_string());
            (
                content_type,
                resp.into_body().try_into_bytes().ok().unwrap(),
            )
        };

        let (content_type, bytes) = body("application/x-protobuf", TelemetryType::Logs);
        assert_eq!(content_type.as_deref(), Some("application/x-protobuf"));
        let partial_success = ExportLogsServiceResponse::decode(bytes)
            .unwrap()
            .partial_success
            .unwrap();
        assert_eq!(partial_success.rejected_log_records, 7);
        assert_eq!(partial_success.error_message, "schema conflict");

        let (_, bytes) = body("application/x-protobuf", TelemetryType::Metrics);
        let partial_success = ExportMetricsServiceResponse::decode(bytes)
            .unwrap()
            .partial_success
            .unwrap();
        assert_eq!(partial_success.rejected_data_points, 7);

        let (_, bytes) = body("application/x-protobuf", TelemetryType::Traces);
        let partial_success = ExportTraceServiceResponse::decode(bytes)
            .unwrap()
            .partial_success
            .unwrap();
        assert_eq!(partial_success.rejected_spans, 7);

        let (content_type, bytes) = body("application/json", TelemetryType::Traces);
        assert_eq!(content_type.as_deref(), Some("application/json"));
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            serde_json::json!({
                "partialSuccess": { "rejectedSpans": 7, "errorMessage": "schema conflict" }
            })
        );
    }

    #[test]
    fn otel_protobuf_decode_rejects_non_otel_log_source() {
        let err = OtelProtobufRequest::decode(&[], &LogSource::Json).unwrap_err();
        assert!(matches!(err, OtelProtobufError::NotOtel(LogSource::Json)));
    }

    #[test]
    fn otel_protobuf_body_cut_inside_a_record_fails_to_decode() {
        use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};

        let encoded = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: vec![LogRecord {
                        severity_text: "INFO".to_string(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
        .encode_to_vec();

        assert!(matches!(
            OtelProtobufRequest::decode(&encoded, &LogSource::OtelLogs),
            Ok(OtelProtobufRequest::Logs(_))
        ));
        // One top-level entry, so every proper prefix ends inside it
        for len in 1..encoded.len() {
            assert!(
                matches!(
                    OtelProtobufRequest::decode(&encoded[..len], &LogSource::OtelLogs),
                    Err(OtelProtobufError::Decode(_))
                ),
                "a body cut to {len} of {} bytes must not decode",
                encoded.len()
            );
        }
    }

    /// The protobuf and JSON encodings of one request must flatten to the same rows.
    #[test]
    fn otel_protobuf_and_json_encodings_flatten_to_the_same_rows() {
        use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
        use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
        use opentelemetry_proto::tonic::resource::v1::Resource;
        use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};

        fn string_attribute(key: &str, value: &str) -> KeyValue {
            KeyValue {
                key: key.to_string(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::StringValue(value.to_string())),
                }),
                ..Default::default()
            }
        }
        let limits = || FlattenBudget::new(FlattenLimits::DEFAULT);

        let resource = Some(Resource {
            attributes: vec![string_attribute("service.name", "checkout")],
            ..Default::default()
        });
        let logs = LogsData {
            resource_logs: vec![ResourceLogs {
                resource: resource.clone(),
                scope_logs: vec![ScopeLogs {
                    log_records: vec![
                        LogRecord {
                            time_unix_nano: 1_700_000_000_000_000_000,
                            observed_time_unix_nano: 1_700_000_000_000_000_001,
                            severity_number: 9,
                            severity_text: "INFO".to_string(),
                            body: Some(AnyValue {
                                value: Some(any_value::Value::StringValue("paid".to_string())),
                            }),
                            attributes: vec![string_attribute("order", "42")],
                            trace_id: vec![0xab; 16],
                            span_id: vec![0xcd; 8],
                            ..Default::default()
                        },
                        // Unset timestamps are filled from the clock, so every one is set
                        LogRecord {
                            time_unix_nano: 1_700_000_001_000_000_000,
                            observed_time_unix_nano: 1_700_000_001_000_000_001,
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let json: LogsData = serde_json::from_value(serde_json::to_value(&logs).unwrap()).unwrap();
        let protobuf = OtelProtobufRequest::decode(
            &ExportLogsServiceRequest {
                resource_logs: logs.resource_logs.clone(),
            }
            .encode_to_vec(),
            &LogSource::OtelLogs,
        )
        .unwrap();
        let from_json = flatten_otel_logs(&json, "tenant", &mut limits()).unwrap();
        assert_eq!(from_json.len(), 2);
        assert_eq!(
            protobuf.flatten("tenant", &mut limits()).unwrap(),
            from_json
        );

        let traces = TracesData {
            resource_spans: vec![ResourceSpans {
                resource,
                scope_spans: vec![ScopeSpans {
                    spans: vec![Span {
                        trace_id: vec![0x11; 16],
                        span_id: vec![0x22; 8],
                        name: "charge".to_string(),
                        start_time_unix_nano: 1_700_000_000_000_000_000,
                        end_time_unix_nano: 1_700_000_000_500_000_000,
                        attributes: vec![string_attribute("order", "42")],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let json: TracesData =
            serde_json::from_value(serde_json::to_value(&traces).unwrap()).unwrap();
        let protobuf = OtelProtobufRequest::decode(
            &ExportTraceServiceRequest {
                resource_spans: traces.resource_spans.clone(),
            }
            .encode_to_vec(),
            &LogSource::OtelTraces,
        )
        .unwrap();
        let from_json = flatten_otel_traces(&json, "tenant");
        assert_eq!(from_json.len(), 1);
        assert_eq!(
            protobuf.flatten("tenant", &mut limits()).unwrap(),
            from_json
        );
    }

    #[test]
    fn test_get_custom_fields_from_header_with_peer_address() {
        let req = TestRequest::default()
            .peer_addr("192.0.2.1:8080".parse().unwrap())
            .to_http_request();

        let custom_fields = get_custom_fields_from_header(&req);

        assert_eq!(custom_fields.get(SOURCE_IP_KEY).unwrap(), "192.0.2.1");
    }

    // `x-p-<key>` headers become custom fields. The fields the server records
    // itself must not be settable that way: a client could otherwise forge the
    // source address or add a second `p_timestamp` column.
    #[test]
    fn reserved_headers_cannot_replace_server_fields() {
        let req = TestRequest::default()
            .peer_addr("192.0.2.1:8080".parse().unwrap())
            .insert_header((USER_AGENT, "real-agent"))
            .insert_header(("x-p-p_src_ip", "10.0.0.1"))
            .insert_header(("x-p-p_user_agent", "fake-agent"))
            .insert_header(("x-p-p_format", "fake-format"))
            .insert_header(("x-p-p_timestamp", "1700000000000"))
            .insert_header(("x-p-team", "payments"))
            .to_http_request();

        let custom_fields = get_custom_fields_from_header(&req);

        assert_eq!(custom_fields.get(SOURCE_IP_KEY).unwrap(), "192.0.2.1");
        assert_eq!(custom_fields.get(USER_AGENT_KEY).unwrap(), "real-agent");
        assert!(!custom_fields.contains_key(FORMAT_KEY));
        assert!(!custom_fields.contains_key(DEFAULT_TIMESTAMP_KEY));
        assert_eq!(custom_fields.get("team").unwrap(), "payments");
    }

    #[test]
    fn validate_stream_ref_matches_validate_stream_for_ingestion() {
        use crate::{
            event::format::LogSourceEntry, metadata::LogStreamMetadata,
            parseable::install_default_test_parseable,
        };
        use std::collections::HashSet;

        install_default_test_parseable();

        fn verdict_key(res: Result<(), PostError>) -> (&'static str, String) {
            match res {
                Ok(()) => ("ok", String::new()),
                Err(PostError::StreamBeingDeleted(s)) => {
                    ("deleting", PostError::StreamBeingDeleted(s).to_string())
                }
                Err(PostError::IncorrectLogFormat(s)) => (
                    "incorrect_format",
                    PostError::IncorrectLogFormat(s).to_string(),
                ),
                Err(PostError::Invalid(e)) => ("invalid", PostError::Invalid(e).to_string()),
                Err(other) => ("other", other.to_string()),
            }
        }

        let entry = |fmt: LogSource| LogSourceEntry::new(fmt, HashSet::new());
        let cases: &[(&str, Vec<LogSourceEntry>, bool, Option<&str>)] = &[
            ("json_ok", vec![entry(LogSource::Json)], false, None),
            ("otel_logs", vec![entry(LogSource::OtelLogs)], false, None),
            (
                "otel_metrics",
                vec![entry(LogSource::OtelMetrics)],
                false,
                None,
            ),
            (
                "otel_traces",
                vec![entry(LogSource::OtelTraces)],
                false,
                None,
            ),
            (
                "otel_metrics_and_traces",
                vec![entry(LogSource::OtelMetrics), entry(LogSource::OtelTraces)],
                false,
                None,
            ),
            (
                "json_and_otel_logs",
                vec![entry(LogSource::Json), entry(LogSource::OtelLogs)],
                false,
                None,
            ),
            ("empty_sources", vec![], false, None),
            ("deleting_json", vec![entry(LogSource::Json)], true, None),
            (
                "deleting_metrics_timepart",
                vec![entry(LogSource::OtelMetrics)],
                true,
                Some("ts"),
            ),
            (
                "time_partition_json",
                vec![entry(LogSource::Json)],
                false,
                Some("ts"),
            ),
            (
                "time_partition_metrics",
                vec![entry(LogSource::OtelMetrics)],
                false,
                Some("ts"),
            ),
            (
                "time_partition_otel_logs",
                vec![entry(LogSource::OtelLogs)],
                false,
                Some("ts"),
            ),
        ];

        let incoming_sources = [
            LogSource::Json,
            LogSource::Kinesis,
            LogSource::Custom("syslog".into()),
            LogSource::OtelLogs,
            LogSource::OtelMetrics,
            LogSource::OtelTraces,
        ];

        let suffix = ulid::Ulid::new().to_string().to_lowercase();
        for tenant in [None, Some("tenant_val".to_string())] {
            for (label, sources, deleting, time_partition) in cases {
                let name = format!("val_{label}_{suffix}");
                let stream = PARSEABLE.streams.get_or_create(
                    PARSEABLE.options.clone(),
                    name.clone(),
                    LogStreamMetadata {
                        log_source: sources.clone(),
                        deleting: *deleting,
                        time_partition: time_partition.map(str::to_owned),
                        ..Default::default()
                    },
                    None,
                    &tenant,
                );

                for incoming in &incoming_sources {
                    let via_ref = validate_stream_ref_for_ingestion(&stream, incoming);
                    let via_name = validate_stream_for_ingestion(&name, incoming, &tenant);
                    assert_eq!(
                        verdict_key(via_ref),
                        verdict_key(via_name),
                        "mismatch for case={label}, tenant={tenant:?}, incoming={incoming:?}"
                    );
                }
            }
        }

        // Spot-check expected error ordering explicitly:
        // 1) StreamBeingDeleted wins over IncorrectLogFormat and time_partition
        let deleting_stream = PARSEABLE
            .get_stream(&format!("val_deleting_metrics_timepart_{suffix}"), &None)
            .unwrap();
        assert!(matches!(
            validate_stream_ref_for_ingestion(&deleting_stream, &LogSource::Json),
            Err(PostError::StreamBeingDeleted(_))
        ));
        // 2) IncorrectLogFormat wins over time_partition
        let metrics_tp_stream = PARSEABLE
            .get_stream(&format!("val_time_partition_metrics_{suffix}"), &None)
            .unwrap();
        assert!(matches!(
            validate_stream_ref_for_ingestion(&metrics_tp_stream, &LogSource::Json),
            Err(PostError::IncorrectLogFormat(_))
        ));
        // 3) OtelLogs stream rejects Json with IncorrectLogFormat, accepts OtelLogs
        let otel_logs_stream = PARSEABLE
            .get_stream(&format!("val_otel_logs_{suffix}"), &None)
            .unwrap();
        assert!(matches!(
            validate_stream_ref_for_ingestion(&otel_logs_stream, &LogSource::Json),
            Err(PostError::IncorrectLogFormat(_))
        ));
        assert!(validate_stream_ref_for_ingestion(&otel_logs_stream, &LogSource::OtelLogs).is_ok());
        // 4) Time partition returns exact Invalid message
        let tp_stream = PARSEABLE
            .get_stream(&format!("val_time_partition_json_{suffix}"), &None)
            .unwrap();
        let err = validate_stream_ref_for_ingestion(&tp_stream, &LogSource::Json).unwrap_err();
        assert!(matches!(err, PostError::Invalid(_)));
        assert_eq!(
            err.to_string(),
            "Invalid Request: Ingestion with time partition is not supported in Parseable OSS"
        );
    }

    #[test]
    fn ingest_helper_with_stream_and_verify_fields_count_on_stream_match_by_name() {
        use crate::{
            cli::Options,
            event::format::LogSourceEntry,
            metadata::{LogStreamMetadata, SchemaVersion},
            parseable::install_default_test_parseable,
        };
        use arrow_schema::{DataType, Field};
        use std::{collections::HashSet, sync::Arc};

        install_default_test_parseable();
        let suffix = ulid::Ulid::new().to_string().to_lowercase();
        let name_a = format!("helper_by_name_{suffix}");
        let name_b = format!("helper_by_stream_{suffix}");
        let dir_a = temp_dir::TempDir::new().unwrap();
        let dir_b = temp_dir::TempDir::new().unwrap();

        let register_stream = |name: &str, dir: &temp_dir::TempDir, metadata: LogStreamMetadata| {
            let stream = Stream::new(
                Arc::new(Options {
                    local_staging_path: dir.path().to_path_buf(),
                    ..Default::default()
                }),
                name,
                metadata,
                None,
                &None,
            );
            PARSEABLE
                .streams
                .write()
                .unwrap()
                .entry(DEFAULT_TENANT.to_owned())
                .or_default()
                .insert(name.to_owned(), stream.clone());
            stream
        };

        let base_meta = || LogStreamMetadata {
            schema_version: SchemaVersion::V1,
            log_source: vec![LogSourceEntry::new(LogSource::Json, HashSet::new())],
            ..Default::default()
        };

        let stream_a = register_stream(&name_a, &dir_a, base_meta());
        let stream_b = register_stream(&name_b, &dir_b, base_meta());
        let payload = serde_json::json!([
            {"msg": "hello", "code": 200},
            {"msg": "world", "code": 201}
        ]);
        let mut custom = HashMap::new();
        custom.insert("env".to_string(), "test".to_string());

        let res_a = ingest_helper(
            name_a.clone(),
            None,
            LogSource::Json,
            TelemetryType::Logs,
            custom.clone(),
            payload.clone(),
            None,
        );
        let res_b = ingest_helper_with_stream(
            stream_b.clone(),
            None,
            LogSource::Json,
            TelemetryType::Logs,
            custom.clone(),
            payload,
            None,
        );

        match (&res_a, &res_b) {
            (Ok(()), Ok(())) => {
                assert_eq!(stream_a.get_schema(), stream_b.get_schema());
                assert!(stream_b.get_schema().field_with_name("msg").is_ok());
                assert!(stream_b.get_schema().field_with_name("env").is_ok());
            }
            (
                Err(PostError::FieldsCountLimitExceeded(_, c1, l1)),
                Err(PostError::FieldsCountLimitExceeded(_, c2, l2)),
            ) => {
                assert_eq!((c1, l1), (c2, l2));
            }
            other => panic!("ingest_helper vs ingest_helper_with_stream diverged: {other:?}"),
        }

        // `Staging::from_stream` matches `Staging::new` on identical payloads.
        let mut staging_a = Staging::new(&name_a, &None).unwrap();
        let mut staging_b = Staging::from_stream(stream_b.clone(), &None);
        let stage_res_a = staging_a.push(
            serde_json::json!([{"msg": "via_staging", "code": 202}]),
            &LogSource::Json,
            &custom,
            None,
            TelemetryType::Logs,
        );
        let stage_res_b = staging_b.push(
            serde_json::json!([{"msg": "via_staging", "code": 202}]),
            &LogSource::Json,
            &custom,
            None,
            TelemetryType::Logs,
        );
        assert_eq!(
            stage_res_a.is_ok(),
            stage_res_b.is_ok(),
            "Staging::new vs Staging::from_stream diverged: {stage_res_a:?} vs {stage_res_b:?}"
        );
        assert_eq!(stream_a.get_schema(), stream_b.get_schema());

        // `verify_dataset_fields_count_on_stream` matches `verify_dataset_fields_count`
        assert!(verify_dataset_fields_count_on_stream(&stream_b).is_ok());
        let limit = PARSEABLE.options.dataset_fields_allowed_limit;
        let over_name = format!("over_limit_{suffix}");
        let over_dir = temp_dir::TempDir::new().unwrap();
        let over_schema: HashMap<String, Arc<Field>> = (0..=limit)
            .map(|i| {
                let k = format!("f{i}");
                (k.clone(), Arc::new(Field::new(k, DataType::Utf8, true)))
            })
            .collect();
        let over_stream = register_stream(
            &over_name,
            &over_dir,
            LogStreamMetadata {
                schema: over_schema,
                schema_version: SchemaVersion::V1,
                log_source: vec![LogSourceEntry::new(LogSource::Json, HashSet::new())],
                ..Default::default()
            },
        );
        let err_ref = verify_dataset_fields_count_on_stream(&over_stream).unwrap_err();
        let err_name = verify_dataset_fields_count(&over_name, &None).unwrap_err();
        assert_eq!(err_ref.to_string(), err_name.to_string());
        assert!(matches!(
            err_ref,
            PostError::FieldsCountLimitExceeded(_, count, lim) if count == limit + 1 && lim == limit
        ));
        // Over-limit stream also fails fast in `ingest_helper_with_stream`
        let err_ingest = ingest_helper_with_stream(
            over_stream,
            None,
            LogSource::Json,
            TelemetryType::Logs,
            HashMap::new(),
            serde_json::json!({}),
            None,
        )
        .unwrap_err();
        assert!(matches!(
            err_ingest,
            PostError::FieldsCountLimitExceeded(_, count, lim) if count == limit + 1 && lim == limit
        ));

        PARSEABLE.streams.delete(&name_a, &None);
        PARSEABLE.streams.delete(&name_b, &None);
        PARSEABLE.streams.delete(&over_name, &None);
    }

    // Micro-benchmarks and equivalence proofs for the shared ingest path.
    // The benches are `#[ignore]`d release-profile loops that
    // construct the objects the handlers read, so they never touch `PARSEABLE`
    // and are safe to run through a test-name filter. Each bench runs one of
    // two sections per process, selected by `HUNT_BENCH_SECTION`:
    //   old - the per-request work before the change
    //   new - the per-request work after it
    // Compare them under perf, e.g.
    //   HUNT_BENCH_SECTION=old sudo -n perf stat -e instructions:u \
    //     <release test binary> bench_json_byte_size --exact --ignored --nocapture
    mod request_overhead {
        use std::sync::Arc;
        use std::time::Instant;

        use crate::{
            cli::Options,
            metadata::LogStreamMetadata,
            parseable::{DEFAULT_TENANT, Stream, Streams},
            storage::StreamType,
        };

        fn bench_iters(default: usize) -> usize {
            std::env::var("HUNT_BENCH_ITERS")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(default)
        }

        fn bench_section_is_old() -> bool {
            !matches!(std::env::var("HUNT_BENCH_SECTION").as_deref(), Ok("new"))
        }

        fn bench_report(name: &str, old: bool, iters: usize, checksum: u64, start: Instant) {
            let section = if old { "old" } else { "new" };
            println!(
                "{name} section={section} iters={iters} checksum={checksum} elapsed={:?}",
                start.elapsed()
            );
        }

        // --- internal-stream check (ingest / post_event) ---

        /// The single-stream lookup `ingest` and `post_event` now perform,
        /// mirroring `PARSEABLE.get_stream` minus the discarded error values.
        fn single_stream_lookup(streams: &Streams, tenant: &Option<String>, name: &str) -> bool {
            let tenant = tenant.as_deref().unwrap_or(DEFAULT_TENANT);
            streams
                .read()
                .expect("test map")
                .get(tenant)
                .and_then(|tenant_streams| tenant_streams.get(name))
                .cloned()
                .is_some_and(|stream| stream.get_stream_type() == StreamType::Internal)
        }

        #[test]
        fn internal_stream_check_matches_the_internal_stream_list() {
            let streams = Streams::default();
            let options = Arc::new(Options::default());
            let add = |tenant: &str, name: &str, stream_type: StreamType| {
                let metadata = LogStreamMetadata {
                    stream_type,
                    ..Default::default()
                };
                let stream = Stream::new(
                    options.clone(),
                    name,
                    metadata,
                    None,
                    &Some(tenant.to_owned()),
                );
                streams
                    .write()
                    .expect("test map")
                    .entry(tenant.to_owned())
                    .or_default()
                    .insert(name.to_owned(), stream);
            };
            // Two tenants with internal and user-defined streams, one of them
            // sharing a name across tenants, plus an unknown tenant.
            for (tenant, name) in [
                ("tenant", "i1"),
                ("tenant", "i2"),
                ("tenant", "u1"),
                ("tenant", "u2"),
                ("other", "i1"),
                ("other", "u1"),
            ] {
                let stream_type = if name.starts_with('i') {
                    StreamType::Internal
                } else {
                    StreamType::UserDefined
                };
                add(tenant, name, stream_type);
            }

            for tenant in [
                None,
                Some("tenant".to_owned()),
                Some("other".to_owned()),
                Some("missing".to_owned()),
            ] {
                for name in ["i1", "i2", "u1", "u2", "missing"] {
                    assert_eq!(
                        streams
                            .list_internal_streams(&tenant)
                            .contains(&name.to_owned()),
                        single_stream_lookup(&streams, &tenant, name),
                        "tenant {tenant:?} stream {name}"
                    );
                }
            }
        }

        /// Per-request internal-stream check of the plain JSON handlers:
        /// listing every internal stream name of the tenant against looking up
        /// only the named stream.
        #[ignore = "release-profile microbenchmark; select the section with HUNT_BENCH_SECTION"]
        #[test]
        fn bench_internal_stream_check() {
            let iters = bench_iters(200_000);
            let old = bench_section_is_old();
            let streams = Streams::default();
            let options = Arc::new(Options::default());
            let tenant = Some("tenant".to_owned());
            for index in 0..64u32 {
                let metadata = LogStreamMetadata {
                    stream_type: if index.is_multiple_of(16) {
                        StreamType::Internal
                    } else {
                        StreamType::UserDefined
                    },
                    ..Default::default()
                };
                let stream = Stream::new(
                    options.clone(),
                    format!("s{index}"),
                    metadata,
                    None,
                    &tenant,
                );
                streams
                    .write()
                    .expect("test map")
                    .entry(tenant.clone().unwrap())
                    .or_default()
                    .insert(format!("s{index}"), stream);
            }
            // The common case: an existing user-defined stream.
            let needle = "s17".to_owned();

            let mut checksum = 0u64;
            let start = Instant::now();
            for _ in 0..iters {
                if old {
                    checksum = checksum.wrapping_add(u64::from(
                        streams.list_internal_streams(&tenant).contains(&needle),
                    ));
                } else {
                    checksum = checksum
                        .wrapping_add(u64::from(single_stream_lookup(&streams, &tenant, &needle)));
                }
            }
            bench_report("bench_internal_stream_check", old, iters, checksum, start);
        }
    }
}

#[cfg(test)]
mod otel_protobuf_props;
#[cfg(test)]
mod otel_regression_tests;
#[cfg(test)]
mod otel_server_state_tests;

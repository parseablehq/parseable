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
use std::sync::Arc;

use actix_web::error::{InternalError, JsonPayloadError, PayloadError};
use actix_web::http::StatusCode;
use actix_web::web::{self, Path};
use actix_web::{
    HttpMessage, HttpRequest, HttpResponse,
    http::header::{ContentType, HeaderMap, RETRY_AFTER},
};
use arrow_array::RecordBatch;
use arrow_schema::Field;
use bytes::Bytes;
use chrono::Utc;
use serde_json::Value;
use tokio::sync::oneshot;
use tracing::error;

use crate::event::error::EventError;
use crate::event::format::json::{FlatJsonBatch, try_parse_flat_json_bytes_to_recordbatch};
use crate::event::format::known_schema::{self, KNOWN_SCHEMA_LIST};
use crate::event::format::{self, EventFormat, LogSource, LogSourceEntry};
use crate::event::{self, FORMAT_KEY, USER_AGENT_KEY};
#[cfg(test)]
use crate::handlers::http::modal::utils::ingest_utils::ingest_helper;
use crate::handlers::http::modal::utils::ingest_utils::{
    otel_response, prepare_json_push_with_stream, process_otel_content,
    validate_stream_ref_for_ingestion,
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
use crate::parseable::{PARSEABLE, Stream, StreamNotFound, StreamRef};
use crate::storage::{ObjectStorageError, StreamType};
use crate::utils::arrow::{add_parseable_fields, count_custom_fields_not_applied};
use crate::utils::get_tenant_id_from_request;
use crate::utils::header_parsing::{ParseHeaderError, optional_header_str};
use crate::utils::json::{
    flatten::{FlattenBudget, FlattenLimits, JsonFlattenError},
    strict::StrictValue,
};

use super::logstream::error::{CreateStreamError, StreamError};
use super::modal::utils::ingest_utils::get_custom_fields_from_header;
use super::users::dashboards::DashboardError;
use super::users::filters::FiltersError;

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

/// A body no longer than this is parsed where the handler runs. Parsing it
/// takes less than handing it to another thread and waking up for the result,
/// so only larger bodies leave the worker.
const INLINE_PARSE_MAX_BYTES: usize = 4 * 1024;

/// The parsed body of a request to `/api/v1/ingest` or `/api/v1/logstream/{logstream}`
enum IngestBody {
    /// The JSON value, for the general path
    Json(Value),
    /// The record batch of its rows, built straight from the bytes
    Flat(Box<FlatBody>),
}

struct FlatBody {
    rb: RecordBatch,
    origin_size: u64,
    p_timestamp: chrono::DateTime<Utc>,
    schema_key: String,
    preencoded: Option<crate::parseable::staging::writer::PreEncodedBatch>,
    /// The stream's schema the batch was built for
    schema: Arc<HashMap<String, Arc<Field>>>,
    /// The body, parsed again for the general path should the stream have
    /// changed by the time the batch is staged
    bytes: web::Bytes,
}

/// Configuration for `JsonBytes`, matching `actix_web::web::JsonConfig`'s
/// payload limit while letting `/api/v1/ingest` and `/api/v1/logstream/{logstream}`
/// decompress and parse JSON off the worker thread.
#[derive(Clone, Copy, Debug)]
pub struct JsonBytesConfig {
    pub limit: usize,
}

impl Default for JsonBytesConfig {
    fn default() -> Self {
        Self {
            limit: crate::handlers::http::max_event_payload_size(),
        }
    }
}

/// Configuration for `BoundedBytes`, enforcing payload size limits on raw and
/// decoded bodies for OTLP HTTP routes (`/v1/logs`, `/v1/metrics`, `/v1/traces`)
/// while offloading bounded decompression onto the ingest CPU worker pool.
#[derive(Clone, Copy, Debug)]
pub struct BoundedBytesConfig {
    pub limit: usize,
}

impl Default for BoundedBytesConfig {
    fn default() -> Self {
        Self {
            limit: crate::handlers::http::max_event_payload_size(),
        }
    }
}

/// Raw JSON request body extractor that preserves Actix's exact `Json<T>`
/// extraction precedence (`ContentType` checked before reading payload bytes,
/// then `OverflowKnownLength` / `Overflow` / `Payload`) without decompressing
/// or deserializing JSON on the Actix worker thread.
pub struct JsonBytes(pub web::Bytes);

/// Bounded raw/decompressed request body extractor for non-JSON-only routes
/// (such as OTLP HTTP endpoints accepting both Protobuf and JSON). Uncompressed
/// requests read directly with zero extra hops; encoded bodies are read up to
/// the limit and decompressed on `FutexWorkerPool` with a strict bounded reader.
pub struct BoundedBytes(pub web::Bytes);

/// The most a declared `Content-Length` reserves for a body before any of it
/// beyond the first chunk has arrived. A longer body grows the buffer as it
/// comes in, so a header that declares more than is sent reserves no more
/// than this.
const BODY_RESERVE_MAX_BYTES: usize = 2 * 1024 * 1024;
const DECOMPRESS_SCRATCH_BYTES: usize = 32 * 1024;

/// Capacity of the buffer that joins the chunks of a body, of which `arrived`
/// bytes are here: the declared length, so that the buffer is allocated once
/// and holds nothing but the body, within [`BODY_RESERVE_MAX_BYTES`].
fn body_buffer_capacity(declared: Option<usize>, arrived: usize) -> usize {
    declared
        .unwrap_or(0)
        .min(BODY_RESERVE_MAX_BYTES)
        .max(arrived)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BodyEncoding {
    Identity,
    Gzip,
    Deflate,
    Zstd,
    Brotli,
}

#[derive(Debug)]
enum BoundedBodyError {
    Overflow,
    Payload(PayloadError),
    Overloaded(String),
}

fn parse_body_encoding(headers: &HeaderMap) -> Result<BodyEncoding, PayloadError> {
    let mut selected = BodyEncoding::Identity;
    for value in headers.get_all(actix_web::http::header::CONTENT_ENCODING) {
        let Ok(raw) = value.to_str() else {
            return Err(PayloadError::EncodingCorrupted);
        };
        for token in raw.split(',') {
            let trimmed = token.trim();
            if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("identity") {
                continue;
            }
            if selected != BodyEncoding::Identity {
                // Reject stacked / multi-layer encodings to prevent nested bombs.
                return Err(PayloadError::EncodingCorrupted);
            }
            selected =
                if trimmed.eq_ignore_ascii_case("gzip") || trimmed.eq_ignore_ascii_case("x-gzip") {
                    BodyEncoding::Gzip
                } else if trimmed.eq_ignore_ascii_case("deflate") {
                    BodyEncoding::Deflate
                } else if trimmed.eq_ignore_ascii_case("zstd") {
                    BodyEncoding::Zstd
                } else if trimmed.eq_ignore_ascii_case("br") {
                    BodyEncoding::Brotli
                } else {
                    return Err(PayloadError::EncodingCorrupted);
                };
        }
    }
    Ok(selected)
}

fn read_bounded_reader<R: std::io::Read>(
    mut reader: R,
    limit: usize,
    capacity_hint: usize,
) -> Result<web::Bytes, BoundedBodyError> {
    let mut out = Vec::with_capacity(capacity_hint.min(limit).min(BODY_RESERVE_MAX_BYTES));
    let mut scratch = [0u8; DECOMPRESS_SCRATCH_BYTES];
    loop {
        let remaining = limit.saturating_sub(out.len());
        // Ask for at most `remaining + 1` bytes (clamped to `scratch.len()`) so
        // any decompression bomb aborts on the very chunk that crosses `limit`.
        let to_read = remaining.saturating_add(1).min(scratch.len());
        let n = reader
            .read(&mut scratch[..to_read])
            .map_err(|_| BoundedBodyError::Payload(PayloadError::EncodingCorrupted))?;
        if n == 0 {
            break;
        }
        if out.len().saturating_add(n) > limit {
            return Err(BoundedBodyError::Overflow);
        }
        out.extend_from_slice(&scratch[..n]);
    }
    Ok(web::Bytes::from(out))
}

fn decompress_bounded_sync(
    encoding: BodyEncoding,
    compressed: web::Bytes,
    limit: usize,
) -> Result<web::Bytes, BoundedBodyError> {
    let capacity_hint = compressed.len().saturating_mul(4);
    let cursor = std::io::Cursor::new(compressed.as_ref());
    match encoding {
        BodyEncoding::Identity => Ok(compressed),
        BodyEncoding::Gzip => {
            let decoder = flate2::read::MultiGzDecoder::new(cursor);
            read_bounded_reader(decoder, limit, capacity_hint)
        }
        BodyEncoding::Deflate => {
            let decoder = flate2::read::ZlibDecoder::new(cursor);
            read_bounded_reader(decoder, limit, capacity_hint)
        }
        BodyEncoding::Zstd => {
            let decoder = zstd::stream::read::Decoder::new(cursor)
                .map_err(|_| BoundedBodyError::Payload(PayloadError::EncodingCorrupted))?;
            read_bounded_reader(decoder, limit, capacity_hint)
        }
        BodyEncoding::Brotli => {
            let decoder = brotli::Decompressor::new(cursor, 4096);
            read_bounded_reader(decoder, limit, capacity_hint)
        }
    }
}

async fn read_raw_payload(
    mut stream: actix_web::dev::Payload,
    limit: usize,
    reserve_hint: Option<usize>,
) -> Result<web::Bytes, BoundedBodyError> {
    use futures_util::StreamExt;
    // A body that arrives in one chunk is that chunk, not a copy of
    // it. The chunks of any other body are joined in a buffer, which
    // is allocated when the second one arrives.
    let mut body = web::Bytes::new();
    let mut joined: Option<actix_web::web::BytesMut> = None;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(BoundedBodyError::Payload)?;
        if chunk.is_empty() {
            continue;
        }
        let len = joined.as_ref().map_or(body.len(), |buf| buf.len());
        if len.saturating_add(chunk.len()) > limit {
            return Err(BoundedBodyError::Overflow);
        }
        if let Some(buf) = joined.as_mut() {
            buf.extend_from_slice(&chunk);
        } else if body.is_empty() {
            body = chunk;
        } else {
            let mut buf = actix_web::web::BytesMut::with_capacity(body_buffer_capacity(
                reserve_hint,
                len + chunk.len(),
            ));
            buf.extend_from_slice(&body);
            buf.extend_from_slice(&chunk);
            body = web::Bytes::new();
            joined = Some(buf);
        }
    }
    Ok(joined.map_or(body, |buf| buf.freeze()))
}

async fn read_and_decode_payload(
    payload: actix_web::dev::Payload,
    encoding: BodyEncoding,
    limit: usize,
    declared: Option<usize>,
) -> Result<web::Bytes, BoundedBodyError> {
    // Fast uncompressed path: zero CPU pool hop, zero Decompress wrapper.
    let raw = read_raw_payload(payload, limit, declared).await?;
    if encoding == BodyEncoding::Identity {
        return Ok(raw);
    }
    let (tx, rx) = oneshot::channel();
    crate::utils::cpu_pool::try_spawn_ingest(move || {
        let result = decompress_bounded_sync(encoding, raw, limit);
        let _ = tx.send(result);
    })
    .map_err(|e| BoundedBodyError::Overloaded(e.to_string()))?;
    rx.await
        .map_err(|e| BoundedBodyError::Overloaded(e.to_string()))?
}

fn overloaded_actix_error(message: String) -> actix_web::Error {
    let response = HttpResponse::ServiceUnavailable()
        .insert_header((RETRY_AFTER, "1"))
        .insert_header(ContentType::plaintext())
        .body(message.clone());
    InternalError::from_response(message, response).into()
}

impl From<web::Bytes> for JsonBytes {
    fn from(bytes: web::Bytes) -> Self {
        Self(bytes)
    }
}

impl From<web::Bytes> for BoundedBytes {
    fn from(bytes: web::Bytes) -> Self {
        Self(bytes)
    }
}

impl actix_web::FromRequest for JsonBytes {
    type Error = actix_web::Error;
    type Future = std::pin::Pin<Box<dyn std::future::Future<Output = Result<Self, Self::Error>>>>;

    fn from_request(req: &HttpRequest, payload: &mut actix_web::dev::Payload) -> Self::Future {
        if !has_json_content_type(req) {
            return Box::pin(async { Err(JsonPayloadError::ContentType.into()) });
        }
        let limit = req
            .app_data::<JsonBytesConfig>()
            .map_or_else(crate::handlers::http::max_event_payload_size, |cfg| {
                cfg.limit
            });
        let declared = req
            .headers()
            .get(actix_web::http::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<usize>().ok());
        if let Some(len) = declared
            && len > limit
        {
            return Box::pin(async move {
                Err(JsonPayloadError::OverflowKnownLength { length: len, limit }.into())
            });
        }
        let encoding = match parse_body_encoding(req.headers()) {
            Ok(enc) => enc,
            Err(err) => return Box::pin(async move { Err(JsonPayloadError::Payload(err).into()) }),
        };
        let payload = payload.take();
        Box::pin(async move {
            match read_and_decode_payload(payload, encoding, limit, declared).await {
                Ok(bytes) => Ok(JsonBytes(bytes)),
                Err(BoundedBodyError::Overflow) => Err(JsonPayloadError::Overflow { limit }.into()),
                Err(BoundedBodyError::Payload(err)) => Err(JsonPayloadError::Payload(err).into()),
                Err(BoundedBodyError::Overloaded(msg)) => Err(overloaded_actix_error(msg)),
            }
        })
    }
}

impl actix_web::FromRequest for BoundedBytes {
    type Error = actix_web::Error;
    type Future = std::pin::Pin<Box<dyn std::future::Future<Output = Result<Self, Self::Error>>>>;

    fn from_request(req: &HttpRequest, payload: &mut actix_web::dev::Payload) -> Self::Future {
        let limit = req
            .app_data::<BoundedBytesConfig>()
            .map_or_else(crate::handlers::http::max_event_payload_size, |cfg| {
                cfg.limit
            });
        let declared = req
            .headers()
            .get(actix_web::http::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<usize>().ok());
        if let Some(len) = declared
            && len > limit
        {
            return Box::pin(async { Err(PayloadError::Overflow.into()) });
        }
        let encoding = match parse_body_encoding(req.headers()) {
            Ok(enc) => enc,
            Err(err) => return Box::pin(async move { Err(err.into()) }),
        };
        let payload = payload.take();
        Box::pin(async move {
            match read_and_decode_payload(payload, encoding, limit, declared).await {
                Ok(bytes) => Ok(BoundedBytes(bytes)),
                Err(BoundedBodyError::Overflow) => Err(PayloadError::Overflow.into()),
                Err(BoundedBodyError::Payload(err)) => Err(err.into()),
                Err(BoundedBodyError::Overloaded(msg)) => Err(overloaded_actix_error(msg)),
            }
        })
    }
}

/// Whether the request has the content type the `Json` extractor asks for by
/// default: a JSON subtype or suffix.
fn has_json_content_type(req: &HttpRequest) -> bool {
    matches!(
        req.mime_type(),
        Ok(Some(mime))
            if mime.subtype() == actix_web::mime::JSON
                || mime.suffix() == Some(actix_web::mime::JSON)
    )
}

/// Looks up `stream_name` in memory when flat rows are eligible for
/// `parse_flat_body` (flattening enabled and stream is non-internal).
/// Nothing is reported from here: every problem with the request is left to
/// the handler, which only loses the shorter path.
fn flat_stream_by_name(req: &HttpRequest, stream_name: &str) -> Option<StreamRef> {
    let tenant_id = get_tenant_id_from_request(req).ok()?;
    // As `process_non_partitioned` asks before it takes a batch as flat
    if PARSEABLE.options.event_flatten_level < 2 {
        return None;
    }
    let stream = PARSEABLE.get_stream(stream_name, &tenant_id).ok()?;
    (stream.get_stream_type() != StreamType::Internal).then_some(stream)
}

/// The stream a request with `LogSource::Json` would be staged into, when it
/// is in memory and flat rows are not flattened further, for
/// `parse_flat_body`. Nothing is reported from here: every problem with the
/// request is left to the handler, which only loses the shorter path.
fn flat_ingest_stream(req: &HttpRequest) -> Option<StreamRef> {
    let stream_name = optional_header_str(req.headers(), STREAM_NAME_HEADER_KEY).ok()??;
    flat_stream_by_name(req, stream_name)
}

/// The stream's schema, when a flat batch of a `LogSource::Json` request is
/// staged into the stream as it is: the non-partitioned branch of
/// `stage_json`, for a stream `try_parse_flat_json_bytes_to_recordbatch` takes
/// (schema version 1, dynamic schema, already initialized) and that is within
/// its field limit (above it the general path refuses the request).
fn flat_staging_schema(stream: &Stream) -> Option<Arc<HashMap<String, Arc<Field>>>> {
    let snapshot = stream.ingest_snapshot();
    (!snapshot.schema.is_empty()
        && snapshot.schema_version == SchemaVersion::V1
        && !snapshot.static_schema_flag
        && snapshot.custom_partition.is_none()
        && stream.get_time_partition().is_none()
        && snapshot.schema.len() <= PARSEABLE.options.dataset_fields_allowed_limit)
        .then_some(snapshot.schema)
}

/// The batch of a body of flat rows of the stream's existing fields, with
/// Parseable metadata columns attached and IPC bytes pre-encoded on the CPU
/// thread so staging can await `Stream::push_async` directly without a second
/// Rayon hop. Returns `None` for any other body or stream.
fn parse_flat_body(
    bytes: &web::Bytes,
    stream: &Stream,
    p_custom_fields: &HashMap<String, String>,
) -> Option<FlatBody> {
    let schema = flat_staging_schema(stream)?;
    // The request's budget, as `flatten_and_push_logs` creates it. Nothing
    // else of the request is charged to it on this path.
    let mut budget = FlattenBudget::new(FlattenLimits::from_config());
    let FlatJsonBatch { rb, origin_size } = try_parse_flat_json_bytes_to_recordbatch(
        bytes,
        &schema,
        SchemaVersion::V1,
        false,
        &mut budget,
    )?;
    let p_timestamp = Utc::now();
    // If attaching custom fields fails, fall back to the general path so error
    // precedence (validation before staging) is preserved identically.
    let rb = add_parseable_fields(rb, p_timestamp, p_custom_fields, &schema).ok()?;
    let schema_key = event::get_schema_key(&rb.schema().fields);
    let preencoded = stream.preencode_for_push(&rb, StreamType::UserDefined);
    Some(FlatBody {
        rb,
        origin_size,
        p_timestamp,
        schema_key,
        preencoded,
        schema,
        bytes: bytes.clone(),
    })
}

/// Parses a request body as the `Json<StrictValue>` extractor did, failing
/// with the same error. With a `flat_stream` the body is first tried as a
/// batch of flat rows of that stream, which succeeds only for a body that is
/// strict JSON.
fn parse_body(
    bytes: web::Bytes,
    flat_stream: Option<StreamRef>,
    p_custom_fields: &HashMap<String, String>,
) -> Result<IngestBody, serde_json::Error> {
    if let Some(stream) = flat_stream
        && let Some(flat) = parse_flat_body(&bytes, &stream, p_custom_fields)
    {
        return Ok(IngestBody::Flat(Box::new(flat)));
    }
    serde_json::from_slice::<StrictValue>(&bytes).map(|json| IngestBody::Json(json.into_inner()))
}

/// `parse_body`, off the worker thread for all but small bodies
async fn parse_body_off_worker(
    bytes: web::Bytes,
    flat_stream: Option<StreamRef>,
    p_custom_fields: HashMap<String, String>,
) -> Result<
    (
        Result<IngestBody, serde_json::Error>,
        HashMap<String, String>,
    ),
    PostError,
> {
    if bytes.len() <= INLINE_PARSE_MAX_BYTES {
        let parsed = parse_body(bytes, flat_stream, &p_custom_fields);
        return Ok((parsed, p_custom_fields));
    }
    let (s, r) = oneshot::channel();
    crate::utils::cpu_pool::try_spawn_ingest(move || {
        let parsed = parse_body(bytes, flat_stream, &p_custom_fields);
        let _ = s.send((parsed, p_custom_fields));
    })
    .map_err(|e| PostError::Overloaded(e.to_string()))?;
    r.await.map_err(|e| PostError::CustomError(e.to_string()))
}

fn flat_body_matches_schema(
    rb: &RecordBatch,
    built_schema: &Arc<HashMap<String, Arc<Field>>>,
    current_schema: &Arc<HashMap<String, Arc<Field>>>,
    p_custom_fields: &HashMap<String, String>,
) -> bool {
    if Arc::ptr_eq(current_schema, built_schema) {
        return true;
    }
    rb.schema_ref().fields().iter().all(|field| {
        let name = field.name();
        match current_schema.get(name) {
            Some(current_field) => current_field == field,
            None => !built_schema.contains_key(name) && p_custom_fields.contains_key(name),
        }
    }) && p_custom_fields
        .keys()
        .all(|k| current_schema.get(k) == built_schema.get(k))
}

/// Runs `prepare_json_push_with_stream` on Rayon (freeing the CPU worker before
/// entering `PushQueue`) and awaits `PreparedEventPush::push_async`.
#[allow(clippy::too_many_arguments)]
async fn stage_json_body_async(
    stream: StreamRef,
    tenant_id: Option<String>,
    log_source: LogSource,
    telemetry_type: TelemetryType,
    p_custom_fields: HashMap<String, String>,
    json: Value,
    time_partition: Option<String>,
) -> Result<(), PostError> {
    let stream_for_cpu = stream.clone();
    let (s, r) = oneshot::channel();
    crate::utils::cpu_pool::try_spawn_ingest(move || {
        let res = prepare_json_push_with_stream(
            stream_for_cpu,
            &tenant_id,
            &log_source,
            telemetry_type,
            &p_custom_fields,
            json,
            time_partition,
        );
        let _ = s.send(res);
    })
    .map_err(|e| PostError::Overloaded(e.to_string()))?;
    if let Some(prepared_events) = r
        .await
        .map_err(|e| PostError::CustomError(e.to_string()))??
    {
        for prepared in prepared_events {
            prepared.push_async(&stream, true).await.map_err(|e| {
                let post_err: PostError = e.into();
                error!(
                    "Ingestion failed for stream {}: {post_err}",
                    stream.stream_name
                );
                post_err
            })?;
        }
    }
    Ok(())
}

/// Stages the pre-built, pre-encoded batch of a flat body directly via
/// `Stream::push_async` without a second Rayon hop or blocking any Rayon
/// worker. Should the stream no longer be the one the batch was built for, the
/// body is re-parsed on Rayon and goes through the general path instead.
#[allow(clippy::too_many_arguments)]
async fn stage_flat_body_async(
    flat: FlatBody,
    stream: StreamRef,
    tenant_id: Option<String>,
    log_source: LogSource,
    telemetry_type: TelemetryType,
    p_custom_fields: HashMap<String, String>,
    time_partition: Option<String>,
) -> Result<(), PostError> {
    let FlatBody {
        rb,
        origin_size,
        p_timestamp,
        schema_key,
        preencoded,
        schema,
        bytes,
    } = flat;
    let still_valid = time_partition.is_none()
        && flat_staging_schema(&stream).is_some_and(|current| {
            flat_body_matches_schema(&rb, &schema, &current, &p_custom_fields)
        });
    if !still_valid {
        let stream_for_cpu = stream.clone();
        let (s, r) = oneshot::channel();
        crate::utils::cpu_pool::try_spawn_ingest(move || {
            let res = serde_json::from_slice::<StrictValue>(&bytes)
                .map_err(PostError::from)
                .and_then(|json| {
                    prepare_json_push_with_stream(
                        stream_for_cpu,
                        &tenant_id,
                        &log_source,
                        telemetry_type,
                        &p_custom_fields,
                        json.into_inner(),
                        time_partition,
                    )
                });
            let _ = s.send(res);
        })
        .map_err(|e| PostError::Overloaded(e.to_string()))?;
        if let Some(prepared_events) = r
            .await
            .map_err(|e| PostError::CustomError(e.to_string()))??
        {
            for prepared in prepared_events {
                prepared.push_async(&stream, true).await.map_err(|e| {
                    let post_err: PostError = e.into();
                    error!(
                        "Ingestion failed for stream {}: {post_err}",
                        stream.stream_name
                    );
                    post_err
                })?;
            }
        }
        return Ok(());
    }
    // The body was kept for the general path above only. Staging can wait for
    // its turn behind other requests, and from here it does so without the
    // body, which is otherwise the largest thing the request still holds
    // besides its batch.
    drop(bytes);

    let stream_name = stream.stream_name.clone();
    count_custom_fields_not_applied(&rb, &p_custom_fields, &stream_name, &tenant_id);
    let event = event::Event {
        rb,
        stream_name: stream_name.clone(),
        origin_format: "json",
        origin_size,
        is_first_event: false,
        parsed_timestamp: p_timestamp.naive_utc(),
        time_partition: None,
        custom_partition_values: HashMap::new(),
        stream_type: StreamType::UserDefined,
        telemetry_type,
        tenant_id,
    };
    let prepared = event
        .prepare_preencoded_for_async_push_on_stream(
            &stream,
            PARSEABLE.options.dataset_fields_allowed_limit,
            schema_key,
            preencoded,
        )
        .map_err(PostError::from)
        .inspect_err(|e| error!("Ingestion failed for stream {stream_name}: {e}"))?;
    prepared
        .push_async(&stream, true)
        .await
        .map_err(PostError::from)
        .inspect_err(|e| error!("Ingestion failed for stream {stream_name}: {e}"))?;
    Ok(())
}

// Handler for POST /api/v1/ingest
// ingests events by extracting stream name from header
// creates if stream does not exist
//
// The body is taken as bytes and parsed off the worker thread. It used to be
// extracted as `Json<StrictValue>`, which parsed it on the worker before the
// handler ran; a request that extractor refused is still refused first, with
// the response the extractor gave.
pub async fn ingest(req: HttpRequest, body: JsonBytes) -> Result<HttpResponse, PostError> {
    let body = body.0;
    if !has_json_content_type(&req) {
        return Ok(HttpResponse::from_error(JsonPayloadError::ContentType));
    }
    let log_source = req
        .headers()
        .get(LOG_SOURCE_KEY)
        .and_then(|h| h.to_str().ok())
        .map_or(LogSource::default(), LogSource::from);
    // Only a plain JSON body can be built into a batch without its value:
    // a custom source extracts fields from the value, the others reshape it.
    let flat_stream = (log_source == LogSource::Json)
        .then(|| flat_ingest_stream(&req))
        .flatten();
    let had_non_internal_flat_stream = flat_stream.is_some();
    let p_custom_fields = get_custom_fields_from_header(&req);
    let (parsed_body, mut p_custom_fields) =
        parse_body_off_worker(body, flat_stream, p_custom_fields).await?;
    let mut body = match parsed_body {
        Ok(body) => body,
        Err(e) => return Ok(HttpResponse::from_error(JsonPayloadError::Deserialize(e))),
    };

    let Some(stream_name) = optional_header_str(req.headers(), STREAM_NAME_HEADER_KEY)? else {
        return Err(PostError::Header(ParseHeaderError::MissingStreamName));
    };
    let stream_name = stream_name.to_owned();
    let tenant_id = get_tenant_id_from_request(&req)?;
    // One stream lookup answers the internal-stream question directly; building
    // the tenant's list of internal stream names would lock every stream's
    // metadata on every request. When `flat_ingest_stream` already verified a
    // non-internal stream for these exact headers, skip the redundant lookup.
    if !had_non_internal_flat_stream && is_internal_stream(&stream_name, &tenant_id) {
        return Err(PostError::InternalStream(stream_name));
    }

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

    // A body of a custom source is always parsed to its value
    let fields = match (&log_source, &mut body) {
        (LogSource::Custom(src), IngestBody::Json(json)) => KNOWN_SCHEMA_LIST
            .extract_from_inline_log(json, &mut p_custom_fields, src, extract_log.as_deref())?,
        _ => HashSet::new(),
    };

    let log_source_entry = LogSourceEntry::new(log_source.clone(), fields);

    let (stream, _existed) = PARSEABLE
        .ensure_stream_with(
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

    // if stream exists, validate the stream log source directly under one read lock
    // return error if the stream log source is otel traces or otel metrics
    validate_stream_ref_for_ingestion(&stream, &log_source).map_err(|e| {
        error!("Ingestion failed for stream {stream_name}: {e}");
        e
    })?;

    PARSEABLE
        .add_update_log_source_on_stream(&stream, log_source_entry, &tenant_id)
        .await
        .map_err(|e| {
            error!("Ingestion failed for stream {stream_name}: {e}");
            e
        })?;

    let time_partition = stream.get_time_partition();

    match body {
        IngestBody::Json(json) => {
            stage_json_body_async(
                stream,
                tenant_id,
                log_source,
                telemetry_type,
                p_custom_fields,
                json,
                time_partition,
            )
            .await?;
        }
        IngestBody::Flat(flat) => {
            stage_flat_body_async(
                *flat,
                stream,
                tenant_id,
                log_source,
                telemetry_type,
                p_custom_fields,
                time_partition,
            )
            .await?;
        }
    }

    Ok(HttpResponse::Ok().finish())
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
    let (stream, _existed) = PARSEABLE
        .ensure_stream_with(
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
    // Validate stream compatibility under a single metadata read lock (no clones).
    let time_partition = {
        let metadata = stream.metadata.read().expect(crate::LOCK_EXPECT);
        match log_source {
            LogSource::OtelLogs => {
                // For logs, reject if stream is metrics or traces
                metadata
                    .log_source
                    .iter()
                    .find(|&stream_log_source_entry| {
                        stream_log_source_entry.log_source_format != LogSource::OtelTraces
                            && stream_log_source_entry.log_source_format != LogSource::OtelMetrics
                    })
                    .ok_or(PostError::IncorrectLogFormat(stream_name.clone()))?;
            }
            LogSource::OtelMetrics | LogSource::OtelTraces => {
                // For metrics/traces, only allow same type
                metadata
                    .log_source
                    .iter()
                    .find(|&stream_log_source_entry| {
                        stream_log_source_entry.log_source_format == log_source
                    })
                    .ok_or(PostError::IncorrectLogFormat(stream_name.clone()))?;
            }
            _ => {}
        }
        metadata.time_partition.clone()
    };

    PARSEABLE
        .add_update_log_source_on_stream(&stream, log_source_entry.clone(), &tenant_id)
        .await?;

    Ok((stream_name, log_source, log_source_entry, time_partition))
}

// Handler for POST /v1/logs to ingest OTEL logs
// ingests events by extracting stream name from header
// creates if stream does not exist
pub async fn handle_otel_logs_ingestion(
    req: HttpRequest,
    body: BoundedBytes,
) -> Result<HttpResponse, PostError> {
    let body = body.0;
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
    body: BoundedBytes,
) -> Result<HttpResponse, PostError> {
    let body = body.0;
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
    body: BoundedBytes,
) -> Result<HttpResponse, PostError> {
    let body = body.0;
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
//
// The body is taken as bytes and parsed off the worker thread, matching
// `/api/v1/ingest`. It used to be extracted as `Json<StrictValue>`, which
// parsed it on the worker before the handler ran; a request that extractor
// refused (bad Content-Type, oversized payload, or invalid JSON) is still
// refused first with the response the extractor gave, before stream lookup
// or tenant/internal-stream checks.
pub async fn post_event(
    req: HttpRequest,
    logstream: Path<String>,
    body: JsonBytes,
) -> Result<HttpResponse, PostError> {
    let body = body.0;
    if !has_json_content_type(&req) {
        return Ok(HttpResponse::from_error(JsonPayloadError::ContentType));
    }
    let stream_name = logstream.into_inner();
    let log_source = req
        .headers()
        .get(LOG_SOURCE_KEY)
        .and_then(|h| h.to_str().ok())
        .map_or(LogSource::default(), LogSource::from);
    // Only a plain JSON body can be built into a batch without its value:
    // a custom source extracts fields from the value, the others reshape it.
    let flat_stream = (log_source == LogSource::Json)
        .then(|| flat_stream_by_name(&req, &stream_name))
        .flatten();
    let p_custom_fields = get_custom_fields_from_header(&req);
    let (parsed_body, mut p_custom_fields) =
        parse_body_off_worker(body, flat_stream, p_custom_fields).await?;
    let mut body = match parsed_body {
        Ok(body) => body,
        Err(e) => return Ok(HttpResponse::from_error(JsonPayloadError::Deserialize(e))),
    };

    let tenant_id = get_tenant_id_from_request(&req)?;
    // One stream lookup answers both existence and internal-stream checks without
    // locking every stream of the tenant.
    let stream = match PARSEABLE.get_stream(&stream_name, &tenant_id) {
        Ok(stream) => {
            if stream.get_stream_type() == StreamType::Internal {
                return Err(PostError::InternalStream(stream_name));
            }
            stream
        }
        Err(StreamNotFound(_)) => {
            // For distributed deployments, if the stream is not found in the memory map,
            // check if it exists in storage and create stream and schema from storage.
            if PARSEABLE.options.mode != Mode::All {
                match PARSEABLE
                    .create_stream_and_schema_from_storage(&stream_name, &tenant_id)
                    .await
                {
                    Ok(true) => {
                        let stream =
                            PARSEABLE
                                .get_stream(&stream_name, &tenant_id)
                                .map_err(|e| {
                                    let post_err: PostError = e.into();
                                    error!("Ingestion failed for stream {stream_name}: {post_err}");
                                    post_err
                                })?;
                        if stream.get_stream_type() == StreamType::Internal {
                            return Err(PostError::InternalStream(stream_name));
                        }
                        stream
                    }
                    Ok(false) => return Err(StreamNotFound(stream_name.clone()).into()),
                    Err(e) => return Err(e.into()),
                }
            } else {
                return Err(StreamNotFound(stream_name.clone()).into());
            }
        }
    };

    let extract_log = req
        .headers()
        .get(EXTRACT_LOG_KEY)
        .and_then(|h| h.to_str().ok());
    // A body of a custom source is always parsed to its value
    match (&log_source, &mut body) {
        (LogSource::OtelLogs | LogSource::OtelMetrics | LogSource::OtelTraces, _) => {
            error!(
                "Ingestion failed for stream {stream_name}: OTEL log sources are not supported on /api/v1/logstream endpoint"
            );
            return Err(PostError::OtelNotSupported(stream_name));
        }
        (LogSource::Custom(src), IngestBody::Json(json)) => {
            if let Err(e) = KNOWN_SCHEMA_LIST.extract_from_inline_log(
                json,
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

    // Validate that the stream is not being deleted and its log source is compatible
    if let Err(e) = validate_stream_ref_for_ingestion(&stream, &log_source) {
        error!("Ingestion failed for stream {stream_name}: {e}");
        return Err(e);
    }

    match body {
        IngestBody::Json(json) => {
            stage_json_body_async(
                stream,
                tenant_id,
                log_source,
                TelemetryType::Logs,
                p_custom_fields,
                json,
                None,
            )
            .await?;
        }
        IngestBody::Flat(flat) => {
            stage_flat_body_async(
                *flat,
                stream,
                tenant_id,
                log_source,
                TelemetryType::Logs,
                p_custom_fields,
                None,
            )
            .await?;
        }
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
    #[error("Ingest pipeline overloaded, please retry: {0}")]
    Overloaded(String),
}

impl From<EventError> for PostError {
    fn from(err: EventError) -> Self {
        match err {
            // A client error, so it must not surface as a generic event failure
            EventError::FieldsCountLimitExceeded(stream_name, count, limit) => {
                PostError::FieldsCountLimitExceeded(stream_name, count, limit)
            }
            EventError::Staging(err) if err.is_overloaded() => {
                PostError::Overloaded(err.to_string())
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

            Overloaded(_) => StatusCode::SERVICE_UNAVAILABLE,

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
            PostError::Overloaded(_) => actix_web::HttpResponse::build(self.status_code())
                .insert_header((RETRY_AFTER, "1"))
                .insert_header(ContentType::plaintext())
                .body(self.to_string()),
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
        http::{
            StatusCode,
            header::{CONTENT_TYPE, HeaderValue},
        },
        test::TestRequest,
    };

    use super::*;
    use crate::handlers::TENANT_ID;
    use crate::utils::header_parsing::HeaderBuildError;

    fn non_ascii() -> HeaderValue {
        HeaderValue::from_bytes(b"name\xff").expect("obs-text is a valid header value")
    }

    /// The body `/api/v1/ingest` and `/api/v1/logstream/{logstream}` take as bytes
    fn empty_bytes() -> web::Bytes {
        web::Bytes::from_static(b"{}")
    }

    /// A request with the content type `/api/v1/ingest` and `/api/v1/logstream/{logstream}` ask for
    fn json_request() -> TestRequest {
        TestRequest::default().insert_header((CONTENT_TYPE, "application/json"))
    }

    #[actix_web::test]
    async fn ingest_rejects_non_ascii_stream_header_with_400() {
        let req = json_request()
            .insert_header((STREAM_NAME_HEADER_KEY, non_ascii()))
            .to_http_request();
        let err = ingest(req, empty_bytes().into()).await.unwrap_err();
        assert!(matches!(
            err,
            PostError::Header(ParseHeaderError::InvalidValue)
        ));
        assert_eq!(err.status_code(), StatusCode::BAD_REQUEST);
    }

    #[actix_web::test]
    async fn ingest_missing_stream_header_is_still_missing() {
        let req = json_request().to_http_request();
        let err = ingest(req, empty_bytes().into()).await.unwrap_err();
        assert!(matches!(
            err,
            PostError::Header(ParseHeaderError::MissingStreamName)
        ));
    }

    #[actix_web::test]
    async fn ingest_rejects_malformed_tenant_with_400() {
        let req = json_request()
            .insert_header((STREAM_NAME_HEADER_KEY, "app"))
            .insert_header((TENANT_ID, non_ascii()))
            .to_http_request();
        let err = ingest(req, empty_bytes().into()).await.unwrap_err();
        assert!(matches!(
            err,
            PostError::Header(ParseHeaderError::InvalidTenantId)
        ));
        assert_eq!(err.status_code(), StatusCode::BAD_REQUEST);
    }

    #[actix_web::test]
    async fn post_event_rejects_malformed_tenant_with_400() {
        let req = json_request()
            .insert_header((TENANT_ID, non_ascii()))
            .to_http_request();
        let err = post_event(req, Path::from("app".to_owned()), empty_bytes().into())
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
            "logs" => handle_otel_logs_ingestion(req, body.into()).await,
            "metrics" => handle_otel_metrics_ingestion(req, body.into()).await,
            "traces" => handle_otel_traces_ingestion(req, body.into()).await,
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
        handle_otel_traces_ingestion(request, web::Bytes::from_static(b"{}").into())
            .await
            .unwrap();
        assert_eq!(
            stream_tags(&stream).as_deref(),
            Some(&["agent-observability".to_owned()][..])
        );

        // Without the header the stream is created without tags, as before
        let stream = new_stream_name("tagsnone");
        handle_otel_logs_ingestion(
            otel_request(&stream, None),
            web::Bytes::from_static(b"{}").into(),
        )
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
                web::Bytes::from_static(b"{}").into(),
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
        let body = || JsonBytes::from(web::Bytes::from_static(b"{}"));
        let request = |stream: &str, tags: &'static str| {
            TestRequest::default()
                .insert_header((CONTENT_TYPE, "application/json"))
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

/// `/api/v1/ingest` takes its body as bytes: it refuses what the
/// `Json<StrictValue>` extractor refused, with the same response, and stages a
/// batch built from the bytes as the general path stages the same body.
#[cfg(test)]
mod ingest_body_tests {
    use actix_web::http::header::CONTENT_TYPE;
    use actix_web::test::TestRequest;
    use actix_web::web::Json;
    use actix_web::{App, FromRequest, ResponseError, body::to_bytes};
    use arrow_schema::Schema;

    use super::*;

    /// Encodes `data` as a valid gzip stream using stored (uncompressed) deflate blocks.
    fn gzip_stored(data: &[u8]) -> Vec<u8> {
        let mut crc = 0xffff_ffffu32;
        for &b in data {
            crc ^= u32::from(b);
            for _ in 0..8 {
                crc = (crc >> 1) ^ (0xedb8_8320 & (0u32.wrapping_sub(crc & 1)));
            }
        }
        crc = !crc;
        let max_block = usize::from(u16::MAX);
        let mut out = Vec::with_capacity(data.len() + 24);
        out.extend_from_slice(&[0x1f, 0x8b, 0x08, 0x00, 0, 0, 0, 0, 0, 0xff]);
        if data.is_empty() {
            out.push(0x01); // final stored deflate block
            out.extend_from_slice(&0u16.to_le_bytes());
            out.extend_from_slice(&(!0u16).to_le_bytes());
        } else {
            let mut offset = 0;
            while offset < data.len() {
                let end = (offset + max_block).min(data.len());
                let chunk = &data[offset..end];
                let is_final = end == data.len();
                let len = chunk.len() as u16;
                let nlen = !len;
                out.push(u8::from(is_final));
                out.extend_from_slice(&len.to_le_bytes());
                out.extend_from_slice(&nlen.to_le_bytes());
                out.extend_from_slice(chunk);
                offset = end;
            }
        }
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&(data.len() as u32).to_le_bytes());
        out
    }

    async fn parts(response: HttpResponse) -> (StatusCode, Option<String>, Bytes) {
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .map(|value| value.to_str().unwrap().to_owned());
        let status = response.status();
        (
            status,
            content_type,
            to_bytes(response.into_body()).await.unwrap(),
        )
    }

    fn request(content_type: Option<&'static str>, body: &[u8]) -> TestRequest {
        let request = TestRequest::post()
            .app_data(web::JsonConfig::default().limit(16 * 1024 * 1024))
            .set_payload(body.to_vec());
        match content_type {
            Some(content_type) => request.insert_header((CONTENT_TYPE, content_type)),
            None => request,
        }
    }

    #[actix_web::test]
    async fn bodies_are_refused_as_the_json_extractor_refused_them() {
        // Longer than a body that is parsed on the worker
        let long = |tail: &str| {
            let row = r#"{"message":"a row of a batch that is parsed off the worker","n":1},"#;
            let text = format!(
                "[{}{tail}",
                row.repeat(INLINE_PARSE_MAX_BYTES / row.len() + 1)
            );
            assert!(text.len() > INLINE_PARSE_MAX_BYTES);
            text
        };
        let bodies = [
            "".to_owned(),
            " ".to_owned(),
            "{".to_owned(),
            "[1,]".to_owned(),
            "{} trailing".to_owned(),
            "{}{}".to_owned(),
            "\u{feff}{}".to_owned(),
            r#"{"a":1,"a":2}"#.to_owned(),
            r#"{"a":1,"a":2}"#.to_owned(),
            r#"[{"a":{"b":1,"b":2}}]"#.to_owned(),
            r#"{"a":1e400}"#.to_owned(),
            r#"{"a":NaN}"#.to_owned(),
            r#"{"a":Infinity}"#.to_owned(),
            r#"{"a":"\ud800"}"#.to_owned(),
            long(r#"{"a":1,"a":2}]"#),
            long(r#"{"a":1}"#),
            long(r#"{"a":1e400}]"#),
            // Bodies the extractor took
            "{}".to_owned(),
            "[]".to_owned(),
            "1".to_owned(),
            "null".to_owned(),
            r#" [ {"a": 1, "b": [true, null, {"c": "d"}]} ] "#.to_owned(),
            long(r#"{"a":1}]"#),
        ];
        let content_types = [
            None,
            Some("application/json"),
            Some("application/json; charset=utf-8"),
            Some("APPLICATION/JSON"),
            Some("application/vnd.api+json"),
            Some("text/json"),
            Some("text/plain"),
            Some("application/x-ndjson"),
            Some("application/octet-stream"),
            Some("json"),
            Some(""),
        ];
        let (mut refused, mut taken) = (0, 0);
        for content_type in content_types {
            for body in &bodies {
                let (req, mut payload) = request(content_type, body.as_bytes()).to_http_parts();
                let extracted = Json::<StrictValue>::from_request(&req, &mut payload).await;
                let handled = ingest(
                    request(content_type, body.as_bytes()).to_http_request(),
                    JsonBytes::from(web::Bytes::from(body.clone())),
                )
                .await;
                match extracted {
                    Err(error) => {
                        let handled = handled.expect("a refused body is answered, not an error");
                        assert_eq!(
                            parts(handled).await,
                            parts(error.error_response()).await,
                            "{content_type:?} {body}"
                        );
                        refused += 1;
                    }
                    // The handler then gets as far as the stream header, of
                    // which the request has none
                    Ok(_) => {
                        assert!(
                            matches!(
                                handled,
                                Err(PostError::Header(ParseHeaderError::MissingStreamName))
                            ),
                            "{content_type:?} {body}"
                        );
                        taken += 1;
                    }
                }
            }
        }
        // Five content types are JSON, six bodies are strict JSON
        assert_eq!(taken, 5 * 6);
        assert_eq!(refused, content_types.len() * bodies.len() - taken);
    }

    /// `JsonBytes` enforces the exact same content-type precedence, status code,
    /// and response body text as Actix's `Json<StrictValue>` extractor across both
    /// valid and invalid content types and both declared and streaming limits.
    #[actix_web::test]
    async fn the_body_limit_refuses_what_the_json_limit_refused() {
        const LIMIT: usize = 64;
        for content_type in [Some("application/json"), Some("text/plain"), None] {
            for len in [2, LIMIT - 1, LIMIT, LIMIT + 1, 4 * LIMIT] {
                // A JSON document of that length
                let body = format!("{:<len$}", "{}");
                assert_eq!(body.len(), len);
                for declared in [true, false] {
                    let request = || {
                        let mut request = TestRequest::post()
                            .app_data(web::JsonConfig::default().limit(LIMIT))
                            .app_data(JsonBytesConfig { limit: LIMIT })
                            .set_payload(body.clone());
                        if let Some(ct) = content_type {
                            request = request.insert_header((CONTENT_TYPE, ct));
                        }
                        if declared {
                            request.insert_header(("content-length", len.to_string()))
                        } else {
                            request
                        }
                    };
                    let (req, mut payload) = request().to_http_parts();
                    let json = match Json::<StrictValue>::from_request(&req, &mut payload).await {
                        Ok(_) => Ok(()),
                        Err(error) => Err(parts(error.error_response()).await),
                    };
                    let (req, mut payload) = request().to_http_parts();
                    let bytes = match JsonBytes::from_request(&req, &mut payload).await {
                        Ok(_) => Ok(()),
                        Err(error) => Err(parts(error.error_response()).await),
                    };
                    assert_eq!(
                        bytes, json,
                        "content_type={content_type:?} len={len} declared={declared}"
                    );
                    if content_type != Some("application/json") {
                        assert_eq!(
                            bytes.as_ref().unwrap_err().0,
                            StatusCode::BAD_REQUEST,
                            "wrong content-type must return 400 even when oversized"
                        );
                    } else if len > LIMIT {
                        assert_eq!(bytes.as_ref().unwrap_err().0, StatusCode::PAYLOAD_TOO_LARGE);
                    } else {
                        assert!(bytes.is_ok());
                    }
                }
            }
        }
    }

    /// `JsonBytes` decompresses `Content-Encoding` bodies (such as `zstd` and
    /// `gzip`) identically to Actix's `Json<StrictValue>` extractor, including
    /// rejecting decompressed bodies that exceed the payload limit.
    #[actix_web::test]
    async fn json_bytes_decompresses_encoded_bodies_like_actix_json() {
        const LIMIT: usize = 256;

        let small = br#"[{"level":"info","msg":"hello compressed"}]"#.to_vec();
        let big = format!(r#"[{{"msg":"{}"}}]"#, "x".repeat(LIMIT + 64)).into_bytes();

        for (encoding, raw, compressed) in [
            (
                "zstd",
                small.as_slice(),
                zstd::stream::encode_all(small.as_slice(), 3).unwrap(),
            ),
            ("gzip", small.as_slice(), gzip_stored(&small)),
            (
                "zstd",
                big.as_slice(),
                zstd::stream::encode_all(big.as_slice(), 3).unwrap(),
            ),
            ("gzip", big.as_slice(), gzip_stored(&big)),
        ] {
            let make_req = || {
                TestRequest::post()
                    .app_data(web::JsonConfig::default().limit(LIMIT))
                    .app_data(JsonBytesConfig { limit: LIMIT })
                    .insert_header((CONTENT_TYPE, "application/json"))
                    .insert_header(("content-encoding", encoding))
                    .insert_header(("content-length", compressed.len().to_string()))
                    .set_payload(compressed.clone())
            };

            let (req, mut payload) = make_req().to_http_parts();
            let oracle = match Json::<StrictValue>::from_request(&req, &mut payload).await {
                Ok(Json(val)) => Ok(val.into_inner()),
                Err(error) => Err(parts(error.error_response()).await),
            };

            let (req, mut payload) = make_req().to_http_parts();
            let actual = match JsonBytes::from_request(&req, &mut payload).await {
                Ok(JsonBytes(bytes)) => {
                    assert_eq!(bytes.as_ref(), raw, "encoding={encoding}");
                    Ok(serde_json::from_slice::<StrictValue>(&bytes)
                        .unwrap()
                        .into_inner())
                }
                Err(error) => Err(parts(error.error_response()).await),
            };

            assert_eq!(actual, oracle, "encoding={encoding} raw_len={}", raw.len());
            if raw.len() > LIMIT {
                assert_eq!(actual.unwrap_err().0, StatusCode::PAYLOAD_TOO_LARGE);
            } else {
                assert!(actual.is_ok());
            }
        }
    }

    /// A body is the chunks it arrives in, joined in order, whatever length
    /// the request declares. A body of one chunk is that chunk.
    #[actix_web::test]
    async fn a_body_is_the_chunks_it_arrives_in() {
        use actix_web::error::PayloadError;

        const LIMIT: usize = 64;
        async fn extract(
            declared: Option<usize>,
            chunks: Vec<Result<web::Bytes, PayloadError>>,
        ) -> Result<web::Bytes, StatusCode> {
            let mut request = TestRequest::post()
                .app_data(JsonBytesConfig { limit: LIMIT })
                .insert_header((CONTENT_TYPE, "application/json"));
            if let Some(declared) = declared {
                request = request.insert_header(("content-length", declared.to_string()));
            }
            let req = request.to_http_request();
            let mut payload: actix_web::dev::Payload = actix_web::dev::Payload::Stream {
                payload: Box::pin(futures_util::stream::iter(chunks)),
            };
            match JsonBytes::from_request(&req, &mut payload).await {
                Ok(JsonBytes(body)) => Ok(body),
                Err(error) => Err(error.error_response().status()),
            }
        }
        let chunk = |text: &'static str| -> Result<web::Bytes, PayloadError> {
            Ok(web::Bytes::from_static(text.as_bytes()))
        };

        // One chunk is returned as it arrived: the same bytes, not a copy of
        // them. Chunks without bytes do not count.
        let one = web::Bytes::from(r#"[{"a":1}]"#.to_owned());
        for chunks in [
            vec![Ok(one.clone())],
            vec![chunk(""), Ok(one.clone()), chunk(""), chunk("")],
        ] {
            let body = extract(Some(one.len()), chunks).await.unwrap();
            assert_eq!(body, one);
            assert_eq!(body.as_ptr(), one.as_ptr());
        }
        assert!(extract(None, vec![]).await.unwrap().is_empty());
        assert!(extract(Some(0), vec![chunk("")]).await.unwrap().is_empty());

        // Several chunks are joined, with the declared length only a hint of
        // how many bytes there are
        let parts = [r#"[{"a":"#, "", r#"1},"#, r#"{"b":"two"}"#, "]"];
        let whole = parts.concat();
        for declared in [None, Some(whole.len()), Some(1), Some(LIMIT)] {
            let chunks = parts.iter().copied().map(chunk).collect();
            assert_eq!(
                extract(declared, chunks).await.unwrap(),
                whole,
                "{declared:?}"
            );
        }

        // The limit is that of the bytes that arrive, at the chunk that
        // crosses it, and of the declared length before any arrive
        let half = "x".repeat(LIMIT / 2);
        let halves = |count: usize| -> Vec<Result<web::Bytes, PayloadError>> {
            (0..count)
                .map(|_| Ok(web::Bytes::from(half.clone())))
                .collect()
        };
        assert_eq!(extract(None, halves(2)).await.unwrap().len(), LIMIT);
        for declared in [None, Some(LIMIT), Some(1)] {
            let mut over = halves(2);
            over.push(chunk("x"));
            assert_eq!(
                extract(declared, over).await,
                Err(StatusCode::PAYLOAD_TOO_LARGE),
                "{declared:?}"
            );
        }
        assert_eq!(
            extract(Some(LIMIT + 1), vec![chunk("{}")]).await,
            Err(StatusCode::PAYLOAD_TOO_LARGE)
        );

        // A chunk that fails is the answer, also after chunks that arrived
        for chunks in [
            vec![Err(PayloadError::EncodingCorrupted)],
            vec![chunk("{"), Err(PayloadError::EncodingCorrupted)],
            vec![chunk("{"), chunk("}"), Err(PayloadError::EncodingCorrupted)],
        ] {
            assert_eq!(extract(None, chunks).await, Err(StatusCode::BAD_REQUEST));
        }
    }

    #[test]
    fn the_declared_length_sizes_the_buffer_of_a_body_within_bounds() {
        // As declared, so that the buffer is the body and nothing more
        assert_eq!(body_buffer_capacity(Some(4096), 100), 4096);
        // Never less than what is here already
        assert_eq!(body_buffer_capacity(Some(50), 100), 100);
        assert_eq!(body_buffer_capacity(None, 100), 100);
        assert_eq!(body_buffer_capacity(Some(0), 0), 0);
        // And no more than the bound, whatever is declared
        for declared in [BODY_RESERVE_MAX_BYTES + 1, 10 << 20, usize::MAX] {
            assert_eq!(
                body_buffer_capacity(Some(declared), 100),
                BODY_RESERVE_MAX_BYTES
            );
        }
        // A body that is longer grows the buffer as it arrives
        let arrived = BODY_RESERVE_MAX_BYTES + 100;
        assert_eq!(body_buffer_capacity(Some(usize::MAX), arrived), arrived);
    }

    /// What the extractor answered for the usual mistakes, which come before
    /// anything the handler refuses
    #[actix_web::test]
    async fn refused_bodies_get_the_extractors_answer() {
        for (content_type, body, message) in [
            (None, "{}", "Content type error"),
            (Some("text/plain"), "{}", "Content type error"),
            (
                Some("application/json"),
                "",
                "Json deserialize error: EOF while parsing a value",
            ),
            (
                Some("application/json"),
                r#"{"a":1,"a":2}"#,
                "Json deserialize error: duplicate key in JSON",
            ),
            (
                Some("application/json"),
                r#"{"a":1e400}"#,
                "Json deserialize error: number out of range",
            ),
        ] {
            let response = ingest(
                request(content_type, body.as_bytes())
                    // Headers that are refused too, after the body
                    .insert_header((STREAM_NAME_HEADER_KEY, "pmeta"))
                    .insert_header((LOG_SOURCE_KEY, "otel-logs"))
                    .to_http_request(),
                JsonBytes::from(web::Bytes::from(body)),
            )
            .await
            .unwrap();
            let (status, content_type, text) = parts(response).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(content_type.as_deref(), Some("text/plain; charset=utf-8"));
            let text = String::from_utf8(text.to_vec()).unwrap();
            assert!(text.starts_with(message), "{text}");
        }
    }

    /// A server with the options of a default deployment that staging depends
    /// on. The one other tests install leaves them all at zero: rows are then
    /// never taken as flat, and a stream with a field takes no second request.
    fn deployed_parseable() -> crate::parseable::Parseable {
        use crate::storage::object_storage::ObjectStorageProvider;
        let root = tempfile::tempdir().expect("a temporary directory").keep();
        let provider = Arc::new(crate::storage::FSConfig { root });
        let storage = provider.construct_client();
        let metastore = Arc::new(
            crate::metastore::metastores::object_store_metastore::ObjectStoreMetastore {
                storage: storage.clone(),
            },
        );
        let limits = FlattenLimits::DEFAULT;
        let options = crate::cli::Options {
            // Kept, like the store, for the life of the process
            local_staging_path: tempfile::tempdir()
                .expect("a temporary staging directory")
                .keep(),
            event_flatten_level: 10,
            dataset_fields_allowed_limit: 1000,
            max_event_payload_size: 10 * 1024 * 1024,
            max_flatten_rows_per_event: limits.max_rows_per_event,
            max_flatten_rows_per_request: limits.max_rows_per_request,
            max_flatten_bytes_per_request: limits.max_bytes_per_request,
            ..Default::default()
        };
        crate::parseable::Parseable::new(
            options,
            #[cfg(feature = "kafka")]
            <crate::connectors::kafka::config::KafkaConfig as clap::Parser>::parse_from([
                "contract",
            ]),
            provider,
            metastore,
            storage,
        )
    }

    /// Whether this process is the one that runs the body of `test`, with
    /// `deployed_parseable` as its server. Otherwise the test is run again in
    /// such a process, alone, as the server of a process is set only once.
    fn in_deployed_process(test: &str) -> bool {
        const CHILD: &str = "PARSEABLE_INGEST_BODY_TESTS_CHILD";
        if std::env::var_os(CHILD).is_some() {
            let _ = crate::parseable::CONTRACT_PARSEABLE_FACTORY.set(deployed_parseable);
            assert_eq!(PARSEABLE.options.event_flatten_level, 10);
            return true;
        }
        let name = format!("{}::{test}", module_path!().split_once("::").unwrap().1);
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name, "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{test}\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        false
    }

    fn new_stream_name(prefix: &str) -> String {
        format!("{prefix}{}", ulid::Ulid::new()).to_lowercase()
    }

    fn ingest_request(stream: &str) -> HttpRequest {
        TestRequest::post()
            .insert_header((CONTENT_TYPE, "application/json"))
            .insert_header((STREAM_NAME_HEADER_KEY, stream))
            .insert_header(("x-p-team", "search"))
            .to_http_request()
    }

    async fn post(stream: &str, body: &'static str) -> Result<HttpResponse, PostError> {
        ingest(
            ingest_request(stream),
            JsonBytes::from(web::Bytes::from_static(body.as_bytes())),
        )
        .await
    }

    /// The general path for a body, as the handler took it before
    fn general(stream: &str, body: &str) -> Result<(), PostError> {
        ingest_helper(
            stream.to_owned(),
            None,
            LogSource::Json,
            TelemetryType::Logs,
            get_custom_fields_from_header(&ingest_request(stream)),
            serde_json::from_str::<StrictValue>(body)
                .unwrap()
                .into_inner(),
            None,
        )
    }

    fn flat(stream: &str, body: &'static str) -> Option<FlatBody> {
        let p_custom_fields = get_custom_fields_from_header(&ingest_request(stream));
        let stream = PARSEABLE.get_stream(stream, &None).unwrap();
        match parse_body(
            web::Bytes::from_static(body.as_bytes()),
            Some(stream),
            &p_custom_fields,
        )
        .unwrap()
        {
            IngestBody::Flat(flat) => Some(*flat),
            IngestBody::Json(_) => None,
        }
    }

    /// The stream's schema and staged rows, without the ingestion time. The
    /// batches are ordered by their content, as staging keeps them by schema
    /// in no particular order.
    fn staged(stream: &str) -> (Arc<Schema>, Vec<RecordBatch>) {
        let stream = PARSEABLE.get_stream(stream, &None).unwrap();
        let schema = stream.get_schema();
        let mut batches: Vec<RecordBatch> = stream
            .recordbatches_cloned(&schema)
            .unwrap()
            .into_iter()
            .map(|batch| {
                let timestamp = batch
                    .schema()
                    .index_of(crate::event::DEFAULT_TIMESTAMP_KEY)
                    .unwrap();
                let mut batch = batch;
                batch.remove_column(timestamp);
                batch
            })
            .collect();
        batches.sort_by_cached_key(|batch| format!("{batch:?}"));
        (schema, batches)
    }

    const FIRST: &str =
        r#"[{"msg":"first","n":1.5,"ok":true,"at":"2025-01-02T03:04:05Z","count":7}]"#;
    const FLAT: &str = r#"[
        {"n": 2, "msg": "second"},
        {"ok": false, "at": "2025-01-02T03:04:06.5+05:30", "msg": "third\n", "count": -1e2},
        {},
        {"msg": null, "n": 18446744073709551615}
    ]"#;

    #[tokio::test]
    async fn a_flat_body_is_staged_like_the_general_path_stages_it() {
        if !in_deployed_process("a_flat_body_is_staged_like_the_general_path_stages_it") {
            return;
        }
        let (direct, twin) = (new_stream_name("flatdirect"), new_stream_name("flattwin"));
        for stream in [&direct, &twin] {
            // The stream is new: there is no schema to build a batch for
            assert!(flat_ingest_stream(&ingest_request(stream)).is_none());
            assert_eq!(post(stream, FIRST).await.unwrap().status(), StatusCode::OK);
        }
        assert!(flat_ingest_stream(&ingest_request(&direct)).is_some());
        assert!(flat(&direct, FLAT).is_some());
        assert_eq!(post(&direct, FLAT).await.unwrap().status(), StatusCode::OK);
        general(&twin, FLAT).unwrap();
        let (schema, batches) = staged(&direct);
        assert_eq!((schema, batches.clone()), staged(&twin));
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            1 + 4
        );
        // The custom field of the request's header is on every row
        assert!(
            batches
                .iter()
                .all(|batch| batch.column_by_name("team").is_some())
        );

        // Bodies that are not flat rows of the stream's fields take the
        // general path, with the same outcome
        for body in [
            r#"{"msg":"a new field","extra":1}"#,
            r#"{"msg":"a conflict","n":"text"}"#,
            r#"{"msg":"nested","at":{"day":2}}"#,
            r#"[{"msg":"an array","tags":["a","b"]}]"#,
        ] {
            assert!(flat(&direct, body).is_none(), "{body}");
            assert_eq!(post(&direct, body).await.unwrap().status(), StatusCode::OK);
            general(&twin, body).unwrap();
            assert_eq!(staged(&direct), staged(&twin), "{body}");
        }
        // As do those it refuses
        for body in [r#"{"p_timestamp":"2025-01-02T03:04:05Z"}"#, "[]", "1"] {
            assert!(flat(&direct, body).is_none(), "{body}");
            let handled = post(&direct, body).await.unwrap_err();
            let expected = general(&twin, body).unwrap_err();
            assert_eq!(handled.to_string(), expected.to_string(), "{body}");
            assert_eq!(handled.status_code(), expected.status_code(), "{body}");
        }
        assert_eq!(staged(&direct), staged(&twin));
    }

    #[tokio::test]
    async fn a_refused_body_creates_no_stream() {
        if !in_deployed_process("a_refused_body_creates_no_stream") {
            return;
        }
        let stream = new_stream_name("refusedbody");
        let response = post(&stream, r#"[{"msg":"a","msg":"b"}]"#).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(PARSEABLE.get_stream(&stream, &None).is_err());
        assert_eq!(
            post(&stream, r#"[{"msg":"a"}]"#).await.unwrap().status(),
            200
        );
        assert!(PARSEABLE.get_stream(&stream, &None).is_ok());
    }

    #[tokio::test]
    async fn a_batch_of_a_stream_that_changed_takes_the_general_path() {
        if !in_deployed_process("a_batch_of_a_stream_that_changed_takes_the_general_path") {
            return;
        }
        let built_for = new_stream_name("flatbuiltfor");
        assert_eq!(
            post(&built_for, FIRST).await.unwrap().status(),
            StatusCode::OK
        );
        async fn stage(flat: FlatBody, stream: &str) -> Result<(), PostError> {
            let stream_ref = PARSEABLE.get_stream(stream, &None)?;
            stage_flat_body_async(
                flat,
                stream_ref,
                None,
                LogSource::Json,
                TelemetryType::Logs,
                get_custom_fields_from_header(&ingest_request(stream)),
                None,
            )
            .await
        }

        // A stream that is gone
        let gone = new_stream_name("flatgone");
        let error = stage(flat(&built_for, FLAT).unwrap(), &gone)
            .await
            .unwrap_err();
        assert!(matches!(error, PostError::StreamNotFound(_)), "{error}");

        // A stream whose field is of another type than the batch's column: the
        // batch is dropped, and the body is staged as the general path does
        const OTHER: &str = r#"[{"msg":"first","n":"text","ok":true,"count":7}]"#;
        let (changed, twin) = (new_stream_name("flatchanged"), new_stream_name("flattwin"));
        for stream in [&changed, &twin] {
            assert_eq!(post(stream, OTHER).await.unwrap().status(), StatusCode::OK);
        }
        stage(flat(&built_for, FLAT).unwrap(), &changed)
            .await
            .unwrap();
        general(&twin, FLAT).unwrap();
        assert_eq!(staged(&changed), staged(&twin));
        assert_ne!(staged(&changed).0, staged(&built_for).0);

        // A stream that gained fields still has those of the batch
        let grown = flat(&built_for, FLAT).unwrap();
        assert_eq!(
            post(&built_for, r#"{"msg":"grows","more":1}"#)
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let stream = PARSEABLE.get_stream(&built_for, &None).unwrap();
        assert!(!Arc::ptr_eq(
            &grown.schema,
            &stream.ingest_snapshot().schema
        ));
        let rows_before: usize = staged(&built_for).1.iter().map(RecordBatch::num_rows).sum();
        stage(grown, &built_for).await.unwrap();
        let (_, batches) = staged(&built_for);
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, rows_before + 4);
    }

    /// Creates a user-defined V1 JSON stream directly in `PARSEABLE`, as
    /// `PUT /api/v1/logstream/{stream}` does.
    async fn create_json_stream(stream: &str) {
        PARSEABLE
            .ensure_stream_with(
                stream,
                StreamType::UserDefined,
                None,
                vec![LogSourceEntry::new(LogSource::Json, HashSet::new())],
                TelemetryType::Logs,
                &None,
                || Ok(vec![]),
                vec![],
            )
            .await
            .unwrap();
    }

    #[actix_web::test]
    async fn post_event_flat_fast_path_nested_fallback_and_schema_modes() {
        if !in_deployed_process("post_event_flat_fast_path_nested_fallback_and_schema_modes") {
            return;
        }
        use actix_web::test::{call_service, init_service};
        use arrow_schema::{DataType, TimeUnit};

        let app = init_service(
            App::new().route("/api/v1/logstream/{logstream}", web::post().to(post_event)),
        )
        .await;

        let (direct, twin) = (
            new_stream_name("lsflatdirect"),
            new_stream_name("lsflattwin"),
        );
        create_json_stream(&direct).await;
        create_json_stream(&twin).await;

        let headers_req = |stream: &str, body: Vec<u8>| {
            TestRequest::post()
                .uri(&format!("/api/v1/logstream/{stream}"))
                .insert_header((CONTENT_TYPE, "application/json"))
                .insert_header(("x-p-team", "search"))
                .insert_header(("x-p-tag-env", "prod"))
                .insert_header(("x-p-timestamp", "2025-01-02T03:04:05Z"))
                .set_payload(body)
        };
        let general_with_headers = |stream: &str, body: &str| {
            let req = TestRequest::post()
                .insert_header((CONTENT_TYPE, "application/json"))
                .insert_header(("x-p-team", "search"))
                .insert_header(("x-p-tag-env", "prod"))
                .insert_header(("x-p-timestamp", "2025-01-02T03:04:05Z"))
                .to_http_request();
            ingest_helper(
                stream.to_owned(),
                None,
                LogSource::Json,
                TelemetryType::Logs,
                get_custom_fields_from_header(&req),
                serde_json::from_str::<StrictValue>(body)
                    .unwrap()
                    .into_inner(),
                None,
            )
        };

        // First event initializes schema via general path
        assert!(flat_staging_schema(&PARSEABLE.get_stream(&direct, &None).unwrap()).is_none());
        let resp = call_service(
            &app,
            headers_req(&direct, FIRST.as_bytes().to_vec()).to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        general_with_headers(&twin, FIRST).unwrap();

        // Stream now has a V1 dynamic schema -> eligible for flat fast path
        let probe_req = TestRequest::post().to_http_request();
        assert!(flat_stream_by_name(&probe_req, &direct).is_some());
        assert!(flat(&direct, FLAT).is_some());

        // Small flat JSON body (inline parse) -> flat fast path
        let resp = call_service(
            &app,
            headers_req(&direct, FLAT.as_bytes().to_vec()).to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        general_with_headers(&twin, FLAT).unwrap();
        assert_eq!(staged(&direct), staged(&twin));

        // Large flat JSON body (> INLINE_PARSE_MAX_BYTES, off-worker Rayon parse) -> flat fast path
        let row = r#"{"msg":"off-worker flat row","n":3.5,"ok":true,"count":42}"#;
        let repeats = INLINE_PARSE_MAX_BYTES / row.len() + 2;
        let large_flat = format!("[{}]", vec![row; repeats].join(","));
        assert!(large_flat.len() > INLINE_PARSE_MAX_BYTES);
        {
            let stream_ref = PARSEABLE.get_stream(&direct, &None).unwrap();
            let custom = get_custom_fields_from_header(&probe_req);
            assert!(
                parse_flat_body(&web::Bytes::from(large_flat.clone()), &stream_ref, &custom)
                    .is_some(),
                "large flat payload must hit the flat JSON fast path"
            );
        }
        let resp = call_service(
            &app,
            headers_req(&direct, large_flat.as_bytes().to_vec()).to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        general_with_headers(&twin, &large_flat).unwrap();
        let (schema, batches) = staged(&direct);
        assert_eq!((schema, batches.clone()), staged(&twin));
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            1 + 4 + repeats
        );
        // Custom headers (`x-p-team`, `x-p-tag-env`, `x-p-timestamp`) are preserved on every batch
        for col in ["team", "tag-env", "timestamp"] {
            assert!(
                batches.iter().all(|b| b.column_by_name(col).is_some()),
                "missing custom header column {col}"
            );
        }

        // Nested / array / new-field / type-conflict bodies fall back to StrictValue general path
        for body in [
            r#"{"msg":"nested","at":{"day":2,"month":1}}"#,
            r#"[{"msg":"an array","tags":["a","b"]}]"#,
            r#"{"msg":"a new field","extra":1}"#,
            r#"{"msg":"a conflict","n":"text"}"#,
        ] {
            assert!(flat(&direct, body).is_none(), "{body}");
            let resp = call_service(
                &app,
                headers_req(&direct, body.as_bytes().to_vec()).to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK, "{body}");
            general_with_headers(&twin, body).unwrap();
            assert_eq!(staged(&direct), staged(&twin), "{body}");
        }

        // OTEL log sources are still refused with 400 on an existing stream
        let otel_resp = call_service(
            &app,
            TestRequest::post()
                .uri(&format!("/api/v1/logstream/{direct}"))
                .insert_header((CONTENT_TYPE, "application/json"))
                .insert_header((LOG_SOURCE_KEY, "otel-logs"))
                .set_payload(r#"[{"msg":"nope"}]"#)
                .to_request(),
        )
        .await;
        assert_eq!(otel_resp.status(), StatusCode::BAD_REQUEST);

        // Custom log source + x-p-extract-log extracts fields via general path
        let custom_name = new_stream_name("lscustomsrc");
        create_json_stream(&custom_name).await;
        let custom_resp = call_service(
            &app,
            TestRequest::post()
                .uri(&format!("/api/v1/logstream/{custom_name}"))
                .insert_header((CONTENT_TYPE, "application/json"))
                .insert_header((LOG_SOURCE_KEY, "access_log"))
                .insert_header((EXTRACT_LOG_KEY, "raw_log"))
                .set_payload(
                    r#"{"raw_log":"10.0.1.45 - - [15/Jan/2024:00:59:04 +0000] \"GET /health HTTP/1.1\" 200 123 \"-\" \"curl/8.1.2\""}"#,
                )
                .to_request(),
        )
        .await;
        assert_eq!(custom_resp.status(), StatusCode::OK);
        let (custom_schema, _) = staged(&custom_name);
        assert!(custom_schema.field_with_name("c_ip").is_ok());
        assert!(custom_schema.field_with_name("cs_method").is_ok());
        assert!(custom_schema.field_with_name("sc_status").is_ok());

        // Schema V0 stream falls back to general path and preserves Int64 typing
        let v0_name = new_stream_name("lsv0");
        PARSEABLE.streams.get_or_create(
            PARSEABLE.options.clone(),
            v0_name.clone(),
            crate::metadata::LogStreamMetadata {
                schema_version: SchemaVersion::V0,
                log_source: vec![LogSourceEntry::new(LogSource::Json, HashSet::new())],
                ..Default::default()
            },
            None,
            &None,
        );
        let resp = call_service(
            &app,
            TestRequest::post()
                .uri(&format!("/api/v1/logstream/{v0_name}"))
                .insert_header((CONTENT_TYPE, "application/json"))
                .set_payload(r#"[{"a":1,"msg":"v0"}]"#)
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let v0_stream = PARSEABLE.get_stream(&v0_name, &None).unwrap();
        assert!(flat_staging_schema(&v0_stream).is_none());
        let (v0_schema, _) = staged(&v0_name);
        assert_eq!(
            v0_schema.field_with_name("a").unwrap().data_type(),
            &DataType::Int64
        );

        // Static schema stream falls back to general path (never takes flat fast path)
        let static_name = new_stream_name("lsstatic");
        let static_fields: HashMap<String, Arc<Field>> = [
            Field::new(
                crate::event::DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("msg", DataType::Utf8, true),
            Field::new(USER_AGENT_KEY, DataType::Utf8, true),
            Field::new(crate::event::SOURCE_IP_KEY, DataType::Utf8, true),
        ]
        .into_iter()
        .map(|f| (f.name().clone(), Arc::new(f)))
        .collect();
        PARSEABLE.streams.get_or_create(
            PARSEABLE.options.clone(),
            static_name.clone(),
            crate::metadata::LogStreamMetadata {
                schema_version: SchemaVersion::V1,
                static_schema_flag: true,
                schema: static_fields,
                log_source: vec![LogSourceEntry::new(LogSource::Json, HashSet::new())],
                ..Default::default()
            },
            None,
            &None,
        );
        let static_stream = PARSEABLE.get_stream(&static_name, &None).unwrap();
        assert!(flat_staging_schema(&static_stream).is_none());
        let resp = call_service(
            &app,
            TestRequest::post()
                .uri(&format!("/api/v1/logstream/{static_name}"))
                .insert_header((CONTENT_TYPE, "application/json"))
                .set_payload(r#"[{"msg":"static ok"}]"#)
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let (_, static_batches) = staged(&static_name);
        assert_eq!(
            static_batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            1
        );
    }

    #[actix_web::test]
    async fn post_event_decompresses_gzip_and_zstd_bodies() {
        if !in_deployed_process("post_event_decompresses_gzip_and_zstd_bodies") {
            return;
        }
        use actix_web::test::{call_service, init_service};

        let app = init_service(
            App::new().route("/api/v1/logstream/{logstream}", web::post().to(post_event)),
        )
        .await;

        let stream = new_stream_name("lscompressed");
        create_json_stream(&stream).await;

        // Seed schema with an uncompressed request
        let resp = call_service(
            &app,
            TestRequest::post()
                .uri(&format!("/api/v1/logstream/{stream}"))
                .insert_header((CONTENT_TYPE, "application/json"))
                .set_payload(FIRST)
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        // Large flat JSON body (> INLINE_PARSE_MAX_BYTES) compressed with gzip and zstd
        let row = r#"{"msg":"compressed flat","n":2.5,"ok":false,"count":9}"#;
        let repeats = INLINE_PARSE_MAX_BYTES / row.len() + 2;
        let large_flat = format!("[{}]", vec![row; repeats].join(","));
        assert!(large_flat.len() > INLINE_PARSE_MAX_BYTES);

        let gzip_body = gzip_stored(large_flat.as_bytes());
        let zstd_body = zstd::stream::encode_all(FLAT.as_bytes(), 3).unwrap();
        let nested_zstd = zstd::stream::encode_all(
            br#"[{"msg":"nested compressed","meta":{"k":"v"}}]"#.as_slice(),
            3,
        )
        .unwrap();

        for (encoding, payload) in [
            ("gzip", gzip_body),
            ("zstd", zstd_body),
            ("zstd", nested_zstd),
        ] {
            let resp = call_service(
                &app,
                TestRequest::post()
                    .uri(&format!("/api/v1/logstream/{stream}"))
                    .insert_header((CONTENT_TYPE, "application/json"))
                    .insert_header(("content-encoding", encoding))
                    .insert_header(("content-length", payload.len().to_string()))
                    .set_payload(payload)
                    .to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK, "encoding={encoding}");
        }

        let (_, batches) = staged(&stream);
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 1 + repeats + 4 + 1);

        // Corrupted gzip body is refused with 400
        let corrupt = call_service(
            &app,
            TestRequest::post()
                .uri(&format!("/api/v1/logstream/{stream}"))
                .insert_header((CONTENT_TYPE, "application/json"))
                .insert_header(("content-encoding", "gzip"))
                .set_payload(b"not valid gzip bytes".to_vec())
                .to_request(),
        )
        .await;
        assert_eq!(corrupt.status(), StatusCode::BAD_REQUEST);
    }

    /// `/api/v1/logstream/{stream}` preserves Actix `Json<StrictValue>` error
    /// precedence: bad `Content-Type` (400), oversized body (413), and invalid
    /// JSON (400) are rejected BEFORE stream existence (404), internal stream
    /// (400), or tenant header checks.
    #[actix_web::test]
    async fn post_event_error_precedence_and_payload_limits() {
        if !in_deployed_process("post_event_error_precedence_and_payload_limits") {
            return;
        }
        use actix_web::test::{call_service, init_service, read_body};

        const LIMIT: usize = 128;

        // Register an internal stream to verify precedence against InternalStream
        let internal = new_stream_name("pmeta_ls_prec");
        PARSEABLE.streams.get_or_create(
            PARSEABLE.options.clone(),
            internal.clone(),
            crate::metadata::LogStreamMetadata {
                stream_type: StreamType::Internal,
                log_source: vec![LogSourceEntry::new(LogSource::Json, HashSet::new())],
                ..Default::default()
            },
            None,
            &None,
        );
        let missing = new_stream_name("ls_does_not_exist");

        let limited_app = init_service(
            App::new()
                .app_data(JsonBytesConfig { limit: LIMIT })
                .route("/api/v1/logstream/{logstream}", web::post().to(post_event)),
        )
        .await;

        // 1. Missing or non-JSON Content-Type -> 400 BEFORE 404 / 413 / InternalStream
        for target in [&missing, &internal] {
            for ct in [None, Some("text/plain")] {
                let mut req = TestRequest::post()
                    .uri(&format!("/api/v1/logstream/{target}"))
                    .set_payload("x".repeat(LIMIT * 2));
                if let Some(ct) = ct {
                    req = req.insert_header((CONTENT_TYPE, ct));
                }
                let resp = call_service(&limited_app, req.to_request()).await;
                assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
                let text = String::from_utf8(read_body(resp).await.to_vec()).unwrap();
                assert!(text.starts_with("Content type error"), "{text}");
            }
        }

        // 2. Oversized uncompressed (declared and streaming) and decompressed gzip/zstd
        //    on a non-existent stream -> 413 BEFORE 404
        let oversized_raw = format!(r#"[{{"msg":"{}"}}]"#, "x".repeat(LIMIT + 32)).into_bytes();
        assert!(oversized_raw.len() > LIMIT);
        let oversized_gzip = gzip_stored(&oversized_raw);
        let oversized_zstd = zstd::stream::encode_all(oversized_raw.as_slice(), 3).unwrap();
        assert!(
            oversized_zstd.len() < LIMIT,
            "compressed zstd should be under LIMIT to verify post-decompression enforcement"
        );

        for (label, encoding, declared_len, payload) in [
            (
                "declared_raw",
                None,
                Some(oversized_raw.len()),
                oversized_raw.clone(),
            ),
            ("streaming_raw", None, None, oversized_raw.clone()),
            (
                "gzip_decompressed",
                Some("gzip"),
                Some(oversized_gzip.len()),
                oversized_gzip,
            ),
            (
                "zstd_decompressed",
                Some("zstd"),
                Some(oversized_zstd.len()),
                oversized_zstd,
            ),
        ] {
            let mut req = TestRequest::post()
                .uri(&format!("/api/v1/logstream/{missing}"))
                .insert_header((CONTENT_TYPE, "application/json"))
                .set_payload(payload);
            if let Some(enc) = encoding {
                req = req.insert_header(("content-encoding", enc));
            }
            if let Some(len) = declared_len {
                req = req.insert_header(("content-length", len.to_string()));
            }
            let resp = call_service(&limited_app, req.to_request()).await;
            assert_eq!(
                resp.status(),
                StatusCode::PAYLOAD_TOO_LARGE,
                "case={label} must return 413 before 404"
            );
        }

        // 3. Invalid / non-strict JSON (both inline and > INLINE_PARSE_MAX_BYTES off-worker)
        //    on a non-existent stream and on an internal stream -> 400 BEFORE 404 / InternalStream,
        //    matching Actix Json<StrictValue>'s exact response.
        let large_app = init_service(
            App::new().route("/api/v1/logstream/{logstream}", web::post().to(post_event)),
        )
        .await;
        let row = r#"{"msg":"padding row for off-worker invalid json check","n":1},"#;
        let large_invalid = format!(
            "[{}{}",
            row.repeat(INLINE_PARSE_MAX_BYTES / row.len() + 1),
            r#"{"a":1,"a":2}]"#
        );
        assert!(large_invalid.len() > INLINE_PARSE_MAX_BYTES);

        for bad_body in [
            "",
            "{",
            r#"{"a":1,"a":2}"#,
            r#"{"a":1e400}"#,
            large_invalid.as_str(),
        ] {
            let (oracle_req, mut oracle_payload) = TestRequest::post()
                .app_data(web::JsonConfig::default().limit(10 * 1024 * 1024))
                .insert_header((CONTENT_TYPE, "application/json"))
                .set_payload(bad_body.as_bytes().to_vec())
                .to_http_parts();
            let oracle = Json::<StrictValue>::from_request(&oracle_req, &mut oracle_payload)
                .await
                .unwrap_err();
            let expected = parts(oracle.error_response()).await;

            for target in [&missing, &internal] {
                let resp = call_service(
                    &large_app,
                    TestRequest::post()
                        .uri(&format!("/api/v1/logstream/{target}"))
                        .insert_header((CONTENT_TYPE, "application/json"))
                        .set_payload(bad_body.as_bytes().to_vec())
                        .to_request(),
                )
                .await;
                let actual_ct = resp
                    .headers()
                    .get(CONTENT_TYPE)
                    .map(|v| v.to_str().unwrap().to_owned());
                let actual_status = resp.status();
                let actual_body = read_body(resp).await;
                assert_eq!(
                    (actual_status, actual_ct, actual_body),
                    expected,
                    "target={target} bad_body_len={}",
                    bad_body.len()
                );
                assert_eq!(actual_status, StatusCode::BAD_REQUEST);
            }
        }

        // 4. Valid JSON on non-existent stream -> 404 Not Found
        let not_found = call_service(
            &large_app,
            TestRequest::post()
                .uri(&format!("/api/v1/logstream/{missing}"))
                .insert_header((CONTENT_TYPE, "application/json"))
                .set_payload(r#"[{"msg":"hello"}]"#)
                .to_request(),
        )
        .await;
        assert_eq!(not_found.status(), StatusCode::NOT_FOUND);

        // 5. Valid JSON on internal stream -> 400 InternalStream
        let internal_resp = call_service(
            &large_app,
            TestRequest::post()
                .uri(&format!("/api/v1/logstream/{internal}"))
                .insert_header((CONTENT_TYPE, "application/json"))
                .set_payload(r#"[{"msg":"hello"}]"#)
                .to_request(),
        )
        .await;
        assert_eq!(internal_resp.status(), StatusCode::BAD_REQUEST);
        let internal_text = String::from_utf8(read_body(internal_resp).await.to_vec()).unwrap();
        assert!(
            internal_text.contains("reserved for internal use"),
            "{internal_text}"
        );
    }

    /// Verifies OTLP/HTTP (`POST /v1/logs`, `/v1/metrics`, `/v1/traces`)
    /// `Content-Encoding: gzip` parity through Actix's `web::Bytes` extractor
    /// (`Decompress::from_headers`) for both JSON and Protobuf payloads, plus
    /// decompressed overflow (413) and corrupt gzip (400) handling.
    #[actix_web::test]
    async fn otlp_http_endpoints_decompress_gzip_json_and_protobuf() {
        if !in_deployed_process("otlp_http_endpoints_decompress_gzip_json_and_protobuf") {
            return;
        }
        use actix_web::test::{call_service, init_service};
        use opentelemetry_proto::tonic::collector::{
            logs::v1::ExportLogsServiceRequest, metrics::v1::ExportMetricsServiceRequest,
            trace::v1::ExportTraceServiceRequest,
        };
        use opentelemetry_proto::tonic::common::v1::{AnyValue, any_value};
        use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
        use opentelemetry_proto::tonic::metrics::v1::{
            Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric,
            number_data_point,
        };
        use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
        use prost::Message as _;

        let app = init_service(
            App::new()
                .app_data(BoundedBytesConfig {
                    limit: crate::handlers::http::max_event_payload_size(),
                })
                .route("/v1/logs", web::post().to(handle_otel_logs_ingestion))
                .route("/v1/metrics", web::post().to(handle_otel_metrics_ingestion))
                .route("/v1/traces", web::post().to(handle_otel_traces_ingestion)),
        )
        .await;

        let logs_json = br#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":"1700000000000000000","observedTimeUnixNano":"1700000000000000000","severityText":"INFO","body":{"stringValue":"gzip otlp log"}}]}]}]}"#.to_vec();
        let metrics_json = br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"gzip_metric","gauge":{"dataPoints":[{"startTimeUnixNano":"1700000000000000000","timeUnixNano":"1700000000000000000","asDouble":42.5}]}}]}]}]}"#.to_vec();
        let traces_json = br#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"0102030405060708","name":"gzip-span","startTimeUnixNano":"1700000000000000000","endTimeUnixNano":"1700000001000000000"}]}]}]}"#.to_vec();

        let logs_proto = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: vec![LogRecord {
                        time_unix_nano: 1_700_000_000_000_000_000,
                        observed_time_unix_nano: 1_700_000_000_000_000_000,
                        severity_text: "INFO".to_owned(),
                        body: Some(AnyValue {
                            value: Some(any_value::Value::StringValue(
                                "gzip otlp proto log".to_owned(),
                            )),
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
        .encode_to_vec();

        let metrics_proto = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "gzip_proto_metric".to_owned(),
                        data: Some(metric::Data::Gauge(Gauge {
                            data_points: vec![NumberDataPoint {
                                start_time_unix_nano: 1_700_000_000_000_000_000,
                                time_unix_nano: 1_700_000_000_000_000_000,
                                value: Some(number_data_point::Value::AsDouble(42.5)),
                                ..Default::default()
                            }],
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
        .encode_to_vec();

        let traces_proto = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                scope_spans: vec![ScopeSpans {
                    spans: vec![Span {
                        trace_id: (1u8..=16u8).collect(),
                        span_id: (1u8..=8u8).collect(),
                        name: "gzip-proto-span".to_owned(),
                        start_time_unix_nano: 1_700_000_000_000_000_000,
                        end_time_unix_nano: 1_700_000_001_000_000_000,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
        .encode_to_vec();

        for (uri, signal, json_raw, proto_raw) in [
            ("/v1/logs", "logs", logs_json, logs_proto),
            ("/v1/metrics", "metrics", metrics_json, metrics_proto),
            ("/v1/traces", "traces", traces_json, traces_proto),
        ] {
            // 1. Gzip JSON matches uncompressed JSON row-for-row
            let stream_gz = new_stream_name(&format!("otlpgzjson{signal}"));
            let stream_raw = new_stream_name(&format!("otlprawjson{signal}"));
            let json_gz = gzip_stored(&json_raw);

            let resp_gz = call_service(
                &app,
                TestRequest::post()
                    .uri(uri)
                    .insert_header((STREAM_NAME_HEADER_KEY, stream_gz.as_str()))
                    .insert_header((CONTENT_TYPE, "application/json"))
                    .insert_header(("content-encoding", "gzip"))
                    .insert_header(("content-length", json_gz.len().to_string()))
                    .set_payload(json_gz)
                    .to_request(),
            )
            .await;
            assert_eq!(resp_gz.status(), StatusCode::OK, "gzip json {signal}");

            let resp_raw = call_service(
                &app,
                TestRequest::post()
                    .uri(uri)
                    .insert_header((STREAM_NAME_HEADER_KEY, stream_raw.as_str()))
                    .insert_header((CONTENT_TYPE, "application/json"))
                    .set_payload(json_raw)
                    .to_request(),
            )
            .await;
            assert_eq!(resp_raw.status(), StatusCode::OK, "raw json {signal}");

            let (schema_gz, batches_gz) = staged(&stream_gz);
            assert_eq!(
                batches_gz.iter().map(RecordBatch::num_rows).sum::<usize>(),
                1,
                "gzip json {signal} must stage 1 row"
            );
            assert_eq!(
                (schema_gz, batches_gz),
                staged(&stream_raw),
                "gzip json {signal} must match uncompressed json"
            );

            // 2. Gzip Protobuf matches uncompressed Protobuf row-for-row
            let stream_pb_gz = new_stream_name(&format!("otlpgzpb{signal}"));
            let stream_pb_raw = new_stream_name(&format!("otlprawpb{signal}"));
            let proto_gz = gzip_stored(&proto_raw);

            let resp_pb_gz = call_service(
                &app,
                TestRequest::post()
                    .uri(uri)
                    .insert_header((STREAM_NAME_HEADER_KEY, stream_pb_gz.as_str()))
                    .insert_header((CONTENT_TYPE, "application/x-protobuf"))
                    .insert_header(("content-encoding", "gzip"))
                    .insert_header(("content-length", proto_gz.len().to_string()))
                    .set_payload(proto_gz)
                    .to_request(),
            )
            .await;
            assert_eq!(
                resp_pb_gz.status(),
                StatusCode::OK,
                "gzip protobuf {signal}"
            );
            assert_eq!(
                resp_pb_gz
                    .headers()
                    .get(CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok()),
                Some("application/x-protobuf"),
                "gzip protobuf {signal} response content-type"
            );

            let resp_pb_raw = call_service(
                &app,
                TestRequest::post()
                    .uri(uri)
                    .insert_header((STREAM_NAME_HEADER_KEY, stream_pb_raw.as_str()))
                    .insert_header((CONTENT_TYPE, "application/x-protobuf"))
                    .set_payload(proto_raw)
                    .to_request(),
            )
            .await;
            assert_eq!(
                resp_pb_raw.status(),
                StatusCode::OK,
                "raw protobuf {signal}"
            );

            let (schema_pb_gz, batches_pb_gz) = staged(&stream_pb_gz);
            assert_eq!(
                batches_pb_gz
                    .iter()
                    .map(RecordBatch::num_rows)
                    .sum::<usize>(),
                1,
                "gzip protobuf {signal} must stage 1 row"
            );
            assert_eq!(
                (schema_pb_gz, batches_pb_gz),
                staged(&stream_pb_raw),
                "gzip protobuf {signal} must match uncompressed protobuf"
            );
        }

        // 3. Decompressed gzip overflow (413) and corrupt gzip (400) on OTLP/HTTP
        const SMALL_LIMIT: usize = 256;
        let limited_otel = init_service(
            App::new()
                .app_data(BoundedBytesConfig { limit: SMALL_LIMIT })
                .route("/v1/logs", web::post().to(handle_otel_logs_ingestion)),
        )
        .await;

        let big_otel = format!(
            r#"{{"resourceLogs":[{{"scopeLogs":[{{"logRecords":[{{"body":{{"stringValue":"{}"}}}}]}}]}}]}}"#,
            "a".repeat(SMALL_LIMIT + 64)
        );
        // Use zstd to ensure wire size < SMALL_LIMIT while decompressed > SMALL_LIMIT,
        // and gzip_stored without content-length header to verify streaming decompressed limit.
        let big_zstd = zstd::stream::encode_all(big_otel.as_bytes(), 3).unwrap();
        assert!(big_zstd.len() < SMALL_LIMIT);
        let big_gz = gzip_stored(big_otel.as_bytes());
        let overflow_stream = new_stream_name("otlpoverflow");

        let overflow_zstd = call_service(
            &limited_otel,
            TestRequest::post()
                .uri("/v1/logs")
                .insert_header((STREAM_NAME_HEADER_KEY, overflow_stream.as_str()))
                .insert_header((CONTENT_TYPE, "application/json"))
                .insert_header(("content-encoding", "zstd"))
                .insert_header(("content-length", big_zstd.len().to_string()))
                .set_payload(big_zstd)
                .to_request(),
        )
        .await;
        assert_eq!(overflow_zstd.status(), StatusCode::PAYLOAD_TOO_LARGE);

        let overflow_gz = call_service(
            &limited_otel,
            TestRequest::post()
                .uri("/v1/logs")
                .insert_header((STREAM_NAME_HEADER_KEY, overflow_stream.as_str()))
                .insert_header((CONTENT_TYPE, "application/json"))
                .insert_header(("content-encoding", "gzip"))
                .set_payload(big_gz)
                .to_request(),
        )
        .await;
        assert_eq!(overflow_gz.status(), StatusCode::PAYLOAD_TOO_LARGE);

        let corrupt_gz = call_service(
            &limited_otel,
            TestRequest::post()
                .uri("/v1/logs")
                .insert_header((STREAM_NAME_HEADER_KEY, overflow_stream.as_str()))
                .insert_header((CONTENT_TYPE, "application/json"))
                .insert_header(("content-encoding", "gzip"))
                .set_payload(b"corrupt gzip payload".to_vec())
                .to_request(),
        )
        .await;
        assert_eq!(corrupt_gz.status(), StatusCode::BAD_REQUEST);
    }

    /// Synthetic decompression bomb (64 MiB of zeros compressed to a few KiB with zstd RLE)
    /// must abort immediately with 413 Payload Too Large on both `JsonBytes` and OTLP
    /// `BoundedBytes` without expanding unboundedly in memory. Also verifies `deflate`,
    /// `br` (brotli), and stacked `Content-Encoding` rejection.
    #[actix_web::test]
    async fn bounded_off_worker_decompression_stops_zstd_bomb_and_supports_all_encodings() {
        use std::io::Write;

        const LIMIT: usize = 64 * 1024;
        // 64 MiB of zeros compresses via zstd RLE to < 4 KiB on the wire.
        let bomb_raw = vec![0u8; 64 * 1024 * 1024];
        let zstd_bomb = zstd::stream::encode_all(bomb_raw.as_slice(), 3).unwrap();
        assert!(
            zstd_bomb.len() < LIMIT,
            "compressed zstd bomb ({} bytes) must fit under LIMIT ({LIMIT})",
            zstd_bomb.len()
        );
        drop(bomb_raw);

        // 1. JsonBytes rejects the zstd bomb with 413 Payload Too Large.
        let (req, mut payload) = TestRequest::post()
            .app_data(JsonBytesConfig { limit: LIMIT })
            .insert_header((CONTENT_TYPE, "application/json"))
            .insert_header(("content-encoding", "zstd"))
            .insert_header(("content-length", zstd_bomb.len().to_string()))
            .set_payload(zstd_bomb.clone())
            .to_http_parts();
        let err = JsonBytes::from_request(&req, &mut payload)
            .await
            .err()
            .expect("zstd bomb must be rejected by JsonBytes");
        assert_eq!(
            err.as_response_error().status_code(),
            StatusCode::PAYLOAD_TOO_LARGE
        );

        // 2. OTLP BoundedBytes rejects the zstd bomb with 413 Payload Too Large.
        let (req, mut payload) = TestRequest::post()
            .app_data(BoundedBytesConfig { limit: LIMIT })
            .insert_header((CONTENT_TYPE, "application/x-protobuf"))
            .insert_header(("content-encoding", "zstd"))
            .insert_header(("content-length", zstd_bomb.len().to_string()))
            .set_payload(zstd_bomb)
            .to_http_parts();
        let err = BoundedBytes::from_request(&req, &mut payload)
            .await
            .err()
            .expect("zstd bomb must be rejected by BoundedBytes");
        assert_eq!(
            err.as_response_error().status_code(),
            StatusCode::PAYLOAD_TOO_LARGE
        );

        // 3. Valid deflate and brotli payloads decode identically on JsonBytes & BoundedBytes.
        let sample = br#"[{"msg":"compressed deflate and brotli"}]"#;
        let mut zlib_enc = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
        zlib_enc.write_all(sample).unwrap();
        let deflate_bytes = zlib_enc.finish().unwrap();

        let mut br_bytes = Vec::new();
        {
            let mut br_enc = brotli::CompressorWriter::new(&mut br_bytes, 4096, 4, 22);
            br_enc.write_all(sample).unwrap();
        }

        for (enc, wire) in [("deflate", deflate_bytes), ("br", br_bytes)] {
            let (req, mut payload) = TestRequest::post()
                .app_data(JsonBytesConfig { limit: LIMIT })
                .insert_header((CONTENT_TYPE, "application/json"))
                .insert_header(("content-encoding", enc))
                .set_payload(wire.clone())
                .to_http_parts();
            let decoded = JsonBytes::from_request(&req, &mut payload).await.unwrap();
            assert_eq!(decoded.0.as_ref(), sample, "JsonBytes encoding={enc}");

            let (req, mut payload) = TestRequest::post()
                .app_data(BoundedBytesConfig { limit: LIMIT })
                .insert_header((CONTENT_TYPE, "application/x-protobuf"))
                .insert_header(("content-encoding", enc))
                .set_payload(wire)
                .to_http_parts();
            let decoded = BoundedBytes::from_request(&req, &mut payload)
                .await
                .unwrap();
            assert_eq!(decoded.0.as_ref(), sample, "BoundedBytes encoding={enc}");
        }

        // 4. Stacked/unknown Content-Encoding is rejected with 400 Bad Request.
        for bad_enc in ["gzip, gzip", "unknown-codec"] {
            let (req, mut payload) = TestRequest::post()
                .app_data(JsonBytesConfig { limit: LIMIT })
                .insert_header((CONTENT_TYPE, "application/json"))
                .insert_header(("content-encoding", bad_enc))
                .set_payload(b"{}".to_vec())
                .to_http_parts();
            let err = JsonBytes::from_request(&req, &mut payload)
                .await
                .err()
                .expect("unsupported/stacked encoding must fail");
            assert_eq!(
                err.as_response_error().status_code(),
                StatusCode::BAD_REQUEST,
                "encoding={bad_enc}"
            );
        }

        // 5. Overloaded staging errors map to 503 Service Unavailable with Retry-After.
        let overloaded = PostError::from(EventError::Staging(
            crate::parseable::StagingError::Overloaded("queue full".to_owned()),
        ));
        let resp = actix_web::ResponseError::error_response(&overloaded);
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            resp.headers()
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );
    }
}

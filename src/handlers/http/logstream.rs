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

use self::error::StreamError;
use super::cluster::utils::{IngestionStats, QueriedStats, StorageStats};
use super::query::update_schema_when_distributed;
use crate::event::format::override_data_type;
use crate::handlers::dataset_config::dataset_config;
use crate::hottier::{CURRENT_HOT_TIER_VERSION, GLOBAL_HOTTIER, StreamHotTier};
use crate::metadata::SchemaVersion;
use crate::metrics::{EVENTS_INGESTED_DATE, EVENTS_INGESTED_SIZE_DATE, EVENTS_STORAGE_SIZE_DATE};
use crate::parseable::{DEFAULT_TENANT, PARSEABLE, StreamNotFound};
use crate::rbac::Users;
use crate::rbac::role::Action;
use crate::stats::{Stats, event_labels_date, storage_size_labels_date};
use crate::storage::retention::Retention;
use crate::storage::{
    ObjectStoreFormat, StreamInfo, StreamType,
    object_storage::{
        is_tombstoned, spawn_stream_deletion, stream_json_path, to_bytes, tombstone_path,
    },
};
use crate::tenants::TenantNotFound;
use crate::utils::actix::extract_session_key_from_req;
use crate::utils::get_tenant_id_from_request;
use crate::utils::json::flatten::{
    self, convert_to_array, generic_flattening, has_more_than_max_allowed_levels,
};
use crate::{LOCK_EXPECT, stats, validator};

use actix_web::http::{StatusCode, header::ContentType};
use actix_web::web::{Json, Path, Query};
use actix_web::{HttpRequest, HttpResponse, Responder, web};
use arrow_json::reader::infer_json_schema_from_iterator;
use arrow_schema::{DataType, Field, Schema, UnionFields};
use bytes::Bytes;
use chrono::Utc;
use itertools::Itertools;
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{Instrument, warn};

// Serializes dataset creation/update and deletion cleanup on this process.
// Background deletion and reconciliation also acquire this lock before local
// cleanup, preventing old cleanup from removing a recreated dataset's files.
pub static CREATE_STREAM_LOCK: Mutex<()> = Mutex::const_new(());

pub async fn delete(
    req: HttpRequest,
    logstream: Path<String>,
) -> Result<impl Responder, StreamError> {
    let stream_name = logstream.into_inner();
    let tenant_id = get_tenant_id_from_request(&req);

    // Hold through local and hot-tier cleanup, not just the tombstone write.
    // A job started by reconciliation must wait here too, so it cannot finish
    // deletion and permit recreation while this handler still has cleanup left.
    let creation_guard = Arc::new(CREATE_STREAM_LOCK.lock().await);
    let stream = {
        if !PARSEABLE
            .check_or_load_stream(&stream_name, &tenant_id)
            .await
        {
            // check_or_load_stream returning false is also what a retried
            // DELETE sees once the background job has evicted this name
            // from memory but hasn't cleared its tombstone yet (see
            // spawn_stream_deletion's cleanup order) -- check the tombstone
            // directly so that narrow window reports "already in progress"
            // instead of a misleading "not found".
            if is_tombstoned(
                PARSEABLE.storage.get_object_store().as_ref(),
                &stream_name,
                &tenant_id,
            )
            .await?
            {
                return Ok((
                    format!("log stream {stream_name} deletion already in progress"),
                    StatusCode::ACCEPTED,
                ));
            }
            return Err(StreamNotFound(stream_name).into());
        }

        let stream = PARSEABLE.get_stream(&stream_name, &tenant_id)?;

        // Do not rewrite an existing deletion's tombstone: a failed rewrite
        // would otherwise reach clear_deleting() and re-enable ingestion.
        if stream.is_deleting() {
            return Ok((
                format!("log stream {stream_name} deletion already in progress"),
                StatusCode::ACCEPTED,
            ));
        }

        // Reject new local ingestion before awaiting the durable tombstone.
        // Existing operations are drained by remove_staging() below.
        stream.mark_deleting();

        let objectstore = PARSEABLE.storage.get_object_store();

        // Durable marker first: if the process crashes anywhere after this
        // point, restart-recovery resumes the deletion instead of silently
        // leaving the stream half-deleted with no record of it.
        if let Err(e) = objectstore
            .put_object(
                &tombstone_path(&stream_name, &tenant_id),
                to_bytes(&()),
                &tenant_id,
            )
            .await
        {
            // Nothing durable happened -- undo the in-memory flag so the stream
            // isn't left permanently blocked by a transient write failure.
            stream.clear_deleting();
            return Err(e.into());
        }

        stream
    };

    let objectstore = PARSEABLE.storage.get_object_store();

    // Best-effort: makes the stream vanish from listings almost
    // immediately. Not fatal if it fails -- is_deleting()/is_tombstoned()
    // checks already block reads and writes regardless of whether this file
    // is gone yet.
    if let Err(e) = objectstore
        .delete_object(&stream_json_path(&stream_name, &tenant_id), &tenant_id)
        .await
    {
        warn!(
            "failed to eagerly delete stream.json for {stream_name}, will be removed with the rest of the prefix: {e}"
        );
    }

    // Wait for participating ingestion/sync, finalize disk writers, then remove
    // staging and reset stats under the stream's cleanup locks. The background
    // job retries local cleanup before deleting object storage if this fails.
    if let Err(err) = stream.remove_staging(&tenant_id, &creation_guard).await {
        warn!(
            "failed to delete local data for stream {} with error {err}. Clean {} manually",
            stream_name,
            stream.data_path.to_string_lossy()
        )
    }

    // Best-effort: the tombstone is already durable and the stream is
    // already flagged, so a hot-tier cleanup failure must not turn an
    // already-accepted deletion into an error response.
    if let Some(hot_tier_manager) = GLOBAL_HOTTIER.get()
        && hot_tier_manager.check_stream_hot_tier_exists(&stream_name, &tenant_id)
        && let Err(e) = hot_tier_manager
            .delete_hot_tier(&stream_name, &tenant_id)
            .await
    {
        warn!("failed to delete hot tier for stream {stream_name}: {e}");
    }

    // Schedule bulk deletion without waiting for it. The job acquires the same
    // creation lock, so even one already scheduled by reconciliation cannot
    // begin its protected cleanup until this handler releases the guard.
    spawn_stream_deletion(stream_name.clone(), tenant_id.clone());

    Ok((
        format!("log stream {stream_name} deletion started"),
        StatusCode::ACCEPTED,
    ))
}

pub async fn list(req: HttpRequest) -> Result<impl Responder, StreamError> {
    let key = extract_session_key_from_req(&req)
        .map_err(|err| StreamError::Anyhow(anyhow::Error::msg(err.to_string())))?;

    let tenant_id = get_tenant_id_from_request(&req);
    // list all streams from storage
    let res = PARSEABLE
        .metastore
        .list_streams(&tenant_id)
        .await?
        .into_iter()
        .filter(|logstream| {
            Users.authorize(key.clone(), Action::ListStream, Some(logstream), None)
                == crate::rbac::Response::Authorized
        })
        .map(|name| json!({"name": name}))
        .collect_vec();

    Ok(web::Json(res))
}

pub async fn detect_schema(Json(json): Json<Value>) -> Result<impl Responder, StreamError> {
    // flatten before infer
    if !has_more_than_max_allowed_levels(&json, 1) {
        //perform generic flattening, return error if failed to flatten
        let mut flattened_json = match generic_flattening(&json) {
            Ok(flattened) => match convert_to_array(flattened) {
                Ok(array) => array,
                Err(e) => {
                    return Err(StreamError::Custom {
                        msg: format!("Failed to convert to array: {e}"),
                        status: StatusCode::BAD_REQUEST,
                    });
                }
            },
            Err(e) => {
                return Err(StreamError::Custom {
                    msg: e.to_string(),
                    status: StatusCode::BAD_REQUEST,
                });
            }
        };
        if let Err(err) = flatten::flatten(&mut flattened_json, "_", None, None, None, false) {
            return Err(StreamError::Custom {
                msg: err.to_string(),
                status: StatusCode::BAD_REQUEST,
            });
        }
        let flattened_json_arr = match flattened_json {
            Value::Array(arr) => arr,
            value @ Value::Object(_) => vec![value],
            _ => unreachable!("flatten would have failed beforehand"),
        };
        let mut schema = match infer_json_schema_from_iterator(flattened_json_arr.iter().map(Ok)) {
            Ok(schema) => Arc::new(schema),
            Err(e) => {
                return Err(StreamError::Custom {
                    msg: format!("Failed to infer schema: {e}"),
                    status: StatusCode::BAD_REQUEST,
                });
            }
        };
        for flattened_json in flattened_json_arr {
            schema = override_data_type(schema, flattened_json, SchemaVersion::V1, true);
        }
        Ok((web::Json(schema), StatusCode::OK))
    } else {
        // error out if the JSON is heavily nested
        Err(StreamError::Custom {
            msg: format!(
                "JSON is too deeply nested (exceeds level {}), cannot flatten",
                PARSEABLE.options.event_flatten_level
            ),
            status: StatusCode::BAD_REQUEST,
        })
    }
}

/// Output format for `GET /logstream/{logstream}/schema`.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum SchemaFormat {
    /// The existing Arrow JSON schema response.
    #[default]
    Json,
    /// A tab-separated, line-oriented representation of the schema.
    Compact,
}

#[derive(Debug, Default, Deserialize)]
pub struct SchemaQuery {
    #[serde(default)]
    format: SchemaFormat,
}

/// Render a schema response for `GET /logstream/{logstream}/schema`.
///
/// Use `?format=compact` for UTF-8 `text/plain` rows of `name`, `type`;
/// omitting `format` (or using `json`) preserves the Arrow JSON response.
/// Backslashes, tabs, carriage returns, and newlines in names and type displays are
/// escaped as `\\`, `\t`, `\r`, and `\n` so every field remains one TSV row.
fn schema_response(schema: &Schema, format: SchemaFormat) -> HttpResponse {
    match format {
        SchemaFormat::Json => HttpResponse::Ok().json(schema),
        SchemaFormat::Compact => HttpResponse::Ok()
            .insert_header(ContentType::plaintext())
            .body(compact_schema(schema)),
    }
}

/// Render the token-efficient schema representation used by the compact HTTP
/// response and by agent-facing schema tools.
pub fn compact_schema(schema: &Schema) -> String {
    let mut output = String::from("name\ttype\n");
    for field in schema.fields() {
        append_escaped_compact_field(&mut output, field.name());
        output.push('\t');
        append_escaped_compact_field(
            &mut output,
            &compact_data_type(field.data_type()).to_string(),
        );
        output.push('\n');
    }
    output
}

/// Clone nested fields without metadata before using Arrow's type display, preserving type structure.
fn compact_data_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::List(field) => DataType::List(compact_field(field)),
        DataType::ListView(field) => DataType::ListView(compact_field(field)),
        DataType::FixedSizeList(field, size) => {
            DataType::FixedSizeList(compact_field(field), *size)
        }
        DataType::LargeList(field) => DataType::LargeList(compact_field(field)),
        DataType::LargeListView(field) => DataType::LargeListView(compact_field(field)),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| compact_field(field))
                .collect::<Vec<_>>()
                .into(),
        ),
        DataType::Union(fields, mode) => DataType::Union(
            UnionFields::try_new(
                fields.iter().map(|(type_id, _)| type_id),
                fields.iter().map(|(_, field)| compact_field(field)),
            )
            .expect("existing union fields are valid"),
            *mode,
        ),
        DataType::Dictionary(key, value) => DataType::Dictionary(
            Box::new(compact_data_type(key)),
            Box::new(compact_data_type(value)),
        ),
        DataType::Map(field, sorted) => DataType::Map(compact_field(field), *sorted),
        DataType::RunEndEncoded(run_ends, values) => {
            DataType::RunEndEncoded(compact_field(run_ends), compact_field(values))
        }
        _ => data_type.clone(),
    }
}

fn compact_field(field: &Field) -> Arc<Field> {
    Arc::new(Field::new(
        field.name(),
        compact_data_type(field.data_type()),
        field.is_nullable(),
    ))
}

fn append_escaped_compact_field(output: &mut String, value: &str) {
    if !value.contains(['\\', '\t', '\r', '\n']) {
        output.push_str(value);
        return;
    }

    for character in value.chars() {
        match character {
            '\\' => output.push_str("\\\\"),
            '\t' => output.push_str("\\t"),
            '\r' => output.push_str("\\r"),
            '\n' => output.push_str("\\n"),
            _ => output.push(character),
        }
    }
}

/// Fetch the full Arrow JSON schema, or request `?format=compact` for a smaller TSV response.
/// Compact output includes all column names, type displays, but omits
/// schema/field metadata, top-level nullability and dictionary IPC attributes; it is not an Arrow interchange format.
pub async fn get_schema(
    req: HttpRequest,
    logstream: Path<String>,
    query: Query<SchemaQuery>,
) -> Result<impl Responder, StreamError> {
    let stream_name = logstream.into_inner();
    let tenant_id = get_tenant_id_from_request(&req);
    let schema = get_schema_internal(&stream_name, &tenant_id).await?;
    Ok(schema_response(&schema, query.format))
}

/// Shared schema implementation for HTTP handlers and in-process callers.
pub async fn get_schema_internal(
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<Arc<arrow_schema::Schema>, StreamError> {
    // Ensure parseable is aware of stream in distributed mode
    if !PARSEABLE.check_or_load_stream(stream_name, tenant_id).await {
        return Err(StreamNotFound(stream_name.to_owned()).into());
    }

    let stream = PARSEABLE.get_stream(stream_name, tenant_id)?;
    if stream.is_deleting() {
        return Err(StreamNotFound(stream_name.to_owned()).into());
    }
    match update_schema_when_distributed(&vec![stream_name.to_owned()], tenant_id).await {
        Ok(_) => {
            let schema = stream.get_schema();
            Ok(schema)
        }
        Err(err) => Err(StreamError::Custom {
            msg: err.to_string(),
            status: StatusCode::EXPECTATION_FAILED,
        }),
    }
}

pub async fn put_stream(
    req: HttpRequest,
    logstream: Path<String>,
    body: Bytes,
) -> Result<impl Responder, StreamError> {
    let stream_name = logstream.into_inner();
    let tenant_id = get_tenant_id_from_request(&req);

    let creation_guard = Arc::new(CREATE_STREAM_LOCK.lock().await);
    PARSEABLE
        .create_update_stream(
            req.headers(),
            &body,
            &stream_name,
            &tenant_id,
            &creation_guard,
        )
        .await?;

    Ok(("Log stream created", StatusCode::OK))
}

pub async fn get_retention(
    req: HttpRequest,
    stream_name: Path<String>,
) -> Result<impl Responder, StreamError> {
    let stream_name = stream_name.into_inner();
    let tenant_id = get_tenant_id_from_request(&req);
    let retention = get_retention_internal(&stream_name, &tenant_id).await?;
    Ok((web::Json(retention), StatusCode::OK))
}

/// Shared retention implementation for HTTP handlers and in-process callers.
pub async fn get_retention_internal(
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<Retention, StreamError> {
    // For query mode, if the stream not found in memory map,
    // check if it exists in the storage
    // create stream and schema from storage
    if !PARSEABLE.check_or_load_stream(stream_name, tenant_id).await {
        return Err(StreamNotFound(stream_name.to_owned()).into());
    }

    let stream = PARSEABLE.get_stream(stream_name, tenant_id)?;
    if stream.is_deleting() {
        return Err(StreamNotFound(stream_name.to_owned()).into());
    }

    Ok(stream.get_retention().unwrap_or_default())
}

pub async fn put_retention(
    req: HttpRequest,
    stream_name: Path<String>,
    Json(retention): Json<Retention>,
) -> Result<impl Responder, StreamError> {
    let stream_name = stream_name.into_inner();
    let tenant_id = get_tenant_id_from_request(&req);
    // For query mode, if the stream not found in memory map,
    //check if it exists in the storage
    //create stream and schema from storage
    if !PARSEABLE
        .check_or_load_stream(&stream_name, &tenant_id)
        .await
    {
        return Err(StreamNotFound(stream_name).into());
    }

    let stream = PARSEABLE.get_stream(&stream_name, &tenant_id)?;
    if stream.is_deleting() {
        return Err(StreamNotFound(stream_name).into());
    }

    PARSEABLE
        .storage
        .get_object_store()
        .put_retention(&stream_name, &retention, &tenant_id)
        .await?;

    stream.set_retention(retention);

    Ok((
        format!("set retention configuration for log stream {stream_name}"),
        StatusCode::OK,
    ))
}

pub async fn get_stats_date(
    stream_name: &str,
    date: &str,
    tenant_id: &Option<String>,
) -> Result<Stats, StreamError> {
    let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
    let event_labels = event_labels_date(stream_name, "json", date, tenant);
    let storage_size_labels = storage_size_labels_date(stream_name, date, tenant);
    let events_ingested = EVENTS_INGESTED_DATE
        .get_metric_with_label_values(&event_labels)
        .unwrap()
        .get();
    let ingestion_size = EVENTS_INGESTED_SIZE_DATE
        .get_metric_with_label_values(&event_labels)
        .unwrap()
        .get();
    let storage_size = EVENTS_STORAGE_SIZE_DATE
        .get_metric_with_label_values(&storage_size_labels)
        .unwrap()
        .get();

    let stats = Stats {
        events: events_ingested,
        ingestion: ingestion_size,
        storage: storage_size,
    };
    Ok(stats)
}

pub async fn get_stats(
    req: HttpRequest,
    logstream: Path<String>,
) -> Result<impl Responder, StreamError> {
    let stream_name = logstream.into_inner();
    let tenant_id = get_tenant_id_from_request(&req);
    // For query mode, if the stream not found in memory map,
    //check if it exists in the storage
    //create stream and schema from storage
    if !PARSEABLE
        .check_or_load_stream(&stream_name, &tenant_id)
        .await
    {
        return Err(StreamNotFound(stream_name.clone()).into());
    }
    if PARSEABLE
        .get_stream(&stream_name, &tenant_id)
        .is_ok_and(|stream| stream.is_deleting())
    {
        return Err(StreamNotFound(stream_name.clone()).into());
    }

    let query_string = req.query_string();
    if !query_string.is_empty() {
        let tokens = query_string.split('=').collect::<Vec<&str>>();
        let date_key = tokens[0];
        let date_value = tokens[1];
        if date_key != "date" {
            return Err(StreamError::Custom {
                msg: "Invalid query parameter".to_string(),
                status: StatusCode::BAD_REQUEST,
            });
        }

        if !date_value.is_empty() {
            let stats = get_stats_date(&stream_name, date_value, &tenant_id).await?;
            let stats = serde_json::to_value(stats)?;
            return Ok((web::Json(stats), StatusCode::OK));
        }
    }

    let stats = stats::get_current_stats(&stream_name, "json", &tenant_id)
        .ok_or_else(|| StreamNotFound(stream_name.clone()))?;

    let time = Utc::now();

    let stats = {
        let ingestion_stats = IngestionStats::new(
            stats.current_stats.events,
            stats.current_stats.ingestion,
            stats.lifetime_stats.events,
            stats.lifetime_stats.ingestion,
            stats.deleted_stats.events,
            stats.deleted_stats.ingestion,
            "json",
        );
        let storage_stats = StorageStats::new(
            stats.current_stats.storage,
            stats.lifetime_stats.storage,
            stats.deleted_stats.storage,
            crate::stats::storage_format_label(&stream_name, &tenant_id),
        );

        QueriedStats::new(&stream_name, time, ingestion_stats, storage_stats)
    };

    let stats = serde_json::to_value(stats)?;

    Ok((web::Json(stats), StatusCode::OK))
}

pub async fn get_stream_info(
    req: HttpRequest,
    logstream: Path<String>,
) -> Result<impl Responder, StreamError> {
    let stream_name = logstream.into_inner();
    let tenant_id = get_tenant_id_from_request(&req);
    // For query mode, if the stream not found in memory map,
    //check if it exists in the storage
    //create stream and schema from storage
    if !PARSEABLE
        .check_or_load_stream(&stream_name, &tenant_id)
        .await
    {
        return Err(StreamNotFound(stream_name.clone()).into());
    }
    if PARSEABLE
        .get_stream(&stream_name, &tenant_id)
        .is_ok_and(|stream| stream.is_deleting())
    {
        return Err(StreamNotFound(stream_name.clone()).into());
    }

    let storage = PARSEABLE.storage().get_object_store();

    // Get first and latest event timestamps from storage
    let (stream_first_event_at, stream_latest_event_at) = match storage
        .get_first_and_latest_event_from_storage(&stream_name, &tenant_id)
        .await
    {
        Ok(result) => result,
        Err(err) => {
            warn!(
                "failed to fetch first/latest event timestamps from storage for stream {}: {}",
                stream_name, err
            );
            (None, None)
        }
    };

    let preserve_nested_json = dataset_config(&stream_name, &tenant_id).preserve_nested_json;
    let tenant_id = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
    let hash_map = PARSEABLE.streams.read().unwrap();
    let stream_meta = hash_map
        .get(tenant_id)
        .ok_or_else(|| TenantNotFound(tenant_id.to_owned()))?
        .get(&stream_name)
        .ok_or_else(|| StreamNotFound(stream_name.clone()))?
        .metadata
        .read()
        .expect(LOCK_EXPECT);

    let mut stream_info =
        StreamInfo::from_metadata(&stream_meta, stream_first_event_at, stream_latest_event_at);
    stream_info.preserve_nested_json = preserve_nested_json;

    Ok((web::Json(stream_info), StatusCode::OK))
}

#[tracing::instrument(
    name = "http.put_stream_hot_tier",
    skip(req, logstream, hottier),
    fields(stream = tracing::field::Empty, tenant = tracing::field::Empty, size = hottier.size)
)]
pub async fn put_stream_hot_tier(
    req: HttpRequest,
    logstream: Path<String>,
    Json(mut hottier): Json<StreamHotTier>,
) -> Result<impl Responder, StreamError> {
    let stream_name = logstream.into_inner();
    let tenant_id = get_tenant_id_from_request(&req);
    let current_span = tracing::Span::current();
    current_span
        .record("stream", tracing::field::display(&stream_name))
        .record("tenant", tracing::field::debug(&tenant_id));
    // For query mode, if the stream not found in memory map,
    // check if it exists in the storage
    // create stream and schema from storage
    if !PARSEABLE
        .check_or_load_stream(&stream_name, &tenant_id)
        .await
    {
        return Err(StreamNotFound(stream_name).into());
    }

    let stream = PARSEABLE.get_stream(&stream_name, &tenant_id)?;

    if stream.is_deleting() {
        return Err(StreamNotFound(stream_name).into());
    }

    if stream.get_stream_type() == StreamType::Internal {
        return Err(StreamError::Custom {
            msg: "Hot tier can not be updated for internal stream".to_string(),
            status: StatusCode::BAD_REQUEST,
        });
    }

    validator::hot_tier(&hottier.size.to_string())?;

    let Some(hot_tier_manager) = GLOBAL_HOTTIER.get() else {
        return Err(StreamError::HotTierNotEnabled(stream_name));
    };
    let existing_hot_tier_used_size = hot_tier_manager
        .validate_hot_tier_size(&stream_name, hottier.size, &tenant_id)
        .await?;
    hottier.used_size = existing_hot_tier_used_size;
    hottier.available_size = hottier.size.saturating_sub(existing_hot_tier_used_size);
    hottier.version = Some(CURRENT_HOT_TIER_VERSION.to_string());
    hot_tier_manager
        .put_hot_tier(&stream_name, &mut hottier, &tenant_id)
        .await?;

    let mut stream_metadata: ObjectStoreFormat = serde_json::from_slice(
        &PARSEABLE
            .metastore
            .get_stream_json(&stream_name, false, &tenant_id, false)
            .await?,
    )?;
    stream_metadata.hot_tier_enabled = true;
    stream_metadata.hot_tier = Some(hottier.clone());

    PARSEABLE
        .metastore
        .put_stream_json(&stream_metadata, &stream_name, &tenant_id)
        .await?;
    stream.set_hot_tier(Some(hottier.clone()));
    let stream = stream_name.clone();
    let tenant = tenant_id.clone();
    hot_tier_manager
        .spawn_stream_task(stream, tenant)
        .instrument(current_span)
        .await;

    Ok((
        format!("hot tier set for stream {stream_name}"),
        StatusCode::OK,
    ))
}

#[tracing::instrument(
    name = "http.get_stream_hot_tier",
    skip(req, logstream),
    fields(stream = tracing::field::Empty, tenant = tracing::field::Empty)
)]
pub async fn get_stream_hot_tier(
    req: HttpRequest,
    logstream: Path<String>,
) -> Result<impl Responder, StreamError> {
    let stream_name = logstream.into_inner();
    let tenant_id = get_tenant_id_from_request(&req);
    tracing::Span::current()
        .record("stream", tracing::field::display(&stream_name))
        .record("tenant", tracing::field::debug(&tenant_id));
    let meta = get_stream_hot_tier_internal(&stream_name, &tenant_id).await?;

    Ok((web::Json(meta), StatusCode::OK))
}

pub async fn get_stream_hot_tier_internal(
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<StreamHotTier, StreamError> {
    // For query mode, if the stream is not in memory, load it from storage.
    if !PARSEABLE.check_or_load_stream(stream_name, tenant_id).await {
        return Err(StreamNotFound(stream_name.to_owned()).into());
    }

    if PARSEABLE
        .get_stream(stream_name, tenant_id)
        .is_ok_and(|stream| stream.is_deleting())
    {
        return Err(StreamNotFound(stream_name.to_owned()).into());
    }

    let Some(hot_tier_manager) = GLOBAL_HOTTIER.get() else {
        return Err(StreamError::HotTierNotEnabled(stream_name.to_owned()));
    };
    hot_tier_manager
        .get_hot_tier(stream_name, tenant_id)
        .await
        .map_err(Into::into)
}

#[tracing::instrument(
    name = "http.delete_stream_hot_tier",
    skip(req, logstream),
    fields(stream = tracing::field::Empty, tenant = tracing::field::Empty)
)]
pub async fn delete_stream_hot_tier(
    req: HttpRequest,
    logstream: Path<String>,
) -> Result<impl Responder, StreamError> {
    let stream_name = logstream.into_inner();
    let tenant_id = get_tenant_id_from_request(&req);
    let current_span = tracing::Span::current();
    current_span
        .record("stream", tracing::field::display(&stream_name))
        .record("tenant", tracing::field::debug(&tenant_id));
    // For query mode, if the stream not found in memory map,
    //check if it exists in the storage
    //create stream and schema from storage
    if !PARSEABLE
        .check_or_load_stream(&stream_name, &tenant_id)
        .await
    {
        return Err(StreamNotFound(stream_name).into());
    }

    let stream = PARSEABLE.get_stream(&stream_name, &tenant_id)?;

    if stream.is_deleting() {
        return Err(StreamNotFound(stream_name).into());
    }

    if stream.get_stream_type() == StreamType::Internal {
        return Err(StreamError::Custom {
            msg: "Hot tier can not be deleted for internal stream".to_string(),
            status: StatusCode::BAD_REQUEST,
        });
    }

    let Some(hot_tier_manager) = GLOBAL_HOTTIER.get() else {
        return Err(StreamError::HotTierNotEnabled(stream_name));
    };

    hot_tier_manager
        .delete_hot_tier(&stream_name, &tenant_id)
        .instrument(tracing::Span::current())
        .await?;

    let mut stream_metadata: ObjectStoreFormat = serde_json::from_slice(
        &PARSEABLE
            .metastore
            .get_stream_json(&stream_name, false, &tenant_id, false)
            .await?,
    )?;
    stream_metadata.hot_tier_enabled = false;
    stream_metadata.hot_tier = None;

    PARSEABLE
        .metastore
        .put_stream_json(&stream_metadata, &stream_name, &tenant_id)
        .await?;

    Ok((
        format!("hot tier deleted for stream {stream_name}"),
        StatusCode::OK,
    ))
}

#[allow(unused)]
fn classify_json_error(kind: serde_json::error::Category) -> StatusCode {
    match kind {
        serde_json::error::Category::Io => StatusCode::INTERNAL_SERVER_ERROR,
        serde_json::error::Category::Syntax => StatusCode::BAD_REQUEST,
        serde_json::error::Category::Data => StatusCode::INTERNAL_SERVER_ERROR,
        serde_json::error::Category::Eof => StatusCode::BAD_REQUEST,
    }
}

pub mod error {

    use actix_web::http::StatusCode;
    use actix_web::http::header::ContentType;

    use crate::{
        hottier::HotTierError,
        metastore::MetastoreError,
        parseable::StreamNotFound,
        storage::ObjectStorageError,
        tenants::TenantNotFound,
        validator::error::{
            AlertValidationError, HotTierValidationError, StreamNameValidationError,
        },
    };

    #[allow(unused)]
    use super::classify_json_error;

    #[derive(Debug, thiserror::Error)]
    pub enum CreateStreamError {
        #[error("Stream name validation failed: {0}")]
        StreamNameValidation(#[from] StreamNameValidationError),
        #[error("failed to create log stream {stream_name} due to err: {err}")]
        Storage {
            stream_name: String,
            err: ObjectStorageError,
        },
        #[error("{msg}")]
        Custom { msg: String, status: StatusCode },
        #[error("Could not deserialize into JSON object, {0}")]
        SerdeError(#[from] serde_json::Error),
    }

    #[derive(Debug, thiserror::Error)]
    pub enum StreamError {
        #[error("{0}")]
        CreateStream(#[from] CreateStreamError),
        #[error("{0}")]
        StreamNotFound(#[from] StreamNotFound),
        #[error("Log stream is not initialized, send an event to this logstream and try again")]
        UninitializedLogstream,
        #[error("Storage Error {0}")]
        Storage(#[from] ObjectStorageError),
        #[error("No alerts configured for this stream")]
        NoAlertsSet,
        #[error("failed to set alert configuration for log stream {stream} due to err: {err}")]
        BadAlertJson {
            stream: String,
            err: serde_json::Error,
        },
        #[error("Alert validation failed due to {0}")]
        AlertValidation(#[from] AlertValidationError),
        #[error(
            "alert - \"{0}\" is invalid, please check if alert is valid according to this stream's schema and try again"
        )]
        InvalidAlert(String),
        #[error(
            "alert - \"{0}\" is invalid, column \"{1}\" does not exist in this stream's schema"
        )]
        InvalidAlertMessage(String, String),
        #[error("failed to set retention configuration due to err: {0}")]
        InvalidRetentionConfig(serde_json::Error),
        #[error("{msg}")]
        Custom { msg: String, status: StatusCode },
        #[error("Error: {0}")]
        Anyhow(#[from] anyhow::Error),
        #[error("Network Error: {0}")]
        Network(#[from] reqwest::Error),
        #[error("Could not deserialize into JSON object, {0}")]
        SerdeError(#[from] serde_json::Error),
        #[error(
            "Hot tier is not enabled at the server config, cannot enable hot tier for stream {0}"
        )]
        HotTierNotEnabled(String),
        #[error("Hot tier validation failed: {0}")]
        HotTierValidation(#[from] HotTierValidationError),
        #[error("{0}")]
        HotTierError(#[from] HotTierError),
        #[error("Invalid query parameter: {0}")]
        InvalidQueryParameter(String),
        #[error(transparent)]
        MetastoreError(#[from] MetastoreError),
        #[error("{0}")]
        TenantNotFoundError(#[from] TenantNotFound),
    }

    impl actix_web::ResponseError for StreamError {
        fn status_code(&self) -> StatusCode {
            match self {
                StreamError::CreateStream(CreateStreamError::StreamNameValidation(_)) => {
                    StatusCode::BAD_REQUEST
                }
                StreamError::CreateStream(CreateStreamError::Storage { .. }) => {
                    StatusCode::INTERNAL_SERVER_ERROR
                }
                StreamError::CreateStream(CreateStreamError::Custom { .. }) => {
                    StatusCode::INTERNAL_SERVER_ERROR
                }
                StreamError::CreateStream(CreateStreamError::SerdeError(_)) => {
                    StatusCode::BAD_REQUEST
                }
                StreamError::StreamNotFound(_) => StatusCode::NOT_FOUND,
                StreamError::TenantNotFoundError(_) => StatusCode::NOT_FOUND,
                StreamError::Custom { status, .. } => *status,
                StreamError::UninitializedLogstream => StatusCode::METHOD_NOT_ALLOWED,
                StreamError::Storage(_) => StatusCode::INTERNAL_SERVER_ERROR,
                StreamError::NoAlertsSet => StatusCode::NOT_FOUND,
                StreamError::BadAlertJson { .. } => StatusCode::BAD_REQUEST,
                StreamError::AlertValidation(_) => StatusCode::BAD_REQUEST,
                StreamError::InvalidAlert(_) => StatusCode::BAD_REQUEST,
                StreamError::InvalidAlertMessage(_, _) => StatusCode::BAD_REQUEST,
                StreamError::InvalidRetentionConfig(_) => StatusCode::BAD_REQUEST,
                StreamError::SerdeError(_) => StatusCode::BAD_REQUEST,
                StreamError::Anyhow(_) => StatusCode::INTERNAL_SERVER_ERROR,
                StreamError::Network(err) => err
                    .status()
                    .and_then(|s| StatusCode::from_u16(s.as_u16()).ok())
                    .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                StreamError::HotTierNotEnabled(_) => StatusCode::FORBIDDEN,
                StreamError::HotTierValidation(_) => StatusCode::BAD_REQUEST,
                StreamError::HotTierError(_) => StatusCode::INTERNAL_SERVER_ERROR,
                StreamError::InvalidQueryParameter(_) => StatusCode::BAD_REQUEST,
                StreamError::MetastoreError(e) => e.status_code(),
            }
        }

        fn error_response(&self) -> actix_web::HttpResponse<actix_web::body::BoxBody> {
            match self {
                StreamError::MetastoreError(metastore_error) => {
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
}

#[cfg(test)]
mod tests {
    use super::{SchemaQuery, compact_schema, schema_response};
    use crate::{
        event::format::LogSource, handlers::http::modal::utils::logstream_utils::PutStreamHeaders,
    };
    use actix_web::{
        App, HttpResponse,
        http::{StatusCode, header},
        test,
        test::TestRequest,
        web::{self, Query},
    };
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use std::collections::HashMap;
    use std::sync::Arc;

    async fn schema_test_handler(
        query: Query<SchemaQuery>,
        schema: web::Data<Schema>,
    ) -> HttpResponse {
        schema_response(schema.get_ref(), query.into_inner().format)
    }

    fn test_schema() -> Schema {
        Schema::new_with_metadata(
            vec![
                Arc::new(Field::new(
                    "nested",
                    DataType::Struct(
                        vec![Arc::new(
                            Field::new("inner", DataType::Int64, false).with_metadata(
                                HashMap::from([(
                                    String::from("inner-metadata"),
                                    String::from("omitted"),
                                )]),
                            ),
                        )]
                        .into(),
                    ),
                    true,
                )),
                Arc::new(Field::new_list(
                    "list",
                    Arc::new(Field::new_list_field(DataType::Utf8, false)),
                    false,
                )),
                Arc::new(Field::new_dictionary(
                    "dictionary",
                    DataType::Int32,
                    DataType::Utf8,
                    true,
                )),
                Arc::new(Field::new(
                    "dictionary_struct",
                    DataType::Dictionary(
                        Box::new(DataType::Int32),
                        Box::new(DataType::Struct(
                            vec![Arc::new(
                                Field::new("dictionary_inner", DataType::Utf8, true).with_metadata(
                                    HashMap::from([(
                                        String::from("dictionary-inner-metadata"),
                                        String::from("omitted"),
                                    )]),
                                ),
                            )]
                            .into(),
                        )),
                    ),
                    false,
                )),
                Arc::new(Field::new(
                    "timestamp",
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                    false,
                )),
                Arc::new(Field::new("awk\\ward\tname\r\n", DataType::Utf8, true)),
            ],
            HashMap::from([(String::from("schema-metadata"), String::from("omitted"))]),
        )
    }

    #[actix_web::test]
    async fn schema_format_query_selects_byte_compatible_json_or_compact_tsv() {
        let schema = test_schema();
        let expected_json = serde_json::to_vec(&schema).unwrap();
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(schema))
                .route("/schema", web::get().to(schema_test_handler)),
        )
        .await;

        let default_response =
            test::call_service(&app, TestRequest::get().uri("/schema").to_request()).await;
        assert_eq!(default_response.status(), StatusCode::OK);
        assert_eq!(
            default_response
                .headers()
                .get(header::CONTENT_TYPE)
                .unwrap(),
            "application/json"
        );
        assert_eq!(test::read_body(default_response).await, expected_json);

        let json_response = test::call_service(
            &app,
            TestRequest::get().uri("/schema?format=json").to_request(),
        )
        .await;
        assert_eq!(json_response.status(), StatusCode::OK);
        assert_eq!(
            json_response.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/json"
        );
        assert_eq!(test::read_body(json_response).await, expected_json);

        let compact_response = test::call_service(
            &app,
            TestRequest::get()
                .uri("/schema?format=compact")
                .to_request(),
        )
        .await;
        assert_eq!(compact_response.status(), StatusCode::OK);
        assert_eq!(
            compact_response
                .headers()
                .get(header::CONTENT_TYPE)
                .unwrap(),
            "text/plain; charset=utf-8"
        );
        let compact = std::str::from_utf8(&test::read_body(compact_response).await)
            .unwrap()
            .to_owned();
        assert_eq!(
            compact,
            "name\ttype\n\
             nested\tStruct(\"inner\": non-null Int64)\n\
             list\tList(non-null Utf8)\n\
             dictionary\tDictionary(Int32, Utf8)\n\
             dictionary_struct\tDictionary(Int32, Struct(\"dictionary_inner\": Utf8))\n\
             timestamp\tTimestamp(ns, \"UTC\")\n\
             awk\\\\ward\\tname\\r\\n\tUtf8\n"
        );
        assert!(!compact.contains("schema-metadata"));
        assert!(!compact.contains("inner-metadata"));
        assert!(!compact.contains("dictionary-inner-metadata"));
    }

    #[actix_web::test]
    async fn schema_format_query_rejects_invalid_format() {
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(Schema::empty()))
                .route("/schema", web::get().to(schema_test_handler)),
        )
        .await;

        let response = test::call_service(
            &app,
            TestRequest::get().uri("/schema?format=xml").to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[core::prelude::v1::test]
    fn compact_schema_handles_empty_schemas_and_reduces_500_column_payloads() {
        assert_eq!(compact_schema(&Schema::empty()), "name\ttype\n");

        let schema = Schema::new(
            (0..500)
                .map(|index| {
                    Arc::new(Field::new(
                        format!("field_{index:03}"),
                        DataType::Utf8,
                        index % 2 == 0,
                    ))
                })
                .collect::<Vec<_>>(),
        );
        let compact_len = compact_schema(&schema).len();
        let arrow_json_len = serde_json::to_vec(&schema).unwrap().len();
        println!("compact schema: {compact_len} bytes vs Arrow JSON: {arrow_json_len} bytes");
        assert_eq!(compact_schema(&schema).lines().count(), 501);
        assert!(compact_len * 4 < arrow_json_len);
    }

    #[core::prelude::v1::test]
    fn compact_schema_uses_arrow_display_for_complex_types() {
        let schema = test_schema();
        let compact = compact_schema(&schema);
        assert!(compact.contains("Struct(\"inner\": non-null Int64)"));
        assert!(compact.contains("List(non-null Utf8)"));
        assert!(compact.contains("Dictionary(Int32, Utf8)"));
        assert!(compact.contains("Dictionary(Int32, Struct(\"dictionary_inner\": Utf8))"));
        assert!(compact.contains("Timestamp(ns, \"UTC\")"));
    }

    // TODO: Fix this test with routes
    // #[actix_web::test]
    // #[should_panic]
    // async fn get_stats_panics_without_logstream() {
    //     let req = TestRequest::default().to_http_request();
    //     let _ = get_stats(req).await;
    // }

    // #[actix_web::test]
    // async fn get_stats_stream_not_found_error_for_unknown_logstream() -> anyhow::Result<()> {
    //     let req = TestRequest::default().to_http_request();

    //     match get_stats(req, web::Path::from("test".to_string())).await {
    //         Err(StreamError::StreamNotFound(_)) => Ok(()),
    //         _ => bail!("expected StreamNotFound error"),
    //     }
    // }

    #[actix_web::test]
    async fn header_without_log_source() {
        let req = TestRequest::default().to_http_request();
        let PutStreamHeaders { log_source, .. } = req.headers().into();
        assert_eq!(log_source, LogSource::Json);
    }

    #[actix_web::test]
    async fn header_with_known_log_source() {
        let mut req = TestRequest::default()
            .insert_header(("X-P-Log-Source", "pmeta"))
            .to_http_request();
        let PutStreamHeaders { log_source, .. } = req.headers().into();
        assert_eq!(log_source, LogSource::Pmeta);

        req = TestRequest::default()
            .insert_header(("X-P-Log-Source", "otel-logs"))
            .to_http_request();
        let PutStreamHeaders { log_source, .. } = req.headers().into();
        assert_eq!(log_source, LogSource::OtelLogs);

        req = TestRequest::default()
            .insert_header(("X-P-Log-Source", "kinesis"))
            .to_http_request();
        let PutStreamHeaders { log_source, .. } = req.headers().into();
        assert_eq!(log_source, LogSource::Kinesis);
    }

    #[actix_web::test]
    async fn header_with_unknown_log_source() {
        let req = TestRequest::default()
            .insert_header(("X-P-Log-Source", "teststream"))
            .to_http_request();
        let PutStreamHeaders { log_source, .. } = req.headers().into();
        matches!(
            log_source,
            LogSource::Custom(src) if src == "teststream"
        );
    }
}

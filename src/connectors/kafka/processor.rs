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

//! Kafka time/custom-partition streams accept one JSON object per record, with all
//! configured partition fields present and valid (including HTTP time-age limits).
//! Arrays, non-objects, invalid JSON/partition values, conversion failures, and
//! conflicting field types are
//! skipped with the record's topic, partition, offset, and tenant in the warning.
//! Schemas are accumulated in record order and published as one union; only
//! conflicting records are skipped, without adding any of their fields.
//!
//! A failed chunk retries in place and holds back later offset commits. A retry
//! can replay records staged before a storage error in the same chunk.

use super::partition_stream::{PARTITION_BYTES, QueuePermit, QueuedRecord};
use crate::{
    LOCK_EXPECT,
    connectors::common::{processor::Processor, shutdown::Shutdown},
    event::{
        DEFAULT_TIMESTAMP_KEY, Event, USER_AGENT_KEY,
        error::EventError,
        format::{EventFormat, LogSourceEntry, json},
    },
    handlers::TelemetryType,
    metadata::{LogStreamMetadata, SchemaVersion},
    parseable::{PARSEABLE, StagingError},
    storage::StreamType,
    utils::json::flatten::{validate_custom_partition, validate_time_partition},
};
use arrow_schema::{ArrowError, Field, Schema};
use async_trait::async_trait;
use chrono::Utc;
use futures_util::StreamExt;
use indexmap::IndexMap;
use rdkafka::consumer::{CommitMode, Consumer};
use rustc_hash::FxHashMap;
use serde_json::Value;
use std::collections::HashMap;
use std::num::NonZeroU32;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tracing::{debug, error, warn};

use super::{ConsumerRecord, StreamConsumer, TopicPartition, config::BufferConfig};

// Keep the byte reservation with the data. A Rayon job can outlive the async
// worker on revocation, and must hold its permits until its records are dropped.
struct PartitionBatch {
    records: Vec<ConsumerRecord>,
    _bytes: QueuePermit,
}

#[derive(Clone)]
pub struct BatchAttempt {
    batch: Arc<PartitionBatch>,
    retrying: bool,
}

impl BatchAttempt {
    pub fn records(&self) -> &[ConsumerRecord] {
        &self.batch.records
    }
}

#[derive(Default, Debug, Clone)]
pub struct ParseableSinkProcessor;

impl ParseableSinkProcessor {
    /// Ensures the destination stream exists and fetches the metadata needed
    /// to build an event from a chunk. Stays on the (small, I/O-focused)
    /// kafka tokio runtime since it does async catalog/metadata lookups.
    async fn prepare_stream(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> anyhow::Result<StreamMeta> {
        let log_source_entry = LogSourceEntry::default();
        PARSEABLE
            .create_stream_if_not_exists(
                stream_name,
                StreamType::UserDefined,
                None,
                vec![log_source_entry],
                TelemetryType::default(),
                tenant_id,
                vec![],
                vec![],
            )
            .await?;

        let stream = PARSEABLE.get_stream(stream_name, tenant_id)?;
        Ok(StreamMeta {
            schema: stream.get_schema_raw(),
            time_partition: stream.get_time_partition(),
            time_partition_limit: stream.get_time_partition_limit(),
            custom_partition: stream.get_custom_partition(),
            static_schema_flag: stream.get_static_schema_flag(),
            schema_version: stream.get_schema_version(),
            infer_timestamp: stream.get_infer_timestamp(),
        })
    }
}

#[derive(Clone)]
struct StreamMeta {
    schema: HashMap<String, Arc<Field>>,
    time_partition: Option<String>,
    time_partition_limit: Option<NonZeroU32>,
    custom_partition: Option<String>,
    static_schema_flag: bool,
    schema_version: SchemaVersion,
    infer_timestamp: bool,
}

impl StreamMeta {
    fn is_partitioned(&self) -> bool {
        self.time_partition.is_some() || self.custom_partition.is_some()
    }
}

/// JSON parse + Arrow record-batch encode for a chunk of records. CPU-bound,
/// so it must run off the kafka connector's dedicated tokio runtime (sized to
/// `partition_listener_concurrency`, default 2 — shared by every partition's
/// poll/commit/recv), same reasoning as the rayon offload used for otel and
/// prometheus remote-write ingestion.
fn build_and_process_event(
    attempt: BatchAttempt,
    stream_name: String,
    tenant_id: Option<String>,
    meta: StreamMeta,
) -> anyhow::Result<()> {
    let chunk_p_timestamp = Utc::now();
    let mut events = build_events_at(
        attempt.records(),
        &stream_name,
        &tenant_id,
        &meta,
        chunk_p_timestamp,
    );
    if events.is_empty() {
        return Ok(());
    }
    let stream = PARSEABLE.get_stream(&stream_name, &tenant_id)?;
    // Always select/commit schemas under the metadata lock (including for
    // single-event non-partitioned chunks) so a concurrent schema evolution
    // race re-resolves/splits conflicted batches instead of skipping the entire
    // chunk and committing offsets.
    let (accepted, committed) = commit_events_with_split(
        &stream.metadata,
        events,
        &stream_name,
        &tenant_id,
        &meta,
        chunk_p_timestamp,
    )?;
    events = accepted;
    // A previous attempt may have published the schema in memory and then
    // failed to stage it. Re-stage the accepted schema before replay.
    finish_schema_commit(&mut events, committed || attempt.retrying, || {
        if !stream.get_static_schema_flag() {
            stream.stage_schema_file(stream.get_schema().as_ref().clone())?;
        }
        Ok(())
    })?;
    stage_chunk_events(events, |event| {
        event.process_without_field_limit_on_stream(&stream)
    })?;

    Ok(())
}

/// Stages every event group produced from a chunk.
///
/// Transient errors (e.g. `ArrowError::IoError` on ENOSPC/EIO, retired-writer
/// `ArrowError::IpcError`, object-storage/I/O failures) abort the chunk
/// immediately so the partition worker commits ZERO offsets and retries in
/// place. Deterministic permanent errors skip only the offending event group so
/// healthy groups in the same chunk are not dropped.
fn stage_chunk_events<F>(events: Vec<RecordEvent<'_>>, mut stage: F) -> anyhow::Result<()>
where
    F: FnMut(Event) -> Result<(), EventError>,
{
    for record_event in events {
        let records = record_event.records;
        if let Err(err) = stage(record_event.event) {
            let any_err = anyhow::Error::from(err);
            if is_permanent_kafka_chunk_error(&any_err) {
                if let Some(first) = records.first() {
                    let _span = record_span(first).entered();
                    error!(
                        error = %any_err,
                        records = records.len(),
                        "Skipping Kafka event group after permanent validation/schema error"
                    );
                }
                continue;
            }
            return Err(any_err);
        }
    }
    Ok(())
}

struct RecordEvent<'a> {
    event: Event,
    // Source records represented by `event` in input order.
    records: Vec<&'a ConsumerRecord>,
}

fn record_span(record: &ConsumerRecord) -> tracing::Span {
    tracing::warn_span!(
        "kafka_record",
        topic = %record.topic,
        partition = record.partition,
        offset = record.offset,
        tenant = record.tenant_id.as_deref(),
    )
}

/// Checks only this record's fields, buffering changes until every field is
/// compatible. Rejection never mutates the accumulator, even if a new field
/// precedes the conflicting field. Work is proportional to the record's schema,
/// rather than to all fields accumulated from preceding records.
fn merge_record_schema(
    accumulated: &mut HashMap<String, Arc<Field>>,
    schema: &Schema,
    is_first_event: bool,
) -> Result<bool, ArrowError> {
    let mut updates = Vec::new();
    for field in schema.fields() {
        match accumulated.get(field.name()) {
            Some(current) if is_first_event && current != field => {
                let mut merged = current.as_ref().clone();
                merged.try_merge(field)?;
                updates.push(Arc::new(merged));
            }
            None => updates.push(field.clone()),
            _ => {}
        }
    }
    let changed = is_first_event || !updates.is_empty();
    for field in updates {
        accumulated.insert(field.name().clone(), field);
    }
    Ok(changed)
}

struct CommitOutcome<'a> {
    accepted: Vec<RecordEvent<'a>>,
    conflicted_groups: Vec<Vec<&'a ConsumerRecord>>,
    committed: bool,
}

/// Selects compatible records in source order under one metadata lock. Clone
/// the stored index once and publish the accepted union once, including when
/// some records conflict. Static schemas retain their existing no-growth rule.
///
/// Multi-record events that hit a `SchemaError` (for example after a concurrent
/// worker committed a conflicting column type) are returned in
/// `conflicted_groups` so the caller can split and re-commit them per record
/// outside the metadata write lock without dropping healthy neighbor rows.
fn commit_compatible_events<'a>(
    metadata: &RwLock<LogStreamMetadata>,
    events: Vec<RecordEvent<'a>>,
) -> Result<CommitOutcome<'a>, EventError> {
    let mut metadata = metadata.write().expect(LOCK_EXPECT);
    if metadata.static_schema_flag {
        return Ok(CommitOutcome {
            accepted: events,
            conflicted_groups: Vec::new(),
            committed: false,
        });
    }
    let mut accumulated = metadata.schema.clone();
    let mut accepted = Vec::with_capacity(events.len());
    let mut conflicted_groups = Vec::new();
    let mut committed = false;
    for event in events {
        match merge_record_schema(
            &mut accumulated,
            &event.event.rb.schema(),
            event.event.is_first_event,
        ) {
            Ok(changed) => {
                committed |= changed;
                accepted.push(event);
            }
            Err(err @ ArrowError::SchemaError(_)) => {
                if event.records.len() > 1 {
                    conflicted_groups.push(event.records);
                } else if let Some(record) = event.records.first() {
                    let _span = record_span(record).entered();
                    warn!(error = %err, "Skipping Kafka record with conflicting schema");
                }
            }
            Err(err) => return Err(StagingError::from(err).into()),
        }
    }
    if committed {
        *metadata.schema_mut() = accumulated;
    }
    Ok(CommitOutcome {
        accepted,
        conflicted_groups,
        committed,
    })
}

/// Commits schemas for `events`, splitting any multi-record batch that hit a
/// concurrent schema conflict into per-record events outside the metadata lock
/// so only the offending record(s) are skipped.
fn commit_events_with_split<'a>(
    metadata: &RwLock<LogStreamMetadata>,
    events: Vec<RecordEvent<'a>>,
    stream_name: &str,
    tenant_id: &Option<String>,
    meta: &StreamMeta,
    chunk_p_timestamp: chrono::DateTime<Utc>,
) -> Result<(Vec<RecordEvent<'a>>, bool), EventError> {
    let CommitOutcome {
        mut accepted,
        conflicted_groups,
        mut committed,
    } = commit_compatible_events(metadata, events)?;
    if conflicted_groups.is_empty() {
        return Ok((accepted, committed));
    }

    let p_custom_fields = kafka_custom_fields();
    let mut split_events = Vec::new();
    for group_records in conflicted_groups {
        for record in group_records {
            let Some(payload) = record.payload.as_ref() else {
                continue;
            };
            let Ok(value) = serde_json::from_slice::<Value>(payload) else {
                continue;
            };
            let input = if meta.is_partitioned() {
                value
            } else {
                Value::Array(vec![value])
            };
            if let Some(event) = build_single_record_event(
                record,
                input,
                payload.len() as u64,
                chunk_p_timestamp,
                stream_name,
                tenant_id,
                meta,
                &p_custom_fields,
            ) {
                split_events.push(event);
            }
        }
    }

    let split = commit_compatible_events(metadata, split_events)?;
    debug_assert!(split.conflicted_groups.is_empty());
    accepted.extend(split.accepted);
    committed |= split.committed;
    Ok((accepted, committed))
}

/// Normal event processing must not merge and stage these schemas again.
/// Clear the inference flag only after the chunk's schema staging succeeds.
fn finish_schema_commit(
    events: &mut [RecordEvent<'_>],
    committed: bool,
    stage: impl FnOnce() -> Result<(), StagingError>,
) -> Result<(), StagingError> {
    if committed {
        stage()?;
    }
    for event in events {
        event.event.is_first_event = false;
    }
    Ok(())
}

fn kafka_custom_fields() -> HashMap<String, String> {
    let mut p_custom_fields = HashMap::new();
    p_custom_fields.insert(USER_AGENT_KEY.to_string(), "kafka".to_string());
    p_custom_fields
}

fn extract_and_parse_time(
    json: &Value,
    time_partition: &str,
) -> anyhow::Result<chrono::NaiveDateTime> {
    let current_time = json.get(time_partition).ok_or_else(|| {
        anyhow::anyhow!("Missing field for time partition in json: {time_partition}")
    })?;
    let parsed_time: chrono::DateTime<Utc> = serde_json::from_value(current_time.clone())?;
    Ok(parsed_time.naive_utc())
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PartitionBucketKey {
    minute: i64,
    custom_partitions: Vec<(String, String)>,
}

struct PartitionGroup<'a> {
    parsed_timestamp: chrono::NaiveDateTime,
    custom_partition_values: HashMap<String, String>,
    values: Vec<Value>,
    records: Vec<&'a ConsumerRecord>,
    origin_size: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JsonScalarKind {
    Bool,
    Int,
    Float,
    Number,
    String,
}

/// Returns `true` only when all rows in a `(partition, minute)` group can be
/// encoded as one Arrow `RecordBatch` without silently triggering per-record
/// sibling field renames or hiding a conflicting row.
fn group_can_batch_safely(values: &[Value], meta: &StreamMeta) -> bool {
    if values.len() <= 1 {
        return false;
    }
    let initial_cap = values[0].as_object().map_or(0, serde_json::Map::len);
    let mut seen: FxHashMap<&str, JsonScalarKind> =
        FxHashMap::with_capacity_and_hasher(initial_cap, Default::default());
    let distinguish_num = meta.schema_version != SchemaVersion::V1;

    for value in values {
        let Some(object) = value.as_object() else {
            return false;
        };
        for (key, field_val) in object {
            if key == DEFAULT_TIMESTAMP_KEY || key.starts_with('@') {
                return false;
            }
            let kind = match field_val {
                Value::Null => continue,
                Value::Bool(_) => JsonScalarKind::Bool,
                Value::Number(num) => {
                    if distinguish_num {
                        if num.is_f64() {
                            JsonScalarKind::Float
                        } else {
                            JsonScalarKind::Int
                        }
                    } else {
                        JsonScalarKind::Number
                    }
                }
                Value::String(_) => JsonScalarKind::String,
                Value::Array(_) | Value::Object(_) => return false,
            };
            match seen.entry(key.as_str()) {
                std::collections::hash_map::Entry::Occupied(entry) => {
                    if *entry.get() != kind {
                        return false;
                    }
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(kind);
                }
            }
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn build_grouped_partition_event(
    values: Vec<Value>,
    parsed_timestamp: chrono::NaiveDateTime,
    custom_partition_values: HashMap<String, String>,
    origin_size: u64,
    chunk_p_timestamp: chrono::DateTime<Utc>,
    stream_name: &str,
    tenant_id: &Option<String>,
    meta: &StreamMeta,
    p_custom_fields: &HashMap<String, String>,
) -> anyhow::Result<Event> {
    let (rb, is_first_event) = json::Event::new(Value::Array(values), chunk_p_timestamp)
        .into_recordbatch(
            &meta.schema,
            meta.static_schema_flag,
            meta.time_partition.as_ref(),
            meta.schema_version,
            p_custom_fields,
            meta.infer_timestamp,
        )?;
    crate::utils::arrow::count_custom_fields_not_applied(
        &rb,
        p_custom_fields,
        stream_name,
        tenant_id,
    );
    Ok(Event {
        rb,
        stream_name: stream_name.to_owned(),
        origin_format: "json",
        origin_size,
        is_first_event,
        parsed_timestamp,
        time_partition: None,
        custom_partition_values,
        stream_type: StreamType::UserDefined,
        telemetry_type: TelemetryType::Logs,
        tenant_id: tenant_id.to_owned(),
    })
}

#[allow(clippy::too_many_arguments)]
fn build_single_record_event<'a>(
    record: &'a ConsumerRecord,
    value: Value,
    origin_size: u64,
    chunk_p_timestamp: chrono::DateTime<Utc>,
    stream_name: &str,
    tenant_id: &Option<String>,
    meta: &StreamMeta,
    p_custom_fields: &HashMap<String, String>,
) -> Option<RecordEvent<'a>> {
    match json::Event::new(value, chunk_p_timestamp).into_event(
        stream_name.to_owned(),
        origin_size,
        &meta.schema,
        meta.static_schema_flag,
        meta.custom_partition.as_ref(),
        meta.time_partition.as_ref(),
        meta.schema_version,
        StreamType::UserDefined,
        p_custom_fields,
        TelemetryType::Logs,
        tenant_id,
        meta.infer_timestamp,
    ) {
        Ok(event) => Some(RecordEvent {
            event,
            records: vec![record],
        }),
        Err(err) => {
            let _span = record_span(record).entered();
            warn!(error = %err, "Skipping Kafka record that failed event conversion");
            None
        }
    }
}

/// Builds events without accessing stream state, grouping partitioned records
/// by `(custom_partitions, UTC minute)` into multi-row Arrow batches while
/// preserving per-record validation, warning identity, and schema conflict
/// isolation.
#[cfg(test)]
fn build_events<'a>(
    records: &'a [ConsumerRecord],
    stream_name: &str,
    tenant_id: &Option<String>,
    meta: &StreamMeta,
) -> Vec<RecordEvent<'a>> {
    build_events_at(records, stream_name, tenant_id, meta, Utc::now())
}

fn build_events_at<'a>(
    records: &'a [ConsumerRecord],
    stream_name: &str,
    tenant_id: &Option<String>,
    meta: &StreamMeta,
    chunk_p_timestamp: chrono::DateTime<Utc>,
) -> Vec<RecordEvent<'a>> {
    let p_custom_fields = kafka_custom_fields();
    let custom_partition_fields: Vec<&str> = meta
        .custom_partition
        .as_deref()
        .map(|s| s.split(',').collect())
        .unwrap_or_default();

    let mut events = Vec::new();
    let mut groups: IndexMap<PartitionBucketKey, PartitionGroup<'a>> = IndexMap::new();
    let mut json_vec = Vec::with_capacity(if meta.is_partitioned() {
        0
    } else {
        records.len()
    });
    let mut non_partitioned_records = Vec::with_capacity(if meta.is_partitioned() {
        0
    } else {
        records.len()
    });
    let mut total_payload_size = 0u64;

    for record in records {
        let _span = record_span(record).entered();
        let Some(payload) = record.payload.as_ref() else {
            continue;
        };
        total_payload_size += payload.len() as u64;
        let value = match serde_json::from_slice::<Value>(payload) {
            Ok(value) => value,
            Err(err) => {
                warn!(error = %err, "Skipping Kafka record with unparsable payload");
                continue;
            }
        };

        if meta.is_partitioned() {
            let Some(object) = value.as_object() else {
                warn!("Skipping Kafka record: partition fields require a JSON object");
                continue;
            };
            if let Err(err) = validate_time_partition(
                object,
                meta.time_partition.as_ref(),
                meta.time_partition_limit,
            ) {
                warn!(error = %err, "Skipping Kafka record with invalid time partition");
                continue;
            }
            if let Err(err) = validate_custom_partition(object, meta.custom_partition.as_ref()) {
                warn!(error = %err, "Skipping Kafka record with invalid custom partition");
                continue;
            }
            if object.contains_key(DEFAULT_TIMESTAMP_KEY) {
                warn!(
                    error = format!("field {DEFAULT_TIMESTAMP_KEY} is a reserved field"),
                    "Skipping Kafka record that failed event conversion"
                );
                continue;
            }
            let custom_partition_values = if meta.custom_partition.is_some() {
                match json::extract_custom_partition_values(&value, &custom_partition_fields) {
                    Ok(values) => values,
                    Err(err) => {
                        warn!(error = %err, "Skipping Kafka record with invalid custom partition");
                        continue;
                    }
                }
            } else {
                HashMap::new()
            };
            let parsed_timestamp = if let Some(tp) = meta.time_partition.as_deref() {
                match extract_and_parse_time(&value, tp) {
                    Ok(ts) => ts,
                    Err(err) => {
                        warn!(error = %err, "Skipping Kafka record with invalid time partition");
                        continue;
                    }
                }
            } else {
                chunk_p_timestamp.naive_utc()
            };

            let minute = parsed_timestamp.and_utc().timestamp().div_euclid(60);
            let mut custom_partitions: Vec<(String, String)> = custom_partition_values
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            custom_partitions.sort();
            let key = PartitionBucketKey {
                minute,
                custom_partitions,
            };

            let payload_size = payload.len() as u64;
            let group = groups.entry(key).or_insert_with(|| PartitionGroup {
                parsed_timestamp,
                custom_partition_values,
                values: Vec::new(),
                records: Vec::new(),
                origin_size: 0,
            });
            group.values.push(value);
            group.records.push(record);
            group.origin_size += payload_size;
        } else {
            json_vec.push(value);
            non_partitioned_records.push(record);
        }
    }

    if meta.is_partitioned() {
        for (_, group) in groups {
            if group_can_batch_safely(&group.values, meta) {
                match build_grouped_partition_event(
                    group.values,
                    group.parsed_timestamp,
                    group.custom_partition_values,
                    group.origin_size,
                    chunk_p_timestamp,
                    stream_name,
                    tenant_id,
                    meta,
                    &p_custom_fields,
                ) {
                    Ok(event) => events.push(RecordEvent {
                        event,
                        records: group.records,
                    }),
                    Err(_) => {
                        // Reparse on the rare group-conversion error path to avoid
                        // cloning values on the normal batched path.
                        for record in group.records {
                            let Some(payload) = record.payload.as_ref() else {
                                continue;
                            };
                            let Ok(value) = serde_json::from_slice::<Value>(payload) else {
                                continue;
                            };
                            if let Some(event) = build_single_record_event(
                                record,
                                value,
                                payload.len() as u64,
                                chunk_p_timestamp,
                                stream_name,
                                tenant_id,
                                meta,
                                &p_custom_fields,
                            ) {
                                events.push(event);
                            }
                        }
                    }
                }
            } else {
                for (value, record) in group.values.into_iter().zip(group.records) {
                    let origin_size = record.payload.as_ref().map_or(0, Vec::len) as u64;
                    if let Some(event) = build_single_record_event(
                        record,
                        value,
                        origin_size,
                        chunk_p_timestamp,
                        stream_name,
                        tenant_id,
                        meta,
                        &p_custom_fields,
                    ) {
                        events.push(event);
                    }
                }
            }
        }
        return events;
    }

    // Empty chunks (including chunks with only invalid payloads) are a no-op;
    // Arrow's decoder expects at least one record.
    if !json_vec.is_empty() {
        match json::Event::new(Value::Array(json_vec), chunk_p_timestamp).into_event(
            stream_name.to_owned(),
            total_payload_size,
            &meta.schema,
            meta.static_schema_flag,
            meta.custom_partition.as_ref(),
            meta.time_partition.as_ref(),
            meta.schema_version,
            StreamType::UserDefined,
            &p_custom_fields,
            TelemetryType::Logs,
            tenant_id,
            meta.infer_timestamp,
        ) {
            Ok(event) => events.push(RecordEvent {
                event,
                records: non_partitioned_records,
            }),
            Err(_) => {
                // Isolate permanently malformed input before retryable staging.
                // Reparse on this error path to avoid cloning the normal batch.
                for record in records {
                    let Some(payload) = &record.payload else {
                        continue;
                    };
                    let Ok(value) = serde_json::from_slice(payload) else {
                        continue;
                    };
                    if let Some(event) = build_single_record_event(
                        record,
                        Value::Array(vec![value]),
                        payload.len() as u64,
                        chunk_p_timestamp,
                        stream_name,
                        tenant_id,
                        meta,
                        &p_custom_fields,
                    ) {
                        events.push(event);
                    }
                }
            }
        }
    }

    events
}

#[async_trait]
impl Processor<BatchAttempt, ()> for ParseableSinkProcessor {
    async fn process(&self, attempt: BatchAttempt) -> anyhow::Result<()> {
        let records = attempt.records();
        let len = records.len();
        debug!("Processing {len} records");

        // Offset-only markers and tombstones need no stream or metadata access.
        if !chunk_needs_stream(records) {
            return Ok(());
        }

        let stream_name = records.first().map(|r| r.topic.clone()).unwrap_or_default();
        let tenant_id = records.first().and_then(|r| r.tenant_id.clone());

        let meta = self.prepare_stream(&stream_name, &tenant_id).await?;

        let (tx, rx) = tokio::sync::oneshot::channel();
        crate::utils::cpu_pool::spawn_ingest(move || {
            let res = build_and_process_event(attempt, stream_name, tenant_id, meta);
            let _ = tx.send(res);
        });
        rx.await??;

        debug!("Processed {len} records");
        Ok(())
    }
}

#[derive(Clone)]
pub struct StreamWorker<P>
where
    P: Processor<BatchAttempt, ()>,
{
    processor: Arc<P>,
    consumer: Arc<StreamConsumer>,
    buffer_config: BufferConfig,
    shutdown: Shutdown,
}

impl<P> StreamWorker<P>
where
    P: Processor<BatchAttempt, ()> + Send + Sync + 'static,
{
    pub fn new(processor: Arc<P>, consumer: Arc<StreamConsumer>, shutdown: Shutdown) -> Self {
        let buffer_config = consumer
            .context()
            .config()
            .consumer()
            .expect("Consumer config is missing")
            .buffer_config();

        Self {
            processor,
            consumer,
            buffer_config,
            shutdown,
        }
    }

    pub async fn process_partition(
        &self,
        tp: TopicPartition,
        record_stream: UnboundedReceiverStream<QueuedRecord>,
    ) -> anyhow::Result<()> {
        let chunked_stream = partition_chunks(record_stream, &self.buffer_config);
        process_partition_chunks(
            self.processor.as_ref(),
            tp,
            &self.shutdown,
            chunked_stream,
            |tpl| {
                // Synchronous commits avoid librdkafka's asynchronous commit race.
                if let Err(e) = self.consumer.commit(tpl, CommitMode::Sync) {
                    error!(error = %e, "Failed to commit offsets for {:?}", tpl);
                } else {
                    debug!("Committed offsets for {:?}", tpl);
                }
            },
        )
        .await?;

        self.processor.post_stream().await?;

        Ok(())
    }
}

/// Eight chunks allow useful processing overlap while bounding memory and CPU
/// work per partition. Ordered buffering holds commits behind earlier chunks.
const MAX_IN_FLIGHT_CHUNKS_PER_PARTITION: usize = 8;

fn chunk_needs_stream(records: &[ConsumerRecord]) -> bool {
    records.iter().any(|record| record.payload.is_some())
}

/// Flush by bytes as well as count and time. Otherwise a worker holding the
/// partition's permits could wait the full batch timeout for the next record.
fn partition_chunks(
    receiver: UnboundedReceiverStream<QueuedRecord>,
    config: &BufferConfig,
) -> impl futures_util::Stream<Item = PartitionBatch> {
    let max_records = config.buffer_size;
    let timeout = config.buffer_timeout;
    futures_util::stream::unfold(receiver, move |mut receiver| async move {
        let first = receiver.next().await?;
        let deadline = tokio::time::Instant::now() + timeout;
        let mut records = vec![first.record];
        let mut bytes = first.permit;
        while records.len() < max_records && bytes.bytes() < PARTITION_BYTES / 4 {
            let Ok(Some(next)) = tokio::time::timeout_at(deadline, receiver.next()).await else {
                break;
            };
            records.push(next.record);
            bytes.merge(next.permit);
        }
        Some((
            PartitionBatch {
                records,
                _bytes: bytes,
            },
            receiver,
        ))
    })
}

/// Arrow errors that can occur only because multiple callers' batches were
/// combined into one larger push (and may succeed when retried separately).
fn is_batch_size_dependent_arrow_error(err: &ArrowError) -> bool {
    matches!(
        err,
        ArrowError::ArithmeticOverflow(_)
            | ArrowError::DictionaryKeyOverflowError
            | ArrowError::RunEndIndexOverflowError
            | ArrowError::OffsetOverflowError(_)
    )
}

/// Returns `true` only for deterministic Arrow data/schema/format errors that
/// can never succeed on retry. I/O (`ENOSPC`/`EIO`), IPC (retired writer
/// rotation), memory, and external errors are transient and must retry without
/// advancing offsets.
fn is_permanent_arrow_error(err: &ArrowError) -> bool {
    matches!(
        err,
        ArrowError::SchemaError(_)
            | ArrowError::InvalidArgumentError(_)
            | ArrowError::CastError(_)
            | ArrowError::ParseError(_)
            | ArrowError::JsonError(_)
            | ArrowError::CsvError(_)
            | ArrowError::AvroError(_)
            | ArrowError::DivideByZero
            | ArrowError::ArithmeticOverflow(_)
            | ArrowError::DictionaryKeyOverflowError
            | ArrowError::RunEndIndexOverflowError
            | ArrowError::OffsetOverflowError(_)
    )
}

/// Unwraps any `StagingError::CombinedPush` wrappers and classifies whether the
/// underlying staging failure is permanently unretryable. When the error came
/// from a combined push, batch-size-dependent overflow errors remain retryable
/// because the chunk may succeed when retried on its own.
fn is_permanent_staging_error(mut err: &StagingError) -> bool {
    let mut was_combined = false;
    while let StagingError::CombinedPush(inner) = err {
        was_combined = true;
        err = inner.as_ref();
    }
    match err {
        StagingError::Arrow(arrow_err) => {
            is_permanent_arrow_error(arrow_err)
                && !(was_combined && is_batch_size_dependent_arrow_error(arrow_err))
        }
        _ => false,
    }
}

/// Distinguishes permanent payload/schema/limit rejections (which would never
/// succeed on retry and would wedge the shared consumer poll loop) from
/// transient storage, metastore, or I/O failures.
fn is_permanent_kafka_chunk_error(err: &anyhow::Error) -> bool {
    if let Some(event_err) = err.downcast_ref::<EventError>() {
        return match event_err {
            EventError::FieldsCountLimitExceeded(..) => true,
            EventError::Staging(staging_err) => is_permanent_staging_error(staging_err),
            _ => false,
        };
    }
    if let Some(staging_err) = err.downcast_ref::<StagingError>() {
        return is_permanent_staging_error(staging_err);
    }
    if let Some(metastore_err) = err.downcast_ref::<crate::metastore::MetastoreError>() {
        return matches!(
            metastore_err,
            crate::metastore::MetastoreError::Error { status_code, .. }
                if status_code.is_client_error()
        );
    }
    false
}

/// Process chunks concurrently, yielding commit offsets in partition input order.
async fn process_partition_chunks<P, S>(
    processor: &P,
    tp: TopicPartition,
    shutdown: &Shutdown,
    chunks: S,
    mut commit: impl FnMut(&rdkafka::TopicPartitionList),
) -> anyhow::Result<()>
where
    P: Processor<BatchAttempt, ()>,
    S: futures_util::Stream<Item = PartitionBatch>,
{
    let completed = chunks.map(|batch| {
        let tp = &tp;
        async move {
            let Some(last) = batch.records.iter().max_by_key(|r| r.offset) else {
                return Ok::<_, anyhow::Error>(None);
            };
            let tpl = last.offset_to_commit()?;
            let mut attempt = BatchAttempt { batch: Arc::new(batch), retrying: false };
            let mut delay = Duration::from_secs(1);
            while let Err(err) = processor.process(attempt.clone()).await {
                if is_permanent_kafka_chunk_error(&err) {
                    error!(?tp, offsets = ?tpl, %err, "Skipping Kafka chunk after permanent validation/schema error");
                    break;
                }
                attempt.retrying = true;
                warn!(?tp, offsets = ?tpl, %err, ?delay, "Kafka staging failed; retrying chunk before committing");
                tokio::select! {
                    _ = shutdown.recv() => return Err(err),
                    _ = tokio::time::sleep(delay) => {}
                }
                delay = (delay * 2).min(Duration::from_secs(30));
            }
            Ok(Some(tpl))
        }
    }).buffered(MAX_IN_FLIGHT_CHUNKS_PER_PARTITION);
    futures_util::pin_mut!(completed);
    while let Some(result) = completed.next().await {
        if let Some(tpl) = result? {
            commit(&tpl);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Array;
    use arrow_schema::DataType;

    // Keep first-use tracing callsite registration in these tests from racing
    // the scoped subscriber used to assert warning fields.
    static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn stream_meta(custom_partition: Option<&str>) -> StreamMeta {
        StreamMeta {
            schema: HashMap::new(),
            time_partition: None,
            time_partition_limit: None,
            custom_partition: custom_partition.map(str::to_owned),
            static_schema_flag: false,
            schema_version: SchemaVersion::V1,
            infer_timestamp: false,
        }
    }

    fn record(payload: &str) -> ConsumerRecord {
        ConsumerRecord::new(
            Some(payload.as_bytes().to_vec()),
            None,
            "test".to_owned(),
            0,
            0,
            None,
            None,
        )
    }

    #[test]
    fn committed_chunk_stages_once_and_clears_inference_flags() {
        let _guard = TEST_LOCK.lock().unwrap();
        let records = vec![
            record(r#"{"region":"south","n":3,"x":1}"#),
            record(r#"{"region":"south","n":4,"y":"text"}"#),
        ];
        let meta = stream_meta(Some("region"));
        let metadata = RwLock::new(LogStreamMetadata {
            schema: meta.schema.clone(),
            ..Default::default()
        });
        let events = build_events(&records, "test", &None, &meta);

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event.rb.num_rows(), 2);
        assert_eq!(events[0].records.len(), 2);
        assert!(events.iter().all(|event| event.event.is_first_event));
        let CommitOutcome {
            accepted: mut events,
            conflicted_groups: conflicts,
            committed,
        } = commit_compatible_events(&metadata, events).unwrap();
        assert!(conflicts.is_empty());
        let mut stages = 0;
        finish_schema_commit(&mut events, committed, || {
            stages += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(stages, 1);
        assert!(events.iter().all(|event| !event.event.is_first_event));
        let stored = metadata.read().unwrap();
        assert_eq!(stored.schema["x"].data_type(), &DataType::Float64);
        assert_eq!(stored.schema["y"].data_type(), &DataType::Utf8);
        for event in &events {
            for field in event.event.rb.schema().fields() {
                assert_eq!(stored.schema.get(field.name()), Some(field));
            }
        }
    }

    #[test]
    fn staging_failure_leaves_inference_flags_set() {
        let _guard = TEST_LOCK.lock().unwrap();
        let records = vec![record(r#"{"region":"west","n":1}"#)];
        let mut events = build_events(&records, "test", &None, &stream_meta(Some("region")));
        let result = finish_schema_commit(&mut events, true, || {
            Err(ArrowError::SchemaError("staging failed".to_owned()).into())
        });
        assert!(result.is_err());
        assert!(events[0].event.is_first_event);
    }

    #[test]
    fn record_schema_conflict_does_not_apply_partial_field_updates() {
        let mut accumulated = HashMap::from([
            (
                "x".to_owned(),
                Arc::new(Field::new("x", DataType::Float64, false)),
            ),
            (
                "nullable".to_owned(),
                Arc::new(Field::new("nullable", DataType::Boolean, false)),
            ),
        ]);
        let before = accumulated.clone();
        let schema = Schema::new(vec![
            Field::new("new_field", DataType::Boolean, true),
            Field::new("nullable", DataType::Boolean, true),
            Field::new("x", DataType::Utf8, true),
        ]);
        assert!(merge_record_schema(&mut accumulated, &schema, true).is_err());
        assert_eq!(accumulated, before);
    }

    #[test]
    fn many_records_accumulate_distinct_fields_including_after_conflicts() {
        let _guard = TEST_LOCK.lock().unwrap();
        for conflict in [false, true] {
            let records: Vec<_> = (0..1_000)
                .map(|i| {
                    let value = if conflict && i % 10 == 1 {
                        "\"bad\""
                    } else {
                        "1"
                    };
                    record(&format!(
                        r#"{{"region":"west","x":{value},"field_{i}":{i}}}"#
                    ))
                })
                .collect();
            let events = build_events(&records, "test", &None, &stream_meta(Some("region")));
            let base_fields = events[0]
                .event
                .rb
                .schema()
                .fields()
                .iter()
                .filter(|field| !field.name().starts_with("field_"))
                .count();
            let metadata = RwLock::new(LogStreamMetadata::default());
            let CommitOutcome {
                accepted,
                conflicted_groups: conflicts,
                committed,
            } = commit_compatible_events(&metadata, events).unwrap();
            assert!(conflicts.is_empty());
            let expected = if conflict { 900 } else { 1_000 };
            assert!(committed);
            if !conflict {
                assert_eq!(accepted.len(), 1);
            }
            let total_rows: usize = accepted.iter().map(|e| e.event.rb.num_rows()).sum();
            assert_eq!(total_rows, expected);
            let stored = metadata.read().unwrap();
            assert_eq!(stored.schema.len(), base_fields + expected);
            assert_eq!(stored.schema["x"].data_type(), &DataType::Float64);
            for i in 0..1_000 {
                assert_eq!(
                    stored.schema.contains_key(&format!("field_{i}")),
                    !conflict || i % 10 != 1
                );
            }
        }
    }

    #[test]
    fn static_schema_chunk_keeps_metadata_and_does_not_stage() {
        let _guard = TEST_LOCK.lock().unwrap();
        let records = vec![record(r#"{"region":"west","new_field":1}"#)];
        let events = build_events(&records, "test", &None, &stream_meta(Some("region")));
        let metadata = RwLock::new(LogStreamMetadata {
            static_schema_flag: true,
            ..Default::default()
        });
        let CommitOutcome {
            mut accepted,
            conflicted_groups: conflicts,
            committed,
        } = commit_compatible_events(&metadata, events).unwrap();
        assert!(conflicts.is_empty());
        finish_schema_commit(&mut accepted, committed, || panic!("static schema staged")).unwrap();
        assert_eq!(accepted.len(), 1);
        assert!(!accepted[0].event.is_first_event);
        assert!(metadata.read().unwrap().schema.is_empty());
    }

    #[test]
    fn conflicting_record_keeps_compatible_records_and_only_their_fields() {
        let _guard = TEST_LOCK.lock().unwrap();
        let records = vec![
            record(r#"{"region":"west","n":1,"x":1}"#),
            record(r#"{"region":"east","n":2,"x":"text","rejected_field":true}"#),
            record(r#"{"region":"north","n":3,"x":2,"accepted_field":true}"#),
        ];
        let meta = stream_meta(Some("region"));
        let metadata = RwLock::new(LogStreamMetadata::default());
        let events = build_events(&records, "test", &None, &meta);
        let CommitOutcome {
            accepted,
            conflicted_groups: conflicts,
            committed,
        } = commit_compatible_events(&metadata, events).unwrap();

        assert!(conflicts.is_empty());
        assert!(committed);
        assert_eq!(accepted.len(), 2);
        assert!(std::ptr::eq(accepted[0].records[0], &records[0]));
        assert!(std::ptr::eq(accepted[1].records[0], &records[2]));
        let stored = metadata.read().unwrap();
        assert_eq!(stored.schema["x"].data_type(), &DataType::Float64);
        assert_eq!(
            stored.schema["accepted_field"].data_type(),
            &DataType::Boolean
        );
        assert!(!stored.schema.contains_key("rejected_field"));
        for accepted in &accepted {
            for field in accepted.event.rb.schema().fields() {
                assert_eq!(stored.schema.get(field.name()), Some(field));
            }
        }
    }

    #[test]
    fn all_conflicting_records_leave_metadata_unchanged() {
        let _guard = TEST_LOCK.lock().unwrap();
        let records = vec![
            record(r#"{"region":"west","x":"bad","rejected_a":1}"#),
            record(r#"{"region":"east","x":true,"rejected_b":2}"#),
        ];
        // A schema snapshot may become stale before commit (another worker can
        // establish x's type); both events build but neither may commit.
        let meta = stream_meta(Some("region"));
        let metadata = RwLock::new(LogStreamMetadata {
            schema: HashMap::from([(
                "x".to_owned(),
                Arc::new(Field::new("x", DataType::Float64, true)),
            )]),
            ..Default::default()
        });
        let before = metadata.read().unwrap().schema.clone();
        let events = build_events(&records, "test", &None, &meta);
        assert_eq!(events.len(), 2);
        let CommitOutcome {
            accepted,
            conflicted_groups: conflicts,
            committed,
        } = commit_compatible_events(&metadata, events).unwrap();

        assert!(conflicts.is_empty());
        assert!(accepted.is_empty());
        assert!(!committed);
        assert_eq!(metadata.read().unwrap().schema, before);
    }

    #[test]
    fn skip_warnings_include_source_identity_and_tenant() {
        let _guard = TEST_LOCK.lock().unwrap();
        let mut records = vec![
            record("not json"),
            record(r#"[{"region":"west"}]"#),
            record(r#"{"n":1}"#),
            record(r#"{"region":"west","p_timestamp":"reserved"}"#),
            record(r#"{"region":"west","x":1}"#),
            record(r#"{"region":"east","x":"text"}"#),
            record("null"),
            record(""),
        ];
        records.last_mut().unwrap().payload = None;
        for (offset, record) in records.iter_mut().enumerate() {
            record.partition = 7;
            record.offset = offset as i64 + 100;
            record.tenant_id = Some("test-tenant".to_owned());
        }
        let mut time_records = vec![
            record(r#"{"region":"missing"}"#),
            record(r#"{"ts":"invalid"}"#),
            record(r#"{"ts":123}"#),
            timed_record(Utc::now() - chrono::Duration::days(2), "old"),
            record("[]"),
        ];
        for (offset, record) in time_records.iter_mut().enumerate() {
            record.partition = 7;
            record.offset = offset as i64 + 200;
            record.tenant_id = Some("test-tenant".to_owned());
        }
        #[derive(Clone)]
        struct LogWriter(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for LogWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let output = Arc::new(std::sync::Mutex::new(Vec::new()));
        let writer = LogWriter(output.clone());
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || writer.clone())
            .finish();
        let check = || {
            let meta = stream_meta(Some("region"));
            let events = build_events(&records, "test", &None, &meta);
            let metadata = RwLock::new(LogStreamMetadata::default());
            let CommitOutcome {
                accepted,
                conflicted_groups: conflicts,
                ..
            } = commit_compatible_events(&metadata, events).unwrap();
            assert!(conflicts.is_empty());
            assert_eq!(accepted.len(), 1);
            let _time_state = crate::utils::json::flatten::time_partition_test_state(1);
            let events = build_events(
                &time_records,
                "test",
                &None,
                &time_stream_meta(None, Some(1)),
            );
            assert!(events.is_empty());
        };
        tracing::subscriber::with_default(subscriber, check);
        let output = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        let warnings: Vec<_> = output.lines().collect();
        assert_eq!(warnings.len(), 11, "{output}");
        // Offset markers and tombstones are intentionally silent.
        assert!(!output.contains("offset=107"), "{output}");
        assert!(!output.contains("without a payload"), "{output}");
        for (warning, offset) in warnings
            .iter()
            .zip([100, 101, 102, 103, 106, 105, 200, 201, 202, 203, 204])
        {
            for field in [
                "topic=test".to_owned(),
                "partition=7".to_owned(),
                format!("offset={offset}"),
                "tenant=\"test-tenant\"".to_owned(),
                "Skipping Kafka record".to_owned(),
            ] {
                assert!(warning.contains(&field), "missing {field} in {warning}");
            }
        }
        assert!(output.contains("conflicting schema"), "{output}");
        assert!(output.contains("invalid time partition"), "{output}");
        assert!(output.contains("more than 1 days old"), "{output}");
    }

    #[test]
    fn custom_partition_builds_one_event_per_valid_record() {
        let _guard = TEST_LOCK.lock().unwrap();
        let records = vec![
            record(r#" {"region": "west", "status": 200} "#),
            record(r#"{"message": "missing region", "status": 200}"#),
            record("not json"),
            record(r#"{"region": "east", "status": 500}"#),
        ];
        let tenant_id = Some("tenant".to_owned());
        let events = build_events(
            &records,
            "test",
            &tenant_id,
            &stream_meta(Some(" region , status ")),
        );

        assert_eq!(events.len(), 2);
        for (event, record_index, region, status) in [
            (&events[0], 0, "west", "200"),
            (&events[1], 3, "east", "500"),
        ] {
            assert_eq!(
                event.event.custom_partition_values,
                HashMap::from([
                    ("region".to_owned(), region.to_owned()),
                    ("status".to_owned(), status.to_owned()),
                ])
            );
            assert!(std::ptr::eq(event.records[0], &records[record_index]));
            assert_eq!(event.event.rb.num_rows(), 1);
            assert_eq!(
                event.event.origin_size,
                records[record_index].payload.as_ref().unwrap().len() as u64
            );
            assert_eq!(event.event.stream_name, "test");
            assert_eq!(event.event.tenant_id, tenant_id);
        }
    }

    #[test]
    fn custom_partition_skips_records_that_fail_conversion() {
        let _guard = TEST_LOCK.lock().unwrap();
        // `p_timestamp` is reserved, so converting that record fails; the
        // valid records around it must still become events.
        let records = vec![
            record(r#"{"region": "west", "n": 1}"#),
            record(r#"{"region": "east", "p_timestamp": "reserved"}"#),
            record(r#"{"region": "north", "n": 2}"#),
        ];
        let events = build_events(&records, "test", &None, &stream_meta(Some("region")));

        let regions: Vec<_> = events
            .iter()
            .map(|event| event.event.custom_partition_values["region"].as_str())
            .collect();
        assert_eq!(regions, ["west", "north"]);
        for event in &events {
            assert_eq!(event.event.rb.num_rows(), 1);
            assert!(event.event.rb.schema().field_with_name("n").is_ok());
        }
    }

    #[test]
    fn custom_partition_skips_invalid_values_and_non_objects() {
        let _guard = TEST_LOCK.lock().unwrap();
        let records = vec![
            record(r#"{"region": null}"#),
            record(r#"{"region": ""}"#),
            record(r#"{"region": {}}"#),
            record(r#"{"region": []}"#),
            record(r#"{"region": "us.west"}"#),
            record(r#"{"region": 1.5}"#),
            record(r#"[{"region": "west"}]"#),
            record("null"),
            record("42"),
            record(r#""west""#),
            record(r#"{"region": false}"#),
        ];
        let events = build_events(&records, "test", &None, &stream_meta(Some("region")));

        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].event.custom_partition_values,
            HashMap::from([("region".to_owned(), "false".to_owned())])
        );
    }

    fn time_stream_meta(custom_partition: Option<&str>, limit: Option<u32>) -> StreamMeta {
        StreamMeta {
            time_partition: Some("ts".to_owned()),
            time_partition_limit: limit.and_then(NonZeroU32::new),
            ..stream_meta(custom_partition)
        }
    }

    fn timed_record(timestamp: chrono::DateTime<Utc>, region: &str) -> ConsumerRecord {
        record(&serde_json::json!({"ts": timestamp.to_rfc3339(), "region": region}).to_string())
    }

    #[test]
    fn time_partition_builds_events_with_each_records_timestamp() {
        let _guard = TEST_LOCK.lock().unwrap();
        let _time_state = crate::utils::json::flatten::time_partition_test_state(1);
        let first = Utc::now();
        let second = first + chrono::Duration::minutes(1);
        let records = [timed_record(first, "west"), timed_record(second, "east")];
        let meta = time_stream_meta(None, Some(1));
        // A single-record chunk must also avoid the batch-array path.
        for chunk in [&records[..1], &records[..]] {
            let events = build_events(chunk, "test", &None, &meta);
            assert_eq!(events.len(), chunk.len());
            for (index, event) in events.iter().enumerate() {
                assert_eq!(
                    event.event.parsed_timestamp,
                    [first, second][index].naive_utc()
                );
                assert_eq!(event.event.rb.num_rows(), 1);
                assert!(event.event.custom_partition_values.is_empty());
                assert!(std::ptr::eq(event.records[0], &records[index]));
                assert_eq!(
                    event.event.origin_size,
                    records[index].payload.as_ref().unwrap().len() as u64
                );
            }
        }
    }

    #[test]
    fn time_partition_skips_missing_invalid_fields_and_non_objects() {
        let _guard = TEST_LOCK.lock().unwrap();
        let _time_state = crate::utils::json::flatten::time_partition_test_state(1);
        let now = Utc::now();
        let records = vec![
            timed_record(now, "west"),
            record(r#"{"region":"missing"}"#),
            record(r#"{"ts":"invalid"}"#),
            record(r#"{"ts":123}"#),
            record(r#"{"ts":null}"#),
            record(r#"{"ts":{}}"#),
            record(r#"{"ts":[]}"#),
            record("[]"),
            record("null"),
            timed_record(now, "east"),
        ];
        let events = build_events(&records, "test", &None, &time_stream_meta(None, Some(1)));
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event.rb.num_rows(), 2);
        assert_eq!(events[0].records.len(), 2);
        assert!(std::ptr::eq(events[0].records[0], &records[0]));
        assert!(std::ptr::eq(events[0].records[1], &records[9]));
    }

    #[test]
    fn time_partition_enforces_configured_and_default_initial_limits() {
        let _guard = TEST_LOCK.lock().unwrap();
        let now = Utc::now();
        for (limit, old_days, accepted_hours) in [(Some(1), 2, 12), (None, 31, 48)] {
            let _time_state = crate::utils::json::flatten::time_partition_test_state(1);
            let accepted = now - chrono::Duration::hours(accepted_hours);
            let records = vec![
                timed_record(now - chrono::Duration::days(old_days), "old"),
                timed_record(accepted, "accepted"),
            ];
            let events = build_events(&records, "test", &None, &time_stream_meta(None, limit));
            assert_eq!(events.len(), 1);
            assert!(std::ptr::eq(events[0].records[0], &records[1]));
            assert_eq!(events[0].event.parsed_timestamp, accepted.naive_utc());
        }
    }

    #[test]
    fn time_partition_enforces_http_reference_relative_age() {
        let _guard = TEST_LOCK.lock().unwrap();
        let _time_state = crate::utils::json::flatten::time_partition_test_state(1);
        let now = Utc::now();
        let max_age = 1;
        let records = vec![
            timed_record(now, "reference"),
            timed_record(now - chrono::Duration::hours(max_age + 1), "old"),
            timed_record(now + chrono::Duration::minutes(1), "new"),
        ];
        let events = build_events(&records, "test", &None, &time_stream_meta(None, Some(30)));
        assert_eq!(events.len(), 2);
        assert!(std::ptr::eq(events[0].records[0], &records[0]));
        assert!(std::ptr::eq(events[1].records[0], &records[2]));
    }

    #[test]
    fn combined_partitions_keep_per_record_values_and_validate_time() {
        let _guard = TEST_LOCK.lock().unwrap();
        let _time_state = crate::utils::json::flatten::time_partition_test_state(1);
        let now = Utc::now();
        let second = now + chrono::Duration::minutes(1);
        let records = vec![
            timed_record(now - chrono::Duration::days(2), "old"),
            timed_record(now, "west"),
            record(r#"{"region":"invalid","ts":"invalid"}"#),
            record(&serde_json::json!({"ts": now.to_rfc3339()}).to_string()),
            timed_record(second, "east"),
        ];
        let meta = time_stream_meta(Some("region"), Some(1));
        let events = build_events(&records, "test", &None, &meta);
        assert_eq!(events.len(), 2);
        for (event, index, timestamp, region) in [
            (&events[0], 1, now, "west"),
            (&events[1], 4, second, "east"),
        ] {
            assert!(std::ptr::eq(event.records[0], &records[index]));
            assert_eq!(event.event.parsed_timestamp, timestamp.naive_utc());
            assert_eq!(event.event.custom_partition_values["region"], region);
        }
        let metadata = RwLock::new(LogStreamMetadata::default());
        let CommitOutcome {
            accepted: events,
            conflicted_groups: conflicts,
            committed,
        } = commit_compatible_events(&metadata, events).unwrap();
        assert!(conflicts.is_empty());
        assert!(committed);
        assert_eq!(events.len(), 2);
    }

    #[test]
    fn non_partitioned_chunk_builds_single_event() {
        let _guard = TEST_LOCK.lock().unwrap();
        let records = vec![
            record(r#"{"region": "west", "message": "first"}"#),
            record("not json"),
            record(r#"{"message": "second"}"#),
        ];
        let events = build_events(&records, "test", &None, &stream_meta(None));

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event.rb.num_rows(), 2);
        assert!(events[0].event.custom_partition_values.is_empty());
        assert_eq!(
            events[0].event.origin_size,
            records
                .iter()
                .map(|record| record.payload.as_ref().unwrap().len() as u64)
                .sum::<u64>()
        );
    }

    #[test]
    fn invalid_non_partitioned_record_does_not_drop_or_block_its_neighbors() {
        let _guard = TEST_LOCK.lock().unwrap();
        let records = [
            record(r#"{"message":"first"}"#),
            record(r#"{"p_timestamp":"reserved"}"#),
            record(r#"{"message":"last"}"#),
        ];
        let events = build_events(&records, "test", &None, &stream_meta(None));
        assert_eq!(events.len(), 2);
        assert!(std::ptr::eq(events[0].records[0], &records[0]));
        assert!(std::ptr::eq(events[1].records[0], &records[2]));
    }

    #[test]
    fn empty_or_invalid_chunks_build_no_events() {
        let _guard = TEST_LOCK.lock().unwrap();
        let mut missing_payload = record("");
        missing_payload.payload = None;
        let invalid_records = vec![record("not json"), missing_payload];
        for custom_partition in [None, Some("region")] {
            let meta = stream_meta(custom_partition);
            assert!(build_events(&[], "test", &None, &meta).is_empty());
            assert!(build_events(&invalid_records, "test", &None, &meta).is_empty());
        }
    }

    #[test]
    fn partitioned_records_batch_by_custom_partition_and_minute() {
        let _guard = TEST_LOCK.lock().unwrap();
        let _time_state = crate::utils::json::flatten::time_partition_test_state(1);
        let now = Utc::now();
        let base_secs = now.timestamp().div_euclid(60) * 60;
        let min0_s05 = chrono::DateTime::from_timestamp(base_secs + 5, 0).unwrap();
        let min0_s10 = chrono::DateTime::from_timestamp(base_secs + 10, 0).unwrap();
        let min0_s40 = chrono::DateTime::from_timestamp(base_secs + 40, 0).unwrap();
        let min0_s55 = chrono::DateTime::from_timestamp(base_secs + 55, 0).unwrap();
        let min1_s02 = chrono::DateTime::from_timestamp(base_secs + 62, 0).unwrap();
        let min1_s15 = chrono::DateTime::from_timestamp(base_secs + 75, 0).unwrap();

        let records = vec![
            timed_record(min0_s05, "west"),
            timed_record(min0_s10, "east"),
            timed_record(min0_s55, "west"),
            timed_record(min1_s02, "west"),
            timed_record(min0_s40, "east"),
            timed_record(min1_s15, "east"),
        ];
        let meta = time_stream_meta(Some("region"), Some(1));
        let events = build_events(&records, "test", &None, &meta);

        // Deterministic first-seen order: (west, m0), (east, m0), (west, m1), (east, m1).
        assert_eq!(events.len(), 4);

        assert_eq!(events[0].event.custom_partition_values["region"], "west");
        assert_eq!(events[0].event.rb.num_rows(), 2);
        assert_eq!(
            events[0].event.origin_size,
            (records[0].payload.as_ref().unwrap().len()
                + records[2].payload.as_ref().unwrap().len()) as u64
        );
        assert_eq!(events[0].event.parsed_timestamp, min0_s05.naive_utc());

        assert_eq!(events[1].event.custom_partition_values["region"], "east");
        assert_eq!(events[1].event.rb.num_rows(), 2);
        assert_eq!(
            events[1].event.origin_size,
            (records[1].payload.as_ref().unwrap().len()
                + records[4].payload.as_ref().unwrap().len()) as u64
        );
        assert_eq!(events[1].event.parsed_timestamp, min0_s10.naive_utc());

        assert_eq!(events[2].event.custom_partition_values["region"], "west");
        assert_eq!(events[2].event.rb.num_rows(), 1);
        assert_eq!(events[2].event.parsed_timestamp, min1_s02.naive_utc());

        assert_eq!(events[3].event.custom_partition_values["region"], "east");
        assert_eq!(events[3].event.rb.num_rows(), 1);
        assert_eq!(events[3].event.parsed_timestamp, min1_s15.naive_utc());

        // Per-row timestamps inside the batched RecordBatch preserve exact seconds.
        let ts_col = events[0]
            .event
            .rb
            .column_by_name("ts")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(ts_col.value(0), min0_s05.timestamp_millis());
        assert_eq!(ts_col.value(1), min0_s55.timestamp_millis());
    }

    #[test]
    fn same_partition_group_isolates_single_bad_record_on_conversion_error() {
        let _guard = TEST_LOCK.lock().unwrap();
        let mut records = vec![
            record(r#"{"region":"west","n":1}"#),
            record(r#"{"region":"west","p_timestamp":"reserved"}"#),
            record(r#"{"region":"west","n":2}"#),
        ];
        for (idx, rec) in records.iter_mut().enumerate() {
            rec.offset = idx as i64 + 50;
        }
        let events = build_events(&records, "test", &None, &stream_meta(Some("region")));
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event.rb.num_rows(), 2);
        assert!(std::ptr::eq(events[0].records[0], &records[0]));
        assert!(std::ptr::eq(events[0].records[1], &records[2]));
    }

    #[test]
    fn stale_schema_snapshot_splits_conflicted_multi_row_group_without_dropping_valid_neighbors() {
        let _guard = TEST_LOCK.lock().unwrap();
        let mut records = vec![
            record(r#"{"region":"west","y":1}"#),
            record(r#"{"region":"west","x":"bad","rejected_field":true}"#),
            record(r#"{"region":"west","y":2,"good_field":true}"#),
        ];
        for (idx, rec) in records.iter_mut().enumerate() {
            rec.offset = idx as i64 + 300;
        }
        // Snapshot has empty schema, so all 3 rows batch together (no intra-group
        // type conflict because `x` only appears in row 1).
        let meta = stream_meta(Some("region"));
        let chunk_ts = Utc::now();
        let events = build_events_at(&records, "test", &None, &meta, chunk_ts);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event.rb.num_rows(), 3);

        // Concurrent worker already committed `x: Float64`.
        let metadata = RwLock::new(LogStreamMetadata {
            schema: HashMap::from([(
                "x".to_owned(),
                Arc::new(Field::new("x", DataType::Float64, true)),
            )]),
            ..Default::default()
        });
        let (accepted, committed) =
            commit_events_with_split(&metadata, events, "test", &None, &meta, chunk_ts).unwrap();
        assert!(committed);
        let total_rows: usize = accepted.iter().map(|e| e.event.rb.num_rows()).sum();
        assert_eq!(total_rows, 2);
        assert!(std::ptr::eq(accepted[0].records[0], &records[0]));
        assert!(std::ptr::eq(accepted[1].records[0], &records[2]));
        let stored = metadata.read().unwrap();
        assert_eq!(stored.schema["x"].data_type(), &DataType::Float64);
        assert_eq!(stored.schema["y"].data_type(), &DataType::Float64);
        assert_eq!(stored.schema["good_field"].data_type(), &DataType::Boolean);
        assert!(!stored.schema.contains_key("rejected_field"));
    }

    #[test]
    fn non_partitioned_chunk_schema_race_re_resolves_and_preserves_healthy_rows() {
        let mut records = vec![
            record(r#"{"y":1,"ok":"first"}"#),
            record(r#"{"x":"bad-type","rejected_only":1}"#),
            record(r#"{"y":2,"ok":"third"}"#),
        ];
        for (idx, rec) in records.iter_mut().enumerate() {
            rec.offset = idx as i64 + 500;
        }
        // Non-partitioned stream with stale empty schema snapshot -> produces 1 multi-row event.
        let meta = stream_meta(None);
        assert!(!meta.is_partitioned());
        let chunk_ts = Utc::now();
        let events = build_events_at(&records, "test-non-part", &None, &meta, chunk_ts);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event.rb.num_rows(), 3);

        // Concurrent worker evolved `x` to Float64 before this chunk commits.
        let metadata = RwLock::new(LogStreamMetadata {
            schema: HashMap::from([(
                "x".to_owned(),
                Arc::new(Field::new("x", DataType::Float64, true)),
            )]),
            ..Default::default()
        });

        let (accepted, committed) =
            commit_events_with_split(&metadata, events, "test-non-part", &None, &meta, chunk_ts)
                .unwrap();
        assert!(committed);
        let total_rows: usize = accepted.iter().map(|e| e.event.rb.num_rows()).sum();
        assert_eq!(
            total_rows, 2,
            "healthy rows in a non-partitioned chunk must not be dropped on schema race"
        );
        let stored = metadata.read().unwrap();
        assert_eq!(stored.schema["x"].data_type(), &DataType::Float64);
        assert_eq!(stored.schema["y"].data_type(), &DataType::Float64);
        assert_eq!(stored.schema["ok"].data_type(), &DataType::Utf8);
        assert!(!stored.schema.contains_key("rejected_only"));
    }

    #[test]
    fn build_and_process_event_non_partitioned_first_attempt_preserves_healthy_rows_on_schema_race()
    {
        crate::parseable::install_default_test_parseable();
        let stream_name = format!(
            "kafka-nonpart-race-{}",
            ulid::Ulid::new().to_string().to_lowercase()
        );
        let stream = PARSEABLE.get_or_create_stream(&stream_name, &None);
        {
            let mut meta_guard = stream.metadata.write().unwrap();
            meta_guard.schema_mut().insert(
                "x".to_owned(),
                Arc::new(Field::new("x", DataType::Float64, true)),
            );
        }

        let mut records = vec![
            record(r#"{"y":1,"ok":"first"}"#),
            record(r#"{"x":"bad-type","rejected_only":1}"#),
            record(r#"{"y":2,"ok":"third"}"#),
        ];
        for (idx, rec) in records.iter_mut().enumerate() {
            rec.offset = idx as i64 + 900;
        }
        let attempt = BatchAttempt {
            batch: Arc::new(PartitionBatch {
                records,
                _bytes: QueuePermit::test_permit(1),
            }),
            retrying: false,
        };

        // Stale empty snapshot on a non-partitioned stream with `retrying: false`:
        // before the fix, line 159 skipped `commit_events_with_split` and dropped all rows.
        let stale_meta = stream_meta(None);
        build_and_process_event(attempt, stream_name.clone(), None, stale_meta).unwrap();

        let schema = stream.get_schema();
        let (capture, ()) = stream.capture_staging_sources(&schema, |_| ()).unwrap();
        let staged_batches = capture.into_record_batches(&schema).unwrap();
        let staged_rows: usize = staged_batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            staged_rows, 2,
            "build_and_process_event must stage both healthy rows on a non-partitioned schema race"
        );

        let data_path = stream.data_path.clone();
        PARSEABLE.streams.delete(&stream_name, &None);
        let _ = std::fs::remove_dir_all(data_path);
    }

    #[test]
    fn combined_push_error_classification_unwraps_permanent_and_preserves_retryable() {
        let schema_err = StagingError::CombinedPush(Arc::new(StagingError::Arrow(
            ArrowError::SchemaError("incompatible type".into()),
        )));
        assert!(is_permanent_kafka_chunk_error(&anyhow::Error::from(
            EventError::Staging(schema_err)
        )));

        let nested_cast_err =
            StagingError::CombinedPush(Arc::new(StagingError::CombinedPush(Arc::new(
                StagingError::Arrow(ArrowError::CastError("bad cast".into())),
            ))));
        assert!(is_permanent_kafka_chunk_error(&anyhow::Error::from(
            nested_cast_err
        )));

        // Transient I/O and IPC errors inside CombinedPush MUST remain retryable.
        let io_err = StagingError::CombinedPush(Arc::new(StagingError::Arrow(
            ArrowError::IoError("ENOSPC".into(), std::io::Error::other("disk full")),
        )));
        assert!(!is_permanent_kafka_chunk_error(&anyhow::Error::from(
            EventError::Staging(io_err)
        )));
        let ipc_err = StagingError::CombinedPush(Arc::new(StagingError::Arrow(
            ArrowError::IpcError("retired writer".into()),
        )));
        assert!(!is_permanent_kafka_chunk_error(&anyhow::Error::from(
            EventError::Staging(ipc_err)
        )));

        // Batch-size-dependent overflow errors inside CombinedPush MUST remain retryable,
        // while an uncombined single-batch overflow remains permanent.
        let combined_offset_overflow = StagingError::CombinedPush(Arc::new(StagingError::Arrow(
            ArrowError::OffsetOverflowError(1024),
        )));
        assert!(!is_permanent_kafka_chunk_error(&anyhow::Error::from(
            EventError::Staging(combined_offset_overflow)
        )));
        let combined_dict_overflow = StagingError::CombinedPush(Arc::new(StagingError::Arrow(
            ArrowError::DictionaryKeyOverflowError,
        )));
        assert!(!is_permanent_kafka_chunk_error(&anyhow::Error::from(
            EventError::Staging(combined_dict_overflow)
        )));
        let single_offset_overflow = StagingError::Arrow(ArrowError::OffsetOverflowError(1024));
        assert!(is_permanent_kafka_chunk_error(&anyhow::Error::from(
            EventError::Staging(single_offset_overflow)
        )));
    }

    #[test]
    fn combined_time_and_custom_partition_groups_by_tuple_key() {
        let _guard = TEST_LOCK.lock().unwrap();
        let _time_state = crate::utils::json::flatten::time_partition_test_state(1);
        let now = Utc::now();
        let base_secs = now.timestamp().div_euclid(60) * 60;
        let t1 = chrono::DateTime::from_timestamp(base_secs + 1, 0).unwrap();
        let t2 = chrono::DateTime::from_timestamp(base_secs + 20, 0).unwrap();
        let records = vec![
            record(
                &serde_json::json!({"ts": t1.to_rfc3339(), "region": "west", "status": 200})
                    .to_string(),
            ),
            record(
                &serde_json::json!({"ts": t2.to_rfc3339(), "region": "west", "status": 500})
                    .to_string(),
            ),
            record(
                &serde_json::json!({"ts": t2.to_rfc3339(), "region": "west", "status": 200})
                    .to_string(),
            ),
        ];
        let meta = time_stream_meta(Some("region, status"), Some(1));
        let events = build_events(&records, "test", &None, &meta);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].event.rb.num_rows(), 2);
        assert_eq!(
            events[0].event.custom_partition_values,
            HashMap::from([
                ("region".to_owned(), "west".to_owned()),
                ("status".to_owned(), "200".to_owned()),
            ])
        );
        assert_eq!(
            events[0].event.origin_size,
            (records[0].payload.as_ref().unwrap().len()
                + records[2].payload.as_ref().unwrap().len()) as u64
        );
        assert_eq!(events[1].event.rb.num_rows(), 1);
        assert_eq!(
            events[1].event.custom_partition_values,
            HashMap::from([
                ("region".to_owned(), "west".to_owned()),
                ("status".to_owned(), "500".to_owned()),
            ])
        );
    }

    #[test]
    fn arrow_io_and_ipc_errors_are_transient_while_schema_and_limit_errors_are_permanent() {
        let io_err = anyhow::Error::from(EventError::Staging(StagingError::Arrow(
            ArrowError::IoError(
                "disk full".to_owned(),
                std::io::Error::from_raw_os_error(28),
            ),
        )));
        assert!(
            !is_permanent_kafka_chunk_error(&io_err),
            "ArrowError::IoError must be classified transient so offsets are never committed on ENOSPC/EIO"
        );

        let ipc_err = anyhow::Error::from(EventError::Staging(StagingError::Arrow(
            ArrowError::IpcError("writer retired".to_owned()),
        )));
        assert!(
            !is_permanent_kafka_chunk_error(&ipc_err),
            "ArrowError::IpcError must be classified transient"
        );

        let raw_staging_io = anyhow::Error::from(StagingError::Arrow(ArrowError::IoError(
            "io failure".to_owned(),
            std::io::Error::other("EIO"),
        )));
        assert!(!is_permanent_kafka_chunk_error(&raw_staging_io));

        let schema_err = anyhow::Error::from(EventError::Staging(StagingError::Arrow(
            ArrowError::SchemaError("incompatible field".to_owned()),
        )));
        assert!(is_permanent_kafka_chunk_error(&schema_err));

        let limit_err = anyhow::Error::from(EventError::FieldsCountLimitExceeded(
            "logs".to_owned(),
            1001,
            1000,
        ));
        assert!(is_permanent_kafka_chunk_error(&limit_err));
    }

    #[test]
    fn permanent_error_in_one_minute_group_skips_only_bad_group_and_stages_healthy_group() {
        let _guard = TEST_LOCK.lock().unwrap();
        let _time_state = crate::utils::json::flatten::time_partition_test_state(1);
        let now = Utc::now();
        let base_secs = now.timestamp().div_euclid(60) * 60;
        let min0 = chrono::DateTime::from_timestamp(base_secs + 5, 0).unwrap();
        let min1 = chrono::DateTime::from_timestamp(base_secs + 65, 0).unwrap();
        let records = vec![timed_record(min0, "bad"), timed_record(min1, "good")];
        let events = build_events(
            &records,
            "test",
            &None,
            &time_stream_meta(Some("region"), Some(1)),
        );
        assert_eq!(events.len(), 2);

        let mut staged_regions = Vec::new();
        stage_chunk_events(events, |event| {
            if event.custom_partition_values["region"] == "bad" {
                return Err(EventError::Staging(StagingError::Arrow(
                    ArrowError::SchemaError("permanent mismatch".to_owned()),
                )));
            }
            staged_regions.push(event.custom_partition_values["region"].clone());
            Ok(())
        })
        .expect("permanent error in one group must skip only that group");
        assert_eq!(staged_regions, vec!["good"]);
    }

    #[tokio::test]
    async fn interleaved_minute_groups_commit_zero_offsets_when_earlier_group_fails_transiently() {
        struct InterleavedMinuteProcessor {
            min0: chrono::NaiveDateTime,
            min1: chrono::NaiveDateTime,
            fail_earlier_once: std::sync::atomic::AtomicBool,
            staged_minutes: std::sync::Mutex<Vec<chrono::NaiveDateTime>>,
        }

        #[async_trait]
        impl Processor<BatchAttempt, ()> for InterleavedMinuteProcessor {
            async fn process(&self, attempt: BatchAttempt) -> anyhow::Result<()> {
                let _time_state = crate::utils::json::flatten::time_partition_test_state(1);
                let meta = time_stream_meta(Some("region"), Some(1));
                let events = build_events(attempt.records(), "test", &None, &meta);
                assert_eq!(events.len(), 2);
                // First group in input order is min1 (later-minute, includes highest offset 12);
                // second group is min0 (earlier-minute, includes lower offset 11).
                assert_eq!(events[0].event.parsed_timestamp, self.min1);
                assert_eq!(events[1].event.parsed_timestamp, self.min0);
                stage_chunk_events(events, |event| {
                    if event.parsed_timestamp == self.min0
                        && self
                            .fail_earlier_once
                            .load(std::sync::atomic::Ordering::Relaxed)
                    {
                        return Err(EventError::Staging(StagingError::Arrow(
                            ArrowError::IoError(
                                "ENOSPC".to_owned(),
                                std::io::Error::from_raw_os_error(28),
                            ),
                        )));
                    }
                    self.staged_minutes
                        .lock()
                        .unwrap()
                        .push(event.parsed_timestamp);
                    Ok(())
                })
            }
        }

        let now = Utc::now();
        let base_secs = now.timestamp().div_euclid(60) * 60;
        let min0 = chrono::DateTime::from_timestamp(base_secs + 5, 0).unwrap();
        let min1 = chrono::DateTime::from_timestamp(base_secs + 65, 0).unwrap();

        let mut r0 = timed_record(min1, "west");
        r0.offset = 10;
        let mut r1 = timed_record(min0, "west");
        r1.offset = 11;
        let mut r2 = timed_record(min1, "west");
        r2.offset = 12;

        let processor = InterleavedMinuteProcessor {
            min0: min0.naive_utc(),
            min1: min1.naive_utc(),
            fail_earlier_once: std::sync::atomic::AtomicBool::new(true),
            staged_minutes: std::sync::Mutex::new(Vec::new()),
        };
        let shutdown = Shutdown::default();
        shutdown.start();
        let commits = std::sync::Mutex::new(Vec::new());
        let batch = PartitionBatch {
            records: vec![r0, r1, r2],
            _bytes: QueuePermit::test_permit(1),
        };

        // Even though the later-offset group (min1, offset 12) staged first,
        // the transient ArrowError::IoError on the earlier-minute group (min0, offset 11)
        // must prevent ANY offset commit!
        let result = process_partition_chunks(
            &processor,
            TopicPartition::new("test".into(), 0),
            &shutdown,
            futures_util::stream::iter([batch]),
            |tpl| commits.lock().unwrap().push(tpl.clone()),
        )
        .await;
        assert!(result.is_err());
        assert!(
            commits.lock().unwrap().is_empty(),
            "zero offsets may be committed when any interleaved minute group fails transiently"
        );
        assert_eq!(
            *processor.staged_minutes.lock().unwrap(),
            vec![min1.naive_utc()]
        );
    }
}

#[cfg(test)]
mod offset_marker_tests {
    use super::*;
    use std::sync::Mutex;

    fn marker(offset: i64) -> ConsumerRecord {
        ConsumerRecord::new(None, None, "rejected".into(), 2, offset, Some(123), None)
    }

    fn batch(records: Vec<ConsumerRecord>) -> PartitionBatch {
        PartitionBatch {
            records,
            _bytes: QueuePermit::test_permit(1),
        }
    }

    fn committed_offset(tpl: &rdkafka::TopicPartitionList) -> i64 {
        assert_eq!(tpl.count(), 1);
        let entry = tpl.find_partition("rejected", 2).unwrap();
        match entry.offset() {
            rdkafka::Offset::Offset(offset) => offset,
            other => panic!("unexpected offset: {other:?}"),
        }
    }

    #[tokio::test]
    async fn all_rejected_partition_commits_next_offset() {
        let shutdown = Shutdown::default();
        let mut commits = Vec::new();
        process_partition_chunks(
            &GatedProcessor {
                release: Mutex::new(None),
                processed: Mutex::new(Vec::new()),
            },
            TopicPartition::new("rejected".into(), 2),
            &shutdown,
            futures_util::stream::iter([vec![marker(10), marker(11)], vec![marker(12)]]).map(batch),
            |tpl| commits.push(committed_offset(tpl)),
        )
        .await
        .unwrap();
        assert_eq!(commits, [12, 13]);
    }

    struct FailFirst(std::sync::atomic::AtomicBool);

    #[async_trait]
    impl Processor<BatchAttempt, ()> for FailFirst {
        async fn process(&self, attempt: BatchAttempt) -> anyhow::Result<()> {
            let records = attempt.records();
            if records[0].offset == 10 && self.0.swap(false, std::sync::atomic::Ordering::Relaxed) {
                anyhow::bail!("staging unavailable");
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn retryable_error_holds_later_commits_until_recovery() {
        let processor = FailFirst(true.into());
        let shutdown = Shutdown::default();
        let commits = Mutex::new(Vec::new());
        let processing = process_partition_chunks(
            &processor,
            TopicPartition::new("rejected".into(), 2),
            &shutdown,
            futures_util::stream::iter([batch(vec![marker(10)]), batch(vec![marker(11)])]),
            |tpl| commits.lock().unwrap().push(committed_offset(tpl)),
        );
        tokio::pin!(processing);
        assert!(futures_util::poll!(&mut processing).is_pending());
        assert!(commits.lock().unwrap().is_empty());
        processing.await.unwrap();
        assert_eq!(*commits.lock().unwrap(), [11, 12]);
    }

    #[tokio::test]
    async fn shutdown_leaves_failed_and_later_offsets_uncommitted() {
        let processor = FailFirst(true.into());
        let shutdown = Shutdown::default();
        shutdown.start();
        let result = process_partition_chunks(
            &processor,
            TopicPartition::new("rejected".into(), 2),
            &shutdown,
            futures_util::stream::iter([batch(vec![marker(10)]), batch(vec![marker(11)])]),
            |_| panic!("failed chunk or later offsets committed"),
        )
        .await;
        assert!(result.is_err());
    }

    struct GatedProcessor {
        release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
        processed: Mutex<Vec<i64>>,
    }

    #[async_trait]
    impl Processor<BatchAttempt, ()> for GatedProcessor {
        async fn process(&self, attempt: BatchAttempt) -> anyhow::Result<()> {
            let records = attempt.records();
            let release = self.release.lock().unwrap().take();
            if let Some(release) = release {
                release.await?;
            }
            self.processed.lock().unwrap().extend(
                records
                    .iter()
                    .filter(|r| r.payload.is_some())
                    .map(|r| r.offset),
            );
            Ok(())
        }
    }

    #[tokio::test]
    async fn rejected_tail_waits_for_accepted_records_before_commit() {
        let (release, wait) = tokio::sync::oneshot::channel();
        let processor = GatedProcessor {
            release: Mutex::new(Some(wait)),
            processed: Mutex::new(Vec::new()),
        };
        let mut accepted = marker(10);
        accepted.payload = Some(br#"{"value":1}"#.to_vec());
        let commits = Mutex::new(Vec::new());
        let shutdown = Shutdown::default();
        let processing = process_partition_chunks(
            &processor,
            TopicPartition::new("rejected".into(), 2),
            &shutdown,
            futures_util::stream::iter([vec![accepted, marker(11)], vec![marker(12), marker(13)]])
                .map(batch),
            |tpl| {
                assert_eq!(*processor.processed.lock().unwrap(), [10]);
                commits.lock().unwrap().push(committed_offset(tpl));
            },
        );
        tokio::pin!(processing);
        assert!(futures_util::poll!(&mut processing).is_pending());
        assert!(commits.lock().unwrap().is_empty());
        release.send(()).unwrap();
        processing.await.unwrap();
        assert_eq!(*commits.lock().unwrap(), [12, 14]);
    }

    #[test]
    fn chunk_needs_stream_only_for_payload_records() {
        assert!(!chunk_needs_stream(&[]));
        assert!(!chunk_needs_stream(&[marker(1), marker(2)]));
        let mut accepted = marker(3);
        accepted.payload = Some(b"{}".to_vec());
        assert!(chunk_needs_stream(&[marker(2), accepted]));
    }

    struct OverlapProcessor {
        release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
        started: Mutex<Vec<i64>>,
    }

    #[async_trait]
    impl Processor<BatchAttempt, ()> for OverlapProcessor {
        async fn process(&self, attempt: BatchAttempt) -> anyhow::Result<()> {
            let records = attempt.records();
            let offset = records[0].offset;
            self.started.lock().unwrap().push(offset);
            if offset == 10 {
                let wait = self.release.lock().unwrap().take().unwrap();
                wait.await?;
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn later_chunk_starts_while_earlier_chunk_blocks_commits() {
        let (release, wait) = tokio::sync::oneshot::channel();
        let processor = OverlapProcessor {
            release: Mutex::new(Some(wait)),
            started: Mutex::new(Vec::new()),
        };
        let commits = Mutex::new(Vec::new());
        let shutdown = Shutdown::default();
        let processing = process_partition_chunks(
            &processor,
            TopicPartition::new("rejected".into(), 2),
            &shutdown,
            futures_util::stream::iter([vec![marker(10)], vec![marker(11)]]).map(batch),
            |tpl| commits.lock().unwrap().push(committed_offset(tpl)),
        );
        tokio::pin!(processing);
        assert!(futures_util::poll!(&mut processing).is_pending());
        assert_eq!(*processor.started.lock().unwrap(), [10, 11]);
        assert!(commits.lock().unwrap().is_empty());
        release.send(()).unwrap();
        processing.await.unwrap();
        assert_eq!(*commits.lock().unwrap(), [11, 12]);
    }
}

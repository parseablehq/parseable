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

use super::partition_stream::{PARTITION_BYTES, QueuedRecord};
use crate::{
    LOCK_EXPECT,
    connectors::common::{processor::Processor, shutdown::Shutdown},
    event::{
        Event, USER_AGENT_KEY,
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
use rdkafka::consumer::{CommitMode, Consumer};
use serde_json::Value;
use std::collections::HashMap;
use std::num::NonZeroU32;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio_stream::wrappers::ReceiverStream;
use tracing::{debug, error, warn};

use super::{ConsumerRecord, StreamConsumer, TopicPartition, config::BufferConfig};

// Keep the byte reservation with the data. A Rayon job can outlive the async
// worker on revocation, and must hold its permits until its records are dropped.
struct PartitionBatch {
    records: Vec<ConsumerRecord>,
    _bytes: tokio::sync::OwnedSemaphorePermit,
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
    let mut events = build_events(attempt.records(), &stream_name, &tenant_id, &meta);
    if !events.is_empty() && (meta.is_partitioned() || events.len() > 1 || attempt.retrying) {
        // Select schemas in source order, then stage the accepted union once.
        let stream = PARSEABLE.get_stream(&stream_name, &tenant_id)?;
        let (accepted, committed) = commit_compatible_events(&stream.metadata, events)?;
        events = accepted;
        // A previous attempt may have published the schema in memory and then
        // failed to stage it. Re-stage the accepted schema before replay.
        finish_schema_commit(&mut events, committed || attempt.retrying, || {
            if !stream.get_static_schema_flag() {
                stream.stage_schema_file(stream.get_schema().as_ref().clone())?;
            }
            Ok(())
        })?;
    }
    for event in events {
        event.event.process_without_field_limit()?;
    }

    Ok(())
}

struct RecordEvent<'a> {
    event: Event,
    // For the non-partitioned batch path this identifies its first record.
    record: &'a ConsumerRecord,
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

/// Selects compatible records in source order under one metadata lock. Clone
/// the stored index once and publish the accepted union once, including when
/// some records conflict. Static schemas retain their existing no-growth rule.
fn commit_compatible_events<'a>(
    metadata: &RwLock<LogStreamMetadata>,
    events: Vec<RecordEvent<'a>>,
) -> Result<(Vec<RecordEvent<'a>>, bool), EventError> {
    let mut metadata = metadata.write().expect(LOCK_EXPECT);
    if metadata.static_schema_flag {
        return Ok((events, false));
    }
    let mut accumulated = metadata.schema.clone();
    let mut accepted = Vec::with_capacity(events.len());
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
                let _span = record_span(event.record).entered();
                warn!(error = %err, "Skipping Kafka record with conflicting schema");
            }
            Err(err) => return Err(StagingError::from(err).into()),
        }
    }
    if committed {
        *metadata.schema_mut() = accumulated;
    }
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

/// Builds events without accessing stream state, keeping partition values and
/// payload sizes attached to their individual records for either partition type.
fn build_events<'a>(
    records: &'a [ConsumerRecord],
    stream_name: &str,
    tenant_id: &Option<String>,
    meta: &StreamMeta,
) -> Vec<RecordEvent<'a>> {
    let mut p_custom_fields = HashMap::new();
    p_custom_fields.insert(USER_AGENT_KEY.to_string(), "kafka".to_string());

    let into_event = |value, origin_size| {
        json::Event::new(value, Utc::now()).into_event(
            stream_name.to_owned(),
            origin_size,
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
        )
    };

    let mut events = Vec::new();
    let mut json_vec = Vec::with_capacity(records.len());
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
            // Records are validated and converted individually here, so skip a
            // record that fails conversion instead of dropping the whole chunk.
            match into_event(value, payload.len() as u64) {
                Ok(event) => events.push(RecordEvent { event, record }),
                Err(err) => {
                    warn!(error = %err, "Skipping Kafka record that failed event conversion");
                }
            }
        } else {
            json_vec.push(value);
        }
    }

    // Empty chunks (including chunks with only invalid payloads) are a no-op;
    // Arrow's decoder expects at least one record.
    if !meta.is_partitioned()
        && !json_vec.is_empty()
        && let Some(record) = records.first()
    {
        match into_event(Value::Array(json_vec), total_payload_size) {
            Ok(event) => events.push(RecordEvent { event, record }),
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
                    match into_event(Value::Array(vec![value]), payload.len() as u64) {
                        Ok(event) => events.push(RecordEvent { event, record }),
                        Err(err) => {
                            let _span = record_span(record).entered();
                            warn!(error = %err, "Skipping Kafka record that failed event conversion");
                        }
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
        record_stream: ReceiverStream<QueuedRecord>,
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
    receiver: ReceiverStream<QueuedRecord>,
    config: &BufferConfig,
) -> impl futures_util::Stream<Item = PartitionBatch> {
    let max_records = config.buffer_size;
    let timeout = config.buffer_timeout;
    futures_util::stream::unfold(receiver, move |mut receiver| async move {
        let first = receiver.next().await?;
        let deadline = tokio::time::Instant::now() + timeout;
        let mut records = vec![first.record];
        let mut bytes = first.permit;
        while records.len() < max_records && bytes.num_permits() < PARTITION_BYTES as usize / 4 {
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

/// Distinguishes permanent payload/schema/limit rejections (which would never
/// succeed on retry and would wedge the shared consumer poll loop) from
/// transient storage, metastore, or I/O failures.
fn is_permanent_kafka_chunk_error(err: &anyhow::Error) -> bool {
    if let Some(event_err) = err.downcast_ref::<EventError>() {
        return matches!(
            event_err,
            EventError::FieldsCountLimitExceeded(..) | EventError::Staging(StagingError::Arrow(_))
        );
    }
    if let Some(staging_err) = err.downcast_ref::<StagingError>() {
        return matches!(staging_err, StagingError::Arrow(_));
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

        assert_eq!(events.len(), 2);
        assert!(events.iter().all(|event| event.event.is_first_event));
        let (mut events, committed) = commit_compatible_events(&metadata, events).unwrap();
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
            let base_fields = events[0].event.rb.schema().fields().len() - 1;
            let metadata = RwLock::new(LogStreamMetadata::default());
            let (accepted, committed) = commit_compatible_events(&metadata, events).unwrap();
            let expected = if conflict { 900 } else { 1_000 };
            assert!(committed);
            assert_eq!(accepted.len(), expected);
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
        let (mut accepted, committed) = commit_compatible_events(&metadata, events).unwrap();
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
        let (accepted, committed) = commit_compatible_events(&metadata, events).unwrap();

        assert!(committed);
        assert_eq!(accepted.len(), 2);
        assert!(std::ptr::eq(accepted[0].record, &records[0]));
        assert!(std::ptr::eq(accepted[1].record, &records[2]));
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
        let (accepted, committed) = commit_compatible_events(&metadata, events).unwrap();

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
            let (accepted, _) = commit_compatible_events(&metadata, events).unwrap();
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
            assert!(std::ptr::eq(event.record, &records[record_index]));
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
                assert!(std::ptr::eq(event.record, &records[index]));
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
        assert_eq!(events.len(), 2);
        assert!(std::ptr::eq(events[0].record, &records[0]));
        assert!(std::ptr::eq(events[1].record, &records[9]));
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
            assert!(std::ptr::eq(events[0].record, &records[1]));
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
        assert!(std::ptr::eq(events[0].record, &records[0]));
        assert!(std::ptr::eq(events[1].record, &records[2]));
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
            assert!(std::ptr::eq(event.record, &records[index]));
            assert_eq!(event.event.parsed_timestamp, timestamp.naive_utc());
            assert_eq!(event.event.custom_partition_values["region"], region);
        }
        let metadata = RwLock::new(LogStreamMetadata::default());
        let (events, committed) = commit_compatible_events(&metadata, events).unwrap();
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
        assert!(std::ptr::eq(events[0].record, &records[0]));
        assert!(std::ptr::eq(events[1].record, &records[2]));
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
            _bytes: Arc::new(tokio::sync::Semaphore::new(1))
                .try_acquire_owned()
                .unwrap(),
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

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
*
*/

pub mod format;

use arrow_array::RecordBatch;
use arrow_schema::{ArrowError, Field, Fields, Schema, SchemaRef};
use itertools::Itertools;
use std::collections::HashSet;
use std::sync::{Arc, RwLock};

use tracing::{info_span, instrument};

use self::error::EventError;
use crate::{
    LOCK_EXPECT,
    handlers::TelemetryType,
    metadata::{LogStreamMetadata, update_stats},
    metrics::{increment_events_ingested_by_date, increment_events_ingested_size_by_date},
    parseable::{DEFAULT_TENANT, PARSEABLE, StagingError, StreamNotFound, StreamRef},
    storage::StreamType,
    tenants::TenantNotFound,
};
use chrono::NaiveDateTime;
use std::collections::HashMap;

pub const DEFAULT_TIMESTAMP_KEY: &str = "p_timestamp";
pub const USER_AGENT_KEY: &str = "p_user_agent";
pub const SOURCE_IP_KEY: &str = "p_src_ip";
pub const FORMAT_KEY: &str = "p_format";
pub const FORMAT_VERIFY_KEY: &str = "p_format_verified";

#[derive(Clone)]
pub struct Event {
    pub stream_name: String,
    pub rb: RecordBatch,
    pub origin_format: &'static str,
    pub origin_size: u64,
    pub is_first_event: bool,
    pub parsed_timestamp: NaiveDateTime,
    pub time_partition: Option<String>,
    pub custom_partition_values: HashMap<String, String>,
    pub stream_type: StreamType,
    pub telemetry_type: TelemetryType,
    pub tenant_id: Option<String>,
}

// Events holds the schema related to a each event for a single log stream
impl Event {
    /// Processes the event, holding user-defined streams to the configured
    /// dataset field limit.
    pub fn process(self) -> Result<(), EventError> {
        let stream = PARSEABLE.get_or_create_stream(&self.stream_name, &self.tenant_id);
        self.process_on_stream(&stream)
    }

    /// Processes the event on an already-resolved stream handle, holding
    /// user-defined streams to the configured dataset field limit without
    /// re-looking up the stream in `PARSEABLE.streams`.
    pub fn process_on_stream(self, stream: &StreamRef) -> Result<(), EventError> {
        let limit = PARSEABLE.options.dataset_fields_allowed_limit;
        self.process_with_field_limit_on_stream(stream, limit, true)
    }

    /// Processes the event without enforcing the dataset field limit.
    ///
    /// For connector ingestion (such as Kafka), which commits source offsets
    /// regardless of the outcome and cannot report a rejection back to the
    /// producer; enforcing the limit there would silently drop data.
    ///
    /// Also used for events whose schemas were already checked and committed
    /// together with `commit_ingested_schemas`, so that a request yielding
    /// several events cannot fail on the limit after some were staged.
    pub fn process_without_field_limit(self) -> Result<(), EventError> {
        let stream = PARSEABLE.get_or_create_stream(&self.stream_name, &self.tenant_id);
        self.process_without_field_limit_on_stream(&stream)
    }

    /// Like `process_without_field_limit`, using an already-resolved stream
    /// handle instead of re-looking up `PARSEABLE.streams`.
    pub fn process_without_field_limit_on_stream(
        self,
        stream: &StreamRef,
    ) -> Result<(), EventError> {
        self.process_with_field_limit_on_stream(stream, usize::MAX, true)
    }

    pub(crate) fn stage_without_observers(self) -> Result<(), EventError> {
        let stream = PARSEABLE.get_or_create_stream(&self.stream_name, &self.tenant_id);
        self.process_with_field_limit_on_stream(&stream, usize::MAX, false)
    }

    fn compute_push_key(&self) -> String {
        let mut key = get_schema_key(&self.rb.schema().fields);
        if self.time_partition.is_some() {
            let parsed_timestamp_to_min = self.parsed_timestamp.format("%Y%m%dT%H%M").to_string();
            key.push_str(&parsed_timestamp_to_min);
        }

        if !self.custom_partition_values.is_empty() {
            for (k, v) in self.custom_partition_values.iter().sorted_by_key(|v| v.0) {
                key.push_str(&format!("&{k}={v}"));
            }
        }
        key
    }

    fn commit_schema_on_stream(
        &self,
        stream: &StreamRef,
        field_limit: usize,
    ) -> Result<bool, EventError> {
        // User ingestion is held to the given field limit; internal
        // streams have fixed schemas and are exempt.
        if self.stream_type == StreamType::UserDefined {
            // `commit_ingested_schema` already returns `false` for static
            // schemas, so a `true` return implies `!static_schema_flag`
            // without an extra `metadata.read()` lock.
            commit_ingested_schema(
                &self.stream_name,
                &stream.metadata,
                &self.rb.schema(),
                field_limit,
                self.is_first_event,
            )
        } else if self.is_first_event {
            commit_schema_to_metadata(&stream.metadata, &self.rb.schema())?;
            Ok(!stream.get_static_schema_flag())
        } else {
            Ok(false)
        }
    }

    /// Prepares `self` on a CPU thread for `PreparedEventPush::push_async`:
    /// computes the push key, checks and commits schema updates, and
    /// pre-encodes the IPC batch so the caller can release its Rayon worker
    /// before entering the stream's `PushQueue`.
    pub(crate) fn prepare_for_async_push_on_stream(
        self,
        stream: &StreamRef,
        field_limit: usize,
    ) -> Result<PreparedEventPush, EventError> {
        let key = self.compute_push_key();
        let stage_schema = self.commit_schema_on_stream(stream, field_limit)?;
        if stage_schema {
            stream.stage_schema_file(stream.get_schema().as_ref().clone())?;
        }
        let preencoded = stream.preencode_for_push(&self.rb, self.stream_type);
        Ok(PreparedEventPush {
            event: self,
            key,
            preencoded,
            needs_stage_schema_file: false,
        })
    }

    /// Prepares an event whose schema key and IPC bytes were already computed
    /// on a CPU thread, performing only in-memory schema checks on the caller
    /// and deferring any rare `stage_schema_file` disk write to `push_async`.
    pub(crate) fn prepare_preencoded_for_async_push_on_stream(
        self,
        stream: &StreamRef,
        field_limit: usize,
        key: String,
        preencoded: Option<crate::parseable::staging::writer::PreEncodedBatch>,
    ) -> Result<PreparedEventPush, EventError> {
        let needs_stage_schema_file = self.commit_schema_on_stream(stream, field_limit)?;
        Ok(PreparedEventPush {
            event: self,
            key,
            preencoded,
            needs_stage_schema_file,
        })
    }

    #[instrument(
        name = "event_process",
        level = "info",
        skip_all,
        fields(
            stream_name = %self.stream_name,
            num_rows = self.rb.num_rows(),
            is_first_event = self.is_first_event
        )
    )]
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub fn process_with_field_limit_on_stream(
        self,
        stream: &StreamRef,
        field_limit: usize,
        observers: bool,
    ) -> Result<(), EventError> {
        let key = self.compute_push_key();
        let stage_schema = self.commit_schema_on_stream(stream, field_limit)?;
        if stage_schema {
            stream.stage_schema_file(stream.get_schema().as_ref().clone())?;
        }

        stream.push(
            &key,
            &self.rb,
            self.parsed_timestamp,
            &self.custom_partition_values,
            self.stream_type,
        )?;

        if observers {
            self.observe(self.origin_size, self.rb.num_rows(), self.parsed_timestamp);
            crate::livetail::LIVETAIL.process(
                self.tenant_id.as_deref(),
                &self.stream_name,
                &self.rb,
            );
        }
        Ok(())
    }

    pub(crate) fn observe(&self, size: u64, num_rows: usize, timestamp: NaiveDateTime) {
        let tenant = self.tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        update_stats(
            &self.stream_name,
            self.origin_format,
            size,
            num_rows,
            timestamp.date(),
            tenant,
        );

        // Track billing metrics for event ingestion
        let date_string = timestamp.date().to_string();
        increment_events_ingested_by_date(num_rows as u64, &date_string, tenant);
        increment_events_ingested_size_by_date(size, &date_string, self.telemetry_type, tenant);
    }

    pub fn process_unchecked(&self) -> Result<(), EventError> {
        let stream = PARSEABLE.get_or_create_stream(&self.stream_name, &self.tenant_id);
        self.process_unchecked_on_stream(&stream)
    }

    pub fn process_unchecked_on_stream(&self, stream: &StreamRef) -> Result<(), EventError> {
        let key = get_schema_key(&self.rb.schema().fields);

        stream.push(
            &key,
            &self.rb,
            self.parsed_timestamp,
            &self.custom_partition_values,
            self.stream_type,
        )?;

        Ok(())
    }
}

/// An ingested `Event` whose schema check and optional IPC pre-encoding have
/// completed on a CPU thread and is ready to be awaited on `Stream::push_async`
/// without holding a Rayon worker thread.
pub(crate) struct PreparedEventPush {
    event: Event,
    key: String,
    preencoded: Option<crate::parseable::staging::writer::PreEncodedBatch>,
    needs_stage_schema_file: bool,
}

impl PreparedEventPush {
    pub(crate) async fn push_async(
        self,
        stream: &StreamRef,
        observers: bool,
    ) -> Result<(), EventError> {
        if self.needs_stage_schema_file {
            let stream = stream.clone();
            tokio::task::spawn_blocking(move || {
                stream.stage_schema_file(stream.get_schema().as_ref().clone())
            })
            .await
            .map_err(|e| StagingError::ObjectStorage(std::io::Error::other(e.to_string())))??;
        }

        stream
            .push_async(
                &self.key,
                &self.event.rb,
                self.preencoded,
                self.event.parsed_timestamp,
                &self.event.custom_partition_values,
                self.event.stream_type,
            )
            .await?;

        if observers {
            self.event.observe(
                self.event.origin_size,
                self.event.rb.num_rows(),
                self.event.parsed_timestamp,
            );
            crate::livetail::LIVETAIL.process(
                self.event.tenant_id.as_deref(),
                &self.event.stream_name,
                &self.event.rb,
            );
        }
        Ok(())
    }
}

/// Key of the staging writer, and so of the Arrow file, a batch is appended to.
///
/// An Arrow IPC file declares one schema, so the key covers field names *and*
/// types: a batch whose field has another type must not be appended to a file
/// whose header declares the old one. Every name and type is framed, so
/// `["ab", "c"]` and `["a", "bc"]` differ: `0xFF` never occurs in a UTF-8 name,
/// and `DataType`'s hash is length-prefixed where it is variable.
///
/// The key is the first dot-separated component of a staged file name and is
/// opaque everywhere else: discovery goes by extension and grouping by the
/// rest of the name, so files named by an older key are still converted.
/// Nullability, metadata and field order are not part of the key; the writer
/// compares the exact schema before reusing a file (`Writer::push_disk_ref`).
pub fn get_schema_key(fields: &[Arc<Field>]) -> String {
    use std::hash::Hash;

    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    let hash_field = |field: &Arc<Field>| {
        hasher.update(field.name().as_bytes());
        hasher.update(&[0xFF]);
        field.data_type().hash(&mut hasher);
        hasher.update(&[0xFE]);
    };
    if fields
        .windows(2)
        .all(|pair| pair[0].name() <= pair[1].name())
    {
        fields.iter().for_each(hash_field);
    } else {
        fields
            .iter()
            .sorted_by_key(|field| field.name())
            .for_each(hash_field);
    }
    let hash = hasher.digest();
    let mut hex = [0; 16];
    hex::encode_to_slice(hash.to_be_bytes(), &mut hex).expect("a u64 fits in 16 hex digits");
    // Match LowerHex: omit leading zeroes, retaining one digit for zero.
    let first = (hash.leading_zeros() / 4).min(15) as usize;
    str::from_utf8(&hex[first..])
        .expect("ASCII hex digits")
        .to_owned()
}

pub fn commit_schema(
    stream_name: &str,
    schema: Arc<Schema>,
    tenant_id: &Option<String>,
) -> Result<(), StagingError> {
    let _span = info_span!("commit_schema", stream_name).entered();
    let stream = {
        let streams = PARSEABLE.streams.read().expect(LOCK_EXPECT);
        let tenant_id = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        streams
            .get(tenant_id)
            .ok_or_else(|| TenantNotFound(tenant_id.to_owned()))?
            .get(stream_name)
            .ok_or_else(|| StreamNotFound(stream_name.to_owned()))?
            .clone()
    };
    commit_schema_to_metadata(&stream.metadata, &schema)?;
    Ok(())
}

/// Merge storage/recovery schemas without taking a write lock for an unchanged
/// schema. Recheck under the write lock so concurrent ingestion cannot be lost.
pub(crate) fn commit_schema_to_metadata(
    metadata: &RwLock<LogStreamMetadata>,
    schema: &Schema,
) -> Result<bool, StagingError> {
    let merge = |current: &HashMap<String, Arc<Field>>| {
        let mut merged = current.clone();
        merge_into_schema(&mut merged, schema)?;
        Ok::<_, ArrowError>(merged)
    };
    {
        let current = metadata.read().expect(LOCK_EXPECT);
        if merge(&current.schema)? == current.schema {
            return Ok(false);
        }
    }
    let mut current = metadata.write().expect(LOCK_EXPECT);
    let merged = merge(&current.schema)?;
    let changed = merged != current.schema;
    if changed {
        *current.schema_mut() = merged;
    }
    Ok(changed)
}

/// Checks an ingested event against the stream's field limit and commits its
/// schema to the stream's in-memory schema when needed.
///
/// The event is rejected if the stream's fields together with the event's
/// would exceed `limit`, which includes streams already over the limit. A first
/// event's schema is merged in. Any other event on a dynamic schema has its
/// missing fields, such as new header fields, added without merging the rest.
/// Events on a static schema (first or not) never change the stored schema, so
/// only the stored schema is checked against the limit; the generated `p_` and
/// header fields such events carry are not counted.
/// The final count and commit happen under one write lock on the stream
/// metadata, so concurrent events cannot each pass the check and together
/// exceed the limit; events adding nothing only take a read lock. Startup and
/// query-time schema refreshes use `commit_schema`, which has no limit.
///
/// Returns whether the schema was committed.
pub(crate) fn commit_ingested_schema(
    stream_name: &str,
    metadata: &RwLock<LogStreamMetadata>,
    schema: &Schema,
    limit: usize,
    is_first_event: bool,
) -> Result<bool, EventError> {
    {
        let metadata = metadata.read().expect(LOCK_EXPECT);
        if metadata.static_schema_flag {
            // The stored schema cannot grow, so the event's extra fields
            // (generated and header columns) must not count.
            check_field_limit(stream_name, metadata.schema.len(), limit)?;
            return Ok(false);
        }
        if !is_first_event && !has_new_fields(&metadata.schema, schema) {
            // Common case: nothing to count or commit, so avoid building the
            // set of new field names.
            check_field_limit(stream_name, metadata.schema.len(), limit)?;
            return Ok(false);
        }
        let new_fields = new_field_names(&metadata.schema, [schema]).len();
        check_field_limit(stream_name, metadata.schema.len() + new_fields, limit)?;
    }

    let _span = info_span!("commit_ingested_schema", stream_name).entered();
    let mut metadata = metadata.write().expect(LOCK_EXPECT);
    if metadata.static_schema_flag {
        check_field_limit(stream_name, metadata.schema.len(), limit)?;
        return Ok(false);
    }
    let new_fields = new_field_names(&metadata.schema, [schema]).len();
    check_field_limit(stream_name, metadata.schema.len() + new_fields, limit)?;
    if is_first_event {
        merge_into_schema(metadata.schema_mut(), schema).map_err(StagingError::from)?;
    } else {
        if new_fields == 0 {
            return Ok(false);
        }
        // Only add the missing fields: a header field sharing a name with a
        // typed stream field was never merged and must not fail the event.
        add_missing_fields(metadata.schema_mut(), schema);
    }
    Ok(true)
}

/// Checks the union of several events' schemas against the stream's field
/// limit and commits all of them under a single write lock, applying the same
/// per-event rules as `commit_ingested_schema` (merge first events, add only
/// missing fields for others, never grow a static schema).
///
/// Either every schema is committed or none is, so a request yielding several
/// events reserves its fields before staging any event. The events can then
/// be processed without a further limit check, so the request cannot fail on
/// the limit partway even if concurrent requests add fields meanwhile.
///
/// Returns whether the schema was committed.
pub(crate) fn commit_ingested_schemas(
    stream_name: &str,
    metadata: &RwLock<LogStreamMetadata>,
    schemas: &[(SchemaRef, bool)],
    limit: usize,
) -> Result<bool, EventError> {
    let any_first_event = schemas.iter().any(|(_, is_first)| *is_first);
    {
        let metadata = metadata.read().expect(LOCK_EXPECT);
        let new_fields = check_schemas_locked(
            stream_name,
            &metadata,
            schemas.iter().map(|(schema, _)| &**schema),
            limit,
        )?;
        if metadata.static_schema_flag || (new_fields == 0 && !any_first_event) {
            return Ok(false);
        }
    }

    let _span = info_span!("commit_ingested_schemas", stream_name).entered();
    let mut metadata = metadata.write().expect(LOCK_EXPECT);
    let new_fields = check_schemas_locked(
        stream_name,
        &metadata,
        schemas.iter().map(|(schema, _)| &**schema),
        limit,
    )?;
    if metadata.static_schema_flag || (new_fields == 0 && !any_first_event) {
        return Ok(false);
    }
    // Build the result on a copy so a merge failure leaves the schema as is.
    let mut merged = metadata.schema.clone();
    for (schema, is_first_event) in schemas {
        if *is_first_event {
            merge_into_schema(&mut merged, schema).map_err(StagingError::from)?;
        } else {
            add_missing_fields(&mut merged, schema);
        }
    }
    *metadata.schema_mut() = merged;
    Ok(true)
}

/// Checks that the stream's fields together with every schema in `schemas`
/// stay within `limit`, counting each new field name once.
///
/// For static-schema streams only the stored schema is checked, since
/// ingestion cannot grow it.
///
/// It does not reserve room; use `commit_ingested_schemas` for that.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn check_ingested_schemas(
    stream_name: &str,
    metadata: &RwLock<LogStreamMetadata>,
    schemas: &[SchemaRef],
    limit: usize,
) -> Result<(), EventError> {
    let metadata = metadata.read().expect(LOCK_EXPECT);
    check_schemas_locked(
        stream_name,
        &metadata,
        schemas.iter().map(|schema| &**schema),
        limit,
    )
    .map(|_| ())
}

/// Checks `schemas` against the limit given already locked stream metadata,
/// returning the number of new field names (always 0 for static schemas).
fn check_schemas_locked<'a>(
    stream_name: &str,
    metadata: &LogStreamMetadata,
    schemas: impl IntoIterator<Item = &'a Schema>,
    limit: usize,
) -> Result<usize, EventError> {
    if metadata.static_schema_flag {
        check_field_limit(stream_name, metadata.schema.len(), limit)?;
        return Ok(0);
    }
    let new_fields = new_field_names(&metadata.schema, schemas).len();
    check_field_limit(stream_name, metadata.schema.len() + new_fields, limit)?;
    Ok(new_fields)
}

/// Whether `schema` has any field name that `current` lacks.
fn has_new_fields(current: &HashMap<String, Arc<Field>>, schema: &Schema) -> bool {
    schema
        .fields()
        .iter()
        .any(|field| !current.contains_key(field.name()))
}

/// Adds the fields of `schema` whose names `map` lacks, leaving existing
/// fields untouched.
fn add_missing_fields(map: &mut HashMap<String, Arc<Field>>, schema: &Schema) {
    for field in schema.fields() {
        if !map.contains_key(field.name()) {
            map.insert(field.name().clone(), field.clone());
        }
    }
}

/// Names of the fields in `schemas` that `current` lacks, without duplicates.
fn new_field_names<'a>(
    current: &HashMap<String, Arc<Field>>,
    schemas: impl IntoIterator<Item = &'a Schema>,
) -> HashSet<&'a str> {
    schemas
        .into_iter()
        .flat_map(|schema| schema.fields().iter())
        .map(|field| field.name().as_str())
        .filter(|name| !current.contains_key(*name))
        .collect()
}

fn check_field_limit(stream_name: &str, total: usize, limit: usize) -> Result<(), EventError> {
    if total > limit {
        return Err(EventError::FieldsCountLimitExceeded(
            stream_name.to_owned(),
            total,
            limit,
        ));
    }
    Ok(())
}

fn merge_into_schema(
    map: &mut HashMap<String, Arc<Field>>,
    schema: &Schema,
) -> Result<(), ArrowError> {
    let current_schema = Schema::new(map.values().cloned().collect::<Fields>());
    let schema = Schema::try_merge(vec![current_schema, schema.clone()])?;
    map.clear();
    map.extend(schema.fields.iter().map(|f| (f.name().clone(), f.clone())));
    Ok(())
}

pub mod error {

    use crate::{parseable::StagingError, storage::ObjectStorageError};

    #[derive(Debug, thiserror::Error)]
    pub enum EventError {
        #[error("Staging Failed: {0}")]
        Staging(#[from] StagingError),
        #[error("ObjectStorage Error: {0}")]
        ObjectStorage(#[from] ObjectStorageError),
        #[error(
            "Failed to ingest events in dataset {0}. Total number of fields {1} exceeds the permissible limit of {2}."
        )]
        FieldsCountLimitExceeded(String, usize, usize),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        fmt::Debug,
        sync::{Arc, Barrier, RwLock},
        thread,
    };

    use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
    use chrono::Utc;
    use serde_json::{Value, json};

    use super::{
        DEFAULT_TIMESTAMP_KEY, check_ingested_schemas, commit_ingested_schema,
        commit_ingested_schemas, error::EventError, merge_into_schema,
    };
    use crate::{
        event::format::{EventFormat, json},
        metadata::{LogStreamMetadata, SchemaVersion},
    };

    const STREAM: &str = "logs";

    fn schema_key(fields: &[(&str, DataType)]) -> String {
        let fields: Vec<Arc<Field>> = fields
            .iter()
            .map(|(name, data_type)| Arc::new(Field::new(*name, data_type.clone(), true)))
            .collect();
        super::get_schema_key(&fields)
    }

    /// Batches that cannot share an Arrow file must not share a staging key.
    #[test]
    fn schema_key_distinguishes_types_and_name_boundaries() {
        // Same name, another type.
        assert_ne!(
            schema_key(&[("v", DataType::Float64)]),
            schema_key(&[("v", DataType::Utf8)])
        );
        // Same concatenated names, split at another boundary.
        assert_ne!(
            schema_key(&[("ab", DataType::Utf8), ("c", DataType::Utf8)]),
            schema_key(&[("a", DataType::Utf8), ("bc", DataType::Utf8)])
        );
        // The same types attached to other names.
        assert_ne!(
            schema_key(&[("a", DataType::Utf8), ("b", DataType::Float64)]),
            schema_key(&[("a", DataType::Float64), ("b", DataType::Utf8)])
        );
        // A name is not confused with the type next to it.
        assert_ne!(
            schema_key(&[("a", DataType::Utf8)]),
            schema_key(&[("a", DataType::Utf8), ("", DataType::Utf8)])
        );
        // Nested and parameterised types count too.
        let list = |item: DataType| DataType::List(Arc::new(Field::new_list_field(item, true)));
        assert_ne!(
            schema_key(&[("l", list(DataType::Utf8))]),
            schema_key(&[("l", list(DataType::Float64))])
        );
        assert_ne!(
            schema_key(&[("t", DataType::Timestamp(TimeUnit::Millisecond, None))]),
            schema_key(&[("t", DataType::Timestamp(TimeUnit::Second, None))])
        );
    }

    /// The key is a function of the name/type set alone: stable across calls
    /// and field order, and a single file-name component.
    #[test]
    fn schema_key_is_stable_and_order_independent() {
        let forward = schema_key(&[("a", DataType::Utf8), ("b", DataType::Float64)]);
        let reverse = schema_key(&[("b", DataType::Float64), ("a", DataType::Utf8)]);
        assert_eq!(forward, reverse);
        assert_eq!(
            forward,
            schema_key(&[("a", DataType::Utf8), ("b", DataType::Float64)])
        );
        assert!(!forward.is_empty());
        assert!(forward.chars().all(|c| c.is_ascii_hexdigit()), "{forward}");
    }

    #[test]
    fn schema_key_matches_the_original_staging_key() {
        use itertools::Itertools;
        use std::hash::Hash;

        let original = |fields: &[Arc<Field>]| {
            let mut hasher = xxhash_rust::xxh3::Xxh3::new();
            for field in fields.iter().sorted_by_key(|f| f.name()) {
                hasher.update(field.name().as_bytes());
                hasher.update(&[0xFF]);
                field.data_type().hash(&mut hasher);
                hasher.update(&[0xFE]);
            }
            format!("{:x}", hasher.digest())
        };
        assert_eq!(super::get_schema_key(&[]), original(&[]));
        // Include repeated names with different types to exercise stable sorting,
        // and enough field names to cover hashes with omitted leading zeroes.
        let mut saw_short_key = false;
        for i in 0..128 {
            let mut fields = [
                Arc::new(Field::new("a", DataType::Utf8, true)),
                Arc::new(Field::new("a", DataType::Int32, true)),
                Arc::new(Field::new(format!("z{i}"), DataType::Boolean, true)),
            ];
            let expected = original(&fields);
            saw_short_key |= expected.len() < 16;
            assert_eq!(super::get_schema_key(&fields), expected);
            fields.rotate_right(1);
            assert_eq!(super::get_schema_key(&fields), expected);
        }
        assert!(saw_short_key);
    }

    #[test]
    fn storage_schema_merge_skips_writes_and_preserves_widening() {
        let metadata = metadata(vec![Field::new("value", DataType::Null, true)]);
        let original = Schema::new(vec![Field::new("value", DataType::Null, true)]);
        // Holding a read lock makes an accidental write lock deadlock.
        let guard = metadata.read().unwrap();
        assert!(!super::commit_schema_to_metadata(&metadata, &original).unwrap());
        drop(guard);
        let added = Schema::new(vec![
            Field::new("value", DataType::Utf8, true),
            Field::new("remote", DataType::Int64, true),
        ]);
        assert!(super::commit_schema_to_metadata(&metadata, &added).unwrap());
        assert_eq!(
            metadata.read().unwrap().schema["value"].data_type(),
            &DataType::Utf8
        );
        assert!(!super::commit_schema_to_metadata(&metadata, &added).unwrap());
        let conflict = Schema::new(vec![Field::new("remote", DataType::Boolean, true)]);
        assert!(super::commit_schema_to_metadata(&metadata, &conflict).is_err());
        assert_eq!(field_names(&metadata), vec!["remote", "value"]);
    }

    fn p_timestamp() -> Field {
        Field::new(
            DEFAULT_TIMESTAMP_KEY,
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        )
    }

    fn utf8_fields(prefix: &str, count: usize) -> Vec<Field> {
        (0..count)
            .map(|i| Field::new(format!("{prefix}{i}"), DataType::Utf8, true))
            .collect()
    }

    fn metadata(fields: Vec<Field>) -> RwLock<LogStreamMetadata> {
        RwLock::new(LogStreamMetadata {
            schema: fields
                .into_iter()
                .map(|field| (field.name().clone(), Arc::new(field)))
                .collect(),
            ..Default::default()
        })
    }

    fn field_names(metadata: &RwLock<LogStreamMetadata>) -> Vec<String> {
        let mut names: Vec<_> = metadata.read().unwrap().schema.keys().cloned().collect();
        names.sort();
        names
    }

    /// A record with a string value for each of the given keys.
    fn record(prefix: &str, count: usize) -> Value {
        Value::Object(
            (0..count)
                .map(|i| (format!("{prefix}{i}"), json!("v")))
                .collect(),
        )
    }

    /// The schema and first-event flag ingestion derives for `json` against
    /// the stream's current schema, including the generated `p_` and header
    /// fields.
    fn event_schema(
        metadata: &RwLock<LogStreamMetadata>,
        json: Value,
        headers: &[(&str, &str)],
    ) -> (SchemaRef, bool) {
        let stream_schema = metadata.read().unwrap().schema.clone();
        let static_schema_flag = metadata.read().unwrap().static_schema_flag;
        let headers: HashMap<String, String> = headers
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let (rb, is_first_event) = json::Event::new(json, Utc::now())
            .into_recordbatch(
                &stream_schema,
                static_schema_flag,
                None,
                SchemaVersion::V1,
                &headers,
                false,
            )
            .unwrap();
        (rb.schema(), is_first_event)
    }

    /// The batch ingestion stages for `json` sent with `headers` (custom
    /// fields, as the `x-p-<name>` headers become) to a stream with this
    /// metadata.
    fn event_batch(
        metadata: &RwLock<LogStreamMetadata>,
        json: Value,
        headers: &[(&str, &str)],
    ) -> arrow_array::RecordBatch {
        let stream_schema = metadata.read().unwrap().schema.clone();
        let static_schema_flag = metadata.read().unwrap().static_schema_flag;
        let headers: HashMap<String, String> = headers
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        json::Event::new(json, Utc::now())
            .into_recordbatch(
                &stream_schema,
                static_schema_flag,
                None,
                SchemaVersion::V1,
                &headers,
                false,
            )
            .unwrap()
            .0
    }

    /// A custom header named like a field the stream already has with another
    /// type used to be staged as text under that name: a column contradicting
    /// the stream's schema, which conversion could not merge with the
    /// stream's other data. The header's value is now stored in the stream's
    /// type when it can be, and the header field is left out of the event when
    /// it cannot. The body's data is kept and the request is accepted either
    /// way, on dynamic and on static-schema streams.
    #[test]
    fn header_named_like_a_typed_field_takes_its_type_or_is_left_out() {
        use arrow_array::{Array, Float64Array, Int64Array, StringArray};

        for static_schema in [false, true] {
            let stream = metadata(vec![
                p_timestamp(),
                Field::new("level", DataType::Int64, true),
                Field::new("ratio", DataType::Float64, true),
                Field::new("msg", DataType::Utf8, true),
                Field::new("env", DataType::Utf8, true),
            ]);
            stream.write().unwrap().static_schema_flag = static_schema;
            let msg = |rb: &arrow_array::RecordBatch| {
                rb.column_by_name("msg")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(0)
                    .to_owned()
            };

            // Values the fields' types can hold are stored in those types.
            let rb = event_batch(
                &stream,
                json!({"msg": "hello"}),
                &[("level", "30"), ("ratio", "0.5"), ("env", "prod")],
            );
            assert_eq!(rb.num_rows(), 1);
            assert_eq!(msg(&rb), "hello");
            let level = rb.column_by_name("level").unwrap();
            let level = level.as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(level.value(0), 30);
            let ratio = rb.column_by_name("ratio").unwrap();
            let ratio = ratio.as_any().downcast_ref::<Float64Array>().unwrap();
            assert_eq!(ratio.value(0), 0.5);
            // A header for a text field is text, as before.
            let env = rb.column_by_name("env").unwrap();
            assert_eq!(env.data_type(), &DataType::Utf8);
            assert_eq!(env.null_count(), 0);

            // A value the field's type cannot hold: the header field is left
            // out, the rest of the event is unchanged.
            let rb = event_batch(
                &stream,
                json!({"msg": "hello"}),
                &[("level", "debug"), ("ratio", "0.5")],
            );
            assert_eq!(rb.num_rows(), 1);
            assert_eq!(msg(&rb), "hello");
            assert!(rb.column_by_name("level").is_none());
            assert!(rb.column_by_name("ratio").is_some());

            // Whatever the header held, no column of the event contradicts
            // the stream, and committing it leaves the stream's types alone.
            for field in rb.schema().fields() {
                let committed = &stream.read().unwrap().schema[field.name()];
                assert_eq!(field.data_type(), committed.data_type(), "{field:?}");
            }
            commit_ingested_schema(STREAM, &stream, &rb.schema(), 10, false).unwrap();
            assert_eq!(
                stream.read().unwrap().schema["level"].data_type(),
                &DataType::Int64
            );
        }
    }

    /// A header field that is left out is counted for its stream, where the
    /// event is built for a stream; one that is applied is not.
    #[test]
    fn header_fields_left_out_are_counted_per_stream() {
        use crate::{handlers::TelemetryType, parseable::DEFAULT_TENANT, storage::StreamType};

        let name = "header-fields-counted";
        let schema = metadata(vec![
            p_timestamp(),
            Field::new("level", DataType::Int64, true),
            Field::new("msg", DataType::Utf8, true),
        ])
        .read()
        .unwrap()
        .schema
        .clone();
        let counted = || {
            crate::metrics::HEADER_FIELDS_NOT_APPLIED
                .with_label_values(&[name, DEFAULT_TENANT])
                .get()
        };
        for (level, left_out) in [("30", 0), ("debug", 1), ("warn", 2)] {
            let headers = HashMap::from([("level".to_string(), level.to_string())]);
            json::Event::new(json!({"msg": "hello"}), Utc::now())
                .into_event(
                    name.to_string(),
                    0,
                    &schema,
                    false,
                    None,
                    None,
                    SchemaVersion::V1,
                    StreamType::UserDefined,
                    &headers,
                    TelemetryType::Logs,
                    &None,
                    false,
                )
                .unwrap();
            assert_eq!(counted(), left_out, "{level}");
        }
    }

    /// The same through staging and conversion, on a static-schema stream
    /// whose `level` is an integer: events with `level` in the body, with a
    /// numeric `x-p-level` header and with a non-numeric one share an event
    /// minute. On `e2d5bfa6` the header events were staged with `level` as
    /// text next to the integer one and the conversion of that minute
    /// panicked. Every row is now converted into one Parquet file with an
    /// integer `level`, and nothing is quarantined.
    #[test]
    fn header_fields_on_a_typed_field_convert_with_the_rest_of_the_minute() {
        use arrow_array::{Array, Int64Array};
        use chrono::NaiveDate;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        use crate::{cli::Options, parseable::Stream, storage::StreamType};

        let known = metadata(vec![
            p_timestamp(),
            Field::new("level", DataType::Int64, true),
            Field::new("msg", DataType::Utf8, true),
        ]);
        known.write().unwrap().static_schema_flag = true;
        let dir = temp_dir::TempDir::new().unwrap();
        let stream = Stream::new(
            Arc::new(Options {
                local_staging_path: dir.path().to_path_buf(),
                row_group_size: 1048576,
                ..Default::default()
            }),
            "header-fields",
            LogStreamMetadata {
                schema: known.read().unwrap().schema.clone(),
                static_schema_flag: true,
                ..Default::default()
            },
            None,
            &None,
        );
        let minute = NaiveDate::from_ymd_opt(2020, 1, 2)
            .unwrap()
            .and_hms_opt(12, 34, 30)
            .unwrap();
        for (body, headers) in [
            (json!({"level": 5, "msg": "body"}), vec![]),
            (json!({"msg": "numeric header"}), vec![("level", "7")]),
            (json!({"msg": "text header"}), vec![("level", "debug")]),
        ] {
            let rb = event_batch(&known, body, &headers);
            stream
                .push(
                    &super::get_schema_key(&rb.schema().fields),
                    &rb,
                    minute,
                    &HashMap::new(),
                    StreamType::UserDefined,
                )
                .unwrap();
        }
        stream.flush(true).unwrap();
        stream
            .convert_disk_files_to_parquet(None, None, false, true, &None)
            .unwrap();

        assert!(!stream.data_path.join("quarantine").exists());
        let parquet_files = stream.parquet_files();
        assert_eq!(parquet_files.len(), 1);
        let reader = ParquetRecordBatchReaderBuilder::try_new(
            std::fs::File::open(&parquet_files[0]).unwrap(),
        )
        .unwrap()
        .build()
        .unwrap();
        let mut levels = Vec::new();
        for batch in reader {
            let batch = batch.unwrap();
            let level = batch.column_by_name("level").unwrap();
            let level = level.as_any().downcast_ref::<Int64Array>().unwrap();
            levels.extend(level.iter());
        }
        levels.sort_unstable();
        assert_eq!(levels, vec![None, Some(5), Some(7)]);
    }

    /// Commits `json` as ingestion would, returning whether the schema changed.
    fn ingest(
        metadata: &RwLock<LogStreamMetadata>,
        json: Value,
        headers: &[(&str, &str)],
        limit: usize,
    ) -> Result<bool, EventError> {
        let (schema, is_first_event) = event_schema(metadata, json, headers);
        commit_ingested_schema(STREAM, metadata, &schema, limit, is_first_event)
    }

    fn assert_limit_error<T: Debug>(result: Result<T, EventError>, total: usize, limit: usize) {
        match result {
            Err(EventError::FieldsCountLimitExceeded(name, t, l)) => {
                assert_eq!((name.as_str(), t, l), (STREAM, total, limit));
            }
            other => panic!("expected a field limit error, got {other:?}"),
        }
    }

    #[test]
    fn accepts_event_reaching_exactly_the_limit() {
        // 9 fields plus the generated p_timestamp
        let stream = metadata(vec![]);
        assert!(ingest(&stream, record("f", 9), &[], 10).unwrap());
        assert_eq!(field_names(&stream).len(), 10);
        assert!(field_names(&stream).contains(&DEFAULT_TIMESTAMP_KEY.to_owned()));

        // Known fields at exactly the limit keep being accepted
        assert!(!ingest(&stream, record("f", 9), &[], 10).unwrap());
        assert_eq!(field_names(&stream).len(), 10);
    }

    #[test]
    fn rejects_event_one_field_over_the_limit() {
        let stream = metadata(vec![]);
        assert_limit_error(ingest(&stream, record("f", 9), &[], 9), 10, 9);
        assert!(field_names(&stream).is_empty());
    }

    #[test]
    fn rejects_huge_single_event_on_empty_stream() {
        let stream = metadata(vec![]);
        assert_limit_error(ingest(&stream, record("f", 1500), &[], 1000), 1501, 1000);
        assert!(field_names(&stream).is_empty());
    }

    #[test]
    fn unlimited_commit_accepts_wide_and_over_limit_streams() {
        // The connector path commits with no effective limit
        let stream = metadata(vec![]);
        assert!(ingest(&stream, record("f", 1500), &[], usize::MAX).unwrap());
        assert_eq!(field_names(&stream).len(), 1501);
        assert!(ingest(&stream, record("g", 5), &[], usize::MAX).unwrap());
        assert_eq!(field_names(&stream).len(), 1506);
    }

    #[test]
    fn rejects_disjoint_batches_once_they_add_up_past_the_limit() {
        let stream = metadata(vec![]);
        // p_timestamp + 3 + 3 + 3 = 10
        for prefix in ["a", "b", "c"] {
            assert!(ingest(&stream, record(prefix, 3), &[], 10).unwrap());
        }
        let before = field_names(&stream);
        assert_eq!(before.len(), 10);

        assert_limit_error(ingest(&stream, record("d", 3), &[], 10), 13, 10);
        assert_eq!(field_names(&stream), before);
    }

    #[test]
    fn counts_existing_and_repeated_fields_once() {
        let mut fields = utf8_fields("f", 5);
        fields.push(p_timestamp());
        let stream = metadata(fields);
        // Overlaps the stream on f0..f4 and p_timestamp; only f5..f8 are new
        assert!(ingest(&stream, record("f", 9), &[], 10).unwrap());
        assert_eq!(field_names(&stream).len(), 10);

        // The same names repeated across schemas count once
        let schema: SchemaRef = Arc::new(Schema::new(utf8_fields("g", 3)));
        let schemas = [schema.clone(), schema.clone(), schema];
        let stream = metadata(vec![p_timestamp()]);
        check_ingested_schemas(STREAM, &stream, &schemas, 4).unwrap();
        assert_limit_error(check_ingested_schemas(STREAM, &stream, &schemas, 3), 4, 3);
    }

    #[test]
    fn counts_generated_header_and_typed_sibling_fields() {
        let stream = metadata(vec![
            p_timestamp(),
            Field::new("count", DataType::Int64, true),
        ]);
        let json = json!({"count": "not a number", "msg": "hello"});
        let headers = [("p_user_agent", "curl"), ("env", "prod")];

        let (schema, is_first_event) = event_schema(&stream, json, &headers);
        assert!(is_first_event);
        let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        let sibling = names
            .iter()
            .find(|name| name.starts_with("count_"))
            .unwrap_or_else(|| panic!("no typed sibling for count in {names:?}"));
        assert!(!names.contains(&"count"), "{names:?}");
        // p_timestamp and count already exist; the sibling, msg and both
        // header fields are new
        let new_fields = [*sibling, "msg", "p_user_agent", "env"];
        assert!(
            new_fields.iter().all(|name| names.contains(name)),
            "{names:?}"
        );
        assert_eq!(names.len(), 5, "{names:?}");

        assert_limit_error(
            commit_ingested_schema(STREAM, &stream, &schema, 5, is_first_event),
            6,
            5,
        );
        assert_eq!(field_names(&stream).len(), 2);

        assert!(commit_ingested_schema(STREAM, &stream, &schema, 6, is_first_event).unwrap());
        assert_eq!(field_names(&stream).len(), 6);
        // The original field keeps its type
        assert_eq!(
            stream.read().unwrap().schema["count"].data_type(),
            &DataType::Int64
        );
    }

    #[test]
    fn known_schema_event_counts_and_keeps_new_header_fields() {
        let stream = metadata(vec![p_timestamp(), Field::new("msg", DataType::Utf8, true)]);
        let json = json!({"msg": "hello"});
        let headers = [("env", "prod")];

        let (_, is_first_event) = event_schema(&stream, json.clone(), &headers);
        assert!(
            !is_first_event,
            "a known-schema event should not be a first event"
        );

        assert_limit_error(ingest(&stream, json.clone(), &headers, 2), 3, 2);
        assert_eq!(field_names(&stream).len(), 2);

        assert!(ingest(&stream, json.clone(), &headers, 3).unwrap());
        assert!(field_names(&stream).contains(&"env".to_owned()));

        // Nothing new the second time, so nothing is committed
        assert!(!ingest(&stream, json, &headers, 3).unwrap());
    }

    #[test]
    fn known_schema_event_only_adds_missing_fields() {
        // An event's field named like a typed stream field is not merged with
        // it. Ingestion no longer stages such a field for a custom header
        // (see `header_named_like_a_typed_field_takes_its_type_or_is_left_out`);
        // the commit still must not fail the event if one reaches it.
        let stream = metadata(vec![
            p_timestamp(),
            Field::new("level", DataType::Int64, true),
        ]);
        let schema = Schema::new(vec![
            p_timestamp(),
            Field::new("level", DataType::Utf8, true),
            Field::new("env", DataType::Utf8, true),
        ]);

        assert!(commit_ingested_schema(STREAM, &stream, &schema, 10, false).unwrap());
        let stream = stream.read().unwrap();
        assert_eq!(stream.schema["level"].data_type(), &DataType::Int64);
        assert_eq!(stream.schema["env"].data_type(), &DataType::Utf8);
    }

    #[test]
    fn static_schema_known_event_ignores_uncommitted_header_fields() {
        let stream = metadata(vec![p_timestamp(), Field::new("msg", DataType::Utf8, true)]);
        stream.write().unwrap().static_schema_flag = true;
        let json = json!({"msg": "hello"});
        let headers = [("env", "prod"), ("p_user_agent", "curl")];

        // The stored schema is exactly at the limit; header fields are never
        // committed to a static schema, so they must not count, every time.
        assert!(!ingest(&stream, json.clone(), &headers, 2).unwrap());
        assert!(!ingest(&stream, json.clone(), &headers, 2).unwrap());
        assert_eq!(field_names(&stream).len(), 2);

        // The whole-request check ignores them too
        let (schema, _) = event_schema(&stream, json.clone(), &headers);
        check_ingested_schemas(STREAM, &stream, &[schema], 2).unwrap();

        // A static schema already over the limit is still rejected
        assert_limit_error(ingest(&stream, json, &headers, 1), 2, 1);
        assert_eq!(field_names(&stream).len(), 2);
    }

    #[test]
    fn static_schema_first_event_neither_counts_nor_merges_extra_fields() {
        let stream = metadata(vec![p_timestamp(), Field::new("msg", DataType::Utf8, true)]);
        stream.write().unwrap().static_schema_flag = true;
        let schema = Schema::new(vec![
            p_timestamp(),
            Field::new("msg", DataType::Utf8, true),
            Field::new("p_user_agent", DataType::Utf8, true),
            Field::new("env", DataType::Utf8, true),
        ]);

        // Treated like a non-first event: the stored schema is at the limit
        // and must not grow.
        assert!(!commit_ingested_schema(STREAM, &stream, &schema, 2, true).unwrap());
        assert!(!commit_ingested_schema(STREAM, &stream, &schema, 2, false).unwrap());
        assert!(!commit_ingested_schemas(STREAM, &stream, &[(Arc::new(schema), true)], 2).unwrap());
        assert_eq!(field_names(&stream).len(), 2);
    }

    #[test]
    fn over_limit_stream_rejects_ingestion_but_stays_recoverable() {
        let mut wide = utf8_fields("f", 19);
        wide.push(p_timestamp());
        let wide_schema = Schema::new(wide);

        // Startup load and query refresh merge without a limit
        let stream = metadata(vec![]);
        merge_into_schema(stream.write().unwrap().schema_mut(), &wide_schema).unwrap();
        let before = field_names(&stream);
        assert_eq!(before.len(), 20);

        // Known fields only, on both event paths
        let known = Schema::new(vec![p_timestamp(), Field::new("f0", DataType::Utf8, true)]);
        assert_limit_error(
            commit_ingested_schema(STREAM, &stream, &known, 10, false),
            20,
            10,
        );
        assert_limit_error(
            commit_ingested_schema(STREAM, &stream, &known, 10, true),
            20,
            10,
        );
        // A new field
        assert_limit_error(ingest(&stream, record("g", 1), &[], 10), 21, 10);
        assert_limit_error(
            check_ingested_schemas(STREAM, &stream, &[Arc::new(known)], 10),
            20,
            10,
        );

        assert_eq!(field_names(&stream), before);
    }

    #[test]
    fn whole_request_check_rejects_union_of_events() {
        let stream = metadata(vec![p_timestamp()]);
        let a: SchemaRef = Arc::new(Schema::new(utf8_fields("a", 6)));
        let b: SchemaRef = Arc::new(Schema::new(utf8_fields("b", 6)));

        // Each event fits on its own; together they do not
        check_ingested_schemas(STREAM, &stream, std::slice::from_ref(&a), 12).unwrap();
        check_ingested_schemas(STREAM, &stream, std::slice::from_ref(&b), 12).unwrap();
        assert_limit_error(check_ingested_schemas(STREAM, &stream, &[a, b], 12), 13, 12);
        assert_eq!(field_names(&stream).len(), 1);
    }

    #[test]
    fn whole_request_commit_is_all_or_nothing() {
        let stream = metadata(vec![p_timestamp()]);
        let a: SchemaRef = Arc::new(Schema::new(utf8_fields("a", 6)));
        let b: SchemaRef = Arc::new(Schema::new(utf8_fields("b", 6)));

        // The union does not fit: nothing is committed
        assert_limit_error(
            commit_ingested_schemas(STREAM, &stream, &[(a.clone(), true), (b.clone(), true)], 12),
            13,
            12,
        );
        assert_eq!(field_names(&stream).len(), 1);

        // The union fits: everything is committed at once, so processing the
        // events afterwards adds nothing and cannot hit the limit
        assert!(
            commit_ingested_schemas(
                STREAM,
                &stream,
                &[(a.clone(), true), (b.clone(), false)],
                13
            )
            .unwrap()
        );
        assert_eq!(field_names(&stream).len(), 13);
        assert!(!commit_ingested_schema(STREAM, &stream, &b, 13, false).unwrap());
        // Nothing new: no commit
        assert!(!commit_ingested_schemas(STREAM, &stream, &[(b, false)], 13).unwrap());

        // A type conflict in any event leaves the schema untouched
        let before = field_names(&stream);
        let c: SchemaRef = Arc::new(Schema::new(utf8_fields("c", 1)));
        let conflict: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("a0", DataType::Int64, true)]));
        let result = commit_ingested_schemas(STREAM, &stream, &[(c, true), (conflict, true)], 100);
        assert!(matches!(result, Err(EventError::Staging(_))), "{result:?}");
        assert_eq!(field_names(&stream), before);
    }

    #[test]
    fn rejected_type_conflict_leaves_schema_unmodified() {
        let stream = metadata(vec![p_timestamp(), Field::new("a", DataType::Int64, true)]);
        let before = field_names(&stream);
        let schema = Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Utf8, true),
        ]);

        let result = commit_ingested_schema(STREAM, &stream, &schema, 10, true);
        assert!(matches!(result, Err(EventError::Staging(_))), "{result:?}");
        assert_eq!(field_names(&stream), before);
    }

    #[test]
    fn concurrent_writers_cannot_exceed_the_limit_together() {
        const WRITERS: usize = 16;
        // Room for exactly 4 writers adding 3 fields each
        const LIMIT: usize = 1 + 3 * 4;

        let stream = metadata(vec![p_timestamp()]);
        let barrier = Barrier::new(WRITERS);
        let results: Vec<_> = thread::scope(|scope| {
            let handles: Vec<_> = (0..WRITERS)
                .map(|writer| {
                    let (stream, barrier) = (&stream, &barrier);
                    scope.spawn(move || {
                        let schema = Schema::new(utf8_fields(&format!("w{writer}_"), 3));
                        barrier.wait();
                        commit_ingested_schema(STREAM, stream, &schema, LIMIT, true)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

        let accepted = results.iter().filter(|r| r.is_ok()).count();
        assert_eq!(accepted, 4);
        for result in results.into_iter().filter(Result::is_err) {
            assert_limit_error(result, LIMIT + 3, LIMIT);
        }
        assert_eq!(field_names(&stream).len(), LIMIT);
    }

    #[test]
    fn concurrent_writers_of_the_same_fields_all_fit() {
        const WRITERS: usize = 8;
        const LIMIT: usize = 13;

        let stream = metadata(vec![p_timestamp()]);
        let barrier = Barrier::new(WRITERS);
        thread::scope(|scope| {
            for _ in 0..WRITERS {
                let (stream, barrier) = (&stream, &barrier);
                scope.spawn(move || {
                    let schema = Schema::new(utf8_fields("f", LIMIT - 1));
                    barrier.wait();
                    commit_ingested_schema(STREAM, stream, &schema, LIMIT, true).unwrap();
                });
            }
        });
        assert_eq!(field_names(&stream).len(), LIMIT);
    }

    #[test]
    fn process_on_stream_matches_process_including_field_limits_and_schema_staging() {
        use crate::{
            cli::Options,
            handlers::TelemetryType,
            parseable::{PARSEABLE, Stream, install_default_test_parseable},
            storage::StreamType,
        };

        install_default_test_parseable();

        let make_event = |stream_name: &str,
                          rb: arrow_array::RecordBatch,
                          is_first_event: bool,
                          stream_type: StreamType| super::Event {
            stream_name: stream_name.to_owned(),
            rb,
            origin_format: "json",
            origin_size: 42,
            is_first_event,
            parsed_timestamp: Utc::now().naive_utc(),
            time_partition: None,
            custom_partition_values: HashMap::new(),
            stream_type,
            telemetry_type: TelemetryType::Logs,
            tenant_id: None,
        };

        // Part A: Parity between `Event::process` / `Event::process_without_field_limit`
        // and their `_on_stream` counterparts on registered streams.
        let suffix = ulid::Ulid::new().to_string().to_lowercase();
        let name_process = format!("evt_proc_{suffix}");
        let name_on_stream = format!("evt_on_stream_{suffix}");
        let dir_process = temp_dir::TempDir::new().unwrap();
        let dir_on_stream = temp_dir::TempDir::new().unwrap();
        let stream_process = Stream::new(
            Arc::new(Options {
                local_staging_path: dir_process.path().to_path_buf(),
                ..Default::default()
            }),
            &name_process,
            LogStreamMetadata {
                schema_version: SchemaVersion::V1,
                ..Default::default()
            },
            None,
            &None,
        );
        let stream_on_stream = Stream::new(
            Arc::new(Options {
                local_staging_path: dir_on_stream.path().to_path_buf(),
                ..Default::default()
            }),
            &name_on_stream,
            LogStreamMetadata {
                schema_version: SchemaVersion::V1,
                ..Default::default()
            },
            None,
            &None,
        );
        {
            let mut map = PARSEABLE.streams.write().unwrap();
            let tenant_map = map
                .entry(crate::parseable::DEFAULT_TENANT.to_owned())
                .or_default();
            tenant_map.insert(name_process.clone(), stream_process.clone());
            tenant_map.insert(name_on_stream.clone(), stream_on_stream.clone());
        }

        // `Event::process` and `Event::process_on_stream` must agree identically
        // against `PARSEABLE.options.dataset_fields_allowed_limit`.
        let initial_rb = event_batch(&stream_process.metadata, json!({"msg": "hello"}), &[]);
        let res_process = make_event(
            &name_process,
            initial_rb.clone(),
            true,
            StreamType::UserDefined,
        )
        .process();
        let res_on_stream = make_event(
            &name_on_stream,
            initial_rb.clone(),
            true,
            StreamType::UserDefined,
        )
        .process_on_stream(&stream_on_stream);
        match (&res_process, &res_on_stream) {
            (Ok(()), Ok(())) => {
                assert_eq!(stream_process.get_schema(), stream_on_stream.get_schema());
                assert_eq!(
                    stream_process.get_schemas_if_present().unwrap(),
                    stream_on_stream.get_schemas_if_present().unwrap()
                );
            }
            (
                Err(EventError::FieldsCountLimitExceeded(_, t1, l1)),
                Err(EventError::FieldsCountLimitExceeded(_, t2, l2)),
            ) => {
                assert_eq!((t1, l1), (t2, l2));
            }
            other => panic!("process vs process_on_stream diverged: {other:?}"),
        }

        // `process_without_field_limit` vs `process_without_field_limit_on_stream`
        // always commits, stages the schema file, and pushes rows identically.
        make_event(
            &name_process,
            initial_rb.clone(),
            true,
            StreamType::UserDefined,
        )
        .process_without_field_limit()
        .unwrap();
        make_event(&name_on_stream, initial_rb, true, StreamType::UserDefined)
            .process_without_field_limit_on_stream(&stream_on_stream)
            .unwrap();

        assert_eq!(stream_process.get_schema(), stream_on_stream.get_schema());
        assert_eq!(
            stream_process.get_schemas_if_present().unwrap(),
            stream_on_stream.get_schemas_if_present().unwrap()
        );
        assert!(
            !stream_on_stream
                .get_schemas_if_present()
                .unwrap()
                .is_empty(),
            "schema file must be staged after first-event commit"
        );

        // Second event with an additional header field (non-first event)
        let second_rb = event_batch(
            &stream_process.metadata,
            json!({"msg": "world"}),
            &[("env", "prod")],
        );
        make_event(
            &name_process,
            second_rb.clone(),
            false,
            StreamType::UserDefined,
        )
        .process_without_field_limit()
        .unwrap();
        make_event(&name_on_stream, second_rb, false, StreamType::UserDefined)
            .process_without_field_limit_on_stream(&stream_on_stream)
            .unwrap();

        assert_eq!(stream_process.get_schema(), stream_on_stream.get_schema());
        assert!(stream_on_stream.get_schema().field_with_name("env").is_ok());

        PARSEABLE.streams.delete(&name_process, &None);
        PARSEABLE.streams.delete(&name_on_stream, &None);

        // Part B: Standalone stream (never registered in PARSEABLE.streams)
        // proves `process_with_field_limit_on_stream` skips PARSEABLE lookup,
        // enforces field limits, respects static schema, and stages schema files.
        let dir = temp_dir::TempDir::new().unwrap();
        let standalone = Stream::new(
            Arc::new(Options {
                local_staging_path: dir.path().to_path_buf(),
                ..Default::default()
            }),
            "standalone_dynamic",
            LogStreamMetadata {
                schema_version: SchemaVersion::V1,
                ..Default::default()
            },
            None,
            &None,
        );

        // 3 fields (p_timestamp + f0 + f1) fits within limit 3
        let rb3 = event_batch(&standalone.metadata, record("f", 2), &[]);
        make_event("standalone_dynamic", rb3, true, StreamType::UserDefined)
            .process_with_field_limit_on_stream(&standalone, 3, false)
            .unwrap();
        assert_eq!(standalone.get_schema_len(), 3);
        assert!(
            !standalone.get_schemas_if_present().unwrap().is_empty(),
            "dynamic schema commit must stage schema file"
        );

        // Adding a 4th field exceeds limit 3 and leaves schema unchanged
        let rb4 = event_batch(&standalone.metadata, record("g", 1), &[]);
        let err = make_event(
            "standalone_dynamic",
            rb4.clone(),
            true,
            StreamType::UserDefined,
        )
        .process_with_field_limit_on_stream(&standalone, 3, false)
        .unwrap_err();
        match err {
            EventError::FieldsCountLimitExceeded(name, total, limit) => {
                assert_eq!((name.as_str(), total, limit), ("standalone_dynamic", 4, 3));
            }
            other => panic!("expected FieldsCountLimitExceeded, got {other:?}"),
        }
        assert_eq!(standalone.get_schema_len(), 3);

        // `process_without_field_limit_on_stream` bypasses the limit on the same stream
        make_event("standalone_dynamic", rb4, true, StreamType::UserDefined)
            .process_without_field_limit_on_stream(&standalone)
            .unwrap();
        assert_eq!(standalone.get_schema_len(), 4);

        // Static schema stream: never grows or stages schema file, still checks stored len
        let static_dir = temp_dir::TempDir::new().unwrap();
        let static_meta = metadata(vec![p_timestamp(), Field::new("msg", DataType::Utf8, true)]);
        let static_stream = Stream::new(
            Arc::new(Options {
                local_staging_path: static_dir.path().to_path_buf(),
                ..Default::default()
            }),
            "standalone_static",
            LogStreamMetadata {
                schema: static_meta.read().unwrap().schema.clone(),
                static_schema_flag: true,
                schema_version: SchemaVersion::V1,
                ..Default::default()
            },
            None,
            &None,
        );
        let static_rb = event_batch(
            &static_stream.metadata,
            json!({"msg": "ok"}),
            &[("env", "prod")],
        );
        make_event(
            "standalone_static",
            static_rb.clone(),
            true,
            StreamType::UserDefined,
        )
        .process_with_field_limit_on_stream(&static_stream, 2, false)
        .unwrap();
        assert_eq!(static_stream.get_schema_len(), 2);
        assert!(
            static_stream.get_schemas_if_present().unwrap().is_empty(),
            "static schema stream must not stage a dynamic schema file"
        );
        let err = make_event(
            "standalone_static",
            static_rb,
            false,
            StreamType::UserDefined,
        )
        .process_with_field_limit_on_stream(&static_stream, 1, false)
        .unwrap_err();
        assert!(matches!(err, EventError::FieldsCountLimitExceeded(_, 2, 1)));

        // Internal stream: exempt from field limit, commits without PARSEABLE.streams
        let internal_dir = temp_dir::TempDir::new().unwrap();
        let internal_stream = Stream::new(
            Arc::new(Options {
                local_staging_path: internal_dir.path().to_path_buf(),
                ..Default::default()
            }),
            "standalone_internal",
            LogStreamMetadata {
                stream_type: StreamType::Internal,
                schema_version: SchemaVersion::V1,
                ..Default::default()
            },
            None,
            &None,
        );
        let internal_rb = event_batch(&internal_stream.metadata, json!({"msg": "meta"}), &[]);
        make_event(
            "standalone_internal",
            internal_rb,
            true,
            StreamType::Internal,
        )
        .process_with_field_limit_on_stream(&internal_stream, 0, false)
        .unwrap();
        assert_eq!(internal_stream.get_schema_len(), 2);
        assert!(!internal_stream.get_schemas_if_present().unwrap().is_empty());
    }
}

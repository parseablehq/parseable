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

use std::{
    collections::{HashMap, HashSet},
    fmt::Display,
    sync::Arc,
};

use anyhow::{Error as AnyError, anyhow};
use arrow::compute::kernels::cast_utils::string_to_datetime;
use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::info_span;

use crate::{
    handlers::TelemetryType,
    metadata::SchemaVersion,
    otel::metrics::SERIES_HASH_COLUMN,
    storage::StreamType,
    utils::arrow::{add_parseable_fields, get_field},
};

use super::{DEFAULT_TIMESTAMP_KEY, Event};

pub mod json;
pub mod known_schema;

static TIME_FIELD_NAME_PARTS: [&str; 11] = [
    "time",
    "date",
    "timestamp",
    "created",
    "received",
    "ingested",
    "collected",
    "start",
    "end",
    "ts",
    "dt",
];

/// Returns whether Arrow's JSON timestamp decoder can parse this value.
///
/// Timestamp inference must use the same parser as decoding. Chrono accepts
/// formats such as RFC 2822 that Arrow rejects, which otherwise produces a
/// schema Arrow cannot use to decode the original JSON value.
fn is_arrow_timestamp(value: &str) -> bool {
    string_to_datetime(&Utc, value).is_ok()
}

/// The time a string stands for in an existing timestamp field, `None` when
/// the string is not accepted for one.
///
/// A string is accepted when one of the chrono formats below parses it and
/// Arrow's JSON decoder, which produces the stored value, parses it too. The
/// two sets differ both ways: chrono takes RFC 2822, Arrow takes a bare date,
/// a compact time and named time zones.
///
/// Arrow is asked first, as its result is the value. The usual shapes of a
/// timestamp are then known to be accepted by chrono whenever Arrow accepted
/// them (see `is_canonical_timestamp`), so only an unusual string is parsed
/// again, by up to six chrono parsers.
pub(crate) fn parse_compatible_timestamp(value: &str) -> Option<DateTime<Utc>> {
    let parsed = string_to_datetime(&Utc, value).ok()?;
    (is_canonical_timestamp(value) || chrono_accepts_timestamp(value)).then_some(parsed)
}

fn chrono_accepts_timestamp(s: &str) -> bool {
    chrono::DateTime::parse_from_rfc3339(s).is_ok()
        || chrono::DateTime::parse_from_rfc2822(s).is_ok()
        || chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f").is_ok()
        || chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S").is_ok()
        || chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f").is_ok()
        || chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S").is_ok()
}

/// Whether `s` has one of the shapes
///
/// - `YYYY-MM-DD(T| )hh:mm:ss[.f]`
/// - `YYYY-MM-DD(T| )hh:mm:ss[.f](Z|z)`
/// - `YYYY-MM-DD(T| )hh:mm:ss[.f](+|-)hh:mm`, with offset minutes below 60
///
/// with seconds below 60 and `f` one or more digits. Only the shape is
/// checked, not that the date or the time exists.
///
/// For a string of such a shape that Arrow parses, `chrono_accepts_timestamp`
/// holds: Arrow has then checked that the date and the time exist and that the
/// offset is less than a day, which is all chrono asks beyond the shape. The
/// first shape is one of the naive formats (whose `%.f` takes any number of
/// digits), the other two are RFC 3339. Offset minutes of 60 or more, which
/// Arrow takes and chrono refuses, are left out, as are leap seconds and the
/// separator `t`, which no naive format takes.
fn is_canonical_timestamp(s: &str) -> bool {
    let bytes = s.as_bytes();
    let digits = |range: std::ops::Range<usize>| bytes[range].iter().all(u8::is_ascii_digit);
    if bytes.len() < 19
        || !(digits(0..4) && digits(5..7) && digits(8..10))
        || !(digits(11..13) && digits(14..16) && digits(17..19))
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !matches!(bytes[10], b'T' | b' ')
        || bytes[13] != b':'
        || bytes[16] != b':'
        || bytes[17] > b'5'
    {
        return false;
    }
    let mut rest = &bytes[19..];
    if let [b'.', fraction @ ..] = rest {
        let len = fraction.iter().take_while(|b| b.is_ascii_digit()).count();
        if len == 0 {
            return false;
        }
        rest = &fraction[len..];
    }
    match rest {
        [] | [b'Z' | b'z'] => true,
        [b'+' | b'-', h1, h2, b':', m1, m2] => {
            h1.is_ascii_digit()
                && h2.is_ascii_digit()
                && matches!(m1, b'0'..=b'5')
                && m2.is_ascii_digit()
        }
        _ => false,
    }
}

type EventSchema = Vec<Arc<Field>>;

/// Normalizes a field name by replacing leading '@' with '_'.
/// Fields starting with '@' are renamed to start with '_'.
#[inline]
pub fn normalize_field_name(name: &mut String) {
    if let Some(stripped) = name.strip_prefix('@') {
        *name = format!("_{}", stripped);
    }
}

/// Source of the logs, used to perform special processing for certain sources
#[derive(Default, Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub enum LogSource {
    // AWS Kinesis sends logs in the format of a json array
    #[serde(rename = "kinesis")]
    Kinesis,
    // OpenTelemetry sends logs according to the specification as explained here
    // https://github.com/open-telemetry/opentelemetry-proto/tree/v1.0.0/opentelemetry/proto/logs/v1
    #[serde(rename = "otel-logs")]
    OtelLogs,
    // OpenTelemetry sends traces according to the specification as explained here
    // https://github.com/open-telemetry/opentelemetry-proto/blob/v1.0.0/opentelemetry/proto/trace/v1/trace.proto
    #[serde(rename = "otel-metrics")]
    OtelMetrics,
    // OpenTelemetry sends traces according to the specification as explained here
    // https://github.com/open-telemetry/opentelemetry-proto/tree/v1.0.0/opentelemetry/proto/metrics/v1
    #[serde(rename = "otel-traces")]
    OtelTraces,
    // Internal Stream format
    #[serde(rename = "pmeta")]
    Pmeta,
    #[default]
    #[serde(rename = "json")]
    // Json object or array
    Json,
    // Custom Log Sources e.g. "syslog"
    #[serde(untagged)]
    Custom(String),
}

impl From<&str> for LogSource {
    fn from(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "kinesis" => LogSource::Kinesis,
            "otel-logs" => LogSource::OtelLogs,
            "otel-metrics" => LogSource::OtelMetrics,
            "otel-traces" => LogSource::OtelTraces,
            "pmeta" => LogSource::Pmeta,
            "" | "json" => LogSource::Json,
            custom => LogSource::Custom(custom.to_owned()),
        }
    }
}

impl Display for LogSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            LogSource::Kinesis => "kinesis",
            LogSource::OtelLogs => "otel-logs",
            LogSource::OtelMetrics => "otel-metrics",
            LogSource::OtelTraces => "otel-traces",
            LogSource::Json => "json",
            LogSource::Pmeta => "pmeta",
            LogSource::Custom(custom) => custom,
        })
    }
}

/// Contains the format name and a list of known field names that are associated with the said format.
/// Stored on disk as part of `ObjectStoreFormat` in stream.json
#[derive(Default, Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogSourceEntry {
    pub log_source_format: LogSource,
    pub fields: HashSet<String>,
}

impl LogSourceEntry {
    pub fn new(log_source_format: LogSource, fields: HashSet<String>) -> Self {
        LogSourceEntry {
            log_source_format,
            fields,
        }
    }
}

// Global Trait for event format
// This trait is implemented by all the event formats
pub trait EventFormat: Sized {
    type Data;

    fn to_data(
        self,
        schema: &HashMap<String, Arc<Field>>,
        time_partition: Option<&String>,
        schema_version: SchemaVersion,
        static_schema_flag: bool,
        infer_timestamp: bool,
    ) -> Result<(Self::Data, EventSchema, bool), AnyError>;

    fn decode(data: Self::Data, schema: Arc<Schema>) -> Result<RecordBatch, AnyError>;

    /// Returns the UTC time at ingestion
    fn get_p_timestamp(&self) -> DateTime<Utc>;

    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    fn into_recordbatch(
        self,
        storage_schema: &HashMap<String, Arc<Field>>,
        static_schema_flag: bool,
        time_partition: Option<&String>,
        schema_version: SchemaVersion,
        p_custom_fields: &HashMap<String, String>,
        infer_timestamp: bool,
    ) -> Result<(RecordBatch, bool), AnyError> {
        let _span = info_span!("into_recordbatch").entered();
        let p_timestamp = self.get_p_timestamp();
        let (data, schema, is_first) = self.to_data(
            storage_schema,
            time_partition,
            schema_version,
            static_schema_flag,
            infer_timestamp,
        )?;

        if get_field(&schema, DEFAULT_TIMESTAMP_KEY).is_some() {
            return Err(anyhow!(
                "field {} is a reserved field",
                DEFAULT_TIMESTAMP_KEY
            ));
        };

        // prepare the record batch and new fields to be added
        let mut new_schema = Arc::new(Schema::new(schema));
        if !Self::is_schema_matching(new_schema.clone(), storage_schema, static_schema_flag) {
            return Err(anyhow!("Schema mismatch"));
        }
        new_schema = update_field_type_in_schema(
            new_schema,
            None,
            time_partition,
            None,
            schema_version,
            infer_timestamp,
        );

        let rb = Self::decode(data, new_schema.clone())?;
        let rb = add_parseable_fields(rb, p_timestamp, p_custom_fields, storage_schema)?;

        Ok((rb, is_first))
    }

    fn is_schema_matching(
        new_schema: Arc<Schema>,
        storage_schema: &HashMap<String, Arc<Field>>,
        static_schema_flag: bool,
    ) -> bool {
        if !static_schema_flag {
            return true;
        }
        for field in new_schema.fields() {
            let Some(storage_field) = storage_schema.get(field.name()) else {
                return false;
            };
            if field.name() != storage_field.name() {
                return false;
            }
            if field.data_type() != storage_field.data_type() {
                return false;
            }
        }
        true
    }

    #[allow(clippy::too_many_arguments)]
    fn into_event(
        self,
        stream_name: String,
        origin_size: u64,
        storage_schema: &HashMap<String, Arc<Field>>,
        static_schema_flag: bool,
        custom_partitions: Option<&String>,
        time_partition: Option<&String>,
        schema_version: SchemaVersion,
        stream_type: StreamType,
        p_custom_fields: &HashMap<String, String>,
        telemetry_type: TelemetryType,
        tenant_id: &Option<String>,
        infer_timestamp: bool,
    ) -> Result<Event, AnyError>;
}

pub fn get_existing_field_names(
    inferred_schema: Arc<Schema>,
    existing_schema: Option<&HashMap<String, Arc<Field>>>,
) -> HashSet<String> {
    let mut existing_field_names = HashSet::new();

    let Some(existing_schema) = existing_schema else {
        return existing_field_names;
    };
    for field in inferred_schema.fields.iter() {
        if existing_schema.contains_key(field.name()) {
            existing_field_names.insert(field.name().to_owned());
        }
    }

    existing_field_names
}

pub fn override_existing_timestamp_fields(
    existing_schema: &HashMap<String, Arc<Field>>,
    inferred_schema: Arc<Schema>,
) -> Arc<Schema> {
    let timestamp_field_names: HashSet<String> = existing_schema
        .values()
        .filter_map(|field| {
            if let DataType::Timestamp(TimeUnit::Millisecond, None) = field.data_type() {
                Some(field.name().to_owned())
            } else {
                None
            }
        })
        .collect();
    let updated_fields: Vec<Arc<Field>> = inferred_schema
        .fields()
        .iter()
        .map(|field| {
            if timestamp_field_names.contains(field.name()) {
                Arc::new(Field::new(
                    field.name(),
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                    field.is_nullable(),
                ))
            } else {
                field.clone()
            }
        })
        .collect();

    Arc::new(Schema::new(updated_fields))
}

pub fn update_field_type_in_schema(
    inferred_schema: Arc<Schema>,
    existing_schema: Option<&HashMap<String, Arc<Field>>>,
    time_partition: Option<&String>,
    log_records: Option<&Vec<Value>>,
    schema_version: SchemaVersion,
    infer_timestamp: bool,
) -> Arc<Schema> {
    let mut updated_schema = inferred_schema.clone();
    let existing_field_names = get_existing_field_names(inferred_schema.clone(), existing_schema);

    if let Some(existing_schema) = existing_schema {
        // overriding known timestamp fields which were inferred as string fields
        updated_schema = override_existing_timestamp_fields(existing_schema, updated_schema);
    }

    if let Some(log_records) = log_records {
        updated_schema =
            override_data_types(updated_schema, log_records, schema_version, infer_timestamp);
    }

    let Some(time_partition) = time_partition else {
        return updated_schema;
    };

    let needs_rebuild = updated_schema.fields().iter().any(|field| {
        !field.is_nullable()
            || (field.name() == time_partition
                && !existing_field_names.contains(field.name())
                && field.data_type() == &DataType::Utf8)
    });
    if !needs_rebuild {
        return updated_schema;
    }

    let new_schema: Vec<Field> = updated_schema
        .fields()
        .iter()
        .map(|field| {
            // time_partition field not present in existing schema with string type data as timestamp
            if field.name() == time_partition
                && !existing_field_names.contains(field.name())
                && field.data_type() == &DataType::Utf8
            {
                let new_data_type = DataType::Timestamp(TimeUnit::Millisecond, None);
                Field::new(field.name(), new_data_type, true)
            } else {
                Field::new(field.name(), field.data_type().clone(), true)
            }
        })
        .collect();
    Arc::new(Schema::new(new_schema))
}

// From Schema v1 onwards, convert json fields with name containig "date"/"time" and having
// a string value parseable into timestamp as timestamp type and all numbers as float64.
pub fn override_data_type(
    inferred_schema: Arc<Schema>,
    log_record: Value,
    schema_version: SchemaVersion,
    infer_timestamp: bool,
) -> Arc<Schema> {
    let Value::Object(map) = log_record else {
        return inferred_schema;
    };
    let updated_schema: Vec<Field> = inferred_schema
        .fields()
        .iter()
        .map(|field| {
            // Normalize field names - replace '@' prefix with '_'
            let mut field_name = field.name().to_string();
            normalize_field_name(&mut field_name);
            let data_type = overridden_data_type(
                &field_name,
                || is_time_field_name(&field_name),
                field.data_type(),
                map.get(field.name()),
                schema_version,
                infer_timestamp,
            );
            Field::new(field_name, data_type, true)
        })
        .collect();

    Arc::new(Schema::new(updated_schema))
}

/// Applies `override_data_type` for every record of `log_records` in turn, in a
/// single pass: the same result as
/// `log_records.iter().fold(schema, |s, r| override_data_type(s, r.clone(), ..))`
/// without cloning a record or rebuilding the schema per record.
///
/// Each field's type only depends on its own name and type and on the value the
/// record has under that name, so fields evolve independently. The first object
/// record looks a field up by its inferred name and normalizes the name; later
/// records look it up by the normalized name, as the fold does. Non-object
/// records leave the schema as it is.
pub fn override_data_types(
    inferred_schema: Arc<Schema>,
    log_records: &[Value],
    schema_version: SchemaVersion,
    infer_timestamp: bool,
) -> Arc<Schema> {
    struct FieldState<'a> {
        inferred_name: &'a str,
        name: String,
        time_named: bool,
        data_type: DataType,
    }
    let mut objects = log_records.iter().filter_map(Value::as_object);
    let Some(first) = objects.next() else {
        return inferred_schema;
    };
    let mut fields: Vec<FieldState<'_>> = inferred_schema
        .fields()
        .iter()
        .map(|field| {
            let mut name = field.name().to_string();
            normalize_field_name(&mut name);
            FieldState {
                inferred_name: field.name(),
                time_named: schema_version == SchemaVersion::V1
                    && infer_timestamp
                    && field.data_type() == &DataType::Utf8
                    && is_time_field_name(&name),
                name,
                data_type: field.data_type().clone(),
            }
        })
        .collect();
    for field in &mut fields {
        field.data_type = overridden_data_type(
            &field.name,
            || field.time_named,
            &field.data_type,
            first.get(field.inferred_name),
            schema_version,
            infer_timestamp,
        );
    }
    for map in objects {
        for field in &mut fields {
            field.data_type = overridden_data_type(
                &field.name,
                || field.time_named,
                &field.data_type,
                map.get(&field.name),
                schema_version,
                infer_timestamp,
            );
        }
    }
    let fields: Vec<Field> = fields
        .into_iter()
        .map(|field| Field::new(field.name, field.data_type, true))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Whether a (normalized) field name names a time, see `TIME_FIELD_NAME_PARTS`
fn is_time_field_name(field_name: &str) -> bool {
    let lowercase = field_name.to_lowercase();
    TIME_FIELD_NAME_PARTS
        .iter()
        .any(|part| lowercase.contains(part))
}

/// The type `override_data_type` gives the field `field_name` (normalized) of
/// type `data_type` when a record has `value` under its name
fn overridden_data_type(
    field_name: &str,
    time_named: impl FnOnce() -> bool,
    data_type: &DataType,
    value: Option<&Value>,
    schema_version: SchemaVersion,
    infer_timestamp: bool,
) -> DataType {
    match (schema_version, value) {
        // Series identity must retain all 64 bits. Schema V1 normally
        // coerces JSON numbers to Float64, which cannot represent the
        // full u64 range exactly.
        (_, Some(Value::Number(_))) if field_name == SERIES_HASH_COLUMN => DataType::UInt64,
        // in V1 for new fields in json named "time"/"date" or such and having
        // inferred type string, that can be parsed as timestamp, use the
        // timestamp type. Gated on `infer_timestamp` (default true) — settable
        // per dataset (otel-metrics) via x-p-infer-timestamp=false.
        // NOTE: support even more datetime string formats
        (SchemaVersion::V1, Some(Value::String(s)))
            if infer_timestamp
                && data_type == &DataType::Utf8
                && time_named()
                && (DateTime::parse_from_rfc3339(s).is_ok()
                    || DateTime::parse_from_rfc2822(s).is_ok())
                && is_arrow_timestamp(s) =>
        {
            DataType::Timestamp(TimeUnit::Millisecond, None)
        }
        // in V1 for new fields in json with inferred type number, cast as float64.
        (SchemaVersion::V1, Some(Value::Number(_))) if data_type.is_numeric() => DataType::Float64,
        // Keep the type if no update is needed
        _ => data_type.clone(),
    }
}

/// Returns a short suffix string for a given DataType to be used in field renaming
/// when schema conflicts occur.
pub fn get_datatype_suffix(data_type: &DataType) -> &'static str {
    match data_type {
        DataType::Null => "null",
        DataType::Boolean => "bool",
        DataType::Int8 => "int8",
        DataType::Int16 => "int16",
        DataType::Int32 => "int32",
        DataType::Int64 => "int64",
        DataType::UInt8 => "uint8",
        DataType::UInt16 => "uint16",
        DataType::UInt32 => "uint32",
        DataType::UInt64 => "uint64",
        DataType::Float16 => "float16",
        DataType::Float32 => "float32",
        DataType::Float64 => "float64",
        DataType::Utf8 | DataType::LargeUtf8 => "utf8",
        DataType::Binary | DataType::LargeBinary => "binary",
        DataType::Date32 | DataType::Date64 => "date",
        DataType::Timestamp(TimeUnit::Second, _) => "timestamp_s",
        DataType::Timestamp(TimeUnit::Millisecond, _) => "timestamp_ms",
        DataType::Timestamp(TimeUnit::Microsecond, _) => "timestamp_us",
        DataType::Timestamp(TimeUnit::Nanosecond, _) => "timestamp_ns",
        DataType::Time32(_) | DataType::Time64(_) => "time",
        DataType::List(_) | DataType::LargeList(_) => "list",
        DataType::Struct(_) => "struct",
        DataType::Map(_, _) => "map",
        _ => "unknown",
    }
}

/// Checks if a JSON value can be successfully parsed/coerced to the target data type.
/// This is used to determine if a type mismatch is a real conflict or just
/// an inference limitation (e.g., timestamp strings are inferred as Utf8).
/// The schema_version affects how strict the type checking is (V1 is more lenient).
fn value_compatible_with_type(
    value: &Value,
    target_type: &DataType,
    schema_version: SchemaVersion,
) -> bool {
    match target_type {
        DataType::Timestamp(_, _) => {
            // Timestamps can accept strings that parse as datetime or numbers
            match value {
                Value::String(s) => parse_compatible_timestamp(s).is_some(),
                // Arrow JSON decoder with coerce_primitive(false) cannot decode
                // a JSON number into a Timestamp field — it expects a string.
                Value::Number(_) => false,
                _ => false,
            }
        }
        DataType::Float64 | DataType::Float32 | DataType::Float16 => {
            // V1 allows any numeric JSON value; non-V1 requires strict f64
            match schema_version {
                SchemaVersion::V1 => value.is_number(),
                _ => value.is_f64(),
            }
        }
        DataType::Int64 | DataType::Int32 | DataType::Int16 | DataType::Int8 => value.is_i64(),
        DataType::UInt64 | DataType::UInt32 | DataType::UInt16 | DataType::UInt8 => value.is_u64(),
        DataType::Boolean => value.is_boolean(),
        DataType::Utf8 | DataType::LargeUtf8 => {
            // Arrow JSON decoder only accepts actual JSON strings for Utf8 fields
            // It does NOT coerce numbers/booleans to strings
            value.is_string()
        }
        _ => false,
    }
}

/// Detects schema conflicts between the inferred schema and existing stream schema.
/// Returns a HashMap mapping original field names to new field names (with datatype suffix)
/// for fields that have conflicting types.
/// Takes JSON values to check if values are actually compatible with existing types.
pub fn detect_schema_conflicts(
    inferred_schema: &Schema,
    existing_schema: &HashMap<String, Arc<Field>>,
    values: &[Value],
    schema_version: SchemaVersion,
) -> HashMap<String, String> {
    let mut conflicts = HashMap::new();

    for field in inferred_schema.fields() {
        if let Some(existing_field) = existing_schema.get(field.name()) {
            // Check if data types are different (potential conflict)
            if existing_field.data_type() != field.data_type() && !field.data_type().is_null() {
                // Before declaring conflict, check if all values can be coerced to existing type
                let all_values_compatible = values.iter().all(|v| {
                    if let Some(field_value) = v.get(field.name()) {
                        if field_value.is_null() {
                            return true; // null is compatible with any type
                        }
                        value_compatible_with_type(
                            field_value,
                            existing_field.data_type(),
                            schema_version,
                        )
                    } else {
                        true // field not present in this value, no conflict
                    }
                });

                // Only mark as conflict if values cannot be coerced to existing type
                if !all_values_compatible {
                    let suffix = get_datatype_suffix(field.data_type());
                    let new_name = format!("{}_{}", field.name(), suffix);
                    conflicts.insert(field.name().to_string(), new_name);
                }
            }
        }
    }

    conflicts
}

/// Renames fields in JSON values according to the provided field mapping.
/// Used to resolve schema conflicts by renaming fields with conflicting types.
/// Renames conflicting JSON fields to typed sibling columns, but only for
/// records whose value is incompatible with the existing field type.
///
/// `field_mapping` is produced by `detect_schema_conflicts` and maps an
/// original field name to its typed sibling name, e.g. `level -> level_utf8`.
/// The mapping applies per value, not blindly to every record in the batch:
/// if existing schema has `level: Float64`, then `{ "level": 30 }` stays as
/// `level`, while `{ "level": "info" }` becomes `{ "level_utf8": "info" }`.
/// This avoids routing compatible values into the sibling column and then
/// failing validation, e.g. `level_utf8` expecting `Utf8` but receiving `30`.
pub fn rename_conflicting_fields_in_json(
    values: Vec<Value>,
    field_mapping: &HashMap<String, String>,
    existing_schema: &HashMap<String, Arc<Field>>,
    schema_version: SchemaVersion,
) -> Vec<Value> {
    if field_mapping.is_empty() {
        return values;
    }

    values
        .into_iter()
        .map(|value| {
            if let Value::Object(map) = value {
                let new_map: serde_json::Map<String, Value> = map
                    .into_iter()
                    .map(|(key, val)| {
                        if let Some(new_key) = field_mapping.get(&key) {
                            if existing_schema.get(&key).is_some_and(|field| {
                                value_compatible_with_type(&val, field.data_type(), schema_version)
                            }) {
                                (key, val)
                            } else {
                                (new_key.clone(), val)
                            }
                        } else {
                            (key, val)
                        }
                    })
                    .collect();
                Value::Object(new_map)
            } else {
                value
            }
        })
        .collect()
}

/// Per-record fallback when batch-level conflict detection misses a type
/// mismatch. This happens when a single batch contains records with
/// incompatible JSON types for the same field (e.g. record A has
/// `"escaped": "true"` and record B has `"escaped": true`). Arrow's
/// inference resolves to a single type for the batch (Utf8 wins over Bool),
/// so `detect_schema_conflicts` may see "inferred Utf8 == storage Utf8" and
/// not flag a conflict — even though record B's bool would later fail
/// `fields_mismatch`.
///
/// For each record, scan each non-null field. If the value doesn't satisfy
/// the storage type, rename that field in this specific record to
/// `<original>_<value-type-suffix>` so it routes to (or creates) a typed
/// sibling column instead of crashing the batch.
///
/// This is a no-op (and skips the per-record loop entirely) when:
///   - the batch has at most one record — for a single record arrow's
///     inferred type IS the value's type, so `detect_schema_conflicts` has
///     already handled it, or
///   - no inferred field shares both name and type with storage — meaning
///     arrow couldn't have absorbed a mixed-type record into the storage
///     type, so per-record mismatches are impossible.
pub fn rename_per_record_type_mismatches(
    values: Vec<Value>,
    inferred_schema: &Schema,
    existing_schema: &HashMap<String, Arc<Field>>,
    schema_version: SchemaVersion,
) -> Vec<Value> {
    if values.len() <= 1 {
        return values;
    }

    // Lookup of inferred field types — used as the reference type when a field
    // isn't yet in storage (e.g. first batch for the stream, or a new column).
    // Without this, mixed-type batches for new fields slip through: arrow picks
    // a single aggregate type (Utf8 wins over Bool, etc.), the batch-level
    // conflict check sees nothing to compare against in empty storage, and
    // records carrying the loser type later fail `fields_mismatch`.
    let inferred_types: HashMap<&str, &DataType> = inferred_schema
        .fields()
        .iter()
        .map(|f| (f.name().as_str(), f.data_type()))
        .collect();

    values
        .into_iter()
        .map(|value| {
            let Value::Object(map) = value else {
                return value;
            };
            let needs_rename = map.iter().any(|(key, val)| {
                if val.is_null() {
                    return false;
                }
                let target_type = existing_schema
                    .get(key)
                    .map(|f| f.data_type())
                    .or_else(|| inferred_types.get(key.as_str()).copied());
                let Some(target_type) = target_type else {
                    return false;
                };
                if (val.is_array() || val.is_object())
                    && (target_type.is_list()
                        || matches!(target_type, DataType::Struct(_) | DataType::Map(_, _)))
                {
                    return false;
                }
                !value_compatible_with_type(val, target_type, schema_version)
            });
            if !needs_rename {
                return Value::Object(map);
            }
            let new_map: serde_json::Map<String, Value> = map
                .into_iter()
                .map(|(key, val)| {
                    if val.is_null() {
                        return (key, val);
                    }
                    // Prefer storage's declared type; fall back to the inferred
                    // type so within-batch mismatches on new fields are caught.
                    let target_type = existing_schema
                        .get(&key)
                        .map(|f| f.data_type())
                        .or_else(|| inferred_types.get(key.as_str()).copied());
                    let Some(target_type) = target_type else {
                        return (key, val);
                    };
                    // When the resolved target is a structural arrow type
                    // (list/struct/map), arrow validates conformance at decode
                    // time and value_compatible_with_type can't reliably judge
                    // arrays/objects — skip to avoid spurious renames of valid
                    // nested values. Scalars still flow through the check, so
                    // an array landing on e.g. a Utf8 column is still routed
                    // to a typed sibling rather than crashing decode.
                    if (val.is_array() || val.is_object())
                        && (target_type.is_list()
                            || matches!(target_type, DataType::Struct(_) | DataType::Map(_, _)))
                    {
                        return (key, val);
                    }
                    if value_compatible_with_type(&val, target_type, schema_version) {
                        return (key, val);
                    }
                    let suffix = get_datatype_suffix(&datatype_for_value(&val));
                    let new_key = format!("{key}_{suffix}");
                    (new_key, val)
                })
                .collect();
            Value::Object(new_map)
        })
        .collect()
}

/// Best-effort mapping from a JSON value to its arrow DataType. Used only to
/// pick a type-suffix for the per-record rename (e.g. "bool", "i64", "f64").
fn datatype_for_value(value: &Value) -> DataType {
    match value {
        Value::Null => DataType::Null,
        Value::Bool(_) => DataType::Boolean,
        Value::Number(n) if n.is_i64() => DataType::Int64,
        Value::Number(n) if n.is_u64() => DataType::UInt64,
        Value::Number(_) => DataType::Float64,
        Value::String(_) => DataType::Utf8,
        Value::Array(_) => DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
        Value::Object(_) => DataType::Struct(arrow_schema::Fields::default()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The check `value_compatible_with_type` made of a timestamp string
    /// before it asked Arrow first: six chrono parsers, then Arrow's.
    fn legacy_timestamp_compatible(s: &str) -> bool {
        (chrono::DateTime::parse_from_rfc3339(s).is_ok()
            || chrono::DateTime::parse_from_rfc2822(s).is_ok()
            || chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f").is_ok()
            || chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S").is_ok()
            || chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f").is_ok()
            || chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S").is_ok())
            && is_arrow_timestamp(s)
    }

    /// Checks a string against the former check, and returns whether it has a
    /// canonical shape that Arrow parses, for which chrono is no longer asked.
    fn check_timestamp(s: &str) -> bool {
        let parsed = parse_compatible_timestamp(s);
        assert_eq!(parsed.is_some(), legacy_timestamp_compatible(s), "{s:?}");
        if let Some(parsed) = parsed {
            assert_eq!(parsed, string_to_datetime(&Utc, s).unwrap(), "{s:?}");
        }
        assert_eq!(
            value_compatible_with_type(
                &Value::String(s.to_owned()),
                &DataType::Timestamp(TimeUnit::Millisecond, None),
                SchemaVersion::V1,
            ),
            legacy_timestamp_compatible(s),
            "{s:?}"
        );
        let skipped = is_canonical_timestamp(s) && is_arrow_timestamp(s);
        if skipped {
            // What makes it safe not to ask chrono
            assert!(chrono_accepts_timestamp(s), "{s:?}");
        }
        skipped
    }

    #[test]
    fn timestamp_compatibility_matches_the_chrono_and_arrow_check() {
        // The usual values first
        const YEARS: [&str; 7] = ["0000", "0001", "1969", "2024", "2025", "9999", "20a5"];
        const MONTHS: [&str; 6] = ["01", "02", "12", "00", "13", "1"];
        const DAYS: [&str; 7] = ["01", "28", "29", "30", "31", "00", "32"];
        const SEPARATORS: [&str; 6] = ["T", " ", "t", "_", "", "  "];
        const HOURS: [&str; 4] = ["00", "12", "23", "24"];
        const MINUTES: [&str; 3] = ["00", "59", "60"];
        const SECONDS: [&str; 5] = ["00", "30", "59", "60", "61"];
        const FRACTIONS: [&str; 9] = [
            "",
            "",
            ".5",
            ".123",
            ".123456789",
            ".1234567890123",
            ".12345678901234567890123",
            ".",
            ".12a",
        ];
        const ZONES: [&str; 26] = [
            "",
            "",
            "Z",
            "Z",
            "z",
            "+00:00",
            "-00:00",
            "+05:30",
            "-08:00",
            "+23:59",
            "-23:59",
            "+24:00",
            "+99:00",
            "+10:60",
            "+10:99",
            "+0530",
            "+05",
            " +05:30",
            " Z",
            "UTC",
            " UTC",
            " America/New_York",
            "+5:30",
            "+05:30 ",
            "ZZ",
            "\u{2212}05:30",
        ];
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        let mut pick = |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        let (mut skipped, mut accepted, mut total) = (0, 0, 0);
        for _ in 0..60_000 {
            // Mostly a time that exists, so that many strings are accepted
            let usual = pick(3) != 0;
            let mut part = |items: &[&'static str], usual_items: usize| {
                items[pick(if usual { usual_items } else { items.len() })]
            };
            let s = format!(
                "{}-{}-{}{}{}:{}:{}{}{}",
                part(&YEARS, 6),
                part(&MONTHS, 3),
                part(&DAYS, 3),
                part(&SEPARATORS, 2),
                part(&HOURS, 3),
                part(&MINUTES, 2),
                part(&SECONDS, 3),
                part(&FRACTIONS, 7),
                part(&ZONES, 11),
            );
            total += 1;
            accepted += legacy_timestamp_compatible(&s) as usize;
            skipped += check_timestamp(&s) as usize;
            // The same with a byte dropped or doubled
            if !s.is_empty() && pick(4) == 0 {
                let mut at = pick(s.len());
                while !s.is_char_boundary(at) {
                    at -= 1;
                }
                let mut dropped = s.clone();
                let removed = dropped.remove(at);
                check_timestamp(&dropped);
                let mut doubled = s.clone();
                doubled.insert(at, removed);
                check_timestamp(&doubled);
            }
        }
        // Most accepted strings are of a canonical shape
        assert!(accepted * 3 > total, "{accepted} of {total} accepted");
        assert!(skipped * 10 > accepted * 9, "{skipped} of {accepted}");

        for s in [
            "",
            "2025",
            "2025-01-02",
            "2025-01-02T03:04",
            "2025-01-02T030405",
            "2025-01-02T030405Z",
            "20250102T030405Z",
            "2025-01-02T03:04:05",
            "2025-01-02 03:04:05",
            "2025-01-02  03:04:05",
            "2025-01-02T03:04:05Z",
            "2025-01-02T03:04:05.000000000000Z",
            "2025-01-02T03:04:05,5Z",
            " 2025-01-02T03:04:05Z",
            "2025-01-02T03:04:05Z ",
            "+2025-01-02T03:04:05",
            "-2025-01-02T03:04:05Z",
            "12025-01-02T03:04:05Z",
            "2025-01-02T3:04:05Z",
            "2025-01-02T03:04:05+05:30:00",
            "Thu, 02 Jan 2025 03:04:05 +0000",
            "Thu, 02 Jan 2025 03:04:05 GMT",
            "2 Jan 2025 03:04:05 +0000",
            "1735787045678",
            "yesterday",
            "２０２５-01-02T03:04:05Z",
        ] {
            check_timestamp(s);
        }
    }

    /// The check of a timestamp string for an existing timestamp field, over
    /// the strings of a batch of 2,000 rows
    #[ignore = "release-profile microbenchmark; select the section with HUNT_BENCH_SECTION"]
    #[test]
    fn bench_timestamp_compatibility() {
        let iters: usize = std::env::var("HUNT_BENCH_ITERS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(200);
        let old = !matches!(std::env::var("HUNT_BENCH_SECTION").as_deref(), Ok("new"));
        let strings: Vec<String> = (0..2000u32)
            .map(|row| {
                format!(
                    "2025-01-02T03:{:02}:{:02}.{:03}Z",
                    row / 60 % 60,
                    row % 60,
                    row % 1000
                )
            })
            .collect();
        let start = std::time::Instant::now();
        let mut accepted = 0;
        for _ in 0..iters {
            for s in &strings {
                let s = std::hint::black_box(s.as_str());
                accepted += if old {
                    legacy_timestamp_compatible(s)
                } else {
                    parse_compatible_timestamp(s).is_some()
                } as usize;
            }
        }
        let elapsed = start.elapsed();
        assert_eq!(accepted, iters * strings.len());
        println!(
            "bench_timestamp_compatibility section={} iters={iters} total_ms={:.1} per_string_ns={:.1}",
            if old { "old" } else { "new" },
            elapsed.as_secs_f64() * 1e3,
            elapsed.as_secs_f64() * 1e9 / (iters * strings.len()) as f64,
        );
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(4000))]

        #[test]
        fn timestamp_compatibility_matches_for_any_string(
            s in proptest::prop_oneof![
                "[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt ][0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]{0,12})?(Z|z|[+-][0-9]{2}:?[0-9]{2}|[+-][0-9]{2})?",
                "20[0-9]{2}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])[T ]([01][0-9]|2[0-3]):[0-5][0-9]:([0-5][0-9]|60)(\\.[0-9]{1,10})?(Z|[+-][0-2][0-9]:[0-9]{2})?",
                "[0-9TtZz:.+ -]{0,32}",
                proptest::prelude::any::<String>(),
            ],
        ) {
            check_timestamp(&s);
        }
    }

    #[test]
    fn test_get_datatype_suffix() {
        assert_eq!(get_datatype_suffix(&DataType::Boolean), "bool");
        assert_eq!(get_datatype_suffix(&DataType::Int64), "int64");
        assert_eq!(get_datatype_suffix(&DataType::Float64), "float64");
        assert_eq!(get_datatype_suffix(&DataType::Utf8), "utf8");
        assert_eq!(
            get_datatype_suffix(&DataType::Timestamp(TimeUnit::Millisecond, None)),
            "timestamp_ms"
        );
        assert_eq!(
            get_datatype_suffix(&DataType::Timestamp(TimeUnit::Second, None)),
            "timestamp_s"
        );
    }

    #[test]
    fn test_detect_schema_conflicts() {
        // Create an existing schema with a field "body_timestamp" as Float64
        let mut existing_schema: HashMap<String, Arc<Field>> = HashMap::new();
        existing_schema.insert(
            "body_timestamp".to_string(),
            Arc::new(Field::new("body_timestamp", DataType::Float64, true)),
        );
        existing_schema.insert(
            "message".to_string(),
            Arc::new(Field::new("message", DataType::Utf8, true)),
        );

        // Create an inferred schema with "body_timestamp" as Timestamp(ms)
        let inferred_schema = Schema::new(vec![
            Field::new(
                "body_timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("message", DataType::Utf8, true),
        ]);

        // Values that cannot be parsed as Float64
        let values = vec![json!({"body_timestamp": "2025-01-01T00:00:00Z", "message": "hello"})];

        let conflicts = detect_schema_conflicts(
            &inferred_schema,
            &existing_schema,
            &values,
            SchemaVersion::V1,
        );

        // Should detect conflict for body_timestamp (timestamp string can't be parsed as Float64)
        assert_eq!(conflicts.len(), 1);
        assert_eq!(
            conflicts.get("body_timestamp"),
            Some(&"body_timestamp_timestamp_ms".to_string())
        );
    }

    #[test]
    fn test_detect_schema_conflicts_no_conflicts() {
        let mut existing_schema: HashMap<String, Arc<Field>> = HashMap::new();
        existing_schema.insert(
            "message".to_string(),
            Arc::new(Field::new("message", DataType::Utf8, true)),
        );

        let inferred_schema = Schema::new(vec![
            Field::new("message", DataType::Utf8, true),
            Field::new("new_field", DataType::Int64, true),
        ]);

        let values = vec![json!({"message": "hello", "new_field": 123})];

        let conflicts = detect_schema_conflicts(
            &inferred_schema,
            &existing_schema,
            &values,
            SchemaVersion::V1,
        );

        // No conflicts - types match for existing field
        assert!(conflicts.is_empty());
    }

    #[test]
    fn test_rename_conflicting_fields_in_json() {
        let values = vec![
            json!({"body_timestamp": "not a timestamp", "message": "hello"}),
            json!({"body_timestamp": "also not a timestamp", "message": "world"}),
        ];

        let mut field_mapping = HashMap::new();
        field_mapping.insert(
            "body_timestamp".to_string(),
            "body_timestamp_timestamp_ms".to_string(),
        );

        let mut existing_schema: HashMap<String, Arc<Field>> = HashMap::new();
        existing_schema.insert(
            "body_timestamp".to_string(),
            Arc::new(Field::new(
                "body_timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            )),
        );

        let renamed = rename_conflicting_fields_in_json(
            values,
            &field_mapping,
            &existing_schema,
            SchemaVersion::V1,
        );

        assert_eq!(renamed.len(), 2);
        assert!(renamed[0].get("body_timestamp_timestamp_ms").is_some());
        assert!(renamed[0].get("body_timestamp").is_none());
        assert!(renamed[0].get("message").is_some());
    }

    #[test]
    fn test_rename_conflicting_fields_in_json_empty_mapping() {
        let values = vec![json!({"body_timestamp": "2025-01-01T00:00:00Z"})];

        let field_mapping = HashMap::new();
        let existing_schema = HashMap::new();
        let renamed = rename_conflicting_fields_in_json(
            values.clone(),
            &field_mapping,
            &existing_schema,
            SchemaVersion::V1,
        );

        // Should return values unchanged
        assert_eq!(renamed, values);
    }

    #[test]
    fn test_rename_conflicting_fields_in_json_only_incompatible_records() {
        let values = vec![json!({"level": 30}), json!({"level": "info"})];

        let mut field_mapping = HashMap::new();
        field_mapping.insert("level".to_string(), "level_utf8".to_string());

        let mut existing_schema: HashMap<String, Arc<Field>> = HashMap::new();
        existing_schema.insert(
            "level".to_string(),
            Arc::new(Field::new("level", DataType::Float64, true)),
        );

        let renamed = rename_conflicting_fields_in_json(
            values,
            &field_mapping,
            &existing_schema,
            SchemaVersion::V1,
        );

        assert_eq!(renamed[0].get("level"), Some(&json!(30)));
        assert!(renamed[0].get("level_utf8").is_none());
        assert_eq!(renamed[1].get("level_utf8"), Some(&json!("info")));
        assert!(renamed[1].get("level").is_none());
    }

    #[test]
    fn test_detect_schema_conflicts_timestamp_vs_utf8() {
        // Existing schema has body_timestamp as Timestamp
        let mut existing_schema: HashMap<String, Arc<Field>> = HashMap::new();
        existing_schema.insert(
            "body_timestamp".to_string(),
            Arc::new(Field::new(
                "body_timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            )),
        );

        // New event has body_timestamp as Utf8 with a value that can't be parsed as timestamp
        let inferred_schema = Schema::new(vec![Field::new("body_timestamp", DataType::Utf8, true)]);

        // Value that cannot be parsed as timestamp
        let values = vec![json!({"body_timestamp": "not a timestamp"})];

        let conflicts = detect_schema_conflicts(
            &inferred_schema,
            &existing_schema,
            &values,
            SchemaVersion::V1,
        );

        // Should detect conflict and rename to body_timestamp_utf8
        assert_eq!(conflicts.len(), 1);
        assert_eq!(
            conflicts.get("body_timestamp"),
            Some(&"body_timestamp_utf8".to_string())
        );
    }

    #[test]
    fn test_detect_schema_conflicts_compatible_timestamp() {
        // Existing schema has source_time as Timestamp
        let mut existing_schema: HashMap<String, Arc<Field>> = HashMap::new();
        existing_schema.insert(
            "source_time".to_string(),
            Arc::new(Field::new(
                "source_time",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            )),
        );

        // New event has source_time inferred as Utf8 but the value IS a valid timestamp
        let inferred_schema = Schema::new(vec![Field::new("source_time", DataType::Utf8, true)]);

        // Value that CAN be parsed as timestamp
        let values = vec![json!({"source_time": "2026-02-13T03:16:47.582"})];

        let conflicts = detect_schema_conflicts(
            &inferred_schema,
            &existing_schema,
            &values,
            SchemaVersion::V1,
        );

        // Should NOT detect conflict because the value can be parsed as timestamp
        assert!(conflicts.is_empty());
    }

    #[test]
    fn test_detect_schema_conflicts_rfc2822_timestamp() {
        let mut existing_schema: HashMap<String, Arc<Field>> = HashMap::new();
        existing_schema.insert(
            "date".to_string(),
            Arc::new(Field::new(
                "date",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            )),
        );

        let inferred_schema = Schema::new(vec![Field::new("date", DataType::Utf8, true)]);
        let values = vec![json!({"date": "Tue, 22 Sep 2026 08:04:47 GMT"})];

        let conflicts = detect_schema_conflicts(
            &inferred_schema,
            &existing_schema,
            &values,
            SchemaVersion::V1,
        );

        assert_eq!(conflicts.get("date"), Some(&"date_utf8".to_string()));
    }

    #[test]
    fn test_detect_schema_conflicts_number_to_utf8() {
        // Existing schema has request_body as Utf8
        let mut existing_schema: HashMap<String, Arc<Field>> = HashMap::new();
        existing_schema.insert(
            "request_body".to_string(),
            Arc::new(Field::new("request_body", DataType::Utf8, true)),
        );

        // New event has request_body inferred as Float64 (number value)
        let inferred_schema =
            Schema::new(vec![Field::new("request_body", DataType::Float64, true)]);

        // Value is a number, which cannot be coerced to Utf8 by Arrow JSON decoder
        let values = vec![json!({"request_body": 200})];

        let conflicts = detect_schema_conflicts(
            &inferred_schema,
            &existing_schema,
            &values,
            SchemaVersion::V1,
        );

        // Should detect conflict because number cannot be stored in Utf8 field
        assert_eq!(conflicts.len(), 1);
        assert_eq!(
            conflicts.get("request_body"),
            Some(&"request_body_float64".to_string())
        );
    }

    #[test]
    fn test_detect_schema_conflicts_int_to_float_non_v1() {
        // Existing schema has span_kind as Float64
        let mut existing_schema: HashMap<String, Arc<Field>> = HashMap::new();
        existing_schema.insert(
            "span_kind".to_string(),
            Arc::new(Field::new("span_kind", DataType::Float64, true)),
        );

        // New event has span_kind inferred as Int64 (integer value)
        let inferred_schema = Schema::new(vec![Field::new("span_kind", DataType::Int64, true)]);

        // Value is an integer (not f64)
        let values = vec![json!({"span_kind": 1})];

        // With non-V1 schema, integers should NOT be compatible with Float64
        let conflicts = detect_schema_conflicts(
            &inferred_schema,
            &existing_schema,
            &values,
            SchemaVersion::V0,
        );

        // Should detect conflict because integer doesn't match strict Float64 validation
        assert_eq!(conflicts.len(), 1);
        assert_eq!(
            conflicts.get("span_kind"),
            Some(&"span_kind_int64".to_string())
        );
    }

    #[test]
    fn test_detect_schema_conflicts_int_to_float_v1() {
        // Existing schema has span_kind as Float64
        let mut existing_schema: HashMap<String, Arc<Field>> = HashMap::new();
        existing_schema.insert(
            "span_kind".to_string(),
            Arc::new(Field::new("span_kind", DataType::Float64, true)),
        );

        // New event has span_kind inferred as Int64 (integer value)
        let inferred_schema = Schema::new(vec![Field::new("span_kind", DataType::Int64, true)]);

        // Value is an integer
        let values = vec![json!({"span_kind": 1})];

        // With V1 schema, integers ARE compatible with Float64
        let conflicts = detect_schema_conflicts(
            &inferred_schema,
            &existing_schema,
            &values,
            SchemaVersion::V1,
        );

        // Should NOT detect conflict because V1 allows any number for Float64
        assert!(conflicts.is_empty());
    }

    #[test]
    fn override_data_type_converts_time_field_when_infer_enabled() {
        let inferred = Arc::new(Schema::new(vec![Field::new(
            "start_time",
            DataType::Utf8,
            true,
        )]));
        let log = json!({"start_time": "2025-01-01T00:00:00Z"});

        let updated = override_data_type(inferred, log, SchemaVersion::V1, true);

        assert_eq!(
            updated.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, None)
        );
    }

    #[test]
    fn override_data_type_keeps_utf8_when_infer_disabled() {
        let inferred = Arc::new(Schema::new(vec![Field::new(
            "start_time",
            DataType::Utf8,
            true,
        )]));
        let log = json!({"start_time": "2025-01-01T00:00:00Z"});

        let updated = override_data_type(inferred, log, SchemaVersion::V1, false);

        // With infer_timestamp=false, time-named string fields stay Utf8.
        assert_eq!(updated.field(0).data_type(), &DataType::Utf8);
    }

    #[test]
    fn override_data_type_keeps_rfc2822_as_utf8() {
        let inferred = Arc::new(Schema::new(vec![Field::new("date", DataType::Utf8, true)]));
        let log = json!({"date": "Tue, 22 Sep 2026 08:04:47 GMT"});

        let updated = override_data_type(inferred, log, SchemaVersion::V1, true);

        assert_eq!(updated.field(0).data_type(), &DataType::Utf8);
    }

    #[test]
    fn override_data_type_still_casts_numbers_when_infer_disabled() {
        // The flag must only affect string-to-timestamp inference, not
        // V1's number-to-float64 promotion.
        let inferred = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::Int64,
            true,
        )]));
        let log = json!({"count": 7});

        let updated = override_data_type(inferred, log, SchemaVersion::V1, false);

        assert_eq!(updated.field(0).data_type(), &DataType::Float64);
    }

    #[test]
    fn override_data_type_no_effect_on_v0_schema() {
        // The inference happens only on V1; V0 must be untouched regardless of the flag.
        let inferred = Arc::new(Schema::new(vec![Field::new(
            "start_time",
            DataType::Utf8,
            true,
        )]));
        let log = json!({"start_time": "2025-01-01T00:00:00Z"});

        let v0_with_flag =
            override_data_type(inferred.clone(), log.clone(), SchemaVersion::V0, true);
        assert_eq!(v0_with_flag.field(0).data_type(), &DataType::Utf8);

        let v0_no_flag = override_data_type(inferred, log, SchemaVersion::V0, false);
        assert_eq!(v0_no_flag.field(0).data_type(), &DataType::Utf8);
    }

    #[test]
    fn update_field_type_in_schema_respects_infer_flag() {
        let inferred = Arc::new(Schema::new(vec![Field::new(
            "received_at",
            DataType::Utf8,
            true,
        )]));
        let log_records = vec![json!({"received_at": "2025-01-01T00:00:00Z"})];

        let with_flag = update_field_type_in_schema(
            inferred.clone(),
            None,
            None,
            Some(&log_records),
            SchemaVersion::V1,
            true,
        );
        assert_eq!(
            with_flag.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, None)
        );

        let without_flag = update_field_type_in_schema(
            inferred,
            None,
            None,
            Some(&log_records),
            SchemaVersion::V1,
            false,
        );
        assert_eq!(without_flag.field(0).data_type(), &DataType::Utf8);
    }

    #[test]
    fn override_data_type_keeps_integer_in_time_named_field_as_float64() {
        // Integer values for time-named fields are NOT inferred as timestamps —
        // {"time": 1234} could be a counter / ID / duration and silently treating
        // it as 1970-01-01 00:00:01.234 UTC would be wrong. Numbers fall through
        // to the V1 number-to-float64 arm.
        for value in [0_i64, 1, 1234, 1_735_689_600_000] {
            let inferred = Arc::new(Schema::new(vec![Field::new("time", DataType::Int64, true)]));
            let log = json!({ "time": value });
            let updated = override_data_type(inferred, log, SchemaVersion::V1, true);
            assert_eq!(
                updated.field(0).data_type(),
                &DataType::Float64,
                "value {value} should not be promoted to timestamp",
            );
        }
    }

    #[test]
    fn override_data_type_keeps_float_in_time_named_field_as_float64() {
        // Floats can never decode into Timestamp via Arrow's JSON reader; they
        // stay Float64.
        let inferred = Arc::new(Schema::new(vec![Field::new(
            "timestamp",
            DataType::Float64,
            true,
        )]));
        let log = json!({"timestamp": 1735689600.5_f64});

        let updated = override_data_type(inferred, log, SchemaVersion::V1, true);
        assert_eq!(updated.field(0).data_type(), &DataType::Float64);
    }

    #[test]
    fn rename_per_record_renames_only_offending_record() {
        // Mixed-type batch: arrow infers Utf8 (string wins), so
        // detect_schema_conflicts misses the bool record. The per-record pass
        // must catch it.
        let mut storage: HashMap<String, Arc<Field>> = HashMap::new();
        storage.insert(
            "escaped".to_string(),
            Arc::new(Field::new("escaped", DataType::Utf8, true)),
        );
        // Mirrors what arrow's inference would produce for this mixed batch.
        let inferred = Schema::new(vec![Field::new("escaped", DataType::Utf8, true)]);

        let value_arr = vec![
            json!({"escaped": "true"}),
            json!({"escaped": true}),
            json!({"escaped": null}),
        ];
        let renamed =
            rename_per_record_type_mismatches(value_arr, &inferred, &storage, SchemaVersion::V1);

        assert!(renamed[0].as_object().unwrap().contains_key("escaped"));
        // bool record routes to escaped_bool
        assert!(renamed[1].as_object().unwrap().contains_key("escaped_bool"));
        assert!(!renamed[1].as_object().unwrap().contains_key("escaped"));
        // null is compatible with any type
        assert!(renamed[2].as_object().unwrap().contains_key("escaped"));
    }

    #[test]
    fn rename_per_record_skips_compatible_values() {
        // V1: any number is compatible with Float64 columns -> no rename.
        let mut storage: HashMap<String, Arc<Field>> = HashMap::new();
        storage.insert(
            "amount".to_string(),
            Arc::new(Field::new("amount", DataType::Float64, true)),
        );
        let inferred = Schema::new(vec![Field::new("amount", DataType::Float64, true)]);
        let renamed = rename_per_record_type_mismatches(
            vec![json!({"amount": 5}), json!({"amount": 2.5})],
            &inferred,
            &storage,
            SchemaVersion::V1,
        );
        for v in &renamed {
            assert!(v.as_object().unwrap().contains_key("amount"));
        }
    }

    #[test]
    fn rename_per_record_skips_unknown_fields() {
        // Fields not in storage are passed through (let arrow infer them fresh).
        let storage: HashMap<String, Arc<Field>> = HashMap::new();
        let inferred = Schema::new(vec![Field::new("new_field", DataType::Boolean, true)]);
        let renamed = rename_per_record_type_mismatches(
            vec![json!({"new_field": true}), json!({"new_field": false})],
            &inferred,
            &storage,
            SchemaVersion::V1,
        );
        assert!(renamed[0].as_object().unwrap().contains_key("new_field"));
    }

    #[test]
    fn rename_per_record_number_into_utf8_uses_int64_suffix() {
        let mut storage: HashMap<String, Arc<Field>> = HashMap::new();
        storage.insert(
            "request_body".to_string(),
            Arc::new(Field::new("request_body", DataType::Utf8, true)),
        );
        let inferred = Schema::new(vec![Field::new("request_body", DataType::Utf8, true)]);
        // Need >= 2 records for the per-record pass to run; second record's
        // string keeps inferred type at Utf8 (matches storage), unblocking
        // the precheck so the int record gets renamed.
        let renamed = rename_per_record_type_mismatches(
            vec![
                json!({"request_body": 200}),
                json!({"request_body": "hello"}),
            ],
            &inferred,
            &storage,
            SchemaVersion::V1,
        );
        assert!(
            renamed[0]
                .as_object()
                .unwrap()
                .contains_key("request_body_int64")
        );
    }

    #[test]
    fn rename_per_record_short_circuits_for_single_record() {
        // For a single record, arrow's inferred type IS the value's type, so
        // detect_schema_conflicts has already covered everything.
        let mut storage: HashMap<String, Arc<Field>> = HashMap::new();
        storage.insert(
            "escaped".to_string(),
            Arc::new(Field::new("escaped", DataType::Utf8, true)),
        );
        // Pretend inferred (incorrectly) matches storage to ensure precheck
        // would otherwise let us in — single-record gate must short-circuit.
        let inferred = Schema::new(vec![Field::new("escaped", DataType::Utf8, true)]);
        let renamed = rename_per_record_type_mismatches(
            vec![json!({"escaped": true})],
            &inferred,
            &storage,
            SchemaVersion::V1,
        );
        // No rename because the loop is skipped for single-record batches.
        assert!(renamed[0].as_object().unwrap().contains_key("escaped"));
    }

    #[test]
    fn rename_per_record_renames_against_inferred_when_field_absent_from_storage() {
        // First-batch case: storage is empty, so the reference type for each
        // field comes from arrow's batch-level inference. With mixed bool+string
        // for `escaped`, arrow picks Utf8 (string wins), and the bool record
        // must be rewritten so it routes to a typed sibling column rather than
        // failing fields_mismatch later.
        let storage: HashMap<String, Arc<Field>> = HashMap::new();
        let inferred = Schema::new(vec![Field::new("escaped", DataType::Utf8, true)]);
        let renamed = rename_per_record_type_mismatches(
            vec![json!({"escaped": "true"}), json!({"escaped": false})],
            &inferred,
            &storage,
            SchemaVersion::V1,
        );
        assert!(renamed[0].as_object().unwrap().contains_key("escaped"));
        assert!(renamed[1].as_object().unwrap().contains_key("escaped_bool"));
    }

    /// `override_data_types` is exactly the per-record fold it replaces, for
    /// names with and without the `@` prefix, time-named fields, numbers,
    /// series hashes, non-object records and empty batches.
    #[test]
    fn override_data_types_matches_per_record_fold() {
        let with_metadata =
            |field: Field| field.with_metadata(HashMap::from([("k".to_owned(), "v".to_owned())]));
        let schema = Arc::new(
            Schema::new(vec![
                with_metadata(Field::new("@timestamp", DataType::Utf8, false)),
                Field::new("_timestamp", DataType::Utf8, true),
                Field::new("event_time", DataType::Utf8, true),
                Field::new("count", DataType::Int64, false),
                Field::new("ratio", DataType::Float64, true),
                Field::new(SERIES_HASH_COLUMN, DataType::Int64, true),
                Field::new("@ts", DataType::Int64, true),
                Field::new("msg", DataType::Utf8, true),
                Field::new("flag", DataType::Boolean, true),
                with_metadata(Field::new("created", DataType::Utf8, false)),
            ])
            .with_metadata(HashMap::from([("schema".to_owned(), "meta".to_owned())])),
        );
        let ts = "2025-01-01T00:00:00Z";
        let batches: Vec<Vec<Value>> = vec![
            vec![],
            vec![json!(1), json!("x")],
            vec![json!({"@timestamp": ts, "count": 1})],
            vec![json!({"_timestamp": ts}), json!({"@timestamp": ts})],
            vec![json!({"@timestamp": ts}), json!({"_timestamp": ts})],
            vec![json!(null), json!({"@ts": 5}), json!({"_ts": 6})],
            vec![
                json!({"event_time": "not a time", "created": ts}),
                json!({"event_time": ts, "created": "Wed, 01 Jan 2025 00:00:00 +0000"}),
            ],
            vec![
                json!({"count": 1, "ratio": 0.5, SERIES_HASH_COLUMN: 18446744073709551615u64}),
                json!({"count": "1", SERIES_HASH_COLUMN: "x"}),
                json!({"msg": 3, "flag": true, "event_time": 1}),
            ],
            vec![
                json!({"event_time": ts}),
                json!(1),
                json!({"event_time": 2}),
            ],
        ];
        for records in &batches {
            for version in [SchemaVersion::V0, SchemaVersion::V1] {
                for infer in [true, false] {
                    let expected = records.iter().fold(schema.clone(), |schema, record| {
                        override_data_type(schema, record.clone(), version, infer)
                    });
                    let actual = override_data_types(schema.clone(), records, version, infer);
                    assert_eq!(
                        actual, expected,
                        "records {records:?}, version {version:?}, infer {infer}"
                    );
                    // Without a time partition or an existing schema,
                    // `update_field_type_in_schema` returns the fold itself.
                    let updated = update_field_type_in_schema(
                        schema.clone(),
                        None,
                        None,
                        Some(records),
                        version,
                        infer,
                    );
                    assert_eq!(updated, expected);
                }
            }
        }
        // No object record: the schema is returned untouched, metadata included.
        let untouched = override_data_types(schema.clone(), &[json!(1)], SchemaVersion::V1, true);
        assert!(Arc::ptr_eq(&untouched, &schema));
    }

    #[test]
    fn update_field_type_in_schema_explicit_time_partition_unaffected_by_flag() {
        // When the user explicitly configures a time_partition, that field is always
        // promoted to Timestamp regardless of infer_timestamp.
        let inferred = Arc::new(Schema::new(vec![Field::new(
            "ingest_ts",
            DataType::Utf8,
            true,
        )]));
        let time_partition = "ingest_ts".to_string();

        let updated = update_field_type_in_schema(
            inferred,
            None,
            Some(&time_partition),
            None,
            SchemaVersion::V1,
            false,
        );

        assert_eq!(
            updated.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, None)
        );
    }

    #[test]
    fn update_field_type_in_schema_skips_noop_rebuild() {
        let inferred = Arc::new(Schema::new(vec![
            Field::new(
                "ingest_ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("msg", DataType::Utf8, true),
        ]));
        let time_partition = "ingest_ts".to_string();

        let updated = update_field_type_in_schema(
            inferred.clone(),
            None,
            Some(&time_partition),
            None,
            SchemaVersion::V1,
            false,
        );

        assert!(Arc::ptr_eq(&updated, &inferred));
    }
}

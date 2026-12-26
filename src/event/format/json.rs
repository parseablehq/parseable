/*
 * Parseable Server (C) 2022 - 2026 Parseable, Inc.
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

#![allow(deprecated)]

use anyhow::anyhow;
use arrow_array::RecordBatch;
use arrow_json::reader::{ReaderBuilder, infer_json_schema_from_iterator};
use arrow_schema::{DataType, Field, Fields, Schema};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use datafusion::arrow::util::bit_util::round_upto_multiple_of_64;
use itertools::Itertools;
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use tracing::{error, info_span};

use super::EventFormat;
use super::{detect_schema_conflicts, rename_conflicting_fields_in_json};
use crate::{
    handlers::TelemetryType, metadata::SchemaVersion, storage::StreamType,
    utils::arrow::schema_without_empty_structs,
};

pub struct Event {
    pub json: Value,
    pub p_timestamp: DateTime<Utc>,
    pub preserve_nested_json: bool,
}

impl Event {
    pub fn new(json: Value, p_timestamp: DateTime<Utc>, preserve_nested_json: bool) -> Self {
        Self {
            json,
            p_timestamp,
            preserve_nested_json,
        }
    }
}

impl EventFormat for Event {
    type Data = Vec<Value>;

    /// Returns the time at ingestion, i.e. the `p_timestamp` value
    fn get_p_timestamp(&self) -> DateTime<Utc> {
        self.p_timestamp
    }

    // convert the incoming json to a vector of json values
    // also extract the arrow schema, tags and metadata from the incoming json
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    fn to_data(
        self,
        schema: &HashMap<String, Arc<Field>>,
        time_partition: Option<&String>,
        schema_version: SchemaVersion,
        static_schema_flag: bool,
        infer_timestamp: bool,
    ) -> Result<(Self::Data, Vec<Arc<Field>>, bool), anyhow::Error> {
        let stream_schema = schema;
        let preserve_nested_json = self.preserve_nested_json;

        // incoming event may be a single json or a json array
        // but Data (type defined above) is a vector of json values
        // hence we need to convert the incoming event to a vector of json values
        let value_arr = match self.json {
            Value::Array(arr) => arr,
            value @ Value::Object(_) => vec![value],
            _ => unreachable!("flatten would have failed beforehand"),
        };

        // Rename JSON keys starting with '@' to '_' to match the schema
        // Reject event if renaming would cause a key collision
        let value_arr = rename_json_keys(value_arr)?;

        // Stable V1 primitive batches can use the existing stream schema
        // directly. This avoids inferring the same Arrow schema on every
        // request. New fields and incompatible/complex values fall through to
        // the full conflict-detection and schema-evolution path below.
        if schema_version == SchemaVersion::V1
            && let Some(schema) = compatible_existing_primitive_schema(stream_schema, &value_arr)
        {
            return Ok((value_arr, schema, false));
        }

        // First, infer raw schema from incoming event to detect type conflicts
        // IMPORTANT: Detect conflicts BEFORE update_field_type_in_schema, because
        // update_field_type_in_schema may override types (e.g., force Utf8 to Timestamp
        // if existing schema has Timestamp), which would hide the actual conflict.
        let raw_inferred_schema = {
            let _span = info_span!("infer_json_schema", record_count = value_arr.len()).entered();
            infer_json_schema_from_iterator(value_arr.iter().map(Ok)).map_err(|err| {
                anyhow!("Could not infer schema for this event due to err {:?}", err)
            })?
        };

        let value_arr = if static_schema_flag {
            value_arr
        } else {
            // Arrow's raw inference sees both valid timestamps and ordinary strings as
            // Utf8. V1 later promotes a time-named field to Timestamp when any record
            // contains a valid timestamp. Apply that promotion before the per-record
            // pass so each incompatible value goes directly to its own typed sibling.
            let effective_inferred_schema = super::update_field_type_in_schema(
                Arc::new(raw_inferred_schema.clone()),
                Some(stream_schema),
                time_partition,
                Some(&value_arr),
                schema_version,
                infer_timestamp,
            );

            // Do this before the batch-level rename. A batch can contain more than two
            // types for one field; choosing one aggregate sibling first would route every
            // incompatible value through that sibling and create incorrect chained names.
            let value_arr = super::rename_per_record_type_mismatches(
                value_arr,
                effective_inferred_schema.as_ref(),
                stream_schema,
                schema_version,
                infer_timestamp,
            );

            // Detect schema conflicts using raw inferred schema vs existing stream schema
            // Pass the actual values and schema_version to check if values can be coerced to existing types
            let conflicts = detect_schema_conflicts(
                &raw_inferred_schema,
                stream_schema,
                &value_arr,
                schema_version,
                infer_timestamp,
            );

            // If there are conflicts, rename the fields in JSON values
            if !conflicts.is_empty() {
                rename_conflicting_fields_in_json(
                    value_arr,
                    &conflicts,
                    stream_schema,
                    schema_version,
                )
            } else {
                value_arr
            }
        };

        // collect all the keys from all the json objects in the request body
        let fields =
            collect_keys(value_arr.iter()).expect("fields can be collected from array of objects");

        let mut is_first = false;
        let res = {
            let _span = info_span!("derive_arrow_schema").entered();
            derive_arrow_schema(stream_schema, fields)
        };
        let (value_arr, schema) = match res {
            // `derive_arrow_schema` reuses an existing top-level struct as-is, so it cannot
            // discover new children inside preserved nested JSON. Infer the full incoming
            // schema and merge it with the stream schema to retain those nested fields.
            // Static schemas deliberately skip this schema evolution.
            Ok(schema) if preserve_nested_json && !static_schema_flag => {
                let inferred_schema = infer_json_schema_from_iterator(value_arr.iter().map(Ok))
                    .map_err(|err| {
                        anyhow!("Could not infer schema for this event due to err {:?}", err)
                    })?;
                let inferred_schema = super::update_field_type_in_schema(
                    Arc::new(inferred_schema),
                    Some(stream_schema),
                    time_partition,
                    Some(&value_arr),
                    schema_version,
                    infer_timestamp,
                );
                let existing_schema = Schema::new(schema);
                let merged_schema = Schema::try_merge(vec![
                    existing_schema.clone(),
                    inferred_schema.as_ref().clone(),
                ])
                .map_err(|err| {
                    anyhow!(
                        "Could not merge preserved nested JSON schema with the existing stream: {:?}",
                        err
                    )
                })?;
                is_first = merged_schema.fields() != existing_schema.fields();
                let schema = merged_schema
                    .fields()
                    .iter()
                    .filter(|field| !field.data_type().is_null())
                    .cloned()
                    .sorted_by(|a, b| a.name().cmp(b.name()))
                    .collect();
                (value_arr, schema)
            }
            Ok(schema) => (value_arr, schema),
            Err(_) => {
                let mut infer_schema = infer_json_schema_from_iterator(value_arr.iter().map(Ok))
                    .map_err(|err| {
                        anyhow!("Could not infer schema for this event due to err {:?}", err)
                    })?;
                let new_infer_schema = super::update_field_type_in_schema(
                    Arc::new(infer_schema),
                    Some(stream_schema),
                    time_partition,
                    Some(&value_arr),
                    schema_version,
                    infer_timestamp,
                );
                infer_schema = Schema::new(new_infer_schema.fields().clone());
                Schema::try_merge(vec![
                    Schema::new(stream_schema.values().cloned().collect::<Fields>()),
                    infer_schema.clone(),
                ]).map_err(|err| anyhow!("Could not merge schema of this event with that of the existing stream. {:?}", err))?;
                is_first = true;
                let schema: Vec<Arc<Field>> = infer_schema
                    .fields
                    .iter()
                    .filter(|field| !field.data_type().is_null())
                    .cloned()
                    .sorted_by(|a, b| a.name().cmp(b.name()))
                    .collect();
                (value_arr, schema)
            }
        };

        // Empty JSON objects are inferred as zero-child Arrow structs, which Arrow can hold
        // but Parquet cannot write. Remove only those unrepresentable nested fields before
        // decoding preserved JSON; the regular flattened path cannot produce this shape.
        let schema = if preserve_nested_json {
            schema_without_empty_structs(&Schema::new(schema))
                .fields()
                .iter()
                .cloned()
                .collect()
        } else {
            schema
        };

        let schema_by_name: HashMap<&str, &Field> = schema
            .iter()
            .map(|field| (field.name().as_str(), field.as_ref()))
            .collect();
        if let Some(mismatch) = value_arr.iter().find_map(|value| {
            fields_mismatch(&schema_by_name, value, schema_version, static_schema_flag)
        }) {
            return Err(anyhow!(
                "Could not process this event due to mismatch in datatype: {mismatch}"
            ));
        }

        Ok((value_arr, schema, is_first))
    }

    // Convert the Data type (defined above) to arrow record batch
    fn decode(data: Self::Data, schema: Arc<Schema>) -> Result<RecordBatch, anyhow::Error> {
        let _span = info_span!("json_to_recordbatch", record_count = data.len()).entered();
        let array_capacity = round_upto_multiple_of_64(data.len());
        let mut reader = ReaderBuilder::new(schema)
            .with_batch_size(array_capacity)
            .with_coerce_primitive(false)
            .build_decoder()?;

        reader.serialize(&data)?;
        match reader.flush() {
            Ok(Some(recordbatch)) => Ok(recordbatch),
            Err(err) => Err(anyhow!("Failed to create recordbatch due to {:?}", err)),
            Ok(None) => unreachable!("all records are added to one rb"),
        }
    }

    /// Converts a JSON event into a Parseable Event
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
    ) -> Result<super::Event, anyhow::Error> {
        let custom_partition_values = match custom_partitions.as_ref() {
            Some(custom_partition) => {
                let custom_partitions = custom_partition.split(',').collect_vec();
                extract_custom_partition_values(&self.json, &custom_partitions)
            }
            None => HashMap::new(),
        };

        let parsed_timestamp = match time_partition {
            Some(time_partition) => extract_and_parse_time(&self.json, time_partition)?,
            _ => self.p_timestamp.naive_utc(),
        };

        let (rb, is_first_event) = self.into_recordbatch(
            storage_schema,
            static_schema_flag,
            time_partition,
            schema_version,
            p_custom_fields,
            infer_timestamp,
        )?;

        Ok(super::Event {
            rb,
            stream_name,
            origin_format: "json",
            origin_size,
            is_first_event,
            parsed_timestamp,
            time_partition: None,
            custom_partition_values,
            stream_type,
            telemetry_type,
            tenant_id: tenant_id.to_owned(),
        })
    }
}

/// Extracts custom partition values from provided JSON object
/// e.g. `json: {"status": 400, "msg": "Hello, World!"}, custom_partition_list: ["status"]` returns `{"status" => 400}`
pub fn extract_custom_partition_values(
    json: &Value,
    custom_partition_list: &[&str],
) -> HashMap<String, String> {
    let mut custom_partition_values: HashMap<String, String> = HashMap::new();
    for custom_partition_field in custom_partition_list {
        let custom_partition_value = json.get(custom_partition_field.trim()).unwrap().to_owned();
        let custom_partition_value = match custom_partition_value {
            e @ Value::Number(_) | e @ Value::Bool(_) => e.to_string(),
            Value::String(s) => s,
            _ => "".to_string(),
        };
        custom_partition_values.insert(
            custom_partition_field.trim().to_string(),
            custom_partition_value,
        );
    }
    custom_partition_values
}

/// Returns the parsed timestamp of deignated time partition from json object
/// e.g. `json: {"timestamp": "2025-05-15T15:30:00Z"}` returns `2025-05-15T15:30:00`
fn extract_and_parse_time(
    json: &Value,
    time_partition: &str,
) -> Result<NaiveDateTime, anyhow::Error> {
    let current_time = json
        .get(time_partition)
        .ok_or_else(|| anyhow!("Missing field for time partition in json: {time_partition}"))?;
    let parsed_time: DateTime<Utc> = serde_json::from_value(current_time.clone())?;

    Ok(parsed_time.naive_utc())
}

// Returns arrow schema with the fields that are present in the request body
// This schema is an input to convert the request body to arrow record batch
fn derive_arrow_schema(
    schema: &HashMap<String, Arc<Field>>,
    fields: Vec<&str>,
) -> Result<Vec<Arc<Field>>, ()> {
    let mut res = Vec::with_capacity(fields.len());
    let fields = fields.into_iter().map(|field_name| schema.get(field_name));
    for field in fields {
        let Some(field) = field else { return Err(()) };
        res.push(field.clone())
    }
    Ok(res)
}

fn collect_keys<'a>(values: impl Iterator<Item = &'a Value>) -> Result<Vec<&'a str>, ()> {
    let mut keys = Vec::new();
    for value in values {
        if let Some(obj) = value.as_object() {
            for key in obj.keys() {
                match keys.binary_search(&key.as_str()) {
                    Ok(_) => (),
                    Err(pos) => {
                        keys.insert(pos, key.as_str());
                    }
                }
            }
        } else {
            return Err(());
        }
    }
    Ok(keys)
}

/// Selects existing fields when every non-null value can be decoded into an
/// already-known primitive type. Returning `None` sends the batch through the
/// existing inference/conflict path, preserving schema-evolution behaviour.
fn compatible_existing_primitive_schema(
    existing_schema: &HashMap<String, Arc<Field>>,
    values: &[Value],
) -> Option<Vec<Arc<Field>>> {
    if existing_schema.is_empty() {
        return None;
    }

    let fields = collect_keys(values.iter()).ok()?;
    let schema = derive_arrow_schema(existing_schema, fields).ok()?;

    let compatible = values.iter().all(|value| {
        value.as_object().is_some_and(|object| {
            object.iter().all(|(name, value)| {
                value.is_null()
                    || existing_schema.get(name).is_some_and(|field| {
                        matches!(
                            field.data_type(),
                            DataType::Boolean
                                | DataType::Int8
                                | DataType::Int16
                                | DataType::Int32
                                | DataType::Int64
                                | DataType::UInt8
                                | DataType::UInt16
                                | DataType::UInt32
                                | DataType::UInt64
                                | DataType::Float16
                                | DataType::Float32
                                | DataType::Float64
                                | DataType::Utf8
                                | DataType::LargeUtf8
                                | DataType::Timestamp(_, _)
                        ) && super::value_compatible_with_type(
                            value,
                            field.data_type(),
                            SchemaVersion::V1,
                        )
                    })
            })
        })
    });

    compatible.then_some(schema)
}

/// Renames JSON keys to match the schema transformation using normalize_field_name.
/// Returns an error if renaming would cause a key collision.
fn rename_json_keys(values: Vec<Value>) -> Result<Vec<Value>, anyhow::Error> {
    values
        .into_iter()
        .map(|value| {
            if let Value::Object(map) = value {
                if !map.keys().any(|key| key.starts_with('@')) {
                    return Ok(Value::Object(map));
                }

                // Collect original keys to check for collisions
                let original_keys: HashSet<String> = map.keys().cloned().collect();

                // Check for collisions before renaming
                for key in map.keys() {
                    if key.starts_with('@') {
                        let mut normalized_key = key.clone();
                        super::normalize_field_name(&mut normalized_key);
                        if original_keys.contains(&normalized_key) {
                            return Err(anyhow!(
                                "Key collision detected: '{}' and '{}' would both map to '{}'",
                                key,
                                normalized_key,
                                normalized_key
                            ));
                        }
                    }
                }

                let new_map: serde_json::Map<String, Value> = map
                    .into_iter()
                    .map(|(mut key, val)| {
                        if key.starts_with('@') {
                            super::normalize_field_name(&mut key);
                        }
                        (key, val)
                    })
                    .collect();
                Ok(Value::Object(new_map))
            } else {
                Ok(value)
            }
        })
        .collect()
}

/// Returns `Some(reason)` when `body` does not match the target `schema`.
/// `reason` names the offending field and includes the expected vs. actual
/// types so the caller can surface it in the error message.
fn fields_mismatch(
    schema: &HashMap<&str, &Field>,
    body: &Value,
    schema_version: SchemaVersion,
    static_schema_flag: bool,
) -> Option<String> {
    for (name, val) in body.as_object().expect("body is of object variant") {
        if val.is_null() {
            continue;
        }
        let Some(field) = schema.get(name.as_str()).copied() else {
            return Some(format!(
                "field '{name}' not present in stream schema (got {})",
                json_value_kind(val)
            ));
        };
        if !valid_type(field, val, schema_version, static_schema_flag) {
            return Some(format!(
                "field '{name}' expected {:?} but got {} value",
                field.data_type(),
                json_value_kind(val),
            ));
        }
    }
    None
}

fn json_value_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(n) if n.is_i64() => "i64",
        Value::Number(n) if n.is_u64() => "u64",
        Value::Number(_) => "f64",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn valid_type(
    field: &Field,
    value: &Value,
    schema_version: SchemaVersion,
    static_schema_flag: bool,
) -> bool {
    match field.data_type() {
        DataType::Boolean => value.is_boolean(),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            validate_int(value, static_schema_flag)
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => value.is_u64(),
        DataType::Float16 | DataType::Float32 => value.is_f64(),
        DataType::Float64 => validate_float(value, schema_version, static_schema_flag),
        DataType::Utf8 => value.is_string(),
        DataType::List(field) => validate_list(field, value, schema_version, static_schema_flag),
        DataType::Struct(fields) => {
            validate_struct(fields, value, schema_version, static_schema_flag)
        }
        DataType::Date32 => {
            if let Value::String(s) = value {
                return NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok();
            }
            false
        }
        DataType::Timestamp(_, _) => value.is_string() || value.is_number(),
        _ => {
            error!(
                "Unsupported datatype {:?}, value {:?}",
                field.data_type(),
                value
            );
            false
        }
    }
}

fn validate_int(value: &Value, static_schema_flag: bool) -> bool {
    // allow casting string to int for static schema
    if static_schema_flag && let Value::String(s) = value {
        return s.trim().parse::<i64>().is_ok();
    }
    value.is_i64()
}

fn validate_float(value: &Value, schema_version: SchemaVersion, static_schema_flag: bool) -> bool {
    // allow casting string to int for static schema
    if static_schema_flag {
        if let Value::String(s) = value.clone() {
            let trimmed = s.trim();
            return trimmed.parse::<f64>().is_ok() || trimmed.parse::<i64>().is_ok();
        }
        return value.is_number();
    }
    match schema_version {
        SchemaVersion::V1 => value.is_number(),
        _ => value.is_f64(),
    }
}

fn validate_list(
    field: &Field,
    value: &Value,
    schema_version: SchemaVersion,
    static_schema_flag: bool,
) -> bool {
    if let Value::Array(arr) = value {
        for elem in arr {
            if elem.is_null() {
                continue;
            }
            if !valid_type(field, elem, schema_version, static_schema_flag) {
                return false;
            }
        }
    }
    true
}

fn validate_struct(
    fields: &Fields,
    value: &Value,
    schema_version: SchemaVersion,
    static_schema_flag: bool,
) -> bool {
    if let Value::Object(val) = value {
        for (key, value) in val {
            let field = fields.iter().find(|f| f.name() == key);

            if let Some(field) = field {
                if value.is_null() {
                    continue;
                }
                if !valid_type(field, value, schema_version, static_schema_flag) {
                    return false;
                }
            } else {
                return false;
            }
        }
        true
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use arrow_array::{Array, ListArray, StructArray, UInt64Array};
    use arrow_schema::TimeUnit;
    use serde_json::json;

    use super::*;
    use crate::otel::metrics::SERIES_HASH_COLUMN;

    #[test]
    fn preserved_nested_json_merges_new_struct_fields() {
        let first = Event::new(json!([{"items": [{"a": "one"}]}]), Utc::now(), true);
        let (first_batch, _) = first
            .into_recordbatch(
                &HashMap::new(),
                false,
                None,
                SchemaVersion::V1,
                &HashMap::new(),
                false,
            )
            .unwrap();
        let storage_schema = first_batch
            .schema()
            .fields()
            .iter()
            .map(|field| (field.name().clone(), field.clone()))
            .collect::<HashMap<_, _>>();

        let second = Event::new(json!([{"items": [{"b": "two"}]}]), Utc::now(), true);
        let (batch, schema_changed) = second
            .into_recordbatch(
                &storage_schema,
                false,
                None,
                SchemaVersion::V1,
                &HashMap::new(),
                false,
            )
            .unwrap();

        assert!(schema_changed);
        assert!(batch.column_by_name("items_list_struct").is_none());
        let items = batch
            .column_by_name("items")
            .unwrap()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let item_values = items
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(item_values.column_by_name("a").is_some());
        assert!(item_values.column_by_name("b").is_some());
    }

    #[test]
    fn selects_existing_schema_for_compatible_v1_primitives() {
        let schema = HashMap::from([
            (
                "message".to_string(),
                Arc::new(Field::new("message", DataType::Utf8, true)),
            ),
            (
                "status".to_string(),
                Arc::new(Field::new("status", DataType::Int64, true)),
            ),
        ]);
        let values = vec![
            json!({"message": "one", "status": 200}),
            json!({"message": "two", "status": null}),
        ];

        let selected = compatible_existing_primitive_schema(&schema, &values).unwrap();

        assert_eq!(selected.len(), 2);
        assert_eq!(selected[0].name(), "message");
        assert_eq!(selected[1].name(), "status");
    }

    #[test]
    fn falls_back_for_new_conflicting_or_complex_fields() {
        let schema = HashMap::from([
            (
                "message".to_string(),
                Arc::new(Field::new("message", DataType::Utf8, true)),
            ),
            (
                "status".to_string(),
                Arc::new(Field::new("status", DataType::Int64, true)),
            ),
        ]);

        assert!(compatible_existing_primitive_schema(&schema, &[json!({"new": 1})]).is_none());
        assert!(
            compatible_existing_primitive_schema(&schema, &[json!({"status": "bad"})]).is_none()
        );
        assert!(
            compatible_existing_primitive_schema(&schema, &[json!({"message": ["nested"]})])
                .is_none()
        );
    }

    #[test]
    fn series_hash_is_decoded_as_uint64_without_precision_loss() {
        let hash = u64::MAX;
        let event = Event::new(json!({ "__series_hash_u64": hash }), Utc::now(), false);

        let (data, fields, _) = event
            .to_data(&HashMap::new(), None, SchemaVersion::V1, false, true)
            .unwrap();
        let schema = Arc::new(Schema::new(fields));
        assert_eq!(
            schema
                .field_with_name(SERIES_HASH_COLUMN)
                .unwrap()
                .data_type(),
            &DataType::UInt64
        );

        let batch = Event::decode(data, schema).unwrap();
        let hashes = batch
            .column_by_name(SERIES_HASH_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(hashes.value(0), hash);
    }

    #[test]
    fn parse_time_parition_from_value() {
        let json = json!({"timestamp": "2025-05-15T15:30:00Z"});
        let parsed = extract_and_parse_time(&json, "timestamp");

        let expected = NaiveDateTime::from_str("2025-05-15T15:30:00").unwrap();
        assert_eq!(parsed.unwrap(), expected);
    }

    #[test]
    fn time_parition_not_in_json() {
        let json = json!({"hello": "world!"});
        let parsed = extract_and_parse_time(&json, "timestamp");

        assert!(parsed.is_err());
    }

    #[test]
    fn time_parition_not_parseable_as_datetime() {
        let json = json!({"timestamp": "not time"});
        let parsed = extract_and_parse_time(&json, "timestamp");

        assert!(parsed.is_err());
    }

    /// Runs `to_data` on `body` against a stream that already has `existing`, decodes the
    /// result, and returns the columns the event adds to the stream.
    fn new_columns(
        existing: &[(&str, DataType)],
        body: Value,
        schema_version: SchemaVersion,
        infer_timestamp: bool,
    ) -> Vec<(String, DataType)> {
        let schema: HashMap<String, Arc<Field>> = existing
            .iter()
            .map(|(n, t)| (n.to_string(), Arc::new(Field::new(*n, t.clone(), true))))
            .collect();
        let (data, fields, _) = Event::new(body, Utc::now(), false)
            .to_data(&schema, None, schema_version, false, infer_timestamp)
            .unwrap();
        Event::decode(data, Arc::new(Schema::new(fields.clone()))).unwrap();
        fields
            .iter()
            .filter(|f| !schema.contains_key(f.name()))
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect()
    }

    /// A conflict rename names the new column after the type it is stored as, so the
    /// suffix always matches the column's type (and the schema authority's naming).
    #[test]
    fn conflict_rename_suffix_matches_stored_type() {
        let ts = DataType::Timestamp(TimeUnit::Millisecond, None);
        let v1 = SchemaVersion::V1;
        // (existing columns, event, schema version, infer_timestamp, expected new column)
        type Case = (
            Vec<(&'static str, DataType)>,
            Value,
            SchemaVersion,
            bool,
            (&'static str, DataType),
        );
        let cases: Vec<Case> = vec![
            // V1 stores every number as Float64, integers included.
            (
                vec![("g", DataType::Utf8)],
                json!({"g": 1000}),
                v1,
                true,
                ("g_float64", DataType::Float64),
            ),
            (
                vec![("g", DataType::Utf8)],
                json!({"g": 1.5}),
                v1,
                true,
                ("g_float64", DataType::Float64),
            ),
            // Per-record path: mixed types in one batch.
            (
                vec![("g", DataType::Utf8)],
                json!([{"g": "a"}, {"g": 1000}]),
                v1,
                true,
                ("g_float64", DataType::Float64),
            ),
            // A date string in a time-named field is stored as Timestamp.
            (
                vec![("event_time", DataType::Float64)],
                json!({"event_time": "2025-01-01T00:00:00Z"}),
                v1,
                true,
                ("event_time_timestamp_ms", ts.clone()),
            ),
            (
                vec![("event_time", DataType::Float64)],
                json!([{"event_time": 5}, {"event_time": "2025-01-01T00:00:00Z"}]),
                v1,
                true,
                ("event_time_timestamp_ms", ts.clone()),
            ),
            // ... but not with timestamp inference off,
            (
                vec![("event_time", DataType::Float64)],
                json!({"event_time": "2025-01-01T00:00:00Z"}),
                v1,
                false,
                ("event_time_utf8", DataType::Utf8),
            ),
            // nor when the string is not a date,
            (
                vec![("event_time", DataType::Float64)],
                json!({"event_time": "abc"}),
                v1,
                true,
                ("event_time_utf8", DataType::Utf8),
            ),
            // nor in a field whose name is not time-like.
            (
                vec![("g", DataType::Float64)],
                json!({"g": "2025-01-01T00:00:00Z"}),
                v1,
                true,
                ("g_utf8", DataType::Utf8),
            ),
            // Numbers into a Timestamp field.
            (
                vec![("event_time", ts.clone())],
                json!({"event_time": 5}),
                v1,
                true,
                ("event_time_float64", DataType::Float64),
            ),
            // V0 keeps integers as Int64.
            (
                vec![("g", DataType::Utf8)],
                json!({"g": 1000}),
                SchemaVersion::V0,
                true,
                ("g_int64", DataType::Int64),
            ),
        ];
        for (existing, body, version, infer_timestamp, (name, data_type)) in cases {
            let label =
                format!("{existing:?} + {body} ({version:?}, infer_timestamp={infer_timestamp})");
            let added = new_columns(&existing, body, version, infer_timestamp);
            assert_eq!(
                added,
                vec![(name.to_string(), data_type.clone())],
                "{label}"
            );
            assert!(
                name.ends_with(&*super::super::get_datatype_suffix(&data_type)),
                "{label}"
            );
        }
    }

    #[test]
    fn mixed_timestamp_and_text_in_first_batch_renames_text() {
        let expected = vec![
            (
                "event_time".to_string(),
                DataType::Timestamp(TimeUnit::Millisecond, None),
            ),
            ("event_time_utf8".to_string(), DataType::Utf8),
        ];
        for body in [
            json!([
                {"event_time": "2025-01-01T00:00:00Z"},
                {"event_time": "not a timestamp"}
            ]),
            json!([
                {"event_time": "not a timestamp"},
                {"event_time": "2025-01-01T00:00:00Z"}
            ]),
        ] {
            assert_eq!(new_columns(&[], body, SchemaVersion::V1, true), expected);
        }
    }

    #[test]
    fn mixed_primitive_types_in_first_batch_get_typed_columns() {
        assert_eq!(
            new_columns(
                &[],
                json!([
                    {"event_time": "not a timestamp"},
                    {"event_time": 10},
                    {"event_time": 10.5},
                    {"event_time": "2025-01-01T00:00:00Z"},
                    {"event_time": true}
                ]),
                SchemaVersion::V1,
                true,
            ),
            vec![
                (
                    "event_time".to_string(),
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                ),
                ("event_time_bool".to_string(), DataType::Boolean),
                ("event_time_float64".to_string(), DataType::Float64),
                ("event_time_utf8".to_string(), DataType::Utf8),
            ]
        );
    }

    #[test]
    fn mixed_primitive_types_reuse_existing_typed_columns() {
        let existing = vec![
            (
                "event_time",
                DataType::Timestamp(TimeUnit::Millisecond, None),
            ),
            ("event_time_bool", DataType::Boolean),
            ("event_time_float64", DataType::Float64),
            ("event_time_utf8", DataType::Utf8),
        ];
        assert!(
            new_columns(
                &existing,
                json!([
                    {"event_time": "not a timestamp"},
                    {"event_time": 10},
                    {"event_time": 10.5},
                    {"event_time": "2025-01-01T00:00:00Z"},
                    {"event_time": true}
                ]),
                SchemaVersion::V1,
                true,
            )
            .is_empty()
        );
    }

    #[test]
    fn rename_target_avoids_incompatible_column_from_another_record() {
        assert_eq!(
            new_columns(
                &[("k", DataType::Float64)],
                json!([{"k": "moved"}, {"k_utf8": true}]),
                SchemaVersion::V1,
                true,
            ),
            vec![
                ("k_utf8".to_string(), DataType::Boolean),
                ("k_utf8_utf8".to_string(), DataType::Utf8),
            ]
        );
    }

    /// A conflicting list goes to a column named after its element type, so a field that
    /// changes list type (`[1.5]`, then `["a"]`) gets a second column instead of the first
    /// list column rejecting the batch.
    #[test]
    fn list_types_of_one_field_get_their_own_columns() {
        let list = |t: DataType| DataType::List(Arc::new(Field::new_list_field(t, true)));
        let existing = [
            ("x", DataType::Float64),
            ("x_list_float64", list(DataType::Float64)),
        ];
        assert_eq!(
            new_columns(&existing, json!({"x": ["a"]}), SchemaVersion::V1, true),
            vec![("x_list_utf8".to_string(), list(DataType::Utf8))]
        );
    }

    /// After a resolution an ingestor holds another ingestor's list type in a typed column
    /// (`f_list_utf8`). Its own list type still lands in a column of its type.
    #[test]
    fn nested_list_lands_next_to_another_ingestors_list_column() {
        let list = |t: DataType| DataType::List(Arc::new(Field::new_list_field(t, true)));
        let existing = [
            ("f", DataType::Float64),
            ("f_list_utf8", list(DataType::Utf8)),
        ];
        let added = new_columns(&existing, json!({"f": [[1]]}), SchemaVersion::V1, true);
        assert_eq!(added.len(), 1, "{added:?}");
        let (name, data_type) = &added[0];
        assert!(matches!(data_type, DataType::List(item) if item.data_type().is_list()));
        assert_eq!(
            *name,
            format!("f_{}", super::super::get_datatype_suffix(data_type))
        );
    }

    /// A list whose typed name is taken by a list of another type (a literal column of
    /// that name) chains, like a scalar, instead of being decoded into the wrong list.
    #[test]
    fn list_rename_chains_past_a_list_column_of_another_type() {
        let list = |t: DataType| DataType::List(Arc::new(Field::new_list_field(t, true)));
        let existing = [
            ("f", DataType::Float64),
            ("f_list_utf8", list(DataType::Float64)),
        ];
        assert_eq!(
            new_columns(&existing, json!({"f": ["a"]}), SchemaVersion::V1, true),
            vec![("f_list_utf8_list_utf8".to_string(), list(DataType::Utf8))]
        );
    }

    /// An event carrying both a conflicting `f` and a literal `f_utf8` keeps both values
    /// end to end: the moved value lands in `f_utf8_utf8`, the literal one in `f_utf8`.
    #[test]
    fn conflict_rename_keeps_literal_key_of_the_same_name() {
        let existing = [("f", DataType::Float64), ("f_utf8", DataType::Utf8)];
        for body in [
            json!({"f": "moved", "f_utf8": "literal"}),
            json!([{"f": 1.5}, {"f": "moved", "f_utf8": "literal"}]),
        ] {
            assert_eq!(
                new_columns(&existing, body.clone(), SchemaVersion::V1, true),
                vec![("f_utf8_utf8".to_string(), DataType::Utf8)],
                "{body}"
            );
        }
    }
}

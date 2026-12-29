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

use std::fmt;
use std::num::NonZeroU32;

use flatten::{convert_to_array, generic_flattening, has_more_than_max_allowed_levels};
use serde::de::Visitor;
use serde_json;
use serde_json::Value;
use tracing::info_span;

use crate::event::format::LogSource;
use crate::metadata::SchemaVersion;

pub mod flatten;
pub mod strict;

/// calls the function `flatten_json` which results Vec<Value> or Error
/// in case when Vec<Value> is returned, converts the Vec<Value> to Value of Array
/// this is to ensure recursive flattening does not happen for heavily nested jsons
#[cfg_attr(feature = "hotpath", hotpath::measure)]
#[allow(clippy::too_many_arguments)]
pub fn flatten_json_body(
    mut body: Value,
    time_partition: Option<&String>,
    time_partition_limit: Option<NonZeroU32>,
    custom_partition: Option<&String>,
    schema_version: SchemaVersion,
    validation_required: bool,
    log_source: &LogSource,
    preserve_nested_json: bool,
) -> Result<Value, anyhow::Error> {
    if preserve_nested_json && validation_required {
        flatten::validate_partitions(
            &body,
            time_partition,
            time_partition_limit,
            custom_partition,
        )?;
    }
    if preserve_nested_json {
        replace_nested_empty_objects_with_null(&mut body, true);
        return Ok(body);
    }

    // The common V1 ingestion shape is already an array of flat objects.  The
    // generic flattener clones every key and value, then `flatten` rebuilds
    // every object map even though neither operation can change this shape.
    // Partition validation is the only other work performed by `flatten`, so
    // it is safe to return the body unchanged when no partitions are present.
    if schema_version == SchemaVersion::V1
        && time_partition.is_none()
        && custom_partition.is_none()
        && matches!(log_source, LogSource::Json | LogSource::Custom(_))
        && is_flat_scalar_body(&body)
    {
        return Ok(body);
    }

    // Flatten the json body only if new schema and has less than 4 levels of nesting
    let mut nested_value = if schema_version == SchemaVersion::V1
        && !has_more_than_max_allowed_levels(&body, 1)
        && matches!(log_source, LogSource::Json | LogSource::Custom(_))
    {
        let flattened_json = generic_flattening(&body)?;
        convert_to_array(flattened_json)?
    } else {
        body
    };
    flatten::flatten(
        &mut nested_value,
        "_",
        time_partition,
        time_partition_limit,
        custom_partition,
        validation_required,
    )?;
    Ok(nested_value)
}

/// Arrow represents `{}` as `Struct([])`, but Parquet cannot encode a struct without children.
/// An empty object has no queryable value, so preserve its position as null while leaving event
/// root objects and every non-empty nested object unchanged.
fn replace_nested_empty_objects_with_null(value: &mut Value, event_root: bool) {
    match value {
        Value::Object(object) => {
            if !event_root && object.is_empty() {
                *value = Value::Null;
            } else {
                for value in object.values_mut() {
                    replace_nested_empty_objects_with_null(value, false);
                }
            }
        }
        Value::Array(values) => {
            for value in values {
                replace_nested_empty_objects_with_null(value, event_root);
            }
        }
        _ => {}
    }
}

/// Returns true when flattening cannot alter the event shape. Arrays nested
/// inside an event are deliberately excluded because V1 expands them to rows.
fn is_flat_scalar_body(value: &Value) -> bool {
    fn is_flat_object(value: &Value) -> bool {
        value.as_object().is_some_and(|object| {
            object
                .values()
                .all(|value| !value.is_object() && !value.is_array())
        })
    }

    match value {
        Value::Object(_) => is_flat_object(value),
        Value::Array(values) => values.iter().all(is_flat_object),
        _ => false,
    }
}

/// Checks if generic flattening should be applied based on schema version and log source
fn should_apply_generic_flattening(
    value: &Value,
    schema_version: SchemaVersion,
    log_source: &LogSource,
) -> bool {
    schema_version == SchemaVersion::V1
        && !has_more_than_max_allowed_levels(value, 1)
        && matches!(log_source, LogSource::Json | LogSource::Custom(_))
}

/// Applies generic flattening and handles the result for partitioned processing
pub fn apply_generic_flattening_for_partition(
    element: Value,
    time_partition: Option<&String>,
    time_partition_limit: Option<NonZeroU32>,
    custom_partition: Option<&String>,
) -> Result<Vec<Value>, anyhow::Error> {
    let flattened_json = generic_flattening(&element)?;

    if flattened_json.len() == 1 {
        // Single result - process normally
        let mut nested_value = flattened_json.into_iter().next().unwrap();
        flatten::flatten(
            &mut nested_value,
            "_",
            time_partition,
            time_partition_limit,
            custom_partition,
            true,
        )?;
        Ok(vec![nested_value])
    } else {
        // Multiple results - process each individually
        let mut result = Vec::new();
        for item in flattened_json {
            let mut processed_item = item;
            flatten::flatten(
                &mut processed_item,
                "_",
                time_partition,
                time_partition_limit,
                custom_partition,
                true,
            )?;
            result.push(processed_item);
        }
        Ok(result)
    }
}

/// Processes a single element for partitioned arrays
fn process_partitioned_element(
    element: Value,
    time_partition: Option<&String>,
    time_partition_limit: Option<NonZeroU32>,
    custom_partition: Option<&String>,
    schema_version: SchemaVersion,
    log_source: &LogSource,
    preserve_nested_json: bool,
) -> Result<Vec<Value>, anyhow::Error> {
    if preserve_nested_json {
        let preserved = flatten_json_body(
            element,
            time_partition,
            time_partition_limit,
            custom_partition,
            schema_version,
            true,
            log_source,
            true,
        )?;
        return Ok(vec![preserved]);
    }

    if should_apply_generic_flattening(&element, schema_version, log_source) {
        apply_generic_flattening_for_partition(
            element,
            time_partition,
            time_partition_limit,
            custom_partition,
        )
    } else {
        let mut nested_value = element;
        flatten::flatten(
            &mut nested_value,
            "_",
            time_partition,
            time_partition_limit,
            custom_partition,
            true,
        )?;
        Ok(vec![nested_value])
    }
}

/// Processes an array when partitioning is enabled
fn process_partitioned_array(
    arr: Vec<Value>,
    time_partition: Option<&String>,
    time_partition_limit: Option<NonZeroU32>,
    custom_partition: Option<&String>,
    schema_version: SchemaVersion,
    log_source: &LogSource,
    preserve_nested_json: bool,
) -> Result<Vec<Value>, anyhow::Error> {
    let mut result = Vec::new();

    for element in arr {
        let processed_elements = process_partitioned_element(
            element,
            time_partition,
            time_partition_limit,
            custom_partition,
            schema_version,
            log_source,
            preserve_nested_json,
        )?;
        result.extend(processed_elements);
    }

    Ok(result)
}

/// Processes non-array values when partitioning is enabled
fn process_partitioned_non_array(
    body: Value,
    time_partition: Option<&String>,
    time_partition_limit: Option<NonZeroU32>,
    custom_partition: Option<&String>,
    schema_version: SchemaVersion,
    log_source: &LogSource,
    preserve_nested_json: bool,
) -> Result<Vec<Value>, anyhow::Error> {
    // convert to an array for processing
    let arr = vec![body];
    let processed_elements = process_partitioned_array(
        arr,
        time_partition,
        time_partition_limit,
        custom_partition,
        schema_version,
        log_source,
        preserve_nested_json,
    )?;
    Ok(processed_elements)
}

/// Processes data when no partitioning is configured (original logic)
#[cfg_attr(feature = "hotpath", hotpath::measure)]
fn process_non_partitioned(
    body: Value,
    time_partition: Option<&String>,
    time_partition_limit: Option<NonZeroU32>,
    custom_partition: Option<&String>,
    schema_version: SchemaVersion,
    log_source: &LogSource,
    preserve_nested_json: bool,
) -> Result<Vec<Value>, anyhow::Error> {
    let data = flatten_json_body(
        body,
        time_partition,
        time_partition_limit,
        custom_partition,
        schema_version,
        true,
        log_source,
        preserve_nested_json,
    )?;

    // For non-partitioned processing, return the flattened data as a single item
    // If it's an array, it should be processed as one batch, not individual items
    Ok(vec![data])
}

#[cfg_attr(feature = "hotpath", hotpath::measure)]
pub fn convert_array_to_object(
    body: Value,
    time_partition: Option<&String>,
    time_partition_limit: Option<NonZeroU32>,
    custom_partition: Option<&String>,
    schema_version: SchemaVersion,
    log_source: &LogSource,
    preserve_nested_json: bool,
) -> Result<Vec<Value>, anyhow::Error> {
    let _span = info_span!("convert_array_to_object").entered();
    if time_partition.is_some() || custom_partition.is_some() {
        match body {
            Value::Array(arr) => process_partitioned_array(
                arr,
                time_partition,
                time_partition_limit,
                custom_partition,
                schema_version,
                log_source,
                preserve_nested_json,
            ),
            _ => process_partitioned_non_array(
                body,
                time_partition,
                time_partition_limit,
                custom_partition,
                schema_version,
                log_source,
                preserve_nested_json,
            ),
        }
    } else {
        process_non_partitioned(
            body,
            time_partition,
            time_partition_limit,
            custom_partition,
            schema_version,
            log_source,
            preserve_nested_json,
        )
    }
}

struct TrueFromStr;

impl Visitor<'_> for TrueFromStr {
    type Value = bool;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a string containing \"true\"")
    }

    fn visit_borrowed_str<E>(self, v: &'_ str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        self.visit_str(v)
    }

    fn visit_str<E>(self, s: &str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        match s {
            "true" => Ok(true),
            other => Err(E::custom(format!(
                r#"Expected value: "true", got: {other}"#
            ))),
        }
    }
}

/// Used to convert "true" to boolean true and everything else is failed.
/// This is necessary because the default deserializer for bool in serde is not
/// able to handle the value "true", which we have previously written to config.
pub fn deserialize_string_as_true<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    deserializer.deserialize_str(TrueFromStr)
}

/// Used to convert boolean true to "true" and everything else is skipped.
pub fn serialize_bool_as_true<S>(value: &bool, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    if *value {
        serializer.serialize_str("true")
    } else {
        // Skip serializing this field
        serializer.serialize_none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};
    use serde_json::json;

    #[test]
    fn detects_only_flat_scalar_event_bodies() {
        assert!(super::is_flat_scalar_body(&json!({
            "message": "ok",
            "status": 200,
            "cached": false,
            "optional": null
        })));
        assert!(super::is_flat_scalar_body(&json!([
            {"message": "one", "status": 200},
            {"message": "two", "status": 201}
        ])));
        assert!(super::is_flat_scalar_body(&json!([])));

        assert!(!super::is_flat_scalar_body(
            &json!({"nested": {"value": 1}})
        ));
        assert!(!super::is_flat_scalar_body(&json!({"values": [1, 2]})));
        assert!(!super::is_flat_scalar_body(&json!([{"value": 1}, 2])));
        assert!(!super::is_flat_scalar_body(&json!("not-an-event")));
    }
    #[derive(Serialize, Deserialize)]
    struct TestBool {
        #[serde(
            default,
            deserialize_with = "deserialize_string_as_true",
            serialize_with = "serialize_bool_as_true",
            skip_serializing_if = "std::ops::Not::not"
        )]
        value: bool,
        other_field: String,
    }

    #[test]
    fn deserialize_true() {
        let json = r#"{"value": "true", "other_field": "test"}"#;
        let test_bool: TestBool = serde_json::from_str(json).unwrap();
        assert!(test_bool.value);
    }

    #[test]
    fn deserialize_none_as_false() {
        let json = r#"{"other_field": "test"}"#;
        let test_bool: TestBool = serde_json::from_str(json).unwrap();
        assert!(!test_bool.value);
    }

    #[test]
    fn fail_to_deserialize_invalid_value_including_false_or_raw_bool() {
        let json = r#"{"value": "false", "other_field": "test"}"#;
        assert!(serde_json::from_str::<TestBool>(json).is_err());

        let json = r#"{"value": true, "other_field": "test"}"#;
        assert!(serde_json::from_str::<TestBool>(json).is_err());

        let json = r#"{"value": false, "other_field": "test"}"#;
        assert!(serde_json::from_str::<TestBool>(json).is_err());

        let json = r#"{"value": "invalid", "other_field": "test"}"#;
        assert!(serde_json::from_str::<TestBool>(json).is_err());

        let json = r#"{"value": 123}"#;
        assert!(serde_json::from_str::<TestBool>(json).is_err());

        let json = r#"{"value": null}"#;
        assert!(serde_json::from_str::<TestBool>(json).is_err());
    }

    #[test]
    fn serialize_true_value() {
        let test_bool = TestBool {
            value: true,
            other_field: "test".to_string(),
        };
        let json = serde_json::to_string(&test_bool).unwrap();
        assert_eq!(json, r#"{"value":"true","other_field":"test"}"#);
    }

    #[test]
    fn serialize_false_value_skips_field() {
        let test_bool = TestBool {
            value: false,
            other_field: "test".to_string(),
        };
        let json = serde_json::to_string(&test_bool).unwrap();
        assert_eq!(json, r#"{"other_field":"test"}"#);
    }

    #[test]
    fn roundtrip_true() {
        let original = TestBool {
            value: true,
            other_field: "test".to_string(),
        };
        let json = serde_json::to_string(&original).unwrap();
        let deserialized: TestBool = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.value, original.value);
        assert_eq!(deserialized.other_field, original.other_field);
    }

    #[test]
    fn roundtrip_false() {
        let original = TestBool {
            value: false,
            other_field: "test".to_string(),
        };
        let json = serde_json::to_string(&original).unwrap();
        let deserialized: TestBool = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.value, original.value);
        assert_eq!(deserialized.other_field, original.other_field);
    }

    #[test]
    fn non_object_arr_is_err() {
        let json = json!([1]);

        assert!(
            flatten_json_body(
                json,
                None,
                None,
                None,
                SchemaVersion::V0,
                false,
                &crate::event::format::LogSource::default(),
                false,
            )
            .is_err()
        )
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
                "c": [{"a": 1}]
            },
            {
                "a": 1,
                "b": "hello",
                "c": [{"a": 1, "b": 2}]
            },
        ]);
        let flattened_json = flatten_json_body(
            json,
            None,
            None,
            None,
            SchemaVersion::V0,
            false,
            &crate::event::format::LogSource::default(),
            false,
        )
        .unwrap();

        assert_eq!(
            json!([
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
            ]),
            flattened_json
        );
    }

    #[test]
    fn preserve_nested_json_keeps_objects_and_arrays_native() {
        let json = json!([{
            "repository": {
                "owner": {"login": "parseablehq"},
                "topics": ["security", "rust"]
            },
            "commits": [{"id": "abc"}, {"id": "def"}]
        }]);

        let preserved = flatten_json_body(
            json.clone(),
            None,
            None,
            None,
            SchemaVersion::V1,
            true,
            &crate::event::format::LogSource::Json,
            true,
        )
        .unwrap();

        assert_eq!(preserved, json);
    }

    #[test]
    fn preserve_nested_json_rejects_nested_custom_partition() {
        let error = flatten_json_body(
            json!([{
                "repository": {
                    "owner": {"login": "parseablehq"}
                }
            }]),
            None,
            None,
            Some(&"repository.owner.login".to_owned()),
            SchemaVersion::V1,
            true,
            &crate::event::format::LogSource::Json,
            true,
        )
        .unwrap_err();

        assert_eq!(
            error.to_string(),
            "Ingestion failed as field repository.owner.login is not part of the log"
        );
    }

    #[test]
    fn preserve_nested_json_rejects_nested_time_partition() {
        let error = flatten_json_body(
            json!([{
                "event": {
                    "timestamp": "2026-12-24T10:00:00Z"
                }
            }]),
            Some(&"event.timestamp".to_owned()),
            None,
            None,
            SchemaVersion::V1,
            true,
            &crate::event::format::LogSource::Json,
            true,
        )
        .unwrap_err();

        assert_eq!(
            error.to_string(),
            "Ingestion failed as field event.timestamp is not part of the log"
        );
    }

    #[test]
    fn preserve_nested_json_rejects_container_as_custom_partition() {
        let error = flatten_json_body(
            json!([{
                "repository": {
                    "name": "parseable"
                }
            }]),
            None,
            None,
            Some(&"repository".to_owned()),
            SchemaVersion::V1,
            true,
            &crate::event::format::LogSource::Json,
            true,
        )
        .unwrap_err();

        assert_eq!(
            error.to_string(),
            "Ingestion failed as field repository is an object"
        );
    }

    #[test]
    fn preserve_nested_json_represents_empty_nested_objects_as_null() {
        let preserved = flatten_json_body(
            json!([{
                "custom_properties": {},
                "items": [{}, {"name": "kept"}]
            }]),
            None,
            None,
            None,
            SchemaVersion::V1,
            true,
            &crate::event::format::LogSource::Json,
            true,
        )
        .unwrap();

        assert_eq!(
            preserved,
            json!([{
                "custom_properties": null,
                "items": [null, {"name": "kept"}]
            }])
        );
    }

    #[test]
    fn preserve_nested_json_keeps_otel_metric_arrays_native() {
        let json = json!([{
            "data_point_bucket_counts": [1, 2, 3],
            "data_point_explicit_bounds": [0.0, 5.0, 10.0],
            "exemplars": [{"exemplar_value": 4.2}],
            "data_point_quantile_values": [{"quantile": 0.99, "value": 12.5}]
        }]);

        let preserved = flatten_json_body(
            json.clone(),
            None,
            None,
            None,
            SchemaVersion::V1,
            true,
            &crate::event::format::LogSource::OtelMetrics,
            true,
        )
        .unwrap();

        assert_eq!(preserved, json);
    }

    #[test]
    fn test_convert_array_to_object_without_time_partition() {
        let json = json!([
            {
                "a": "b",
                "source_time": "2025-08-01T00:00:00.000Z"
            },
            {
                "a": "b",
                "source_time": "2025-08-01T00:01:00.000Z"
            }
        ]);

        let result = convert_array_to_object(
            json.clone(),
            None,
            None,
            None,
            SchemaVersion::V0,
            &crate::event::format::LogSource::default(),
            false,
        );

        assert!(result.is_ok());
        let objects = result.unwrap();

        // Should return 1 item containing the whole array as a single batch
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0], json);
    }
}

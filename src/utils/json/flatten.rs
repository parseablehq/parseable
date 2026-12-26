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
 */

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::Mutex;

use chrono::{DateTime, Duration, Utc};
use serde_json::map::Map;
use serde_json::value::Value;

use thiserror::Error;

use crate::parseable::PARSEABLE;

// Global variable to track the first timestamp encountered during validation
static REFERENCE_TIMESTAMP: Mutex<Option<DateTime<Utc>>> = Mutex::new(None);

#[derive(Error, Debug)]
pub enum JsonFlattenError {
    #[error("Cannot flatten this JSON")]
    CannotFlatten,
    #[error("Ingestion failed as field {0} is not part of the log")]
    FieldNotPartOfLog(String),
    #[error("Ingestion failed as field {0} is empty or 'null'")]
    FieldEmptyOrNull(String),
    #[error("Ingestion failed as field {0} is an object")]
    FieldIsObject(String),
    #[error("Ingestion failed as field {0} is an array")]
    FieldIsArray(String),
    #[error("Ingestion failed as field {0} contains a period in the value")]
    FieldContainsPeriod(String),
    #[error("Ingestion failed as field {0} contains an unsafe character in the value")]
    FieldContainsUnsafeCharacter(String),
    #[error("Ingestion failed as field {0} is not a string")]
    FieldNotString(String),
    #[error("Field {0} is not in the correct datetime format")]
    InvalidDatetimeFormat(String),
    #[error("Field {0} value '{2}' is more than {1} days old")]
    TimestampTooOld(String, i64, DateTime<Utc>),
    #[error(
        "Field {0} timestamp '{2}' is more than {1} hours older than reference timestamp '{3}'"
    )]
    TimestampTooOldRelative(String, i64, DateTime<Utc>, DateTime<Utc>),
    #[error("Expected object in array of objects")]
    ExpectedObjectInArray,
    #[error("Found non-object element while flattening array of objects")]
    NonObjectInArray,
}

// Recursively flattens JSON objects and arrays, e.g. with the separator `.`, starting from the TOP
// `{"key": "value", "nested_key": {"key":"value"}}` becomes `{"key": "value", "nested_key.key": "value"}`
#[cfg_attr(feature = "hotpath", hotpath::measure)]
pub fn flatten(
    nested_value: &mut Value,
    separator: &str,
    time_partition: Option<&String>,
    time_partition_limit: Option<NonZeroU32>,
    custom_partition: Option<&String>,
    validation_required: bool,
) -> Result<(), JsonFlattenError> {
    match nested_value {
        Value::Object(nested_dict) => {
            if validation_required {
                validate_time_partition(nested_dict, time_partition, time_partition_limit)?;
            }
            let original = std::mem::take(nested_dict);
            let mut map = Map::with_capacity(original.len());
            flatten_object(&mut map, None, original, separator)?;
            if validation_required {
                validate_custom_partition(&map, custom_partition)?;
            }
            *nested_dict = map;
        }
        Value::Array(arr) => {
            for nested_value in arr {
                // Recursively flatten each element, ONLY in the TOP array
                flatten(
                    nested_value,
                    separator,
                    time_partition,
                    time_partition_limit,
                    custom_partition,
                    validation_required,
                )?;
            }
        }
        _ => return Err(JsonFlattenError::CannotFlatten),
    }

    Ok(())
}

/// Validates partition fields without flattening nested objects or arrays.
pub fn validate_partitions(
    value: &Value,
    time_partition: Option<&String>,
    time_partition_limit: Option<NonZeroU32>,
    custom_partition: Option<&String>,
) -> Result<(), JsonFlattenError> {
    match value {
        Value::Object(object) => {
            validate_time_partition(object, time_partition, time_partition_limit)?;
            validate_custom_partition(object, custom_partition)?;
        }
        Value::Array(records) => {
            for record in records {
                validate_partitions(
                    record,
                    time_partition,
                    time_partition_limit,
                    custom_partition,
                )?;
            }
        }
        _ => return Err(JsonFlattenError::CannotFlatten),
    }

    Ok(())
}

// Validates the presence and content of custom partition fields, that it is
// not null, empty, an object , an array, or contain a `.` when serialized
pub fn validate_custom_partition(
    value: &Map<String, Value>,
    custom_partition: Option<&String>,
) -> Result<(), JsonFlattenError> {
    let Some(custom_partition) = custom_partition else {
        return Ok(());
    };
    let custom_partition_list = custom_partition.split(',').collect::<Vec<&str>>();

    for field in custom_partition_list {
        let trimmed_field = field.trim();
        let Some(field_value) = value.get(trimmed_field) else {
            return Err(JsonFlattenError::FieldNotPartOfLog(
                trimmed_field.to_owned(),
            ));
        };

        // The field should not be null, empty, an object, an array or contain a `.` in the value
        match field_value {
            Value::Null => {
                return Err(JsonFlattenError::FieldEmptyOrNull(trimmed_field.to_owned()));
            }
            Value::String(s) if s.is_empty() => {
                return Err(JsonFlattenError::FieldEmptyOrNull(trimmed_field.to_owned()));
            }
            Value::Object(_) => {
                return Err(JsonFlattenError::FieldIsObject(trimmed_field.to_owned()));
            }
            Value::Array(_) => {
                return Err(JsonFlattenError::FieldIsArray(trimmed_field.to_owned()));
            }
            Value::String(s) if s.contains('.') => {
                return Err(JsonFlattenError::FieldContainsPeriod(
                    trimmed_field.to_owned(),
                ));
            }
            Value::String(s)
                if s.contains('/') || s.contains('\\') || s.chars().any(char::is_control) =>
            {
                return Err(JsonFlattenError::FieldContainsUnsafeCharacter(
                    trimmed_field.to_owned(),
                ));
            }
            Value::Number(n) if n.is_f64() => {
                return Err(JsonFlattenError::FieldContainsPeriod(
                    trimmed_field.to_owned(),
                ));
            }
            _ => {}
        }
    }

    Ok(())
}

// Validates time partitioning constraints, checking if a timestamp is a string
// that can be parsed as datetime within the configured time limit
pub fn validate_time_partition(
    value: &Map<String, Value>,
    time_partition: Option<&String>,
    time_partition_limit: Option<NonZeroU32>,
) -> Result<(), JsonFlattenError> {
    let Some(partition_key) = time_partition else {
        return Ok(());
    };

    let limit_days = time_partition_limit.map_or(30, |days| days.get() as i64);

    let Some(timestamp_value) = value.get(partition_key) else {
        return Err(JsonFlattenError::FieldNotPartOfLog(
            partition_key.to_owned(),
        ));
    };

    let Value::String(timestamp_str) = timestamp_value else {
        return Err(JsonFlattenError::FieldNotString(partition_key.to_owned()));
    };
    let Ok(parsed_timestamp) = timestamp_str.parse::<DateTime<Utc>>() else {
        return Err(JsonFlattenError::InvalidDatetimeFormat(
            partition_key.to_owned(),
        ));
    };

    // Access the global reference timestamp and handle poisoning
    let mut reference_timestamp = REFERENCE_TIMESTAMP
        .lock()
        .unwrap_or_else(|p| p.into_inner());

    match *reference_timestamp {
        None => {
            // First timestamp encountered - validate against cutoff date
            let cutoff_ts = Utc::now() - Duration::days(limit_days);
            if parsed_timestamp >= cutoff_ts {
                // Set the reference timestamp
                *reference_timestamp = Some(parsed_timestamp);
                Ok(())
            } else {
                Err(JsonFlattenError::TimestampTooOld(
                    partition_key.to_owned(),
                    limit_days,
                    parsed_timestamp,
                ))
            }
        }
        Some(ref_timestamp) => {
            // Subsequent timestamps - validate they're not more than configured hours older than reference
            let max_age_hours = PARSEABLE.options.event_max_chunk_age as i64;
            let max_age_before_ref = ref_timestamp - Duration::hours(max_age_hours);
            if parsed_timestamp >= max_age_before_ref {
                Ok(())
            } else {
                Err(JsonFlattenError::TimestampTooOldRelative(
                    partition_key.to_owned(),
                    max_age_hours,
                    parsed_timestamp,
                    ref_timestamp,
                ))
            }
        }
    }
}

// Flattens a nested JSON Object/Map into another target Map
fn flatten_object(
    output_map: &mut Map<String, Value>,
    parent_key: Option<&str>,
    nested_map: Map<String, Value>,
    separator: &str,
) -> Result<(), JsonFlattenError> {
    for (key, mut value) in nested_map {
        let new_key = match parent_key {
            Some(parent) => format!("{parent}{separator}{key}"),
            None => key,
        };

        match &mut value {
            Value::Object(obj) => {
                let obj = std::mem::take(obj);
                flatten_object(output_map, Some(&new_key), obj, separator)?;
            }
            Value::Array(arr) if arr.iter().any(Value::is_object) => {
                flatten_array_objects(output_map, &new_key, arr, separator)?;
            }
            _ => {
                // the second key overwrites the first key.
                output_map.insert(new_key, value);
            }
        }
    }
    Ok(())
}

// Flattens a nested JSON Array into the parent Map
pub fn flatten_array_objects(
    output_map: &mut Map<String, Value>,
    parent_key: &str,
    arr: &mut [Value],
    separator: &str,
) -> Result<(), JsonFlattenError> {
    let mut columns: BTreeMap<String, Vec<Value>> = BTreeMap::new();

    for (index, value) in arr.iter_mut().enumerate() {
        match value {
            Value::Object(nested_object) => {
                let mut output_map = Map::new();
                let nested_object = std::mem::take(nested_object);
                flatten_object(&mut output_map, Some(parent_key), nested_object, separator)?;
                for (key, value) in output_map {
                    let column = columns
                        .entry(key)
                        .or_insert_with(|| vec![Value::Null; index]);
                    column.push(value);
                }
            }
            Value::Null => {
                for column in columns.values_mut() {
                    column.push(Value::Null);
                }
            }
            _ => return Err(JsonFlattenError::NonObjectInArray),
        }

        // Ensure all columns are extended with null values if they weren't updated in this iteration
        let max_len = index + 1;
        for column in columns.values_mut() {
            while column.len() < max_len {
                column.push(Value::Null);
            }
        }
    }

    // Update the main map with new keys and their corresponding arrays
    for (key, values) in columns {
        // the second key overwrites the first key.
        output_map.insert(key, Value::Array(values));
    }

    Ok(())
}

/// Recursively flattens a JSON value.
/// - If the value is an array, it flattens all elements of the array.
/// - If the value is an object, it flattens all nested objects and arrays.
/// - If the JSON value is heavily nested (with more than 4 levels of hierarchy), returns error
/// - Otherwise, it returns the value itself in a vector.
///
/// Examples:
/// 1. `{"a": 1}` ~> `[{"a": 1}]`
/// 2. `[{"a": 1}, {"b": 2}]` ~> `[{"a": 1}, {"b": 2}]`
/// 3. `[{"a": [{"b": 1}, {"c": 2}]}]` ~> `[{"a": {"b": 1)}}, {"a": {"c": 2)}}]`
/// 4. `{"a": [{"b": 1}, {"c": 2}], "d": {"e": 4}}` ~> `[{"a": {"b":1}, "d": {"e":4}}, {"a": {"c":2}, "d": {"e":4}}]`
/// 5. `{"a":{"b":{"c":{"d":{"e":["a","b"]}}}}}` ~> returns error - heavily nested, cannot flatten this JSON
pub fn generic_flattening(value: &Value) -> Result<Vec<Value>, JsonFlattenError> {
    generic_flattening_inner(value, false)
}

fn generic_flattening_inner(
    value: &Value,
    normalize_empty_array: bool,
) -> Result<Vec<Value>, JsonFlattenError> {
    match value {
        Value::Array(arr) if arr.is_empty() && normalize_empty_array => Ok(vec![Value::Null]),
        Value::Array(arr) => Ok(arr
            .iter()
            .flat_map(|flatten_item| {
                generic_flattening_inner(flatten_item, normalize_empty_array).unwrap_or_default()
            })
            .collect()),
        Value::Object(map) => {
            let results = map
                .iter()
                .fold(vec![Map::new()], |results, (key, val)| match val {
                    Value::Array(arr) => {
                        if arr.is_empty() {
                            // Generic flattening expands non-empty arrays into scalar rows.
                            // Keep empty arrays consistent with that representation: they
                            // contain no concrete value and must not create `List(Null)`
                            // schema fields.
                            results
                                .into_iter()
                                .map(|mut result| {
                                    result.insert(key.clone(), Value::Null);
                                    result
                                })
                                .collect()
                        } else {
                            arr.iter()
                                .flat_map(|flatten_item| {
                                    generic_flattening_inner(flatten_item, true).unwrap_or_default()
                                })
                                .flat_map(|flattened_item| {
                                    results.iter().map(move |result| {
                                        let mut new_obj = result.clone();
                                        new_obj.insert(key.clone(), flattened_item.clone());
                                        new_obj
                                    })
                                })
                                .collect()
                        }
                    }
                    Value::Object(_) => generic_flattening(val)
                        .unwrap_or_default()
                        .iter()
                        .flat_map(|nested_result| {
                            results.iter().map(move |result| {
                                let mut new_obj = result.clone();
                                new_obj.insert(key.clone(), nested_result.clone());
                                new_obj
                            })
                        })
                        .collect(),
                    _ => results
                        .into_iter()
                        .map(|mut result| {
                            result.insert(key.clone(), val.clone());
                            result
                        })
                        .collect(),
                });

            Ok(results.into_iter().map(Value::Object).collect())
        }
        _ => Ok(vec![value.clone()]),
    }
}

/// recursively checks the level of nesting for the serde Value
/// if Value has more than configured `P_MAX_FLATTEN_LEVEL` levels of hierarchy, returns true
/// example - if `P_MAX_FLATTEN_LEVEL` is 4, and the JSON is
/// 1. `{"a":{"b":{"c":{"d":{"e":["a","b"]}}}}}` ~> returns true
/// 2. `{"a": [{"b": 1}, {"c": 2}], "d": {"e": 4}}` ~> returns false
pub fn has_more_than_max_allowed_levels(value: &Value, current_level: usize) -> bool {
    if current_level > PARSEABLE.options.event_flatten_level {
        return true;
    }
    match value {
        Value::Array(arr) => arr
            .iter()
            .any(|item| has_more_than_max_allowed_levels(item, current_level)),
        Value::Object(map) => map
            .values()
            .any(|val| has_more_than_max_allowed_levels(val, current_level + 1)),
        _ => false,
    }
}

// Converts a Vector of values into a `Value::Array`, as long as all of them are objects
pub fn convert_to_array(flattened: Vec<Value>) -> Result<Value, JsonFlattenError> {
    if flattened.iter().any(|item| !item.is_object()) {
        return Err(JsonFlattenError::ExpectedObjectInArray);
    }

    Ok(Value::Array(flattened))
}

#[cfg(test)]
mod tests {
    use crate::utils::json::flatten::{flatten_array_objects, generic_flattening};

    use super::{JsonFlattenError, flatten, validate_custom_partition};
    use serde_json::{Map, Value, json};

    #[rstest::rstest]
    #[case::flatten_single_key_string(
        json!({"key": "value"}),
        "_",
        json!({"key": "value"})
    )]
    #[case::flatten_single_key_int(
        json!({"key": 1}),
        "_",
        json!({"key": 1})
    )]
    #[case::flatten_multiple_key_value(
        json!({"key1": 1, "key2": "value2"}),
        "_",
        json!({"key1": 1, "key2": "value2"})
    )]
    #[case::flatten_key_collision_overwrites_first_value(
        json!({"user_id": "first", "user": {"id": "second"}}),
        "_",
        json!({"user_id": "second"})
    )]
    #[case::flatten_nested_single_key_value(
        json!({"key": "value", "nested_key": {"key":"value"}}),
        ".",
        json!({"key": "value", "nested_key.key": "value"})
    )]
    #[case::nested_multiple_key_value(
        json!({"key": "value", "nested_key": {"key1":"value1", "key2": "value2"}}),
        ".",
        json!({"key": "value", "nested_key.key1": "value1", "nested_key.key2": "value2"})
    )]
    #[case::nested_key_value_with_array(
        json!({"key": "value", "nested_key": {"key1":[1,2,3]}}),
        ".",
        json!({"key": "value", "nested_key.key1": [1,2,3]})
    )]
    #[case::nested_obj_array(
        json!({"key": [{"a": "value0"}, {"a": "value1"}]}),
        ".",
        json!({"key.a": ["value0", "value1"]})
    )]
    #[case::nested_obj_array_nulls(
        json!({"key": [{"a": "value0"}, {"a": "value1", "b": "value1"}]}),
        ".",
        json!({"key.a": ["value0", "value1"], "key.b": [null, "value1"]})
    )]
    #[case::nested_obj_array_nulls_reversed(
        json!({"key": [{"a": "value0", "b": "value0"}, {"a": "value1"}]}),
        ".",
        json!({"key.a": ["value0", "value1"], "key.b": ["value0", null]})
    )]
    #[case::nested_obj_array_nested_obj(
        json!({"key": [{"a": {"p": 0}, "b": "value0"}, {"b": "value1"}]}),
        ".",
        json!({"key.a.p": [0, null], "key.b": ["value0", "value1"]})
    )]
    #[case::nested_obj_array_nested_obj_array(
        json!({"key": [{"a": [{"p": "value0", "q": "value0"}, {"p": "value1", "q": null}], "b": "value0"}, {"b": "value1"}]}),
        ".",
        json!({"key.a.p": [["value0", "value1"], null], "key.a.q": [["value0", null], null], "key.b": ["value0", "value1"]})
    )]
    fn flatten_object_cases(
        #[case] mut obj: Value,
        #[case] separator: &str,
        #[case] expected: Value,
    ) {
        flatten(&mut obj, separator, None, None, None, false).unwrap();
        assert_eq!(obj, expected);
    }

    #[test]
    fn flatten_mixed_object() {
        let mut obj = json!({"a": 42, "arr": ["1", {"key": "2"}, {"key": {"nested": "3"}}]});
        assert!(flatten(&mut obj, ".", None, None, None, false).is_err());
    }

    #[test]
    fn custom_partition_rejects_overwritten_flattened_value() {
        let mut value = json!({
            "user_id": "safe",
            "user": {"id": "../unsafe"}
        });
        let err = flatten(
            &mut value,
            "_",
            None,
            None,
            Some(&"user_id".to_owned()),
            true,
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Ingestion failed as field user_id contains a period in the value"
        );
    }

    #[test]
    fn custom_partition_rejects_slash_after_flattening() {
        let value = json!({"user_id": "unsafe//name"});
        let map = value.as_object().unwrap();
        let err = validate_custom_partition(map, Some(&"user_id".to_owned())).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Ingestion failed as field user_id contains an unsafe character in the value"
        );
    }

    #[test]
    fn custom_partition_rejects_overwritten_array_value() {
        let mut value = json!({
            "user_id": "safe",
            "user": [{"id": "unsafe"}]
        });
        let err = flatten(
            &mut value,
            "_",
            None,
            None,
            Some(&"user_id".to_owned()),
            true,
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Ingestion failed as field user_id is an array"
        );
    }

    #[rstest::rstest]
    #[case::flatten_array_nulls_at_start(
        json!([
            null,
            {"p": 2, "q": 2},
            {"q": 3},
        ]),
        json!({"key.p": [null, 2, null], "key.q": [null, 2, 3]})
    )]
    #[case::flatten_array_objects_nulls_at_end(
        json!([{"a": 1, "b": 1}, {"a": 2}, null]),
        json!({"key.a": [1, 2, null], "key.b": [1, null, null]})
    )]
    #[case::flatten_array_objects_nulls_in_middle(
        json!([{"a": 1, "b": 1}, null, {"a": 3, "c": 3}]),
        json!({"key.a": [1, null, 3], "key.b": [1, null, null], "key.c": [null, null, 3]})
    )]
    #[case::flatten_array_test(
        json!([
            {"p": 1, "q": 1},
            {"r": 2, "q": 2},
            {"p": 3, "r": 3}
        ]),
        json!({"key.p": [1, null, 3], "key.q": [1, 2, null], "key.r": [null, 2, 3]})
    )]
    #[case::flatten_array_nested_test(
        json!([
            {"p": 1, "q": [{"x": 1}, {"x": 2}]},
            {"r": 2, "q": [{"x": 1}]},
            {"p": 3, "r": 3}
        ]),
        json!({"key.p": [1, null, 3], "key.q.x": [[1, 2], [1], null], "key.r": [null, 2, 3]})
    )]
    fn flatten_array_objects_cases(#[case] mut value: Value, #[case] expected: Value) {
        let mut map = Map::new();
        flatten_array_objects(&mut map, "key", value.as_array_mut().unwrap(), ".").unwrap();
        assert_eq!(Value::Object(map), expected);
    }

    #[rstest::rstest]
    #[case::integer(json!(1))]
    #[case::boolean(json!(true))]
    #[case::string(json!("yes"))]
    #[case::negative_integer(json!(-1))]
    fn acceptable_value_custom_parition_test(#[case] value: Value) {
        let mut value = json!({"a": value});
        assert!(flatten(&mut value, "_", None, None, Some(&"a".to_owned()), true).is_ok());
    }

    #[rstest::rstest]
    #[case::null(json!(null), JsonFlattenError::FieldEmptyOrNull("a".into()))]
    #[case::empty_string(json!(""), JsonFlattenError::FieldEmptyOrNull("a".into()))]
    #[case::object(json!({"b": 1}), JsonFlattenError::FieldNotPartOfLog("a".into()))]
    #[case::array(json!(["b", "c"]), JsonFlattenError::FieldIsArray("a".into()))]
    #[case::period(json!("b.c"), JsonFlattenError::FieldContainsPeriod("a".into()))]
    #[case::float(json!(1.0), JsonFlattenError::FieldContainsPeriod("a".into()))]
    fn unacceptable_value_custom_partition_test(
        #[case] value: Value,
        #[case] expected: JsonFlattenError,
    ) {
        let mut value = json!({"a": value});
        let error = flatten(&mut value, "_", None, None, Some(&"a".to_owned()), true).unwrap_err();
        assert_eq!(error.to_string(), expected.to_string());
    }

    #[test]
    fn flatten_json() {
        let value = json!({"a":{"b":{"e":["a","b"]}}});
        let expected = vec![json!({"a":{"b":{"e":"a"}}}), json!({"a":{"b":{"e":"b"}}})];
        assert_eq!(generic_flattening(&value).unwrap(), expected);
    }

    #[test]
    fn generic_flattening_treats_empty_array_as_unknown_value() {
        let value = json!({"a":{"b":{"e":[]}}});
        let expected = vec![json!({"a":{"b":{"e":null}}})];

        assert_eq!(generic_flattening(&value).unwrap(), expected);
    }

    #[test]
    fn generic_flattening_treats_empty_nested_array_item_as_unknown_value() {
        let value = json!({"a": [[]]});
        let expected = vec![json!({"a": null})];

        let flattened = generic_flattening(&value).unwrap();
        assert!(flattened.iter().all(Value::is_object));
        assert_eq!(flattened, expected);
    }

    #[test]
    fn generic_flattening_preserves_empty_top_level_array() {
        let value = json!([]);

        assert_eq!(generic_flattening(&value).unwrap(), Vec::<Value>::new());
    }
}

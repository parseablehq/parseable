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

use chrono::DateTime;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, KeyValue, KeyValueList, any_value::Value as OtelValue,
};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

/// Deserializes an OTLP/JSON payload, falling back on serde missing-field errors
/// to fill proto3 default fields omitted by OTLP/JSON exporters (such as empty
/// `schemaUrl` strings on Resource*/Scope* envelopes, and additionally empty
/// `values` arrays in `ArrayValue`/`KeyValueList` when `normalise_on_failure` is enabled).
pub fn deserialize_otel_json<T>(
    mut json: Value,
    normalise_on_failure: bool,
) -> Result<T, serde_json::Error>
where
    T: DeserializeOwned,
{
    normalise_missing_otel_schema_urls(&mut json);

    if !normalise_on_failure {
        return serde_json::from_value(json);
    }

    match T::deserialize(&json) {
        Ok(value) => Ok(value),
        Err(original_error) => {
            if !normalise_missing_otel_collection_values(&mut json) {
                return Err(original_error);
            }

            serde_json::from_value(json)
        }
    }
}

fn normalise_missing_otel_schema_urls(value: &mut Value) -> bool {
    let Value::Object(root) = value else {
        return false;
    };

    let mut changed = false;
    for (resources_key, scopes_key) in [
        ("resourceLogs", "scopeLogs"),
        ("resourceMetrics", "scopeMetrics"),
        ("resourceSpans", "scopeSpans"),
    ] {
        let Some(Value::Array(resources)) = root.get_mut(resources_key) else {
            continue;
        };
        for resource_entry in resources {
            let Value::Object(res_obj) = resource_entry else {
                continue;
            };
            if !res_obj.contains_key("schemaUrl") && !res_obj.contains_key("schema_url") {
                res_obj.insert("schemaUrl".to_string(), Value::String(String::default()));
                changed = true;
            }
            if let Some(Value::Object(resource)) = res_obj.get_mut("resource")
                && let Some(Value::Array(entity_refs)) = resource.get_mut("entityRefs")
            {
                for entity_ref in entity_refs {
                    if let Value::Object(entity_obj) = entity_ref
                        && !entity_obj.contains_key("schemaUrl")
                        && !entity_obj.contains_key("schema_url")
                    {
                        entity_obj
                            .insert("schemaUrl".to_string(), Value::String(String::default()));
                        changed = true;
                    }
                }
            }
            if let Some(Value::Array(scopes)) = res_obj.get_mut(scopes_key) {
                for scope_entry in scopes {
                    if let Value::Object(scope_obj) = scope_entry
                        && !scope_obj.contains_key("schemaUrl")
                        && !scope_obj.contains_key("schema_url")
                    {
                        scope_obj.insert("schemaUrl".to_string(), Value::String(String::default()));
                        changed = true;
                    }
                }
            }
        }
    }

    changed
}

fn normalise_missing_otel_collection_values(value: &mut Value) -> bool {
    match value {
        Value::Object(map) => {
            let mut changed = false;

            for collection_key in ["arrayValue", "kvlistValue"] {
                if let Some(Value::Object(collection)) = map.get_mut(collection_key)
                    && !collection.contains_key("values")
                {
                    collection.insert("values".to_string(), Value::Array(Vec::new()));
                    changed = true;
                }
            }

            for child in map.values_mut() {
                changed |= normalise_missing_otel_collection_values(child);
            }

            changed
        }
        Value::Array(values) => {
            let mut changed = false;
            for child in values {
                changed |= normalise_missing_otel_collection_values(child);
            }
            changed
        }
        _ => false,
    }
}

// Value can be one of types - String, Bool, Int, Double, ArrayValue, AnyValue, KeyValueList, Byte
pub fn collect_json_from_value(key: &str, value: OtelValue) -> Map<String, Value> {
    let mut value_json: Map<String, Value> = Map::new();
    insert_json_from_value(&mut value_json, key, value, false);
    value_json
}

fn insert_json_from_value(
    map: &mut Map<String, Value>,
    key: &str,
    value: OtelValue,
    preserve_nested_json: bool,
) {
    match value {
        OtelValue::StringValue(str_val) => {
            map.insert(key.to_string(), Value::String(str_val));
        }
        OtelValue::BoolValue(bool_val) => {
            map.insert(key.to_string(), Value::Bool(bool_val));
        }
        OtelValue::IntValue(int_val) => {
            map.insert(key.to_string(), Value::String(int_val.to_string()));
        }
        OtelValue::DoubleValue(double_val) => {
            if let Some(number) = serde_json::Number::from_f64(double_val) {
                map.insert(key.to_string(), Value::Number(number));
            }
        }
        OtelValue::ArrayValue(array_val) => {
            let json_array_value = collect_json_from_array_value(&array_val, preserve_nested_json);
            if preserve_nested_json {
                map.insert(key.to_string(), json_array_value);
                return;
            }
            let json_array_string = match serde_json::to_string(&json_array_value) {
                Ok(s) => s,
                Err(e) => {
                    tracing::warn!("failed to serialise array value: {e}");
                    String::default()
                }
            };
            // Insert the array into the result map
            map.insert(key.to_string(), Value::String(json_array_string));
        }
        OtelValue::KvlistValue(kv_list_val) => {
            let kv_object = collect_json_from_key_value_list(kv_list_val, preserve_nested_json);
            if preserve_nested_json {
                map.insert(key.to_string(), Value::Object(kv_object));
            } else {
                map.extend(kv_object);
            }
        }
        OtelValue::BytesValue(bytes_val) => {
            map.insert(
                key.to_string(),
                Value::String(String::from_utf8_lossy(&bytes_val).to_string()),
            );
        }
        OtelValue::StringValueStrindex(str_index) => {
            tracing::warn!(
                "StringValueStrindex is not supported in key-value lists, index: {str_index}"
            );
        }
    }
}

/// Recursively converts an ArrayValue into a JSON Value
/// This handles nested array values and key-value lists by recursively
/// converting them to JSON
fn collect_json_from_array_value(array_value: &ArrayValue, preserve_nested_json: bool) -> Value {
    let mut json_array = Vec::with_capacity(array_value.values.len());
    for value in &array_value.values {
        if let Some(val) = &value.value {
            match val {
                OtelValue::StringValue(s) => json_array.push(Value::String(s.clone())),
                OtelValue::BoolValue(b) => json_array.push(Value::Bool(*b)),
                OtelValue::IntValue(i) => {
                    json_array.push(Value::Number(serde_json::Number::from(*i)))
                }
                OtelValue::DoubleValue(d) => {
                    if let Some(n) = serde_json::Number::from_f64(*d) {
                        json_array.push(Value::Number(n));
                    }
                }
                OtelValue::BytesValue(b) => {
                    json_array.push(Value::String(String::from_utf8_lossy(b).to_string()));
                }
                OtelValue::ArrayValue(arr) => {
                    // Recursively collect JSON from nested array values
                    let nested_json = collect_json_from_array_value(arr, preserve_nested_json);
                    json_array.push(nested_json);
                }
                OtelValue::KvlistValue(kv_list) => {
                    // Recursively collect JSON from nested key-value lists
                    let nested_json =
                        collect_json_from_key_value_list(kv_list.clone(), preserve_nested_json);
                    json_array.push(Value::Object(nested_json));
                }
                OtelValue::StringValueStrindex(str_index) => {
                    tracing::warn!(
                        "StringValueStrindex is not supported in array values, index: {str_index}"
                    );
                }
            }
        }
    }
    Value::Array(json_array)
}

/// Recursively converts an OpenTelemetry KeyValueList into a JSON Map
/// The function iterates through the key-value pairs in the list
/// and collects their JSON representations into a single Map
fn collect_json_from_key_value_list(
    key_value_list: KeyValueList,
    preserve_nested_json: bool,
) -> Map<String, Value> {
    let mut kv_list_json: Map<String, Value> = Map::with_capacity(key_value_list.values.len());
    for key_value in key_value_list.values {
        if let Some(val) = key_value.value {
            if let Some(val) = val.value {
                insert_json_from_value(
                    &mut kv_list_json,
                    &key_value.key,
                    val,
                    preserve_nested_json,
                );
            } else {
                tracing::warn!("Key '{}' has no value in key-value list", key_value.key);
            }
        }
    }
    kv_list_json
}

pub fn collect_json_from_anyvalue(key: &str, value: AnyValue) -> Map<String, Value> {
    collect_json_from_value(key, value.value.unwrap())
}

// traverse through Value by calling function ollect_json_from_any_value
pub fn collect_json_from_values(
    values: &Option<AnyValue>,
    key: &str,
    preserve_nested_json: bool,
) -> Map<String, Value> {
    let mut value_json: Map<String, Value> = Map::with_capacity(1);

    for value in values.iter() {
        if let Some(value) = value.value.clone() {
            insert_json_from_value(&mut value_json, key, value, preserve_nested_json);
        }
    }

    value_json
}

pub fn value_to_string(value: serde_json::Value) -> String {
    match value {
        e @ Value::Number(_) | e @ Value::Bool(_) => e.to_string(),
        Value::String(s) => s,
        _ => "".to_string(),
    }
}

pub fn flatten_attributes(
    attributes: &[KeyValue],
    preserve_nested_json: bool,
) -> Map<String, Value> {
    let mut attributes_json = Map::with_capacity(attributes.len());
    insert_attributes(&mut attributes_json, attributes, preserve_nested_json);
    attributes_json
}

pub fn insert_if_some<T: ToString>(map: &mut Map<String, Value>, key: &str, option: &Option<T>) {
    if let Some(value) = option {
        map.insert(key.to_string(), Value::String(value.to_string()));
    }
}

pub fn insert_number_if_some(map: &mut Map<String, Value>, key: &str, option: &Option<f64>) {
    if let Some(value) = option
        && let Some(number) = serde_json::Number::from_f64(*value)
    {
        map.insert(key.to_string(), Value::Number(number));
    }
}

pub fn insert_bool_if_some(map: &mut Map<String, Value>, key: &str, option: &Option<bool>) {
    if let Some(value) = option {
        map.insert(key.to_string(), Value::Bool(*value));
    }
}

pub fn insert_attributes(
    map: &mut Map<String, Value>,
    attributes: &[KeyValue],
    preserve_nested_json: bool,
) {
    for attribute in attributes {
        if let Some(value) = &attribute.value
            && let Some(value) = value.value.clone()
        {
            insert_json_from_value(map, &attribute.key, value, preserve_nested_json);
        }
    }
}

pub fn convert_epoch_nano_to_timestamp(epoch_ns: i64) -> String {
    if epoch_ns == 0 {
        return chrono::Utc::now()
            .format("%Y-%m-%dT%H:%M:%S%.9fZ")
            .to_string();
    }
    let dt = DateTime::from_timestamp_nanos(epoch_ns).naive_utc();
    dt.format("%Y-%m-%dT%H:%M:%S%.9fZ").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::{
        logs::v1::LogsData, metrics::v1::MetricsData, trace::v1::TracesData,
    };

    #[test]
    fn zero_epoch_uses_current_utc_time() {
        let before = chrono::Utc::now();
        let timestamp = convert_epoch_nano_to_timestamp(0);
        let after = chrono::Utc::now();
        let parsed = chrono::DateTime::parse_from_rfc3339(&timestamp)
            .expect("generated timestamp must be RFC 3339")
            .with_timezone(&chrono::Utc);

        assert!(parsed >= before);
        assert!(parsed <= after);
    }

    #[test]
    fn nonzero_epoch_is_preserved() {
        assert_eq!(
            convert_epoch_nano_to_timestamp(1_000_000_000),
            "1970-01-01T00:00:01.000000000Z"
        );
    }

    #[test]
    fn nested_otel_array_value_remains_an_array_when_enabled() {
        let value: AnyValue = serde_json::from_value(serde_json::json!({
            "arrayValue": {
                "values": [
                    {"stringValue": "one"},
                    {"stringValue": "two"}
                ]
            }
        }))
        .unwrap();

        let preserved = collect_json_from_values(&Some(value.clone()), "tags", true);
        let legacy = collect_json_from_values(&Some(value), "tags", false);

        assert_eq!(preserved["tags"], serde_json::json!(["one", "two"]));
        assert_eq!(legacy["tags"], serde_json::json!(r#"["one","two"]"#));
    }

    #[test]
    fn nested_otel_kvlist_value_keeps_its_attribute_key_when_enabled() {
        let value: AnyValue = serde_json::from_value(serde_json::json!({
            "kvlistValue": {
                "values": [
                    {"key": "method", "value": {"stringValue": "GET"}},
                    {
                        "key": "headers",
                        "value": {
                            "kvlistValue": {
                                "values": [{
                                    "key": "content_type",
                                    "value": {"stringValue": "application/json"}
                                }]
                            }
                        }
                    }
                ]
            }
        }))
        .unwrap();

        let preserved = collect_json_from_values(&Some(value.clone()), "request", true);
        let legacy = collect_json_from_values(&Some(value), "request", false);

        assert_eq!(
            preserved["request"],
            serde_json::json!({
                "method": "GET",
                "headers": {"content_type": "application/json"}
            })
        );
        assert_eq!(legacy["method"], serde_json::json!("GET"));
        assert_eq!(
            legacy["content_type"],
            serde_json::json!("application/json")
        );
        assert!(!legacy.contains_key("request"));
    }

    fn logs_with_omitted_empty_collection_values() -> Value {
        serde_json::json!({
            "resourceLogs": [{
                "scopeLogs": [{
                    "logRecords": [{
                        "attributes": [
                            {
                                "key": "input",
                                "value": { "kvlistValue": {} }
                            },
                            {
                                "key": "tags",
                                "value": { "arrayValue": {} }
                            }
                        ]
                    }]
                }]
            }]
        })
    }

    #[test]
    fn otel_payload_normalisation_is_disabled_by_default() {
        let error =
            deserialize_otel_json::<LogsData>(logs_with_omitted_empty_collection_values(), false)
                .unwrap_err();

        assert!(error.to_string().contains("missing field"));
        assert!(error.to_string().contains("values"));
    }

    #[test]
    fn otel_payload_normalisation_retries_failed_deserialization() {
        let logs =
            deserialize_otel_json::<LogsData>(logs_with_omitted_empty_collection_values(), true)
                .unwrap();

        let attributes = &logs.resource_logs[0].scope_logs[0].log_records[0].attributes;
        assert!(matches!(
            attributes[0]
                .value
                .as_ref()
                .and_then(|value| value.value.as_ref()),
            Some(OtelValue::KvlistValue(KeyValueList { values })) if values.is_empty()
        ));
        assert!(matches!(
            attributes[1]
                .value
                .as_ref()
                .and_then(|value| value.value.as_ref()),
            Some(OtelValue::ArrayValue(ArrayValue { values })) if values.is_empty()
        ));
    }

    #[test]
    fn otel_json_accepts_omitted_schema_url_across_signals_by_default() {
        let metrics_json = serde_json::json!({
            "resourceMetrics": [{
                "resource": {
                    "attributes": [],
                    "entityRefs": [{
                        "type": "service",
                        "idKeys": [],
                        "descriptionKeys": []
                    }]
                },
                "scopeMetrics": [{
                    "metrics": []
                }]
            }]
        });
        let metrics = deserialize_otel_json::<MetricsData>(metrics_json, false).expect(
            "metrics without schemaUrl must deserialize even when normalise_on_failure is false",
        );
        assert_eq!(metrics.resource_metrics[0].schema_url, "");
        assert_eq!(metrics.resource_metrics[0].scope_metrics[0].schema_url, "");
        assert_eq!(
            metrics.resource_metrics[0]
                .resource
                .as_ref()
                .unwrap()
                .entity_refs[0]
                .schema_url,
            ""
        );

        let traces_json = serde_json::json!({
            "resourceSpans": [{
                "scopeSpans": [{
                    "spans": []
                }]
            }]
        });
        let traces = deserialize_otel_json::<TracesData>(traces_json, false)
            .expect("traces without schemaUrl must deserialize");
        assert_eq!(traces.resource_spans[0].schema_url, "");
        assert_eq!(traces.resource_spans[0].scope_spans[0].schema_url, "");

        let logs_json = serde_json::json!({
            "resourceLogs": [{
                "scopeLogs": [{
                    "logRecords": []
                }]
            }]
        });
        let logs = deserialize_otel_json::<LogsData>(logs_json, false)
            .expect("logs without schemaUrl must deserialize");
        assert_eq!(logs.resource_logs[0].schema_url, "");
        assert_eq!(logs.resource_logs[0].scope_logs[0].schema_url, "");
    }
}

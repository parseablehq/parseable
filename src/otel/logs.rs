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
use super::otel_utils::collect_json_from_values;
use super::otel_utils::convert_epoch_nano_to_timestamp;
use super::otel_utils::insert_attributes;
use crate::metrics::increment_logs_collected_by_date;
use crate::utils::json::flatten::generic_flattening;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::logs::v1::LogsData;
use opentelemetry_proto::tonic::logs::v1::ScopeLogs;
use opentelemetry_proto::tonic::logs::v1::SeverityNumber;
use serde_json::Map;
use serde_json::Value;

pub const OTEL_LOG_KNOWN_FIELD_LIST: [&str; 17] = [
    "scope_name",
    "scope_version",
    "scope_log_schema_url",
    "scope_dropped_attributes_count",
    "resource_dropped_attributes_count",
    "schema_url",
    "time_unix_nano",
    "observed_time_unix_nano",
    "severity_number",
    "severity_text",
    "body",
    "flags",
    "log_record_dropped_attributes_count",
    "span_id",
    "trace_id",
    "event_name",
    "p_log_category",
];
/// Derive whichever OTel severity field is absent from the other.
fn normalize_severity(severity_number: i32, severity_text: &str) -> (i32, String) {
    let severity_text_is_unspecified =
        severity_text.trim().is_empty() || severity_text.trim().eq_ignore_ascii_case("UNSPECIFIED");
    let severity_number = if severity_number == 0 {
        severity_number_from_text(severity_text).unwrap_or(severity_number)
    } else {
        severity_number
    };

    let severity_text = if severity_text_is_unspecified {
        SeverityNumber::try_from(severity_number)
            .ok()
            .map(|severity| {
                let name = severity.as_str_name();
                name.strip_prefix("SEVERITY_NUMBER_")
                    .unwrap_or(name)
                    .to_string()
            })
            .unwrap_or_else(|| "UNSPECIFIED".to_string())
    } else {
        severity_text.to_string()
    };

    (severity_number, severity_text)
}

/// Convert standard OTel severity names (and the common WARNING alias) to their
/// lowest severity number in the corresponding range.
fn severity_number_from_text(severity_text: &str) -> Option<i32> {
    let severity_text = severity_text.trim().to_ascii_uppercase();
    let severity_text = severity_text
        .strip_prefix("SEVERITY_NUMBER_")
        .unwrap_or(&severity_text);

    match severity_text {
        "TRACE" => Some(1),
        "TRACE2" => Some(2),
        "TRACE3" => Some(3),
        "TRACE4" => Some(4),
        "DEBUG" => Some(5),
        "DEBUG2" => Some(6),
        "DEBUG3" => Some(7),
        "DEBUG4" => Some(8),
        "INFO" => Some(9),
        "INFO2" => Some(10),
        "INFO3" => Some(11),
        "INFO4" => Some(12),
        "WARN" | "WARNING" => Some(13),
        "WARN2" => Some(14),
        "WARN3" => Some(15),
        "WARN4" => Some(16),
        "ERROR" => Some(17),
        "ERROR2" => Some(18),
        "ERROR3" => Some(19),
        "ERROR4" => Some(20),
        "FATAL" => Some(21),
        "FATAL2" => Some(22),
        "FATAL3" => Some(23),
        "FATAL4" => Some(24),
        _ => None,
    }
}

/// Add the normalized severity fields to the flattened JSON.
fn flatten_severity(severity_number: i32, severity_text: &str) -> Map<String, Value> {
    Map::from_iter([
        ("severity_number".into(), severity_number.into()),
        ("severity_text".into(), severity_text.to_string().into()),
    ])
}

/// Maps OTel severity_number (0–24) to a log category.
/// See https://opentelemetry.io/docs/specs/otel/logs/data-model/#severity-fields
fn category_from_severity(severity_number: i32) -> Option<&'static str> {
    match severity_number {
        1..=4 => Some("TRACE"),
        5..=8 => Some("DEBUG"),
        9..=12 => Some("INFO"),
        13..=16 => Some("WARN"),
        17..=20 => Some("ERROR"),
        21..=24 => Some("FATAL"),
        _ => None, // 0 (Unspecified) or out of range
    }
}

/// Fallback: case-insensitive partial match on the body string.
/// Categories are ordered from most severe to least severe so the highest severity are checked first.
const LOG_CATEGORIES: &[(&str, &str)] = &[
    ("critical", "FATAL"),
    ("fatal", "FATAL"),
    ("error", "ERROR"),
    ("warning", "WARN"),
    ("warn", "WARN"),
    ("info", "INFO"),
    ("debug", "DEBUG"),
    ("trace", "TRACE"),
    ("verbose", "TRACE"),
];

fn contains_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    haystack
        .as_bytes()
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle.as_bytes()))
}

fn category_from_body(body_str: &str) -> &'static str {
    LOG_CATEGORIES
        .iter()
        .find(|(pattern, _)| contains_ignore_ascii_case(body_str, pattern))
        .map_or("UNSPECIFIED", |(_, label)| *label)
}

/// this function flattens the `LogRecord` object
/// and returns a `Map` of the flattened json
/// this function is called recursively for each log record object in the otel logs
pub fn flatten_log_record(
    log_record: &LogRecord,
    preserve_nested_json: bool,
) -> Map<String, Value> {
    let mut log_record_json = Map::from_iter([
        (
            "time_unix_nano".into(),
            convert_epoch_nano_to_timestamp(log_record.time_unix_nano as i64).into(),
        ),
        (
            "observed_time_unix_nano".into(),
            convert_epoch_nano_to_timestamp(log_record.observed_time_unix_nano as i64).into(),
        ),
    ]);

    let (severity_number, severity_text) =
        normalize_severity(log_record.severity_number, &log_record.severity_text);
    log_record_json.extend(flatten_severity(severity_number, &severity_text));

    // Primary: derive category from the normalized severity_number
    let mut log_category = category_from_severity(severity_number);

    if log_record.body.is_some() {
        let body = &log_record.body;
        let body_json = collect_json_from_values(body, "body", preserve_nested_json);
        for (key, value) in &body_json {
            // Always insert the original body field as is
            log_record_json.insert(key.clone(), value.clone());

            // If value is a string that can be parsed as JSON object, extract its fields
            if let Value::String(s) = value
                && let Ok(parsed) = serde_json::from_str::<Value>(s)
                && parsed.is_object()
                && let Ok(flattened_values) = generic_flattening(&parsed)
            {
                for flattened_value in flattened_values {
                    if let Value::Object(flattened_obj) = flattened_value {
                        for (inner_key, inner_value) in flattened_obj {
                            let prefixed_key = format!("{key}_{inner_key}");
                            log_record_json.insert(prefixed_key, inner_value);
                        }
                    }
                }
            }
        }

        // Fallback: scan body only when severity_number is unset
        if log_category.is_none() {
            let body_str: String = body_json
                .values()
                .map(|v| match v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                })
                .collect::<Vec<_>>()
                .join(" ");
            log_category = Some(category_from_body(&body_str));
        }
    }

    insert_attributes(
        &mut log_record_json,
        &log_record.attributes,
        preserve_nested_json,
    );

    // Insert after attributes so a client-sent "p_log_category" cannot override
    log_record_json.extend([
        (
            "p_log_category".into(),
            log_category.unwrap_or("UNSPECIFIED").to_string().into(),
        ),
        (
            "log_record_dropped_attributes_count".into(),
            log_record.dropped_attributes_count.into(),
        ),
        ("flags".into(), (log_record.flags).into()),
        ("span_id".into(), hex::encode(&log_record.span_id).into()),
        ("trace_id".into(), hex::encode(&log_record.trace_id).into()),
    ]);

    log_record_json
}

/// this function flattens the `ScopeLogs` object
/// and returns a `Vec` of `Map` of the flattened json
fn flatten_scope_log(
    scope_log: &ScopeLogs,
    tenant_id: &str,
    preserve_nested_json: bool,
) -> Vec<Map<String, Value>> {
    let mut vec_scope_log_json = Vec::new();
    let mut scope_log_json = Map::new();
    if let Some(scope) = &scope_log.scope {
        scope_log_json.insert("scope_name".to_string(), Value::String(scope.name.clone()));
        scope_log_json.insert(
            "scope_version".to_string(),
            Value::String(scope.version.clone()),
        );
        insert_attributes(&mut scope_log_json, &scope.attributes, preserve_nested_json);
        scope_log_json.insert(
            "scope_dropped_attributes_count".to_string(),
            Value::Number(scope.dropped_attributes_count.into()),
        );
    }
    scope_log_json.insert(
        "scope_log_schema_url".to_string(),
        Value::String(scope_log.schema_url.clone()),
    );

    for log_record in &scope_log.log_records {
        let log_record_json = flatten_log_record(log_record, preserve_nested_json);
        let mut combined_json = scope_log_json.clone();
        combined_json.extend(log_record_json);
        vec_scope_log_json.push(combined_json);
    }

    let date = chrono::Utc::now().date_naive().to_string();
    increment_logs_collected_by_date(scope_log.log_records.len() as u64, &date, tenant_id);

    vec_scope_log_json
}

/// Common function to process resource logs and merge resource-level fields
fn process_resource_logs<T>(
    resource_logs: &[T],
    get_resource: fn(&T) -> Option<&opentelemetry_proto::tonic::resource::v1::Resource>,
    get_scope_logs: fn(&T) -> &[ScopeLogs],
    get_schema_url: fn(&T) -> &str,
    tenant_id: &str,
    preserve_nested_json: bool,
) -> Vec<Value>
where
    T: std::fmt::Debug,
{
    let mut vec_otel_json = Vec::new();

    for resource_log in resource_logs {
        let mut resource_log_json = Map::new();

        // Process resource attributes if present
        if let Some(resource) = get_resource(resource_log) {
            insert_attributes(
                &mut resource_log_json,
                &resource.attributes,
                preserve_nested_json,
            );
            resource_log_json.insert(
                "resource_dropped_attributes_count".to_string(),
                Value::Number(resource.dropped_attributes_count.into()),
            );
        }

        let mut vec_resource_logs_json = Vec::new();
        let scope_logs = get_scope_logs(resource_log);

        for scope_log in scope_logs {
            vec_resource_logs_json.extend(flatten_scope_log(
                scope_log,
                tenant_id,
                preserve_nested_json,
            ));
        }

        resource_log_json.insert(
            "schema_url".to_string(),
            Value::String(get_schema_url(resource_log).to_string()),
        );

        for resource_logs_json in &mut vec_resource_logs_json {
            resource_logs_json.extend(resource_log_json.clone());
            vec_otel_json.push(Value::Object(resource_logs_json.clone()));
        }
    }

    vec_otel_json
}

pub fn flatten_otel_protobuf(
    message: &ExportLogsServiceRequest,
    tenant_id: &str,
    preserve_nested_json: bool,
) -> Vec<Value> {
    process_resource_logs(
        &message.resource_logs,
        |record| record.resource.as_ref(),
        |record| &record.scope_logs,
        |record| &record.schema_url,
        tenant_id,
        preserve_nested_json,
    )
}

/// this function performs the custom flattening of the otel logs
/// and returns a `Vec` of `Value::Object` of the flattened json
pub fn flatten_otel_logs(
    message: &LogsData,
    tenant_id: &str,
    preserve_nested_json: bool,
) -> Vec<Value> {
    process_resource_logs(
        &message.resource_logs,
        |record| record.resource.as_ref(),
        |record| &record.scope_logs,
        |record| &record.schema_url,
        tenant_id,
        preserve_nested_json,
    )
}

#[cfg(test)]
mod tests {
    use super::{flatten_otel_logs, normalize_severity};
    use crate::parseable::DEFAULT_TENANT;
    use opentelemetry_proto::tonic::logs::v1::LogsData;

    #[test]
    fn derives_severity_text_from_number_when_missing() {
        assert_eq!(normalize_severity(17, ""), (17, "ERROR".to_string()));
        assert_eq!(
            normalize_severity(17, "UNSPECIFIED"),
            (17, "ERROR".to_string())
        );
    }

    #[test]
    fn derives_severity_number_from_text_when_unspecified() {
        assert_eq!(
            normalize_severity(0, "warning"),
            (13, "warning".to_string())
        );
        assert_eq!(
            normalize_severity(0, "unspecified"),
            (0, "UNSPECIFIED".to_string())
        );
        assert_eq!(
            normalize_severity(0, "SEVERITY_NUMBER_FATAL4"),
            (24, "SEVERITY_NUMBER_FATAL4".to_string())
        );
    }

    #[test]
    fn leaves_both_fields_unspecified_when_neither_is_present() {
        assert_eq!(normalize_severity(0, ""), (0, "UNSPECIFIED".to_string()));
    }

    #[test]
    fn preserves_provided_severity_fields() {
        assert_eq!(normalize_severity(18, "error"), (18, "error".to_string()));
    }

    #[test]
    fn preserves_nested_otel_log_attributes_only_when_enabled() {
        let logs: LogsData = serde_json::from_value(serde_json::json!({
            "resourceLogs": [{
                "scopeLogs": [{
                    "logRecords": [{
                        "attributes": [
                            {
                                "key": "request",
                                "value": {
                                    "kvlistValue": {
                                        "values": [{
                                            "key": "method",
                                            "value": {"stringValue": "GET"}
                                        }]
                                    }
                                }
                            },
                            {
                                "key": "tags",
                                "value": {
                                    "arrayValue": {
                                        "values": [
                                            {"stringValue": "one"},
                                            {"stringValue": "two"}
                                        ]
                                    }
                                }
                            }
                        ]
                    }]
                }]
            }]
        }))
        .unwrap();

        let preserved = flatten_otel_logs(&logs, DEFAULT_TENANT, true);
        let legacy = flatten_otel_logs(&logs, DEFAULT_TENANT, false);

        assert_eq!(
            preserved[0]["request"],
            serde_json::json!({"method": "GET"})
        );
        assert_eq!(preserved[0]["tags"], serde_json::json!(["one", "two"]));
        assert_eq!(legacy[0]["method"], serde_json::json!("GET"));
        assert_eq!(legacy[0]["tags"], serde_json::json!(r#"["one","two"]"#));
        assert!(legacy[0].get("request").is_none());
    }
}

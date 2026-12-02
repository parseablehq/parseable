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

//! Single-pass decoder for the unambiguous subset of OTLP JSON logs.
//! Any miss discards this request's typed records. The caller still has the
//! original bytes for duplicate-key semantics, normalization and exact errors.

use std::{fmt, marker::PhantomData, str::FromStr};

use crate::{
    event::format::LogSource,
    otel::{protobuf_stream::max_record_bytes, sink::CHUNK_LIMITS},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use opentelemetry_proto::tonic::{
    common::v1::{
        AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, any_value::Value,
    },
    logs::v1::{LogRecord, LogsData, ResourceLogs, ScopeLogs},
    resource::v1::Resource,
};
use serde::{
    Deserialize, Deserializer,
    de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor},
};

// Leave room for the parser's escaped-string buffer as well as the typed
// records. Limits here select a decoder; they never reject an export.
const SCRATCH_BYTES: usize = CHUNK_LIMITS.bytes;
const ALLOCATION_OVERHEAD: usize = 24;

struct Scratch {
    remaining: usize,
    record_limit: usize,
}

impl Scratch {
    fn charge<E: de::Error>(&mut self, bytes: usize) -> Result<(), E> {
        self.remaining = self
            .remaining
            .checked_sub(bytes)
            .ok_or_else(|| E::custom("OTLP scratch limit"))?;
        Ok(())
    }
}

pub(crate) enum OtelJsonBody {
    Logs(LogsData),
    Value(serde_json::Value),
}

impl OtelJsonBody {
    pub(crate) fn parse(body: &[u8], source: &LogSource) -> serde_json::Result<Self> {
        Self::parse_with_limit(body, source, SCRATCH_BYTES)
    }

    fn parse_with_limit(body: &[u8], source: &LogSource, limit: usize) -> serde_json::Result<Self> {
        if matches!(source, LogSource::OtelLogs)
            && let Some(logs) = try_logs_with_limit(body, limit)
        {
            return Ok(Self::Logs(logs));
        }
        serde_json::from_slice(body).map(Self::Value)
    }
}

fn try_logs_with_limit(body: &[u8], limit: usize) -> Option<LogsData> {
    let mut scratch = Scratch {
        // The reusable unescape buffer can double a non-power-of-two
        // capacity when a long literal prefix is followed by an escape.
        remaining: limit
            .checked_sub(body.len().checked_mul(2)?.max(8))?
            .checked_sub(ALLOCATION_OVERHEAD)?,
        // HTTP admits at most max_event_payload_size() bytes. Using the
        // actual length gives a conservative decoded-record limit without
        // accessing server configuration before JSON syntax is validated.
        record_limit: max_record_bytes(body.len()),
    };
    let mut de = serde_json::Deserializer::from_slice(body);
    let logs = Object::<LogsData>::new(&mut scratch)
        .deserialize(&mut de)
        .ok()?;
    de.end().ok()?;
    Some(logs)
}

trait Message: Default {
    const LEAF_SIZE: usize = 0;
    fn read<'de, M: MapAccess<'de>>(map: M, scratch: &mut Scratch) -> Result<Self, M::Error>;
}

struct Object<'a, T>(&'a mut Scratch, PhantomData<T>);

impl<'a, T> Object<'a, T> {
    fn new(scratch: &'a mut Scratch) -> Self {
        Self(scratch, PhantomData)
    }
}

impl<'de, T: Message> DeserializeSeed<'de> for Object<'_, T> {
    type Value = T;
    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<T, D::Error> {
        de.deserialize_map(self)
    }
}

impl<'de, T: Message> Visitor<'de> for Object<'_, T> {
    type Value = T;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an OTLP object")
    }
    fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<T, M::Error> {
        if T::LEAF_SIZE == 0 {
            return T::read(map, self.0);
        }
        // The record's inline struct also counts towards its decoded size;
        // the enclosing list pays for that struct in the request budget.
        let available = self
            .0
            .record_limit
            .checked_sub(T::LEAF_SIZE)
            .ok_or_else(|| de::Error::custom("OTLP decoded record limit"))?
            .min(self.0.remaining);
        let mut record = Scratch {
            remaining: available,
            ..*self.0
        };
        let value = T::read(map, &mut record)?;
        self.0.remaining -= available - record.remaining;
        Ok(value)
    }
}

struct Optional<'a, T>(Object<'a, T>);

impl<'de, T: Message> DeserializeSeed<'de> for Optional<'_, T> {
    type Value = Option<T>;
    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<Option<T>, D::Error> {
        de.deserialize_option(self)
    }
}

impl<'de, T: Message> Visitor<'de> for Optional<'_, T> {
    type Value = Option<T>;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an OTLP object or null")
    }
    fn visit_none<E>(self) -> Result<Option<T>, E> {
        Ok(None)
    }
    fn visit_some<D: Deserializer<'de>>(self, de: D) -> Result<Option<T>, D::Error> {
        self.0.deserialize(de).map(Some)
    }
}

struct List<'a, T>(&'a mut Scratch, PhantomData<T>);

impl<'de, T: Message> DeserializeSeed<'de> for List<'_, T> {
    type Value = Vec<T>;
    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<Vec<T>, D::Error> {
        de.deserialize_seq(self)
    }
}

impl<'de, T: Message> Visitor<'de> for List<'_, T> {
    type Value = Vec<T>;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an OTLP array")
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<T>, A::Error> {
        let mut items = Vec::new();
        while let Some(item) = seq.next_element_seed(Object::<T>::new(self.0))? {
            if items.len() == items.capacity() {
                // Match decoded_size's capacity model for repeated messages.
                let extra = items.capacity().max(4);
                let previous_bytes = items.capacity() * size_of::<T>();
                self.0
                    .charge(previous_bytes + extra * size_of::<T>() + ALLOCATION_OVERHEAD)?;
                items.reserve_exact(extra);
                self.0.remaining += previous_bytes;
            }
            items.push(item);
        }
        Ok(items)
    }
}

fn list<'de, T: Message, M: MapAccess<'de>>(
    map: &mut M,
    scratch: &mut Scratch,
) -> Result<Vec<T>, M::Error> {
    map.next_value_seed(List(scratch, PhantomData))
}

// Derive a field identifier for each message so keys can be matched directly
// against the parser's borrowed string. Unknown keys go to the old decoder:
// skipping their values here could hide duplicate keys or a JSON syntax error.
macro_rules! message {
    ($ty:ty, |$out:ident, $map:ident, $scratch:ident| {
        $($field:ident => $read:expr),+ $(,)?
    } $(; required $required:ident)? $(; oneof $oneof:ident)? $(; leaf $leaf:ty)?) => {
        impl Message for $ty {
            $(const LEAF_SIZE: usize = size_of::<$leaf>();)?
            fn read<'de, M: MapAccess<'de>>(mut $map: M, $scratch: &mut Scratch) -> Result<Self, M::Error> {
                #[derive(Clone, Copy, Deserialize)]
                #[serde(field_identifier, rename_all = "camelCase")]
                enum Field { $($field),+, #[serde(other)] Unknown }

                let mut $out = Self::default();
                let mut seen = 0u32;
                while let Some(field) = $map.next_key::<Field>()? {
                    let bit = 1 << (field as u32);
                    if seen & bit != 0 {
                        return Err(de::Error::custom("duplicate OTLP key"));
                    }
                    seen |= bit;
                    match field {
                        $(Field::$field => $read,)+
                        Field::Unknown => return Err(de::Error::custom("unknown OTLP field")),
                    }
                }
                $(if seen & (1 << Field::$required as u32) == 0 {
                    return Err(de::Error::custom("missing OTLP field"));
                })?
                $(if seen.count_ones() != 1 {
                    return Err(de::Error::custom(stringify!($oneof)));
                })?
                Ok($out)
            }
        }
    };
}

// The handler also accepts {} as an empty export. With unknown fields sent to
// the old decoder, an absent resourceLogs field here can only mean {}.
message!(LogsData, |logs, map, scratch| {
    ResourceLogs => logs.resource_logs = list(&mut map, scratch)?,
});
message!(ResourceLogs, |logs, map, scratch| {
    Resource => logs.resource = map.next_value_seed(Optional(Object::new(scratch)))?,
    ScopeLogs => logs.scope_logs = list(&mut map, scratch)?,
    SchemaUrl => logs.schema_url = string(&mut map, scratch)?,
});
message!(ScopeLogs, |logs, map, scratch| {
    Scope => logs.scope = map.next_value_seed(Optional(Object::new(scratch)))?,
    LogRecords => logs.log_records = list(&mut map, scratch)?,
    SchemaUrl => logs.schema_url = string(&mut map, scratch)?,
});
message!(InstrumentationScope, |scope, map, scratch| {
    Name => scope.name = string(&mut map, scratch)?,
    Version => scope.version = string(&mut map, scratch)?,
    Attributes => scope.attributes = list(&mut map, scratch)?,
    DroppedAttributesCount => scope.dropped_attributes_count = map.next_value()?,
});
message!(Resource, |resource, map, scratch| {
    Attributes => resource.attributes = list(&mut map, scratch)?,
    DroppedAttributesCount => resource.dropped_attributes_count = map.next_value()?,
    // The generated serializer emits [] even for ordinary SDK resources.
    // Nonempty entity references take the generated decoder.
    EntityRefs => { let [] = map.next_value::<[(); 0]>()?; },
});
message!(LogRecord, |record, map, scratch| {
    TimeUnixNano => record.time_unix_nano = map.next_value_seed(Integer(PhantomData))?,
    ObservedTimeUnixNano => record.observed_time_unix_nano = map.next_value_seed(Integer(PhantomData))?,
    SeverityNumber => record.severity_number = map.next_value()?,
    SeverityText => record.severity_text = string(&mut map, scratch)?,
    Body => record.body = map.next_value_seed(Optional(Object::new(scratch)))?,
    Attributes => record.attributes = list(&mut map, scratch)?,
    DroppedAttributesCount => record.dropped_attributes_count = map.next_value()?,
    Flags => record.flags = map.next_value()?,
    TraceId => record.trace_id = text(&mut map, scratch, |s| hex::decode(s))?,
    SpanId => record.span_id = text(&mut map, scratch, |s| hex::decode(s))?,
    EventName => record.event_name = string(&mut map, scratch)?,
}; leaf LogRecord);
message!(KeyValue, |kv, map, scratch| {
    Key => kv.key = string(&mut map, scratch)?,
    Value => kv.value = map.next_value_seed(Optional(Object::new(scratch)))?,
    KeyStrindex => kv.key_strindex = map.next_value()?,
}; required Key);

message!(AnyValue, |any, map, scratch| {
    StringValue => any.value = Some(Value::StringValue(string(&mut map, scratch)?)),
    BoolValue => any.value = Some(Value::BoolValue(map.next_value()?)),
    DoubleValue => any.value = Some(Value::DoubleValue(map.next_value()?)),
    IntValue => any.value = Some(Value::IntValue(map.next_value_seed(Integer(PhantomData))?)),
    BytesValue => any.value = Some(Value::BytesValue(text(&mut map, scratch, |s| STANDARD.decode(s))?)),
    ArrayValue => any.value = Some(Value::ArrayValue(map.next_value_seed(Object::new(scratch))?)),
    KvlistValue => any.value = Some(Value::KvlistValue(map.next_value_seed(Object::new(scratch))?)),
}; oneof AnyValue);
message!(ArrayValue, |array, map, scratch| {
    Values => array.values = list(&mut map, scratch)?,
}; required Values);
message!(KeyValueList, |kvlist, map, scratch| {
    Values => kvlist.values = list(&mut map, scratch)?,
}; required Values);

struct Integer<T>(PhantomData<T>);

impl<'de, T> DeserializeSeed<'de> for Integer<T>
where
    Self: Visitor<'de, Value = T>,
{
    type Value = T;
    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<T, D::Error> {
        de.deserialize_any(self)
    }
}

impl<T: FromStr + TryFrom<u64> + TryFrom<i64>> Visitor<'_> for Integer<T> {
    type Value = T;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an integer or quoted integer")
    }
    fn visit_u64<E: de::Error>(self, n: u64) -> Result<T, E> {
        T::try_from(n).map_err(|_| E::custom("integer out of range"))
    }
    fn visit_i64<E: de::Error>(self, n: i64) -> Result<T, E> {
        T::try_from(n).map_err(|_| E::custom("integer out of range"))
    }
    fn visit_str<E: de::Error>(self, s: &str) -> Result<T, E> {
        s.parse().map_err(|_| E::custom("invalid integer"))
    }
}

// Serde supplies a slice of the input for ordinary strings and a slice of
// its reusable unescape buffer otherwise. Charge before retaining content.
fn string<'de, M: MapAccess<'de>>(map: &mut M, scratch: &mut Scratch) -> Result<String, M::Error> {
    text(map, scratch, |s| {
        Ok::<_, std::convert::Infallible>(s.to_owned())
    })
}

fn text<'de, M, F, T, E>(map: &mut M, scratch: &mut Scratch, decode: F) -> Result<T, M::Error>
where
    M: MapAccess<'de>,
    F: FnOnce(&str) -> Result<T, E>,
    E: fmt::Display,
{
    map.next_value_seed(Text(scratch, decode))
}

struct Text<'a, F>(&'a mut Scratch, F);

impl<'de, F, T> DeserializeSeed<'de> for Text<'_, F>
where
    Self: Visitor<'de, Value = T>,
{
    type Value = T;
    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<T, D::Error> {
        de.deserialize_str(self)
    }
}

impl<F, T, E> Visitor<'_> for Text<'_, F>
where
    F: FnOnce(&str) -> Result<T, E>,
    E: fmt::Display,
{
    type Value = T;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an OTLP string")
    }
    fn visit_str<D: de::Error>(self, s: &str) -> Result<T, D> {
        if !s.is_empty() {
            self.0.charge(s.len().max(8) + ALLOCATION_OVERHEAD)?;
        }
        (self.1)(s).map_err(D::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::otel::otel_utils::deserialize_otel_json;
    use opentelemetry_proto::tonic::metrics::v1::MetricsData;
    use serde_json::Value as Json;

    fn logs(records: &str) -> String {
        format!(r#"{{"resourceLogs":[{{"scopeLogs":[{{"logRecords":[{records}]}}]}}]}}"#)
    }

    fn from_value(json: Json, normalize: bool) -> Result<LogsData, String> {
        if json.as_object().is_some_and(|o| o.is_empty()) {
            return Ok(LogsData::default());
        }
        deserialize_otel_json(json, normalize).map_err(|e| e.to_string())
    }

    fn legacy(body: &[u8], normalize: bool) -> Result<LogsData, String> {
        let json = serde_json::from_slice(body).map_err(|e| e.to_string())?;
        from_value(json, normalize)
    }

    fn compare(body: &[u8], hit: bool, limit: usize) {
        for normalize in [false, true] {
            let decoded = OtelJsonBody::parse_with_limit(body, &LogSource::OtelLogs, limit);
            assert_eq!(
                matches!(decoded, Ok(OtelJsonBody::Logs(_))),
                hit,
                "{}",
                String::from_utf8_lossy(body)
            );
            let actual = match decoded {
                Ok(OtelJsonBody::Logs(logs)) => Ok(logs),
                Ok(OtelJsonBody::Value(json)) => from_value(json, normalize),
                Err(e) => Err(e.to_string()),
            };
            assert_eq!(
                actual,
                legacy(body, normalize),
                "{}",
                String::from_utf8_lossy(body)
            );
        }
    }

    #[test]
    fn typed_records_match_with_arbitrary_field_order_and_escapes() {
        let body = br#"{
          "resourceLogs":[{"scopeLogs":[{"logRecords":[
            {"timeUnixNano":"18446744073709551615","observedTimeUnixNano":17,
             "severityNumber":-3,"severityText":"warn","eventName":"e\u2603","flags":5,
             "droppedAttributesCount":4,"traceId":"0A10","spanId":"fF",
             "attributes":[{"value":{"intValue":"-9223372036854775808"},"key":"at\ntr"},
                           {"key":"two","keyStrindex":2,"value":{"intValue":9223372036854775807}}],
             "b\u006fdy":{"arrayValue":{"values":[{"bytesValue":"Y\u0051=="},{"boolValue":false},
               {"kvlistValue":{"values":[{"key":"leaf","value":{"stringValue":"a\tb"}}]}}]}}},
            {}
          ],"schemaUrl":"schema","scope":{"version":"1","name":"s","droppedAttributesCount":3,
             "attributes":[{"key":"pi","value":{"doubleValue":3.14159}}]}}],
          "schemaUrl":"rs","resource":{"entityRefs":[],"droppedAttributesCount":1,"attributes":[{"key":"x"}]}}]
        }"#;
        compare(body, true, SCRATCH_BYTES);
        compare(b" {} ", true, SCRATCH_BYTES);
    }

    #[test]
    fn generated_sdk_records_use_the_fast_path() {
        let data = LogsData {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource::default()),
                scope_logs: vec![ScopeLogs {
                    log_records: vec![LogRecord::default()],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        compare(&serde_json::to_vec(&data).unwrap(), true, SCRATCH_BYTES);
    }

    #[test]
    fn ambiguous_and_malformed_fields_return_to_the_value_decoder() {
        for (record, hit) in [
            (r#"{}"#, true),
            (r#"{"body":null}"#, true),
            (r#"{"attributes":null}"#, false),
            (r#"{"eventName":"first","event\u004eame":"last"}"#, false),
            (
                r#"{"body":{"stringValue":false,"stringValue":"last"}}"#,
                false,
            ),
            (r#"{"body":{"intValue":1,"boolValue":false}}"#, false),
            (r#"{"body":{}}"#, false),
            (r#"{"body":{"kvlistValue":{}}}"#, false),
            (r#"{"body":{"arrayValue":{}}}"#, false),
            (r#"{"attributes":[{"value":null}]}"#, false),
            (r#"{"attributes":[{"key":"x","value":null}]}"#, true),
            (r#"{"unknown":{"duplicate":1,"duplicate":2}}"#, false),
            (r#"{"body":{"unknown":"x","intValue":"4"}}"#, false),
            (r#"{"body":{"intValue":"9223372036854775808"}}"#, false),
            (r#"{"body":{"intValue":1.0}}"#, false),
            (r#"{"spanId":"bad"}"#, false),
            (r#"{"body":{"bytesValue":"!"}}"#, false),
        ] {
            compare(logs(record).as_bytes(), hit, SCRATCH_BYTES);
        }
        compare(
            br#"{"resourceLogs":false,"resourceLogs":[]}"#,
            false,
            SCRATCH_BYTES,
        );
        compare(br#"{"unknown":[]}"#, false, SCRATCH_BYTES);
    }

    #[test]
    fn double_tokens_match_the_value_decoder() {
        for (token, hit) in [
            ("-0", true),
            ("-0.0", true),
            ("1e-300", true),
            ("9007199254740993", true),
            ("1.7976931348623157e308", true),
            ("1e309", false),
            (r#""NaN""#, false),
            (r#""Infinity""#, false),
        ] {
            let raw = logs(&format!(r#"{{"body":{{"doubleValue":{token}}}}}"#));
            compare(raw.as_bytes(), hit, SCRATCH_BYTES);
            if hit {
                let bits = |data: LogsData| {
                    let any = data.resource_logs[0].scope_logs[0].log_records[0]
                        .body
                        .as_ref()
                        .unwrap();
                    let Some(Value::DoubleValue(n)) = any.value else {
                        panic!("expected double")
                    };
                    n.to_bits()
                };
                assert_eq!(
                    bits(try_logs_with_limit(raw.as_bytes(), SCRATCH_BYTES).unwrap()),
                    bits(legacy(raw.as_bytes(), false).unwrap())
                );
            }
        }
    }

    #[test]
    fn trailing_bytes_and_scratch_exhaustion_discard_the_whole_prefix() {
        let raw = logs(r#"{"body":{"intValue":"11"}},{"body":{"intValue":12}}"#);
        compare(raw.as_bytes(), true, SCRATCH_BYTES);
        let five = logs("{},{},{},{},{}");
        let four_slots = five.len() * 2 + 2 * ALLOCATION_OVERHEAD + 4 * size_of::<LogRecord>();
        compare(five.as_bytes(), false, four_slots);
        compare(format!("{raw} garbage").as_bytes(), false, SCRATCH_BYTES);
        compare(&raw.as_bytes()[..raw.len() - 1], false, SCRATCH_BYTES);
        compare(br#"{"resourceLogs":3} garbage"#, false, SCRATCH_BYTES);
    }

    #[test]
    fn nested_collections_respect_the_json_recursion_limit() {
        let mut value = r#"{"intValue":"1"}"#.to_string();
        for _ in 0..48 {
            value = format!(r#"{{"arrayValue":{{"values":[{value}]}}}}"#);
        }
        let raw = logs(&format!(r#"{{"body":{value}}}"#));
        compare(raw.as_bytes(), false, SCRATCH_BYTES);
        assert!(
            legacy(raw.as_bytes(), false)
                .unwrap_err()
                .contains("recursion limit")
        );
    }

    #[test]
    fn trailing_unknown_or_duplicate_resource_key_replays_original_bytes() {
        let raw = logs(r#"{"body":{"intValue":"11"}}"#);
        let prefix = raw.strip_suffix('}').unwrap();
        for suffix in [r#","unknown":{"nested":"x"}}"#, r#","resourceLogs":[]}"#] {
            compare(format!("{prefix}{suffix}").as_bytes(), false, SCRATCH_BYTES);
        }
    }

    #[test]
    fn small_separately_allocated_keys_count_towards_decoded_size() {
        let keys = std::iter::repeat_n(r#"{"key":"x"}"#, 65)
            .collect::<Vec<_>>()
            .join(",");
        let raw = logs(&format!(r#"{{"attributes":[{keys}]}}"#));
        // Fit all repeated structs and their vector allocation charges,
        // plus eight bytes per key. Only the individual string allocation
        // overhead exceeds this record limit.
        let mut scratch = Scratch {
            remaining: SCRATCH_BYTES,
            record_limit: size_of::<LogRecord>()
                + (128 + 64) * size_of::<KeyValue>()
                + 6 * ALLOCATION_OVERHEAD
                + 65 * 8,
        };
        let mut de = serde_json::Deserializer::from_str(&raw);
        assert!(
            Object::<LogsData>::new(&mut scratch)
                .deserialize(&mut de)
                .is_err()
        );
        // A larger admitted payload raises the conservative record limit.
        let padded = format!("{raw}{}", " ".repeat(raw.len()));
        compare(padded.as_bytes(), true, SCRATCH_BYTES);
    }

    #[test]
    fn malformed_metric_data_preserves_the_generated_oneof_result() {
        let body = br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"m","gauge":{"dataPoints":false}}]}]}]}"#;
        let OtelJsonBody::Value(json) = OtelJsonBody::parse(body, &LogSource::OtelMetrics).unwrap()
        else {
            panic!("expected metric decoder")
        };
        let expected: MetricsData =
            deserialize_otel_json(serde_json::from_slice(body).unwrap(), false).unwrap();
        let actual: MetricsData = deserialize_otel_json(json, false).unwrap();
        assert_eq!(actual, expected);
        assert!(
            actual.resource_metrics[0].scope_metrics[0].metrics[0]
                .data
                .is_none()
        );
    }
}

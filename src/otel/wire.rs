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

//! Direct decoding of one OTLP `LogRecord` from its wire bytes, into a record
//! that is reused from one log record to the next.
//!
//! This is a fast path only. It reads the encoding prost reads, and gives the
//! record prost would give, but only for the plain shapes exporters send: every
//! field with its declared wire type, a singular message field (`body`, a
//! `KeyValue.value`) and the `AnyValue` oneof set at most once, no group, and
//! `AnyValue` nesting no deeper than [`MAX_NESTING`]. Anything else (an unusual
//! but valid encoding as well as a broken one) makes it give up, and the caller
//! decodes the record with prost instead, which gives prost's result and prost's
//! error. So it never accepts a record prost refuses, nor reads one differently.
//!
//! Strings, ids and the attribute list of the reused record keep their
//! allocations, so a run of similar records decodes with few allocations; once
//! they hold more than [`RETAINED_BYTES`], [`trim_log_record`] drops them.

use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, KeyValue, KeyValueList, any_value::Value,
};
use opentelemetry_proto::tonic::logs::v1::LogRecord;

/// `AnyValue` levels (a body or attribute value, each array or key-value list in
/// it) followed directly. Deeper records are decoded by prost, which stops at its
/// recursion limit of 100 messages: far below it, so this path never meets it.
pub const MAX_NESTING: u32 = 24;

const VARINT: u8 = 0;
const FIXED64: u8 = 1;
const LEN: u8 = 2;
const FIXED32: u8 = 5;

/// Decodes the encoding of one `LogRecord` (without its length prefix) into
/// `record`, overwriting every field. `false` when the record is not one of the
/// shapes this path reads (see the module documentation): `record` is then left
/// in an unspecified state and the record must be decoded with prost.
#[must_use]
pub fn decode_log_record(encoded: &[u8], record: &mut LogRecord) -> bool {
    log_record(encoded, record).is_some()
}

/// Most heap bytes the reused record keeps from one record to the next. Each of
/// its strings and lists keeps the largest capacity any record needed, so without
/// a bound distinct records could leave it holding many times the cap on one
/// record; past this it is dropped and the next record starts from nothing.
pub const RETAINED_BYTES: usize = 64 * 1024;

/// Drops the reused `record` once the capacity it keeps for the next record is
/// over [`RETAINED_BYTES`]. To call once a record was handed over: what a record
/// holds while it is read is bounded by the cap on one record instead.
pub fn trim_log_record(record: &mut LogRecord) {
    if retained_bytes(record) > RETAINED_BYTES {
        *record = LogRecord::default();
    }
}

/// The heap capacity of the parts of `record` the next record reuses: its
/// strings, ids and attribute list, the keys and string values of its
/// attributes and a string body. (A nested value is dropped by the next record.)
fn retained_bytes(record: &LogRecord) -> usize {
    let string_value = |value: &Option<AnyValue>| match value {
        Some(AnyValue {
            value: Some(Value::StringValue(string)),
        }) => string.capacity(),
        _ => 0,
    };
    record.severity_text.capacity()
        + record.event_name.capacity()
        + record.trace_id.capacity()
        + record.span_id.capacity()
        + record.attributes.capacity() * size_of::<KeyValue>()
        + record
            .attributes
            .iter()
            .map(|kv| kv.key.capacity() + string_value(&kv.value))
            .sum::<usize>()
        + string_value(&record.body)
}

/// The wire bytes of one message, read from the front
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    #[inline]
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// A varint prost decodes: at most ten bytes, the tenth no more than 1
    #[inline]
    fn varint(&mut self) -> Option<u64> {
        let mut value = 0u64;
        for (i, &byte) in self.0.iter().enumerate().take(10) {
            value |= u64::from(byte & 0x7f) << (7 * i);
            if byte < 0x80 {
                if i == 9 && byte > 1 {
                    return None;
                }
                self.0 = &self.0[i + 1..];
                return Some(value);
            }
        }
        None
    }

    /// A field key prost accepts: a tag of at least 1 and a wire type that is
    /// not a group (which this path does not read)
    #[inline]
    fn key(&mut self) -> Option<(u32, u8)> {
        let key = self.varint()?;
        let key = u32::try_from(key).ok()?;
        let (tag, wire_type) = (key >> 3, (key & 7) as u8);
        if tag == 0 || !matches!(wire_type, VARINT | FIXED64 | LEN | FIXED32) {
            return None;
        }
        Some((tag, wire_type))
    }

    #[inline]
    fn bytes(&mut self) -> Option<&'a [u8]> {
        let len = usize::try_from(self.varint()?).ok()?;
        if len > self.0.len() {
            return None;
        }
        let (bytes, rest) = self.0.split_at(len);
        self.0 = rest;
        Some(bytes)
    }

    #[inline]
    fn fixed<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (bytes, rest) = self.0.split_first_chunk::<N>()?;
        self.0 = rest;
        Some(*bytes)
    }

    #[inline]
    fn fixed64(&mut self) -> Option<u64> {
        self.fixed::<8>().map(u64::from_le_bytes)
    }

    #[inline]
    fn fixed32(&mut self) -> Option<u32> {
        self.fixed::<4>().map(u32::from_le_bytes)
    }

    /// Steps over an unknown field, as prost does
    #[inline]
    fn skip(&mut self, wire_type: u8) -> Option<()> {
        match wire_type {
            VARINT => self.varint().map(drop),
            FIXED64 => self.fixed::<8>().map(drop),
            LEN => self.bytes().map(drop),
            FIXED32 => self.fixed::<4>().map(drop),
            _ => None,
        }
    }
}

#[inline]
fn utf8(bytes: &[u8]) -> Option<&str> {
    simdutf8::basic::from_utf8(bytes).ok()
}

/// A string field: the last occurrence wins, as in prost
#[inline]
fn set_string(target: &mut String, bytes: &[u8]) -> Option<()> {
    let text = utf8(bytes)?;
    target.clear();
    target.push_str(text);
    Some(())
}

/// A bytes field: the last occurrence wins, as in prost
#[inline]
fn set_bytes(target: &mut Vec<u8>, bytes: &[u8]) {
    target.clear();
    target.extend_from_slice(bytes);
}

fn log_record(encoded: &[u8], record: &mut LogRecord) -> Option<()> {
    let LogRecord {
        time_unix_nano,
        observed_time_unix_nano,
        severity_number,
        severity_text,
        body,
        attributes,
        dropped_attributes_count,
        flags,
        trace_id,
        span_id,
        event_name,
    } = record;
    *time_unix_nano = 0;
    *observed_time_unix_nano = 0;
    *severity_number = 0;
    severity_text.clear();
    *dropped_attributes_count = 0;
    *flags = 0;
    trace_id.clear();
    span_id.clear();
    event_name.clear();
    let mut spare_body = body.take();
    let mut body_seen = false;
    let mut kept = 0usize;

    let mut reader = Reader(encoded);
    while !reader.is_empty() {
        let (tag, wire_type) = reader.key()?;
        match (tag, wire_type) {
            (1, FIXED64) => *time_unix_nano = reader.fixed64()?,
            (11, FIXED64) => *observed_time_unix_nano = reader.fixed64()?,
            (2, VARINT) => *severity_number = reader.varint()? as i32,
            (3, LEN) => set_string(severity_text, reader.bytes()?)?,
            (5, LEN) => {
                // A second `body` merges into the first: left to prost
                if std::mem::replace(&mut body_seen, true) {
                    return None;
                }
                let mut value = spare_body.take().unwrap_or_default();
                any_value(reader.bytes()?, &mut value, 1)?;
                *body = Some(value);
            }
            (6, LEN) => {
                let bytes = reader.bytes()?;
                if kept == attributes.len() {
                    attributes.push(KeyValue::default());
                }
                key_value(bytes, &mut attributes[kept], 1)?;
                kept += 1;
            }
            (7, VARINT) => *dropped_attributes_count = reader.varint()? as u32,
            (8, FIXED32) => *flags = reader.fixed32()?,
            (9, LEN) => set_bytes(trace_id, reader.bytes()?),
            (10, LEN) => set_bytes(span_id, reader.bytes()?),
            (12, LEN) => set_string(event_name, reader.bytes()?)?,
            // A known field with another wire type: prost refuses it
            (1..=3 | 5..=12, _) => return None,
            _ => reader.skip(wire_type)?,
        }
    }
    attributes.truncate(kept);
    Some(())
}

/// A `KeyValue` at `depth` `AnyValue` levels, overwriting `kv`
fn key_value(encoded: &[u8], kv: &mut KeyValue, depth: u32) -> Option<()> {
    let KeyValue {
        key,
        value,
        key_strindex,
    } = kv;
    key.clear();
    *key_strindex = 0;
    let mut spare = value.take();
    let mut value_seen = false;

    let mut reader = Reader(encoded);
    while !reader.is_empty() {
        let (tag, wire_type) = reader.key()?;
        match (tag, wire_type) {
            (1, LEN) => set_string(key, reader.bytes()?)?,
            (2, LEN) => {
                if std::mem::replace(&mut value_seen, true) {
                    return None;
                }
                let mut any = spare.take().unwrap_or_default();
                any_value(reader.bytes()?, &mut any, depth)?;
                *value = Some(any);
            }
            (3, VARINT) => *key_strindex = reader.varint()? as i32,
            (1..=3, _) => return None,
            _ => reader.skip(wire_type)?,
        }
    }
    Some(())
}

/// An `AnyValue`, the `depth`th level of one, overwriting `any`. A string value
/// keeps the allocation of the string it replaces.
fn any_value(encoded: &[u8], any: &mut AnyValue, depth: u32) -> Option<()> {
    if depth > MAX_NESTING {
        return None;
    }
    let mut spare = any.value.take();
    let mut reader = Reader(encoded);
    while !reader.is_empty() {
        let (tag, wire_type) = reader.key()?;
        if (1..=8).contains(&tag) && any.value.is_some() {
            // A second member of the oneof replaces or merges into the first: left to prost
            return None;
        }
        any.value = Some(match (tag, wire_type) {
            (1, LEN) => {
                let text = utf8(reader.bytes()?)?;
                let mut string = match spare.take() {
                    Some(Value::StringValue(string)) => string,
                    _ => String::new(),
                };
                string.clear();
                string.push_str(text);
                Value::StringValue(string)
            }
            (2, VARINT) => Value::BoolValue(reader.varint()? != 0),
            (3, VARINT) => Value::IntValue(reader.varint()? as i64),
            (4, FIXED64) => Value::DoubleValue(f64::from_bits(reader.fixed64()?)),
            (5, LEN) => Value::ArrayValue(array_value(reader.bytes()?, depth)?),
            (6, LEN) => Value::KvlistValue(kvlist_value(reader.bytes()?, depth)?),
            (7, LEN) => Value::BytesValue(reader.bytes()?.to_vec()),
            (8, VARINT) => Value::StringValueStrindex(reader.varint()? as i32),
            (1..=8, _) => return None,
            _ => {
                reader.skip(wire_type)?;
                continue;
            }
        });
    }
    Some(())
}

/// The `values` of an `ArrayValue` inside the AnyValue at `depth`
fn array_value(encoded: &[u8], depth: u32) -> Option<ArrayValue> {
    let mut values = Vec::new();
    let mut reader = Reader(encoded);
    while !reader.is_empty() {
        match reader.key()? {
            (1, LEN) => {
                let mut value = AnyValue::default();
                any_value(reader.bytes()?, &mut value, depth + 1)?;
                values.push(value);
            }
            (1, _) => return None,
            (_, wire_type) => reader.skip(wire_type)?,
        }
    }
    Some(ArrayValue { values })
}

/// The `values` of a `KeyValueList` inside the AnyValue at `depth`
fn kvlist_value(encoded: &[u8], depth: u32) -> Option<KeyValueList> {
    let mut values = Vec::new();
    let mut reader = Reader(encoded);
    while !reader.is_empty() {
        match reader.key()? {
            (1, LEN) => {
                let mut kv = KeyValue::default();
                key_value(reader.bytes()?, &mut kv, depth + 1)?;
                values.push(kv);
            }
            (1, _) => return None,
            (_, wire_type) => reader.skip(wire_type)?,
        }
    }
    Some(KeyValueList { values })
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;
    use prost::encoding::{WireType, encode_key, encode_varint};

    fn kv(key: &str, value: Option<Value>) -> KeyValue {
        KeyValue {
            key: key.into(),
            value: value.map(|value| AnyValue { value: Some(value) }),
            key_strindex: 0,
        }
    }

    fn records() -> Vec<LogRecord> {
        let nested = Value::KvlistValue(KeyValueList {
            values: vec![
                kv("a", Some(Value::IntValue(-3))),
                kv(
                    "b",
                    Some(Value::ArrayValue(ArrayValue {
                        values: vec![
                            AnyValue {
                                value: Some(Value::DoubleValue(f64::NAN)),
                            },
                            AnyValue { value: None },
                            AnyValue {
                                value: Some(Value::BytesValue(vec![0, 255])),
                            },
                        ],
                    })),
                ),
                kv("", None),
            ],
        });
        vec![
            LogRecord::default(),
            LogRecord {
                time_unix_nano: u64::MAX,
                observed_time_unix_nano: 1,
                severity_number: -7,
                severity_text: "WARN".into(),
                body: Some(AnyValue {
                    value: Some(Value::StringValue("héllo".into())),
                }),
                attributes: vec![
                    kv("service.name", Some(Value::StringValue("api".into()))),
                    kv("ok", Some(Value::BoolValue(true))),
                    kv("idx", Some(Value::StringValueStrindex(i32::MIN))),
                    KeyValue {
                        key: "k".into(),
                        value: None,
                        key_strindex: 9,
                    },
                ],
                dropped_attributes_count: u32::MAX,
                flags: 0x0100_0001,
                trace_id: vec![1; 16],
                span_id: vec![2; 8],
                event_name: "evt".into(),
            },
            LogRecord {
                body: Some(AnyValue {
                    value: Some(nested.clone()),
                }),
                attributes: vec![kv("deep", Some(nested))],
                ..Default::default()
            },
            LogRecord {
                body: Some(AnyValue { value: None }),
                attributes: vec![kv("x", Some(Value::StringValue(String::new())))],
                ..Default::default()
            },
        ]
    }

    /// The result of the fast path, or `None` where it gave up. Always checked
    /// against prost: where it decodes, prost decodes the same record.
    fn fast(encoded: &[u8], scratch: &mut LogRecord) -> Option<LogRecord> {
        let decoded = decode_log_record(encoded, scratch);
        let prost = LogRecord::decode(encoded);
        if decoded {
            let prost =
                prost.unwrap_or_else(|e| panic!("fast path accepted what prost refuses: {e}"));
            // NaN != NaN: compare the encodings, which carry the bits
            assert_eq!(
                scratch.encode_to_vec(),
                prost.encode_to_vec(),
                "fast path and prost read {encoded:?} differently"
            );
            Some(scratch.clone())
        } else {
            None
        }
    }

    fn field(tag: u32, wire_type: WireType, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        encode_key(tag, wire_type, &mut out);
        if wire_type == WireType::LengthDelimited {
            encode_varint(payload.len() as u64, &mut out);
        }
        out.extend_from_slice(payload);
        out
    }

    #[test]
    fn plain_records_take_the_fast_path_and_match_prost() {
        // The scratch record carries the previous record's fields each time
        let mut scratch = LogRecord::default();
        for _ in 0..2 {
            for record in records() {
                let encoded = record.encode_to_vec();
                assert!(
                    fast(&encoded, &mut scratch).is_some(),
                    "plain record left to prost: {record:?}"
                );
            }
        }
    }

    #[test]
    fn unusual_encodings_are_left_to_prost() {
        let body = |value: &[u8]| field(5, WireType::LengthDelimited, value);
        let string = field(1, WireType::LengthDelimited, b"s");
        let int = field(3, WireType::Varint, &[1]);
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("duplicate body", [body(&string), body(&int)].concat()),
            (
                "oneof switch",
                body(&[string.clone(), int.clone()].concat()),
            ),
            (
                "oneof repeated",
                body(&[string.clone(), string.clone()].concat()),
            ),
            (
                "duplicate kv value",
                field(
                    6,
                    WireType::LengthDelimited,
                    &[
                        field(2, WireType::LengthDelimited, &string),
                        field(2, WireType::LengthDelimited, &int),
                    ]
                    .concat(),
                ),
            ),
            ("group", vec![0x6b, 0x6c]), // field 13 start group, end group
            ("wrong wire type", field(3, WireType::Varint, &[1])),
            ("tag zero", vec![0x00, 0x00]),
            ("wire type 6", vec![0x0e]),
            (
                "overflowing varint",
                [vec![0x10], vec![0xff; 9], vec![0x02]].concat(),
            ),
            ("unterminated varint", [vec![0x10], vec![0xff; 10]].concat()),
            (
                "invalid utf-8",
                field(3, WireType::LengthDelimited, &[0xc3]),
            ),
            ("truncated fixed64", vec![0x09, 1, 2, 3]),
            ("length past the end", vec![0x1a, 0x05, b'a']),
        ];
        for (name, encoded) in cases {
            assert!(
                fast(&encoded, &mut LogRecord::default()).is_none(),
                "{name} was not left to prost"
            );
        }
        // A ten-byte varint whose last byte is 1 is valid and read directly
        let max = [vec![0x10], vec![0xff; 9], vec![0x01]].concat();
        assert!(fast(&max, &mut LogRecord::default()).is_some());
    }

    /// The reused record keeps its capacity for similar records, and drops it
    /// once a record left it holding more than the bound
    #[test]
    fn retained_capacity_is_bounded() {
        let mut scratch = LogRecord::default();
        let small = records()[1].encode_to_vec();
        assert!(decode_log_record(&small, &mut scratch));
        trim_log_record(&mut scratch);
        let kept = retained_bytes(&scratch);
        assert!(kept > 0 && kept <= RETAINED_BYTES);
        assert!(!scratch.attributes.is_empty(), "a small record is kept");

        // Large values in different fields, one record at a time
        let big = "x".repeat(RETAINED_BYTES / 2);
        let wide = [
            LogRecord {
                severity_text: big.clone(),
                ..Default::default()
            },
            LogRecord {
                event_name: big.clone(),
                ..Default::default()
            },
            LogRecord {
                body: Some(AnyValue {
                    value: Some(Value::StringValue(big.clone())),
                }),
                ..Default::default()
            },
            LogRecord {
                attributes: vec![kv(&big, Some(Value::StringValue(big.clone())))],
                ..Default::default()
            },
        ];
        for record in wide {
            assert!(fast(&record.encode_to_vec(), &mut scratch).is_some());
            trim_log_record(&mut scratch);
            assert!(retained_bytes(&scratch) <= RETAINED_BYTES);
        }
        // Many attributes: the list itself is counted
        let many = LogRecord {
            attributes: (0..2000).map(|i| kv(&i.to_string(), None)).collect(),
            ..Default::default()
        };
        assert!(fast(&many.encode_to_vec(), &mut scratch).is_some());
        trim_log_record(&mut scratch);
        assert!(retained_bytes(&scratch) <= RETAINED_BYTES);
        assert_eq!(scratch, LogRecord::default());
    }

    #[test]
    fn nesting_past_the_direct_depth_is_left_to_prost() {
        let nested = |depth: u32| {
            let mut value = AnyValue {
                value: Some(Value::IntValue(1)),
            };
            for _ in 1..depth {
                value = AnyValue {
                    value: Some(Value::ArrayValue(ArrayValue {
                        values: vec![value],
                    })),
                };
            }
            LogRecord {
                body: Some(value),
                ..Default::default()
            }
            .encode_to_vec()
        };
        let mut scratch = LogRecord::default();
        assert!(fast(&nested(MAX_NESTING), &mut scratch).is_some());
        assert!(fast(&nested(MAX_NESTING + 1), &mut scratch).is_none());
    }

    /// Every truncation and every single-byte change of plain records: the fast
    /// path never reads a record prost refuses, nor reads one differently
    #[test]
    fn damaged_records_never_disagree_with_prost() {
        let mut scratch = LogRecord::default();
        let (mut taken, mut total) = (0, 0);
        for record in records() {
            let encoded = record.encode_to_vec();
            for cut in 0..encoded.len() {
                total += 1;
                taken += usize::from(fast(&encoded[..cut], &mut scratch).is_some());
            }
            for at in 0..encoded.len() {
                for byte in [0x00, 0x01, 0x02, 0x07, 0x0a, 0x7f, 0x80, 0xc3, 0xff] {
                    let mut damaged = encoded.clone();
                    damaged[at] = byte;
                    total += 1;
                    taken += usize::from(fast(&damaged, &mut scratch).is_some());
                }
            }
        }
        assert!(taken > 0 && taken < total, "{taken} of {total}");
    }
}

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

//! Rows of an OTLP request, handed over one at a time.
//!
//! The flatteners build one row per log record, span event or link (or span), and
//! metric data point, and hand each to a [`RowSink`] as soon as it is built. A
//! [`Chunker`] collects them into chunks limited by rows and by an estimate of the
//! memory the rows hold ([`row_bytes`]), and passes every full chunk on before the
//! next is built. So the rows of a request are never all held at once.

use std::collections::{HashMap, HashSet};
use std::mem::size_of;
use std::sync::Arc;

use arrow_array::builder::{
    ArrayBuilder, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder,
    TimestampMillisecondBuilder, UInt64Builder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use serde_json::{Map, Value};

use super::logs::{ID_KEYS, LogEnvelope, LogTime, ScalarLog, TIME_KEYS, log_record_row};
use crate::metadata::SchemaVersion;
use crate::utils::json::flatten::{
    FlattenBudget, JsonFlattenError, json_compact_len, string_json_len,
};

/// Receives the rows of one request, in order, as they are built
pub trait RowSink {
    type Error: From<JsonFlattenError>;

    /// Takes one finished row
    fn row(&mut self, row: Map<String, Value>) -> Result<(), Self::Error>;

    /// Starts a new envelope. Materialize shared fields on the first record,
    /// since a resource can also contain many empty scopes.
    fn log_scope(&mut self, _scalar: bool) {}

    fn log_record(
        &mut self,
        record: &LogRecord,
        scope: &Map<String, Value>,
        resource: &Map<String, Value>,
        budget: &mut FlattenBudget,
    ) -> Result<(), Self::Error> {
        self.row(log_record_row(record, scope, resource, budget)?)
    }

    /// Takes one finished row that is one metric data point
    fn point(&mut self, row: Map<String, Value>) -> Result<(), Self::Error> {
        self.row(row)
    }

    /// Every row of one leaf record (a log record, a span or a metric) was handed over
    fn record_end(&mut self) {}
}

/// Collects every row, for callers that want them all at once (tests, benchmarks)
impl RowSink for Vec<Value> {
    type Error = JsonFlattenError;

    fn row(&mut self, row: Map<String, Value>) -> Result<(), Self::Error> {
        self.push(Value::Object(row));
        Ok(())
    }
}

/// `size_of::<Value>()`: every value in a map or array takes this much in place
pub const VALUE_BYTES: usize = size_of::<Value>();

/// One entry of a row map (`serde_json::Map` is an `IndexMap`): its bucket holds the
/// hash, the key `String` and the `Value` (104 B), the hash table one index and one
/// control byte, and both grow by doubling, so on average about a third more
/// capacity is held than used
pub const ENTRY_BYTES: usize = 128;

/// What the system allocator adds to one heap block (header and rounding), counted
/// so that rows of many tiny strings are not underestimated
pub const HEAP_BLOCK_BYTES: usize = 16;

/// Estimated bytes of the heap block of a string with this capacity
#[inline]
pub fn heap_bytes(capacity: usize) -> usize {
    if capacity == 0 {
        0
    } else {
        capacity + HEAP_BLOCK_BYTES
    }
}

/// Estimate of the memory one row holds, including the cells of the column tables
/// that structural flattening later builds from its arrays of objects (one `Value`
/// per distinct key and element, see `flatten_array_objects`). It tracks the real
/// `Value` memory, not the length of the row as JSON: a field `"a":0` is 6 bytes of
/// JSON and about 150 bytes of memory.
pub fn row_bytes(row: &Map<String, Value>) -> usize {
    VALUE_BYTES + map_bytes(row)
}

pub(crate) fn map_bytes(map: &Map<String, Value>) -> usize {
    let mut bytes = 0;
    for (key, value) in map {
        bytes += ENTRY_BYTES + heap_bytes(key.capacity()) + value_heap_bytes(value);
    }
    bytes
}

/// Heap bytes owned by `value` (its own `VALUE_BYTES` are counted by its container)
pub(crate) fn value_heap_bytes(value: &Value) -> usize {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => 0,
        Value::String(s) => heap_bytes(s.capacity()),
        Value::Object(map) => map_bytes(map),
        Value::Array(values) => array_bytes(values),
    }
}

fn array_bytes(values: &Vec<Value>) -> usize {
    let mut bytes = heap_bytes(values.capacity() * VALUE_BYTES);
    let mut objects = false;
    for value in values {
        objects |= value.is_object();
        bytes += value_heap_bytes(value);
    }
    if objects {
        // Structural flattening turns the elements into one column per distinct key,
        // with a cell for every element
        let keys: HashSet<&str> = values
            .iter()
            .filter_map(Value::as_object)
            .flat_map(|object| object.keys().map(String::as_str))
            .collect();
        bytes += keys.len() * (ENTRY_BYTES + values.len() * VALUE_BYTES);
    }
    bytes
}

/// Limits of one chunk of rows
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkLimits {
    /// Rows of one chunk
    pub rows: usize,
    /// Estimated memory of the rows of one chunk, see [`row_bytes`]
    pub bytes: usize,
}

/// Default chunk limits. A chunk is full at 8192 rows (the default batch size of the
/// OpenTelemetry collector) or 16 MiB of estimated row memory, whichever comes first.
/// Rows of realistic requests hold 1-10 KiB each, so the memory limit usually decides.
pub const CHUNK_LIMITS: ChunkLimits = ChunkLimits {
    rows: 8192,
    bytes: 16 * 1024 * 1024,
};

/// What a [`Chunker`] passed on
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Staged {
    /// Chunks passed on
    pub chunks: u64,
    /// Rows passed on
    pub rows: u64,
    /// Leaf records all of whose rows were passed on
    pub records: u64,
    /// Data point rows passed on
    pub points: u64,
}

/// Row bytes per body byte one request may expand to: the rows of a request may
/// hold at most `EXPANSION_FACTOR` times the length of its body (decompressed) of
/// estimated memory ([`row_bytes`]) in all, counted while they are staged, at
/// least [`MIN_EXPANDED_BYTES`] and at most [`EXPANSION_CEILING_FACTOR`] times
/// the payload limit.
///
/// Every row carries its own copy of the resource, scope, span and metric fields,
/// so a small request can expand to a very large number of row bytes: 15 KB of
/// resource attributes copied into each of 5 million two-byte log records is tens
/// of GiB. Chunking bounds the memory this takes at once, not what is written to
/// staging. The most measured for a request shaped like collector traffic is
/// below 500 row bytes per body byte (short log records or bare gauge points under
/// 30 Kubernetes resource attributes; ordinary k8s logs, spans and metrics expand
/// 40-110x, see `realistic_tests`), and a request of such records expands less the
/// fewer records share its resource, so 4096 leaves at least 8x headroom wherever
/// the ceiling does not decide, and stops the requests that copy kilobytes of
/// shared fields into millions of records of a few bytes.
pub const EXPANSION_FACTOR: u64 = 4096;

/// Estimated bytes of rows any request may expand to, whatever the length of its
/// body: one chunk. Below it the cap would only cut requests whose rows fit in one
/// chunk, whose memory the chunk limit bounds anyway. The bodies it decides for are
/// under 4 KiB, which realistic records expand to at most 2 MiB of rows (500 bytes
/// per body byte), 8x under it.
pub const MIN_EXPANDED_BYTES: u64 = CHUNK_LIMITS.bytes as u64;

/// Estimated row bytes per byte of the payload limit (`P_MAX_EVENT_PAYLOAD_SIZE`)
/// that no request may pass, however long its body: 10 GiB at the default limit
/// of 10 MiB.
///
/// What a request stages stays in the staging buffers until they are converted, as
/// record batches of about a sixth of the estimate (1.6 GiB measured for 10 GiB of
/// rows), so `EXPANSION_FACTOR` alone would let one body of the full payload limit
/// add 40 GiB of rows, 6 GiB of record batches. The ceiling decides for bodies
/// over a quarter of the payload limit. The largest realistic request measured,
/// short log records under 30 Kubernetes resource attributes filling the payload
/// limit, takes 4.1 GiB, so the ceiling leaves 2.4x headroom there, and the 8x of
/// `EXPANSION_FACTOR` up to a quarter of the limit: 138,000 such records, 16 times
/// the 8192 records of a collector's default batch.
pub const EXPANSION_CEILING_FACTOR: u64 = 1024;

/// Estimated bytes of rows one request may expand to, for a body of `body_len`
/// bytes (decompressed) under a payload limit of `max_payload` bytes
pub fn max_expanded_bytes(body_len: usize, max_payload: usize) -> u64 {
    let ceiling = (max_payload as u64)
        .saturating_mul(EXPANSION_CEILING_FACTOR)
        .max(MIN_EXPANDED_BYTES);
    (body_len as u64)
        .saturating_mul(EXPANSION_FACTOR)
        .clamp(MIN_EXPANDED_BYTES, ceiling)
}

/// Collects rows into chunks and passes every full chunk to `stage`, with the
/// estimated bytes of its rows, dropping it before the next row is taken. Call
/// [`Chunker::finish`] to pass on the rest.
pub struct Chunker<F, R = Value> {
    limits: ChunkLimits,
    stage: F,
    rows: Vec<R>,
    bytes: usize,
    /// Records and data points whose rows are all in `rows`, not yet passed on
    pending_records: u64,
    pending_points: u64,
    staged: Staged,
}

impl<F, E, R> Chunker<F, R>
where
    F: FnMut(Vec<R>, usize) -> Result<(), E>,
    E: From<JsonFlattenError>,
{
    pub fn new(limits: ChunkLimits, stage: F) -> Self {
        Self {
            limits,
            stage,
            rows: Vec::new(),
            bytes: 0,
            pending_records: 0,
            pending_points: 0,
            staged: Staged::default(),
        }
    }

    /// What was passed on so far
    pub fn staged(&self) -> Staged {
        self.staged
    }

    fn push(&mut self, row: R, bytes: usize) -> Result<(), E> {
        self.bytes += bytes;
        self.rows.push(row);
        if self.rows.len() >= self.limits.rows || self.bytes >= self.limits.bytes {
            self.flush()?;
        }
        Ok(())
    }

    fn count_record(&mut self) {
        if self.rows.is_empty() {
            // Its last row (if it had any) filled a chunk that was passed on
            self.staged.records += 1;
        } else {
            self.pending_records += 1;
        }
    }

    fn flush(&mut self) -> Result<(), E> {
        let rows = std::mem::take(&mut self.rows);
        let count = rows.len() as u64;
        let bytes = std::mem::take(&mut self.bytes);
        (self.stage)(rows, bytes)?;
        self.staged.chunks += 1;
        self.staged.rows += count;
        self.staged.records += std::mem::take(&mut self.pending_records);
        self.staged.points += std::mem::take(&mut self.pending_points);
        Ok(())
    }

    /// Passes on the rows taken since the last full chunk, if any
    pub fn finish(&mut self) -> Result<(), E> {
        if !self.rows.is_empty() {
            self.flush()?;
        }
        Ok(())
    }
}

impl<F, E> RowSink for Chunker<F>
where
    F: FnMut(Vec<Value>, usize) -> Result<(), E>,
    E: From<JsonFlattenError>,
{
    type Error = E;

    fn row(&mut self, row: Map<String, Value>) -> Result<(), E> {
        let bytes = row_bytes(&row);
        self.push(Value::Object(row), bytes)
    }

    fn point(&mut self, row: Map<String, Value>) -> Result<(), E> {
        // Counted with the chunk it is in, which `row` may already have passed on
        let flushed_before = self.staged.chunks;
        self.row(row)?;
        if self.staged.chunks == flushed_before {
            self.pending_points += 1;
        } else {
            self.staged.points += 1;
        }
        Ok(())
    }

    fn record_end(&mut self) {
        self.count_record()
    }
}

/// Log ingestion retains the record-local data until the chunk boundary. If a
/// chunk needs schema inference, *all* its rows take that path together.
pub(crate) enum LogRow {
    Scalar(ScalarLog),
    Json(Value),
}

impl LogRow {
    pub(crate) fn into_json(self) -> Value {
        match self {
            Self::Scalar(log) => log.into_json(),
            Self::Json(row) => row,
        }
    }
}

pub(crate) struct LogChunker<F> {
    pub(crate) chunks: Chunker<F, LogRow>,
    scope: LogScope,
}

enum LogScope {
    Unresolved,
    Shared(Arc<LogEnvelope>),
    Rows,
}

impl<F, E> LogChunker<F>
where
    F: FnMut(Vec<LogRow>, usize) -> Result<(), E>,
    E: From<JsonFlattenError>,
{
    pub(crate) fn new(limits: ChunkLimits, stage: F) -> Self {
        Self {
            chunks: Chunker::new(limits, stage),
            scope: LogScope::Rows,
        }
    }
}

impl<F, E> RowSink for LogChunker<F>
where
    F: FnMut(Vec<LogRow>, usize) -> Result<(), E>,
    E: From<JsonFlattenError>,
{
    type Error = E;

    fn row(&mut self, row: Map<String, Value>) -> Result<(), E> {
        let bytes = row_bytes(&row);
        self.chunks.push(LogRow::Json(Value::Object(row)), bytes)
    }

    fn log_scope(&mut self, scalar: bool) {
        self.scope = if scalar {
            LogScope::Unresolved
        } else {
            LogScope::Rows
        };
    }

    fn log_record(
        &mut self,
        record: &LogRecord,
        scope: &Map<String, Value>,
        resource: &Map<String, Value>,
        budget: &mut FlattenBudget,
    ) -> Result<(), E> {
        if matches!(self.scope, LogScope::Unresolved) {
            self.scope = match LogEnvelope::new(scope, resource) {
                Some(env) => LogScope::Shared(Arc::new(env)),
                None => LogScope::Rows,
            };
        }
        if let LogScope::Shared(env) = &self.scope
            && let Some(log) = ScalarLog::try_new(record, env, budget)?
        {
            let bytes = log.row_bytes();
            self.chunks.push(LogRow::Scalar(log), bytes)
        } else {
            self.row(log_record_row(record, scope, resource, budget)?)
        }
    }

    fn record_end(&mut self) {
        self.chunks.count_record();
    }
}

enum LogBuilder {
    Text(StringBuilder),
    Time(TimestampMillisecondBuilder),
    Int(Int64Builder),
    UInt(UInt64Builder),
    Float(Float64Builder),
    Bool(BooleanBuilder),
}

impl LogBuilder {
    fn new(field: &Field) -> Option<Self> {
        Some(match field.data_type() {
            DataType::Utf8 => Self::Text(StringBuilder::with_capacity(8, 64)),
            DataType::Timestamp(TimeUnit::Millisecond, None) => {
                Self::Time(TimestampMillisecondBuilder::with_capacity(8))
            }
            DataType::Int64 => Self::Int(Int64Builder::with_capacity(8)),
            DataType::UInt64 => Self::UInt(UInt64Builder::with_capacity(8)),
            DataType::Float64 => Self::Float(Float64Builder::with_capacity(8)),
            DataType::Boolean => Self::Bool(BooleanBuilder::with_capacity(8)),
            _ => return None,
        })
    }

    fn pad_to(&mut self, row: usize) -> &mut dyn ArrayBuilder {
        macro_rules! pad {
            ($b:expr) => {{
                let len = $b.len();
                debug_assert!(len <= row);
                if len < row {
                    $b.append_nulls(row - len);
                }
                $b
            }};
        }
        match self {
            Self::Text(b) => pad!(b),
            Self::Time(b) => pad!(b),
            Self::Int(b) => pad!(b),
            Self::UInt(b) => pad!(b),
            Self::Float(b) => pad!(b),
            Self::Bool(b) => pad!(b),
        }
    }

    fn append_json(&mut self, value: &Value, count: usize, version: SchemaVersion) -> Option<()> {
        match self {
            Self::Text(b) => b.append_value_n(value.as_str()?, count),
            Self::Time(b) => b.append_value_n(
                crate::event::format::parse_compatible_timestamp(value.as_str()?)?
                    .timestamp_millis(),
                count,
            ),
            Self::Int(b) => b.append_value_n(value.as_i64()?, count),
            Self::UInt(b) => b.append_value_n(value.as_u64()?, count),
            Self::Float(b) => {
                // Dynamic V0 streams distinguish an integer from a float.
                if version != SchemaVersion::V1 && !value.is_f64() {
                    return None;
                }
                b.append_value_n(value.as_f64()?, count)
            }
            Self::Bool(b) => {
                let v = value.as_bool()?;
                for _ in 0..count {
                    b.append_value(v);
                }
            }
        }
        Some(())
    }

    fn append_time(&mut self, time: &LogTime) -> Option<()> {
        match self {
            Self::Time(b) => b.append_value(match time {
                // i64 nanoseconds span 1677..=2262. Euclidean division agrees
                // with chrono's timestamp_millis before 1970 as well.
                LogTime::Epoch(ns) => ns.div_euclid(1_000_000),
                LogTime::Now(s) => {
                    crate::event::format::parse_compatible_timestamp(s)?.timestamp_millis()
                }
            }),
            Self::Text(b) => b.append_value(time.text()),
            _ => return None,
        }
        Some(())
    }

    fn append_id(&mut self, id: &[u8]) -> Option<()> {
        use std::fmt::Write;
        let Self::Text(builder) = self else {
            return None;
        };
        for &byte in id {
            builder.write_str(HEX_PAIRS[usize::from(byte)]).ok()?;
        }
        // Commits the offset for the digits written since the previous value.
        builder.append_value("");
        Some(())
    }
}

/// Two ASCII hex digits per byte. Validate UTF-8 once at compile time.
const HEX_PAIRS: [&str; 256] = {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    const BYTES: [[u8; 2]; 256] = {
        let mut pairs = [[0; 2]; 256];
        let mut i = 0;
        while i < 256 {
            pairs[i] = [DIGITS[i >> 4], DIGITS[i & 15]];
            i += 1;
        }
        pairs
    };
    let mut table = [""; 256];
    let mut i = 0;
    while i < 256 {
        table[i] = match std::str::from_utf8(&BYTES[i]) {
            Ok(pair) => pair,
            Err(_) => panic!("hex digits are ASCII"),
        };
        i += 1;
    }
    table
};

struct LogColumns<'a> {
    schema: &'a HashMap<String, Arc<Field>>,
    columns: rustc_hash::FxHashMap<&'a str, (&'a Arc<Field>, LogBuilder, u64)>,
}

impl<'a> LogColumns<'a> {
    fn at(&mut self, key: &'a str, row: usize) -> Option<(&mut LogBuilder, u64)> {
        use std::collections::hash_map::Entry;
        let (_, column, key_len) = match self.columns.entry(key) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                if key.starts_with('@') || key == crate::event::DEFAULT_TIMESTAMP_KEY {
                    return None;
                }
                let field = self.schema.get(key)?;
                if field.name() != key || !field.is_nullable() {
                    return None;
                }
                entry.insert((
                    field,
                    LogBuilder::new(field)?,
                    string_json_len(key)? as u64 + 2,
                ))
            }
        };
        column.pad_to(row);
        Some((column, *key_len))
    }
}

/// Exact scalar matches against the current stream schema. Each run of a scope resolves and appends
/// every constant column once. Gaps in sparse columns are backfilled as nulls.
pub(crate) fn log_record_batch(
    rows: &[LogRow],
    schema: &HashMap<String, Arc<Field>>,
    version: SchemaVersion,
) -> Option<(RecordBatch, u64)> {
    let mut columns = LogColumns {
        schema,
        columns: Default::default(),
    };
    // Array brackets. Each row contributes its preceding comma, two braces,
    // and one fewer comma than fields, so (2 + key/value totals) per row,
    // less the very first row's preceding comma.
    let mut origin_size = 1;
    let mut start = 0;
    while start < rows.len() {
        let LogRow::Scalar(first) = &rows[start] else {
            return None;
        };
        let count = rows[start..]
            .iter()
            .take_while(
                |r| matches!(r, LogRow::Scalar(log) if Arc::ptr_eq(&log.envelope, &first.envelope)),
            )
            .count();
        for (key, value) in &first.envelope.fields {
            columns
                .at(key, start)?
                .0
                .append_json(value, count, version)?;
        }
        origin_size += count as u64 * (2 + first.envelope.json_fields_len);
        for (i, row) in rows[start..start + count].iter().enumerate() {
            let LogRow::Scalar(log) = row else {
                unreachable!()
            };
            let pos = start + i;
            for (key, time) in TIME_KEYS.into_iter().zip(&log.times) {
                let (builder, key_len) = columns.at(key, pos)?;
                builder.append_time(time)?;
                origin_size += key_len
                    + 2
                    + match time {
                        LogTime::Epoch(_) => super::otel_utils::TIMESTAMP_LEN,
                        LogTime::Now(s) => s.len(),
                    } as u64;
            }
            for (key, value) in &log.fields {
                let (builder, key_len) = columns.at(key, pos)?;
                builder.append_json(value, 1, version)?;
                origin_size += key_len + json_compact_len(value);
            }
            for (key, id) in ID_KEYS.into_iter().zip(&log.ids) {
                let (builder, key_len) = columns.at(key, pos)?;
                builder.append_id(id)?;
                origin_size += key_len + 2 + 2 * id.len() as u64;
            }
        }
        start += count;
    }
    let mut built: Vec<_> = columns.columns.into_values().collect();
    built.sort_unstable_by(|a, b| a.0.name().cmp(b.0.name()));
    let (fields, arrays): (Vec<_>, Vec<ArrayRef>) = built
        .into_iter()
        .map(|(field, mut b, _)| (field.clone(), b.pad_to(rows.len()).finish()))
        .unzip();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).ok()?;
    Some((batch, origin_size))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn object(value: Value) -> Map<String, Value> {
        match value {
            Value::Object(map) => map,
            _ => unreachable!(),
        }
    }

    use crate::otel::logs::flatten_logs_into;
    use crate::utils::json::flatten::FlattenLimits;
    use opentelemetry_proto::tonic::{
        common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value::Value as OtelValue},
        logs::v1::{ResourceLogs, ScopeLogs},
        resource::v1::Resource,
    };

    fn attr(key: &str, value: OtelValue) -> KeyValue {
        KeyValue {
            key: key.into(),
            value: Some(AnyValue { value: Some(value) }),
            ..Default::default()
        }
    }

    fn scalar_request() -> Vec<ResourceLogs> {
        let records: Vec<_> = [1, u64::MAX, i64::MAX as u64, 1 << 63]
            .into_iter()
            .enumerate()
            .map(|(i, ns)| LogRecord {
                time_unix_nano: ns,
                observed_time_unix_nano: ns,
                body: Some(AnyValue {
                    value: Some(OtelValue::StringValue("trace\tERRor café CRITICAL".into())),
                }),
                severity_number: if i == 0 { 9 } else { 0 },
                attributes: if i % 2 == 0 {
                    vec![
                        attr("line\n\"", OtelValue::DoubleValue(-0.125)),
                        attr("attempt", OtelValue::IntValue(-7)),
                        attr("binary", OtelValue::BytesValue(vec![255, 10, 34])),
                    ]
                } else {
                    vec![]
                },
                span_id: if i == 1 { vec![] } else { vec![0xaf; 8] },
                trace_id: (0..16).collect(),
                ..Default::default()
            })
            .collect();
        vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![
                    attr("service.name", OtelValue::StringValue("api\r\n".into())),
                    attr("on", OtelValue::BoolValue(true)),
                ],
                ..Default::default()
            }),
            scope_logs: (0..2)
                .map(|i| ScopeLogs {
                    scope: Some(InstrumentationScope {
                        name: format!("lib{i}"),
                        attributes: vec![attr(
                            if i == 0 { "tenant" } else { "region" },
                            OtelValue::IntValue(i),
                        )],
                        ..Default::default()
                    }),
                    log_records: records.clone(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }]
    }

    fn log_chunks(req: &[ResourceLogs], limits: ChunkLimits) -> Vec<(Vec<LogRow>, usize)> {
        let mut chunks = vec![];
        let mut sink = LogChunker::new(limits, |rows, bytes| {
            chunks.push((rows, bytes));
            Ok::<_, JsonFlattenError>(())
        });
        flatten_logs_into(
            req,
            &mut FlattenBudget::new(FlattenLimits::DEFAULT),
            &mut sink,
        )
        .unwrap();
        sink.chunks.finish().unwrap();
        chunks
    }

    #[test]
    fn known_log_batches_match_row_staging() {
        use crate::{
            event::format::{EventFormat, json::Event},
            utils::arrow::add_parseable_fields,
        };

        let request = scalar_request();
        let mut legacy = vec![];
        flatten_logs_into(
            &request,
            &mut FlattenBudget::new(FlattenLimits::DEFAULT),
            &mut legacy,
        )
        .unwrap();
        assert_eq!(legacy[0]["p_log_category"], "INFO");
        assert_eq!(legacy[1]["p_log_category"], "FATAL");
        let now = chrono::Utc::now();
        let headers = HashMap::from([
            ("collector".into(), "west".into()),
            ("body".into(), "ignored".into()),
        ]);
        for (version, infer_time) in [
            (SchemaVersion::V0, false),
            (SchemaVersion::V1, false),
            (SchemaVersion::V1, true),
        ] {
            let convert = |rows: Vec<Value>, schema: &HashMap<_, _>, fixed: bool| {
                Event {
                    json: Value::Array(rows),
                    p_timestamp: now,
                }
                .into_recordbatch(schema, fixed, None, version, &headers, infer_time)
                .unwrap()
                .0
            };
            let schema: HashMap<_, _> = convert(legacy.clone(), &HashMap::new(), false)
                .schema()
                .fields
                .iter()
                .map(|f| (f.name().clone(), f.clone()))
                .collect();
            // Only the last scope has region. A new field or a conflicting
            // type there must discard already-built columns and replay once.
            for conflict in [false, true] {
                let mut changed = schema.clone();
                if conflict {
                    changed.insert(
                        "region".into(),
                        Arc::new(Field::new("region", DataType::Boolean, true)),
                    );
                } else {
                    changed.remove("region");
                }
                let (rows, _) = log_chunks(&request, CHUNK_LIMITS).pop().unwrap();
                assert!(log_record_batch(&rows, &changed, version).is_none());
                let replay = rows.into_iter().map(LogRow::into_json).collect();
                assert_eq!(
                    convert(replay, &changed, false),
                    convert(legacy.clone(), &changed, false)
                );
            }
            let first_bytes = row_bytes(legacy[0].as_object().unwrap());
            for limits in [
                CHUNK_LIMITS,
                ChunkLimits {
                    rows: 3,
                    bytes: usize::MAX,
                },
                ChunkLimits {
                    rows: usize::MAX,
                    bytes: first_bytes,
                },
                ChunkLimits {
                    rows: usize::MAX,
                    bytes: first_bytes + 1,
                },
            ] {
                let mut expected = vec![];
                let mut old = Chunker::new(limits, |rows, bytes| {
                    expected.push((rows, bytes));
                    Ok::<_, JsonFlattenError>(())
                });
                flatten_logs_into(
                    &request,
                    &mut FlattenBudget::new(FlattenLimits::DEFAULT),
                    &mut old,
                )
                .unwrap();
                old.finish().unwrap();
                let chunks = log_chunks(&request, limits);
                assert_eq!(chunks.len(), expected.len());
                for ((rows, bytes), (old_rows, old_bytes)) in chunks.into_iter().zip(expected) {
                    assert_eq!(bytes, old_bytes);
                    let (batch, origin) =
                        log_record_batch(&rows, &schema, version).expect("all fields known");
                    let batch = add_parseable_fields(batch, now, &headers, &schema).unwrap();
                    let serialized = serde_json::to_vec(&old_rows).unwrap();
                    assert_eq!(origin, serialized.len() as u64);
                    assert_eq!(batch, convert(old_rows.clone(), &schema, false));
                    assert_eq!(batch, convert(old_rows, &schema, true));
                    assert_eq!(
                        serde_json::to_vec(
                            &rows.into_iter().map(LogRow::into_json).collect::<Vec<_>>()
                        )
                        .unwrap(),
                        serialized
                    );
                }
            }
        }
    }

    #[test]
    fn zero_log_timestamps_survive_replay_at_the_captured_instant() {
        let mut req = scalar_request();
        let record = &mut req[0].scope_logs[0].log_records[0];
        record.time_unix_nano = 0;
        record.observed_time_unix_nano = 0;
        let (rows, bytes) = log_chunks(&req, CHUNK_LIMITS).pop().unwrap();
        let LogRow::Scalar(log) = &rows[0] else {
            panic!("expected a scalar log")
        };
        let times: Vec<_> = log.times.iter().map(|t| t.text().into_owned()).collect();
        let replay: Vec<_> = rows.into_iter().map(LogRow::into_json).collect();
        for (key, timestamp) in TIME_KEYS.into_iter().zip(times) {
            assert_eq!(replay[0][key], timestamp);
        }
        assert_eq!(
            bytes,
            replay
                .iter()
                .map(|r| row_bytes(r.as_object().unwrap()))
                .sum::<usize>()
        );
    }

    #[test]
    fn a_late_log_fallback_replays_the_whole_chunk() {
        use opentelemetry_proto::tonic::common::v1::{ArrayValue, KeyValueList};
        for (body, attrs) in [
            (
                Some(OtelValue::StringValue(" {\"message\":{\"k\":42}}".into())),
                vec![],
            ),
            (
                Some(OtelValue::BytesValue(br#"{"message":{"k":42}}"#.to_vec())),
                vec![],
            ),
            (
                Some(OtelValue::KvlistValue(KeyValueList::default())),
                vec![],
            ),
            (
                None,
                vec![attr("list", OtelValue::ArrayValue(ArrayValue::default()))],
            ),
            (
                None,
                vec![attr(
                    "scope_name",
                    OtelValue::StringValue("override".into()),
                )],
            ),
        ] {
            let mut req = scalar_request();
            let last = req[0]
                .scope_logs
                .last_mut()
                .unwrap()
                .log_records
                .last_mut()
                .unwrap();
            last.body = body.map(|v| AnyValue { value: Some(v) });
            last.attributes = attrs;
            let mut expected = vec![];
            flatten_logs_into(
                &req,
                &mut FlattenBudget::new(FlattenLimits::DEFAULT),
                &mut expected,
            )
            .unwrap();
            let (rows, bytes) = log_chunks(&req, CHUNK_LIMITS).pop().unwrap();
            assert!(matches!(rows.first(), Some(LogRow::Scalar(_))));
            assert!(matches!(rows.last(), Some(LogRow::Json(_))));
            assert_eq!(
                bytes,
                expected
                    .iter()
                    .map(|v| row_bytes(v.as_object().unwrap()))
                    .sum::<usize>()
            );
            let replay: Vec<_> = rows.into_iter().map(LogRow::into_json).collect();
            assert_eq!(
                serde_json::to_vec(&replay).unwrap(),
                serde_json::to_vec(&expected).unwrap()
            );
        }
    }

    #[test]
    fn value_is_72_bytes() {
        assert_eq!(VALUE_BYTES, 72);
    }

    #[test]
    fn chunks_are_cut_by_rows_and_by_bytes() {
        let mut chunks: Vec<usize> = Vec::new();
        let mut chunker = Chunker::new(
            ChunkLimits {
                rows: 3,
                bytes: usize::MAX,
            },
            |rows, _| {
                chunks.push(rows.len());
                Ok::<_, JsonFlattenError>(())
            },
        );
        for i in 0..7 {
            chunker.row(object(json!({ "i": i }))).unwrap();
            chunker.record_end();
        }
        chunker.finish().unwrap();
        let staged = chunker.staged();
        drop(chunker);
        assert_eq!(chunks, [3, 3, 1]);
        assert_eq!(staged.rows, 7);
        assert_eq!(staged.records, 7);
        assert_eq!(staged.chunks, 3);

        let row = object(json!({ "a": "x" }));
        let one = row_bytes(&row);
        let mut chunks: Vec<usize> = Vec::new();
        let mut chunker = Chunker::new(
            ChunkLimits {
                rows: usize::MAX,
                bytes: 2 * one,
            },
            |rows, _| {
                chunks.push(rows.len());
                Ok::<_, JsonFlattenError>(())
            },
        );
        for _ in 0..5 {
            chunker.row(row.clone()).unwrap();
        }
        chunker.finish().unwrap();
        drop(chunker);
        assert_eq!(chunks, [2, 2, 1]);
    }

    #[test]
    fn a_record_counts_once_all_its_rows_are_passed_on() {
        let mut fail_at = 2;
        let mut chunker = Chunker::new(
            ChunkLimits {
                rows: 2,
                bytes: usize::MAX,
            },
            |_, _| {
                fail_at -= 1;
                if fail_at == 0 {
                    Err(JsonFlattenError::CannotFlatten)
                } else {
                    Ok(())
                }
            },
        );
        // Record 1: rows 1-3 (second chunk fails); record 0: row 0
        chunker.point(object(json!({ "r": 0 }))).unwrap();
        chunker.record_end();
        chunker.point(object(json!({ "r": 1 }))).unwrap();
        assert_eq!(chunker.staged().records, 1);
        assert_eq!(chunker.staged().points, 2);
        chunker.point(object(json!({ "r": 2 }))).unwrap();
        assert!(chunker.point(object(json!({ "r": 3 }))).is_err());
        assert_eq!(chunker.staged().records, 1);
        assert_eq!(chunker.staged().points, 2);
        assert_eq!(chunker.staged().rows, 2);
    }

    #[test]
    fn records_without_rows_count_when_finished() {
        let mut chunker = Chunker::new(CHUNK_LIMITS, |_, _| Ok::<_, JsonFlattenError>(()));
        chunker.record_end();
        chunker.finish().unwrap();
        let staged = chunker.staged();
        assert_eq!(staged.records, 1);
        assert_eq!(staged.chunks, 0);
    }

    #[test]
    fn row_bytes_counts_the_column_table_of_arrays_of_objects() {
        let objects: Vec<Value> = (0..100).map(|i| json!({ format!("k{i}"): 1 })).collect();
        let row = object(json!({ "exemplars": objects }));
        // 100 distinct keys x 100 elements
        assert!(row_bytes(&row) > 100 * 100 * VALUE_BYTES);
        let same: Vec<Value> = (0..100).map(|_| json!({ "k": 1 })).collect();
        let row = object(json!({ "exemplars": same }));
        assert!(row_bytes(&row) < 100 * 3 * ENTRY_BYTES);
    }
}

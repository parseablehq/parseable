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
use std::sync::Arc;

use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::InstrumentationScope;
use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::ResourceSpans;
use opentelemetry_proto::tonic::trace::v1::Span;
#[cfg(test)]
use opentelemetry_proto::tonic::trace::v1::Status;
use opentelemetry_proto::tonic::trace::v1::TracesData;
use opentelemetry_proto::tonic::trace::v1::span::Event;
use opentelemetry_proto::tonic::trace::v1::span::Link;
use serde_json::{Map, Value};

use crate::metrics::increment_traces_collected_by_date;
use crate::otel::otel_utils::flatten_attributes;
use crate::utils::json::flatten::{json_compact_len, string_json_len};

use super::logs::scalar_attributes;
use super::otel_utils::attribute_capacity;
use super::otel_utils::convert_epoch_nano_to_timestamp;
use super::otel_utils::fit_map;
use super::otel_utils::insert_attributes_fitted;
use super::sink::{
    ENTRY_BYTES, OtelTime, RowSink, VALUE_BYTES, heap_bytes, map_cloned_bytes,
    value_cloned_heap_bytes, value_heap_bytes,
};

pub const OTEL_TRACES_KNOWN_FIELD_LIST: [&str; 32] = [
    "scope_name",
    "scope_version",
    "scope_schema_url",
    "scope_dropped_attributes_count",
    "resource_schema_url",
    "resource_dropped_attributes_count",
    "span_trace_id",
    "span_span_id",
    "span_name",
    "span_parent_span_id",
    "name",
    "span_kind",
    "span_kind_description",
    "span_start_time_unix_nano",
    "span_end_time_unix_nano",
    "span_duration_ns",
    "event_name",
    "event_time_unix_nano",
    "event_duration_ns",
    "event_dropped_attributes_count",
    "link_span_id",
    "link_trace_id",
    "link_dropped_attributes_count",
    "span_dropped_events_count",
    "span_dropped_links_count",
    "span_dropped_attributes_count",
    "span_trace_state",
    "span_flags",
    "span_flags_description",
    "span_status_code",
    "span_status_description",
    "span_status_message",
];
/// Fields every row of one `ScopeSpans` gets from its scope, when it has one
pub fn scope_span_fields(scope: Option<&InstrumentationScope>) -> Map<String, Value> {
    let Some(scope) = scope else {
        return Map::new();
    };
    let capacity = 5 + attribute_capacity(&scope.attributes);
    let mut scope_span_json = Map::with_capacity(capacity);
    scope_span_json.insert("scope_name".to_string(), Value::String(scope.name.clone()));
    scope_span_json.insert(
        "scope_version".to_string(),
        Value::String(scope.version.clone()),
    );
    insert_attributes_fitted(&mut scope_span_json, &scope.attributes, capacity);
    scope_span_json.insert(
        "scope_dropped_attributes_count".to_string(),
        Value::Number(scope.dropped_attributes_count.into()),
    );
    scope_span_json
}

/// Fields every row of one `ResourceSpans` gets, after all others
pub fn resource_span_fields(resource: Option<&Resource>, schema_url: &str) -> Map<String, Value> {
    let capacity = 4 + resource.map_or(0, |resource| attribute_capacity(&resource.attributes));
    let mut resource_span_json = Map::with_capacity(capacity);
    if let Some(resource) = resource {
        insert_attributes_fitted(&mut resource_span_json, &resource.attributes, capacity);
        resource_span_json.insert(
            "resource_dropped_attributes_count".to_string(),
            Value::Number(resource.dropped_attributes_count.into()),
        );
    }
    resource_span_json.insert(
        "resource_schema_url".to_string(),
        Value::String(schema_url.to_string()),
    );
    resource_span_json
}

/// The fields a span row gets from its scope and resource, in the order they are
/// merged over the span's own fields
pub struct SpanParents<'a> {
    pub scope_fields: &'a Map<String, Value>,
    pub scope_schema_url: &'a str,
    pub resource_fields: &'a Map<String, Value>,
}

impl SpanParents<'_> {
    fn finish(&self, mut row: Map<String, Value>) -> Map<String, Value> {
        for (key, value) in self.scope_fields {
            row.insert(key.clone(), value.clone());
        }
        row.insert(
            "scope_schema_url".to_string(),
            Value::String(self.scope_schema_url.to_string()),
        );
        for (key, value) in self.resource_fields {
            row.insert(key.clone(), value.clone());
        }
        row
    }
}

/// Hands the rows of one span to `sink`: one per event, then one per link, each with
/// the span's fields merged over it, or the span's own row when it has neither. Each
/// event or link row is built only once the one before it was handed over.
pub fn span_rows<S: RowSink + ?Sized>(
    span: &Span,
    parents: &SpanParents<'_>,
    sink: &mut S,
) -> Result<(), S::Error> {
    sink.trace_span(span, parents)
}

pub(crate) fn span_rows_fallback<S: RowSink + ?Sized>(
    span: &Span,
    parents: &SpanParents<'_>,
    sink: &mut S,
) -> Result<(), S::Error> {
    // The scope, schema URL and resource fields every row of the span gets
    let extra = parents.scope_fields.len() + 1 + parents.resource_fields.len();
    let span_record_json = flatten_span_fields(span, extra);
    if span.events.is_empty() && span.links.is_empty() {
        sink.row(parents.finish(span_record_json))?;
    } else {
        // Sized so that the merges below never have to grow a row map: a growth
        // rehashes every entry of the row.
        let row_extra = extra + span_record_json.len();
        for event in &span.events {
            let mut row = event_row(event, span.start_time_unix_nano, row_extra);
            for (key, value) in &span_record_json {
                row.insert(key.clone(), value.clone());
            }
            sink.row(parents.finish(row))?;
        }
        for link in &span.links {
            let mut row = link_row(link, row_extra);
            for (key, value) in &span_record_json {
                row.insert(key.clone(), value.clone());
            }
            sink.row(parents.finish(row))?;
        }
    }
    sink.record_end();
    Ok(())
}

/// Hands the rows of every span of `resource_spans` to `sink`, one at a time
pub fn flatten_traces_into<S: RowSink + ?Sized>(
    resource_spans: &[ResourceSpans],
    sink: &mut S,
) -> Result<(), S::Error> {
    for resource_span in resource_spans {
        let resource_fields =
            resource_span_fields(resource_span.resource.as_ref(), &resource_span.schema_url);
        for scope_span in &resource_span.scope_spans {
            let scope_fields = scope_span_fields(scope_span.scope.as_ref());
            let parents = SpanParents {
                scope_fields: &scope_fields,
                scope_schema_url: &scope_span.schema_url,
                resource_fields: &resource_fields,
            };
            sink.trace_scope();
            for span in &scope_span.spans {
                span_rows(span, &parents, sink)?;
            }
        }
    }
    Ok(())
}

/// All rows of `resource_spans` at once, counting the spans for `tenant_id`.
/// Ingestion streams the rows instead, see `flatten_traces_into`.
fn collect_resource_spans(resource_spans: &[ResourceSpans], tenant_id: &str) -> Vec<Value> {
    let mut rows = Vec::new();
    flatten_traces_into(resource_spans, &mut rows).expect("span rows are never refused");
    let spans: usize = resource_spans
        .iter()
        .flat_map(|resource_span| &resource_span.scope_spans)
        .map(|scope_span| scope_span.spans.len())
        .sum();
    let date = chrono::Utc::now().date_naive().to_string();
    increment_traces_collected_by_date(spans as u64, &date, tenant_id);
    rows
}

/// Flattens OpenTelemetry traces from protobuf format
pub fn flatten_otel_traces_protobuf(
    message: &ExportTraceServiceRequest,
    tenant_id: &str,
) -> Vec<Value> {
    collect_resource_spans(&message.resource_spans, tenant_id)
}

/// this function performs the custom flattening of the otel traces event
/// and returns a `Vec` of `Value::Object` of the flattened json
pub fn flatten_otel_traces(message: &TracesData, tenant_id: &str) -> Vec<Value> {
    collect_resource_spans(&message.resource_spans, tenant_id)
}

/// The own fields of the row of one span event; `extra` is the capacity the
/// span, scope and resource fields merged over it will take
fn event_row(event: &Event, span_start_time_unix_nano: u64, extra: usize) -> Map<String, Value> {
    let counted = attribute_capacity(&event.attributes);
    let capacity = 6 + counted + extra;
    let mut event_json = Map::with_capacity(capacity);
    event_json.insert(
        "event_time_unix_nano".to_string(),
        Value::String(convert_epoch_nano_to_timestamp(event.time_unix_nano as i64)),
    );
    // add epoch value of event time in json
    event_json.insert(
        "event_time_unix_nano_epoch".to_string(),
        Value::Number(serde_json::Number::from(event.time_unix_nano)),
    );
    event_json.insert("event_name".to_string(), Value::String(event.name.clone()));

    // Calculate event duration in nanoseconds from span start
    let duration_nanos = event
        .time_unix_nano
        .saturating_sub(span_start_time_unix_nano);
    event_json.insert(
        "event_duration_ns".to_string(),
        Value::Number(serde_json::Number::from(duration_nanos)),
    );

    let before = event_json.len();
    insert_events_attributes(&mut event_json, &event.attributes);
    // Repeated attribute keys must not leave room in the row
    let added = event_json.len() - before;
    fit_map(&mut event_json, capacity, counted, added);
    event_json.insert(
        "event_dropped_attributes_count".to_string(),
        Value::Number(event.dropped_attributes_count.into()),
    );
    event_json
}

/// The own fields of the row of one span link; `extra` is the capacity the span,
/// scope and resource fields merged over it will take
fn link_row(link: &Link, extra: usize) -> Map<String, Value> {
    let counted = attribute_capacity(&link.attributes);
    let capacity = 5 + counted + extra;
    let mut link_json = Map::with_capacity(capacity);
    link_json.insert(
        "link_span_id".to_string(),
        Value::String(hex::encode(&link.span_id)),
    );
    link_json.insert(
        "link_trace_id".to_string(),
        Value::String(hex::encode(&link.trace_id)),
    );

    let before = link_json.len();
    insert_links_attributes(&mut link_json, &link.attributes);
    // Repeated attribute keys must not leave room in the row
    let added = link_json.len() - before;
    fit_map(&mut link_json, capacity, counted, added);
    link_json.insert(
        "link_dropped_attributes_count".to_string(),
        Value::Number(link.dropped_attributes_count.into()),
    );
    link_json
}

#[cfg(test)]
fn flatten_events(events: &[Event], span_start_time_unix_nano: u64) -> Vec<Map<String, Value>> {
    events
        .iter()
        .map(|event| event_row(event, span_start_time_unix_nano, 0))
        .collect()
}

#[cfg(test)]
fn flatten_links(links: &[Link]) -> Vec<Map<String, Value>> {
    links.iter().map(|link| link_row(link, 0)).collect()
}

/// otel trace event has status
/// there is a mapping of status code to status description provided in proto
/// this function fetches the status description from the status code
/// and adds it to the flattened json
#[cfg(test)]
fn flatten_status(status: &Status) -> Map<String, Value> {
    let mut status_json = Map::new();
    status_json.insert(
        "span_status_message".to_string(),
        Value::String(status.message.clone()),
    );
    status_json.insert(
        "span_status_code".to_string(),
        Value::Number(status.code.into()),
    );
    status_json.insert(
        "span_status_description".to_string(),
        Value::String(status_description(status.code).to_string()),
    );

    status_json
}

fn status_description(code: i32) -> &'static str {
    match code {
        0 => "UNSET",
        1 => "OK",
        2 => "ERROR",
        _ => "",
    }
}

/// otel log event has flags
/// there is a mapping of flags to flags description provided in proto
/// this function fetches the flags description from the flags
/// and adds it to the flattened json
#[cfg(test)]
fn flatten_flags(flags: u32) -> Map<String, Value> {
    let mut flags_json = Map::new();
    flags_json.insert("span_flags".to_string(), Value::Number(flags.into()));
    flags_json.insert(
        "span_flags_description".to_string(),
        Value::String(flags_description(flags).to_string()),
    );

    flags_json
}

fn flags_description(flags: u32) -> &'static str {
    match flags {
        0 => "DO_NOT_USE",
        255 => "TRACE_FLAGS_MASK",
        256 => "CONTEXT_HAS_IS_REMOTE_MASK",
        512 => "CONTEXT_IS_REMOTE_MASK",
        _ => "",
    }
}

/// otel span event has kind
/// there is a mapping of kind to kind description provided in proto
/// this function fetches the kind description from the kind
/// and adds it to the flattened json
#[cfg(test)]
fn flatten_kind(kind: i32) -> Map<String, Value> {
    let mut kind_json = Map::new();
    kind_json.insert("span_kind".to_string(), Value::Number(kind.into()));
    kind_json.insert(
        "span_kind_description".to_string(),
        Value::String(kind_description(kind).to_string()),
    );

    kind_json
}

fn kind_description(kind: i32) -> &'static str {
    match kind {
        0 => "UNSPECIFIED",
        1 => "INTERNAL",
        2 => "SERVER",
        3 => "CLIENT",
        4 => "PRODUCER",
        5 => "CONSUMER",
        _ => "",
    }
}

/// The fields of one span that every row of it gets; `extra` is the capacity the
/// scope and resource fields merged over it will take
fn flatten_span_fields(span_record: &Span, extra: usize) -> Map<String, Value> {
    // The span's own 20 fields (the status adds 3 of them), its attributes, and
    // the scope and resource fields merged into the span's own row
    let capacity = 20 + attribute_capacity(&span_record.attributes) + extra;
    let mut span_record_json = Map::with_capacity(capacity);
    span_record_json.insert(
        "span_trace_id".to_string(),
        Value::String(hex::encode(&span_record.trace_id)),
    );
    span_record_json.insert(
        "span_span_id".to_string(),
        Value::String(hex::encode(&span_record.span_id)),
    );
    span_record_json.insert(
        "span_trace_state".to_string(),
        Value::String(span_record.trace_state.clone()),
    );
    span_record_json.insert(
        "span_parent_span_id".to_string(),
        Value::String(hex::encode(&span_record.parent_span_id)),
    );
    // The flags, kind and status fields are inserted directly: a map of their
    // own only to be merged into this one bought their keys a second hash
    span_record_json.insert(
        "span_flags".to_string(),
        Value::Number(span_record.flags.into()),
    );
    span_record_json.insert(
        "span_flags_description".to_string(),
        Value::String(flags_description(span_record.flags).to_string()),
    );
    span_record_json.insert(
        "span_name".to_string(),
        Value::String(span_record.name.clone()),
    );
    span_record_json.insert(
        "span_kind".to_string(),
        Value::Number(span_record.kind.into()),
    );
    span_record_json.insert(
        "span_kind_description".to_string(),
        Value::String(kind_description(span_record.kind).to_string()),
    );
    span_record_json.insert(
        "span_start_time_unix_nano".to_string(),
        Value::String(convert_epoch_nano_to_timestamp(
            span_record.start_time_unix_nano as i64,
        )),
    );
    // add epoch value of start time in json
    span_record_json.insert(
        "span_start_time_unix_nano_epoch".to_string(),
        Value::Number(serde_json::Number::from(span_record.start_time_unix_nano)),
    );
    span_record_json.insert(
        "span_end_time_unix_nano".to_string(),
        Value::String(convert_epoch_nano_to_timestamp(
            span_record.end_time_unix_nano as i64,
        )),
    );
    // add epoch value of end time in json
    span_record_json.insert(
        "span_end_time_unix_nano_epoch".to_string(),
        Value::Number(serde_json::Number::from(span_record.end_time_unix_nano)),
    );

    // Calculate span duration in nanoseconds
    let duration_nanos = span_record
        .end_time_unix_nano
        .saturating_sub(span_record.start_time_unix_nano);
    span_record_json.insert(
        "span_duration_ns".to_string(),
        Value::Number(serde_json::Number::from(duration_nanos)),
    );

    insert_attributes_fitted(&mut span_record_json, &span_record.attributes, capacity);
    span_record_json.insert(
        "span_dropped_attributes_count".to_string(),
        Value::Number(span_record.dropped_attributes_count.into()),
    );
    span_record_json.insert(
        "span_dropped_events_count".to_string(),
        Value::Number(span_record.dropped_events_count.into()),
    );

    span_record_json.insert(
        "span_dropped_links_count".to_string(),
        Value::Number(span_record.dropped_links_count.into()),
    );
    if let Some(status) = &span_record.status {
        span_record_json.insert(
            "span_status_message".to_string(),
            Value::String(status.message.clone()),
        );
        span_record_json.insert(
            "span_status_code".to_string(),
            Value::Number(status.code.into()),
        );
        span_record_json.insert(
            "span_status_description".to_string(),
            Value::String(status_description(status.code).to_string()),
        );
    }
    span_record_json
}

/// The rows of one span without its scope and resource fields
#[cfg(test)]
fn flatten_span_record(span_record: &Span) -> Vec<Map<String, Value>> {
    let empty = Map::new();
    let parents = SpanParents {
        scope_fields: &empty,
        scope_schema_url: "",
        resource_fields: &empty,
    };
    let mut rows = Vec::new();
    span_rows(span_record, &parents, &mut rows).expect("span rows are never refused");
    rows.into_iter()
        .map(|row| {
            let Value::Object(mut row) = row else {
                unreachable!("rows are objects")
            };
            row.shift_remove("scope_schema_url");
            row
        })
        .collect()
}

pub fn insert_events_attributes(map: &mut Map<String, Value>, attributes: &[KeyValue]) {
    let attributes_json = flatten_attributes(attributes);
    for (key, value) in attributes_json {
        map.insert(format!("event_{}", key), value);
    }
}

pub fn insert_links_attributes(map: &mut Map<String, Value>, attributes: &[KeyValue]) {
    let attributes_json = flatten_attributes(attributes);
    for (key, value) in attributes_json {
        map.insert(format!("link_{}", key), value);
    }
}

pub(crate) const SPAN_ID_KEYS: [&str; 3] = ["span_trace_id", "span_span_id", "span_parent_span_id"];
pub(crate) const SPAN_TIME_KEYS: [&str; 2] =
    ["span_start_time_unix_nano", "span_end_time_unix_nano"];
pub(crate) const LINK_ID_KEYS: [&str; 2] = ["link_span_id", "link_trace_id"];

fn trace_fixed_key(key: &str) -> bool {
    matches!(
        key,
        "span_trace_id"
            | "span_span_id"
            | "span_trace_state"
            | "span_parent_span_id"
            | "span_flags"
            | "span_flags_description"
            | "span_name"
            | "span_kind"
            | "span_kind_description"
            | "span_start_time_unix_nano"
            | "span_start_time_unix_nano_epoch"
            | "span_end_time_unix_nano"
            | "span_end_time_unix_nano_epoch"
            | "span_duration_ns"
            | "span_dropped_attributes_count"
            | "span_dropped_events_count"
            | "span_dropped_links_count"
            | "span_status_message"
            | "span_status_code"
            | "span_status_description"
            | "event_time_unix_nano"
            | "event_time_unix_nano_epoch"
            | "event_name"
            | "event_duration_ns"
            | "event_dropped_attributes_count"
            | "link_span_id"
            | "link_trace_id"
            | "link_dropped_attributes_count"
            | "scope_schema_url"
    )
}

#[inline]
fn scalar_value(value: &Value) -> bool {
    matches!(value, Value::String(_) | Value::Bool(_) | Value::Number(_))
}

#[inline]
fn entry_bytes(key_len: usize, value_cap: usize) -> usize {
    ENTRY_BYTES + heap_bytes(key_len) + heap_bytes(value_cap)
}

#[inline]
fn value_arrow_data_bytes(value: &Value) -> usize {
    match value {
        Value::String(s) => s.len(),
        _ => 0,
    }
}

/// Disjoint scope, `scope_schema_url`, and resource fields shared by every span
/// (and its events/links) in one `ScopeSpans`.
pub(crate) struct TraceEnvelope {
    pub(crate) fields: Map<String, Value>,
    scope_len: usize,
    pub(crate) bytes: usize,
    pub(crate) json_fields_len: u64,
    pub(crate) arrow_data_bytes: usize,
}

impl TraceEnvelope {
    pub(crate) fn new(parents: &SpanParents<'_>) -> Option<Self> {
        if parents
            .scope_fields
            .keys()
            .any(|k| parents.resource_fields.contains_key(k))
            || parents
                .scope_fields
                .keys()
                .chain(parents.resource_fields.keys())
                .any(|k| trace_fixed_key(k))
            || !parents.scope_fields.values().all(scalar_value)
            || !parents.resource_fields.values().all(scalar_value)
        {
            return None;
        }
        let mut fields =
            Map::with_capacity(parents.scope_fields.len() + 1 + parents.resource_fields.len());
        for (k, v) in parents.scope_fields {
            fields.insert(k.clone(), v.clone());
        }
        fields.insert(
            "scope_schema_url".to_string(),
            Value::String(parents.scope_schema_url.to_string()),
        );
        for (k, v) in parents.resource_fields {
            fields.insert(k.clone(), v.clone());
        }
        let bytes = map_cloned_bytes(&fields);
        let mut json_fields_len = 0u64;
        let mut arrow_data_bytes = 0usize;
        for (k, v) in &fields {
            json_fields_len = json_fields_len
                .checked_add(string_json_len(k)? as u64 + 2 + json_compact_len(v))?;
            arrow_data_bytes += value_arrow_data_bytes(v);
        }
        Some(Self {
            fields,
            scope_len: parents.scope_fields.len(),
            bytes,
            json_fields_len,
            arrow_data_bytes,
        })
    }

    pub(crate) fn matches_parents(&self, parents: &SpanParents<'_>) -> bool {
        if self.scope_len != parents.scope_fields.len()
            || self.fields.len() != parents.scope_fields.len() + 1 + parents.resource_fields.len()
        {
            return false;
        }
        let mut iter = self.fields.iter();
        for (ek, ev) in parents.scope_fields {
            let Some((k, v)) = iter.next() else {
                return false;
            };
            if k != ek || v != ev {
                return false;
            }
        }
        let Some((url_k, url_v)) = iter.next() else {
            return false;
        };
        if url_k != "scope_schema_url" || url_v.as_str() != Some(parents.scope_schema_url) {
            return false;
        }
        for (ek, ev) in parents.resource_fields {
            let Some((k, v)) = iter.next() else {
                return false;
            };
            if k != ek || v != ev {
                return false;
            }
        }
        iter.next().is_none()
    }
}

/// One span's own fields plus a shared reference to its scope/resource envelope.
/// Shared via `Arc` across all event and link rows of the same span.
pub(crate) struct ScalarSpan {
    pub(crate) envelope: Arc<TraceEnvelope>,
    pub(crate) ids: [Vec<u8>; 3],
    pub(crate) trace_state: String,
    pub(crate) flags: u32,
    pub(crate) flags_description: &'static str,
    pub(crate) name: String,
    pub(crate) kind: i32,
    pub(crate) kind_description: &'static str,
    pub(crate) times: [OtelTime; 2],
    pub(crate) start_epoch: u64,
    pub(crate) end_epoch: u64,
    pub(crate) duration_ns: u64,
    pub(crate) attrs: Vec<(String, Value)>,
    pub(crate) dropped_attributes_count: u32,
    pub(crate) dropped_events_count: u32,
    pub(crate) dropped_links_count: u32,
    pub(crate) status: Option<(String, i32, &'static str)>,
}

impl ScalarSpan {
    pub(crate) fn try_new(span: &Span, envelope: &Arc<TraceEnvelope>) -> Option<Self> {
        if !matches!(span.trace_id.len(), 0 | 16)
            || !matches!(span.span_id.len(), 0 | 8)
            || !matches!(span.parent_span_id.len(), 0 | 8)
            || !scalar_attributes(&span.attributes)
        {
            return None;
        }
        let flattened = flatten_attributes(&span.attributes);
        if flattened
            .keys()
            .any(|k| trace_fixed_key(k) || envelope.fields.contains_key(k))
        {
            return None;
        }
        let attrs: Vec<(String, Value)> = flattened.into_iter().collect();
        let duration_ns = span
            .end_time_unix_nano
            .saturating_sub(span.start_time_unix_nano);
        let status = span
            .status
            .as_ref()
            .map(|s| (s.message.clone(), s.code, status_description(s.code)));
        Some(Self {
            envelope: Arc::clone(envelope),
            ids: [
                span.trace_id.clone(),
                span.span_id.clone(),
                span.parent_span_id.clone(),
            ],
            trace_state: span.trace_state.clone(),
            flags: span.flags,
            flags_description: flags_description(span.flags),
            name: span.name.clone(),
            kind: span.kind,
            kind_description: kind_description(span.kind),
            times: [
                OtelTime::new(span.start_time_unix_nano),
                OtelTime::new(span.end_time_unix_nano),
            ],
            start_epoch: span.start_time_unix_nano,
            end_epoch: span.end_time_unix_nano,
            duration_ns,
            attrs,
            dropped_attributes_count: span.dropped_attributes_count,
            dropped_events_count: span.dropped_events_count,
            dropped_links_count: span.dropped_links_count,
            status,
        })
    }

    fn span_fields_bytes(&self, cloned: bool) -> usize {
        let mut bytes = 0usize;
        for (key, id) in SPAN_ID_KEYS.into_iter().zip(&self.ids) {
            bytes += entry_bytes(key.len(), id.len() * 2);
        }
        bytes += entry_bytes("span_trace_state".len(), self.trace_state.len());
        bytes += entry_bytes("span_flags".len(), 0);
        bytes += entry_bytes("span_flags_description".len(), self.flags_description.len());
        bytes += entry_bytes("span_name".len(), self.name.len());
        bytes += entry_bytes("span_kind".len(), 0);
        bytes += entry_bytes("span_kind_description".len(), self.kind_description.len());
        for (key, time) in SPAN_TIME_KEYS.into_iter().zip(&self.times) {
            let cap = if cloned { time.len() } else { time.capacity() };
            bytes += entry_bytes(key.len(), cap);
        }
        bytes += entry_bytes("span_start_time_unix_nano_epoch".len(), 0);
        bytes += entry_bytes("span_end_time_unix_nano_epoch".len(), 0);
        bytes += entry_bytes("span_duration_ns".len(), 0);
        for (k, v) in &self.attrs {
            let vh = if cloned {
                value_cloned_heap_bytes(v)
            } else {
                value_heap_bytes(v)
            };
            bytes += ENTRY_BYTES + heap_bytes(k.len()) + vh;
        }
        bytes += entry_bytes("span_dropped_attributes_count".len(), 0);
        bytes += entry_bytes("span_dropped_events_count".len(), 0);
        bytes += entry_bytes("span_dropped_links_count".len(), 0);
        if let Some((msg, _, desc)) = &self.status {
            bytes += entry_bytes("span_status_message".len(), msg.len());
            bytes += entry_bytes("span_status_code".len(), 0);
            bytes += entry_bytes("span_status_description".len(), desc.len());
        }
        bytes
    }

    pub(crate) fn bare_row_bytes(&self) -> usize {
        VALUE_BYTES + self.envelope.bytes + self.span_fields_bytes(false)
    }

    pub(crate) fn cloned_span_bytes(&self) -> usize {
        self.span_fields_bytes(true)
    }

    pub(crate) fn arrow_data_bytes(&self) -> usize {
        let mut bytes = self.ids.iter().map(|id| id.len() * 2).sum::<usize>()
            + self.trace_state.len()
            + self.flags_description.len()
            + self.name.len()
            + self.kind_description.len()
            + self.times.iter().map(OtelTime::len).sum::<usize>()
            + self
                .attrs
                .iter()
                .map(|(_, v)| value_arrow_data_bytes(v))
                .sum::<usize>();
        if let Some((msg, _, desc)) = &self.status {
            bytes += msg.len() + desc.len();
        }
        bytes
    }

    fn insert_span_fields_into(&self, map: &mut Map<String, Value>) {
        map.insert(
            "span_trace_id".to_string(),
            Value::String(hex::encode(&self.ids[0])),
        );
        map.insert(
            "span_span_id".to_string(),
            Value::String(hex::encode(&self.ids[1])),
        );
        map.insert(
            "span_trace_state".to_string(),
            Value::String(self.trace_state.clone()),
        );
        map.insert(
            "span_parent_span_id".to_string(),
            Value::String(hex::encode(&self.ids[2])),
        );
        map.insert("span_flags".to_string(), Value::Number(self.flags.into()));
        map.insert(
            "span_flags_description".to_string(),
            Value::String(self.flags_description.to_string()),
        );
        map.insert("span_name".to_string(), Value::String(self.name.clone()));
        map.insert("span_kind".to_string(), Value::Number(self.kind.into()));
        map.insert(
            "span_kind_description".to_string(),
            Value::String(self.kind_description.to_string()),
        );
        map.insert(
            "span_start_time_unix_nano".to_string(),
            Value::String(self.times[0].text().into_owned()),
        );
        map.insert(
            "span_start_time_unix_nano_epoch".to_string(),
            Value::Number(serde_json::Number::from(self.start_epoch)),
        );
        map.insert(
            "span_end_time_unix_nano".to_string(),
            Value::String(self.times[1].text().into_owned()),
        );
        map.insert(
            "span_end_time_unix_nano_epoch".to_string(),
            Value::Number(serde_json::Number::from(self.end_epoch)),
        );
        map.insert(
            "span_duration_ns".to_string(),
            Value::Number(serde_json::Number::from(self.duration_ns)),
        );
        for (k, v) in &self.attrs {
            map.insert(k.clone(), v.clone());
        }
        map.insert(
            "span_dropped_attributes_count".to_string(),
            Value::Number(self.dropped_attributes_count.into()),
        );
        map.insert(
            "span_dropped_events_count".to_string(),
            Value::Number(self.dropped_events_count.into()),
        );
        map.insert(
            "span_dropped_links_count".to_string(),
            Value::Number(self.dropped_links_count.into()),
        );
        if let Some((msg, code, desc)) = &self.status {
            map.insert(
                "span_status_message".to_string(),
                Value::String(msg.clone()),
            );
            map.insert(
                "span_status_code".to_string(),
                Value::Number((*code).into()),
            );
            map.insert(
                "span_status_description".to_string(),
                Value::String((*desc).to_string()),
            );
        }
    }

    pub(crate) fn into_json(self) -> Value {
        let mut row = Map::with_capacity(20 + self.attrs.len() + self.envelope.fields.len());
        row.insert(
            "span_trace_id".to_string(),
            Value::String(hex::encode(&self.ids[0])),
        );
        row.insert(
            "span_span_id".to_string(),
            Value::String(hex::encode(&self.ids[1])),
        );
        row.insert(
            "span_trace_state".to_string(),
            Value::String(self.trace_state),
        );
        row.insert(
            "span_parent_span_id".to_string(),
            Value::String(hex::encode(&self.ids[2])),
        );
        row.insert("span_flags".to_string(), Value::Number(self.flags.into()));
        row.insert(
            "span_flags_description".to_string(),
            Value::String(self.flags_description.to_string()),
        );
        row.insert("span_name".to_string(), Value::String(self.name));
        row.insert("span_kind".to_string(), Value::Number(self.kind.into()));
        row.insert(
            "span_kind_description".to_string(),
            Value::String(self.kind_description.to_string()),
        );
        let [start_time, end_time] = self.times;
        row.insert(
            "span_start_time_unix_nano".to_string(),
            Value::String(start_time.into_string()),
        );
        row.insert(
            "span_start_time_unix_nano_epoch".to_string(),
            Value::Number(serde_json::Number::from(self.start_epoch)),
        );
        row.insert(
            "span_end_time_unix_nano".to_string(),
            Value::String(end_time.into_string()),
        );
        row.insert(
            "span_end_time_unix_nano_epoch".to_string(),
            Value::Number(serde_json::Number::from(self.end_epoch)),
        );
        row.insert(
            "span_duration_ns".to_string(),
            Value::Number(serde_json::Number::from(self.duration_ns)),
        );
        for (k, v) in self.attrs {
            row.insert(k, v);
        }
        row.insert(
            "span_dropped_attributes_count".to_string(),
            Value::Number(self.dropped_attributes_count.into()),
        );
        row.insert(
            "span_dropped_events_count".to_string(),
            Value::Number(self.dropped_events_count.into()),
        );
        row.insert(
            "span_dropped_links_count".to_string(),
            Value::Number(self.dropped_links_count.into()),
        );
        if let Some((msg, code, desc)) = self.status {
            row.insert("span_status_message".to_string(), Value::String(msg));
            row.insert("span_status_code".to_string(), Value::Number(code.into()));
            row.insert(
                "span_status_description".to_string(),
                Value::String(desc.to_string()),
            );
        }
        for (k, v) in &self.envelope.fields {
            row.insert(k.clone(), v.clone());
        }
        Value::Object(row)
    }
}

pub(crate) struct ScalarSpanEvent {
    pub(crate) span: Arc<ScalarSpan>,
    pub(crate) time: OtelTime,
    pub(crate) time_epoch: u64,
    pub(crate) name: String,
    pub(crate) duration_ns: u64,
    pub(crate) attrs: Vec<(String, Value)>,
    pub(crate) dropped_attributes_count: u32,
}

impl ScalarSpanEvent {
    pub(crate) fn try_new(
        event: &Event,
        span_start_time_unix_nano: u64,
        span: &Arc<ScalarSpan>,
    ) -> Option<Self> {
        if !scalar_attributes(&event.attributes) {
            return None;
        }
        let flattened = flatten_attributes(&event.attributes);
        let mut attrs = Vec::with_capacity(flattened.len());
        for (k, v) in flattened {
            let prefixed = format!("event_{k}");
            if trace_fixed_key(&prefixed)
                || span.envelope.fields.contains_key(&prefixed)
                || span.attrs.iter().any(|(sk, _)| sk == &prefixed)
            {
                return None;
            }
            attrs.push((prefixed, v));
        }
        Some(Self {
            span: Arc::clone(span),
            time: OtelTime::new(event.time_unix_nano),
            time_epoch: event.time_unix_nano,
            name: event.name.clone(),
            duration_ns: event
                .time_unix_nano
                .saturating_sub(span_start_time_unix_nano),
            attrs,
            dropped_attributes_count: event.dropped_attributes_count,
        })
    }

    pub(crate) fn row_bytes(&self) -> usize {
        let mut local = entry_bytes("event_time_unix_nano".len(), self.time.capacity())
            + entry_bytes("event_time_unix_nano_epoch".len(), 0)
            + entry_bytes("event_name".len(), self.name.len())
            + entry_bytes("event_duration_ns".len(), 0)
            + entry_bytes("event_dropped_attributes_count".len(), 0);
        for (k, v) in &self.attrs {
            local += ENTRY_BYTES + heap_bytes(k.capacity()) + value_heap_bytes(v);
        }
        VALUE_BYTES + local + self.span.cloned_span_bytes() + self.span.envelope.bytes
    }

    pub(crate) fn arrow_data_bytes(&self) -> usize {
        self.time.len()
            + self.name.len()
            + self
                .attrs
                .iter()
                .map(|(_, v)| value_arrow_data_bytes(v))
                .sum::<usize>()
    }

    pub(crate) fn into_json(self) -> Value {
        let mut row = Map::with_capacity(
            6 + self.attrs.len() + 20 + self.span.attrs.len() + self.span.envelope.fields.len(),
        );
        row.insert(
            "event_time_unix_nano".to_string(),
            Value::String(self.time.into_string()),
        );
        row.insert(
            "event_time_unix_nano_epoch".to_string(),
            Value::Number(serde_json::Number::from(self.time_epoch)),
        );
        row.insert("event_name".to_string(), Value::String(self.name));
        row.insert(
            "event_duration_ns".to_string(),
            Value::Number(serde_json::Number::from(self.duration_ns)),
        );
        for (k, v) in self.attrs {
            row.insert(k, v);
        }
        row.insert(
            "event_dropped_attributes_count".to_string(),
            Value::Number(self.dropped_attributes_count.into()),
        );
        self.span.insert_span_fields_into(&mut row);
        for (k, v) in &self.span.envelope.fields {
            row.insert(k.clone(), v.clone());
        }
        Value::Object(row)
    }
}

pub(crate) struct ScalarSpanLink {
    pub(crate) span: Arc<ScalarSpan>,
    pub(crate) ids: [Vec<u8>; 2],
    pub(crate) attrs: Vec<(String, Value)>,
    pub(crate) dropped_attributes_count: u32,
}

impl ScalarSpanLink {
    pub(crate) fn try_new(link: &Link, span: &Arc<ScalarSpan>) -> Option<Self> {
        if !matches!(link.span_id.len(), 0 | 8)
            || !matches!(link.trace_id.len(), 0 | 16)
            || !scalar_attributes(&link.attributes)
        {
            return None;
        }
        let flattened = flatten_attributes(&link.attributes);
        let mut attrs = Vec::with_capacity(flattened.len());
        for (k, v) in flattened {
            let prefixed = format!("link_{k}");
            if trace_fixed_key(&prefixed)
                || span.envelope.fields.contains_key(&prefixed)
                || span.attrs.iter().any(|(sk, _)| sk == &prefixed)
            {
                return None;
            }
            attrs.push((prefixed, v));
        }
        Some(Self {
            span: Arc::clone(span),
            ids: [link.span_id.clone(), link.trace_id.clone()],
            attrs,
            dropped_attributes_count: link.dropped_attributes_count,
        })
    }

    pub(crate) fn row_bytes(&self) -> usize {
        let mut local = entry_bytes("link_span_id".len(), self.ids[0].len() * 2)
            + entry_bytes("link_trace_id".len(), self.ids[1].len() * 2)
            + entry_bytes("link_dropped_attributes_count".len(), 0);
        for (k, v) in &self.attrs {
            local += ENTRY_BYTES + heap_bytes(k.capacity()) + value_heap_bytes(v);
        }
        VALUE_BYTES + local + self.span.cloned_span_bytes() + self.span.envelope.bytes
    }

    pub(crate) fn arrow_data_bytes(&self) -> usize {
        self.ids.iter().map(|id| id.len() * 2).sum::<usize>()
            + self
                .attrs
                .iter()
                .map(|(_, v)| value_arrow_data_bytes(v))
                .sum::<usize>()
    }

    pub(crate) fn into_json(self) -> Value {
        let mut row = Map::with_capacity(
            5 + self.attrs.len() + 20 + self.span.attrs.len() + self.span.envelope.fields.len(),
        );
        row.insert(
            "link_span_id".to_string(),
            Value::String(hex::encode(&self.ids[0])),
        );
        row.insert(
            "link_trace_id".to_string(),
            Value::String(hex::encode(&self.ids[1])),
        );
        for (k, v) in self.attrs {
            row.insert(k, v);
        }
        row.insert(
            "link_dropped_attributes_count".to_string(),
            Value::Number(self.dropped_attributes_count.into()),
        );
        self.span.insert_span_fields_into(&mut row);
        for (k, v) in &self.span.envelope.fields {
            row.insert(k.clone(), v.clone());
        }
        Value::Object(row)
    }
}

pub(crate) fn event_row_with_span(
    event: &Event,
    span_start_time_unix_nano: u64,
    span: &ScalarSpan,
) -> Map<String, Value> {
    let extra = 20 + span.attrs.len() + span.envelope.fields.len();
    let mut row = event_row(event, span_start_time_unix_nano, extra);
    span.insert_span_fields_into(&mut row);
    for (k, v) in &span.envelope.fields {
        row.insert(k.clone(), v.clone());
    }
    row
}

pub(crate) fn link_row_with_span(link: &Link, span: &ScalarSpan) -> Map<String, Value> {
    let extra = 20 + span.attrs.len() + span.envelope.fields.len();
    let mut row = link_row(link, extra);
    span.insert_span_fields_into(&mut row);
    for (k, v) in &span.envelope.fields {
        row.insert(k.clone(), v.clone());
    }
    row
}

#[cfg(test)]
mod tests {
    use crate::parseable::DEFAULT_TENANT;

    use super::*;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, EntityRef, KeyValue};
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, TracesData};

    /// Helper function to create a sample trace ID
    fn sample_trace_id() -> Vec<u8> {
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
    }

    /// Helper function to create a sample span ID
    fn sample_span_id() -> Vec<u8> {
        vec![1, 2, 3, 4, 5, 6, 7, 8]
    }

    /// Helper function to create sample attributes
    fn sample_attributes() -> Vec<KeyValue> {
        vec![
            KeyValue {
                key: "service.name".to_string(),
                value: Some(AnyValue {
                    value: Some(
                        opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(
                            "test-service".to_string(),
                        ),
                    ),
                }),
                key_strindex: 0,
            },
            KeyValue {
                key: "http.method".to_string(),
                value: Some(AnyValue {
                    value: Some(
                        opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(
                            "GET".to_string(),
                        ),
                    ),
                }),
                key_strindex: 0,
            },
        ]
    }

    #[test]
    fn test_flatten_status_code_mapping() {
        // Test that status codes are correctly mapped to descriptions
        let test_cases = vec![
            (0, "UNSET"),
            (1, "OK"),
            (2, "ERROR"),
            (999, ""), // Unknown status code should return empty string
        ];

        for (code, expected_description) in test_cases {
            let status = Status {
                message: "Test message".to_string(),
                code,
            };

            let result = flatten_status(&status);

            assert_eq!(
                result.get("span_status_code").unwrap(),
                &Value::Number(code.into()),
                "Status code should be preserved"
            );
            assert_eq!(
                result.get("span_status_description").unwrap(),
                &Value::String(expected_description.to_string()),
                "Status description should match expected value for code {}",
                code
            );
            assert_eq!(
                result.get("span_status_message").unwrap(),
                &Value::String("Test message".to_string()),
                "Status message should be preserved"
            );
        }
    }

    #[test]
    fn test_flatten_span_kind_mapping() {
        // Test that span kinds are correctly mapped to descriptions
        let test_cases = vec![
            (0, "UNSPECIFIED"),
            (1, "INTERNAL"),
            (2, "SERVER"),
            (3, "CLIENT"),
            (4, "PRODUCER"),
            (5, "CONSUMER"),
            (999, ""), // Unknown kind should return empty string
        ];

        for (kind, expected_description) in test_cases {
            let result = flatten_kind(kind);

            assert_eq!(
                result.get("span_kind").unwrap(),
                &Value::Number(kind.into()),
                "Span kind should be preserved"
            );
            assert_eq!(
                result.get("span_kind_description").unwrap(),
                &Value::String(expected_description.to_string()),
                "Span kind description should match expected value for kind {}",
                kind
            );
        }
    }

    #[test]
    fn test_flatten_flags_mapping() {
        // Test that flags are correctly mapped to descriptions
        let test_cases = vec![
            (0, "DO_NOT_USE"),
            (255, "TRACE_FLAGS_MASK"),
            (256, "CONTEXT_HAS_IS_REMOTE_MASK"),
            (512, "CONTEXT_IS_REMOTE_MASK"),
            (999, ""), // Unknown flag should return empty string
        ];

        for (flags, expected_description) in test_cases {
            let result = flatten_flags(flags);

            assert_eq!(
                result.get("span_flags").unwrap(),
                &Value::Number(flags.into()),
                "Span flags should be preserved"
            );
            assert_eq!(
                result.get("span_flags_description").unwrap(),
                &Value::String(expected_description.to_string()),
                "Span flags description should match expected value for flags {}",
                flags
            );
        }
    }

    #[test]
    fn test_flatten_events_structure() {
        // Test that events are properly flattened with all expected fields
        let events = vec![
            Event {
                time_unix_nano: 1640995200000000000,
                name: "request.start".to_string(),
                attributes: sample_attributes(),
                dropped_attributes_count: 2,
            },
            Event {
                time_unix_nano: 1640995201000000000,
                name: "request.end".to_string(),
                attributes: vec![],
                dropped_attributes_count: 0,
            },
        ];

        let result = flatten_events(&events, 1640995200000000000);

        assert_eq!(result.len(), 2, "Should have two flattened events");

        // Check first event
        let first_event = &result[0];
        assert!(
            first_event.contains_key("event_time_unix_nano"),
            "Should contain timestamp"
        );
        assert_eq!(
            first_event.get("event_name").unwrap(),
            &Value::String("request.start".to_string()),
            "Event name should be preserved"
        );
        assert_eq!(
            first_event.get("event_dropped_attributes_count").unwrap(),
            &Value::Number(2.into()),
            "Dropped attributes count should be preserved"
        );
        assert!(
            first_event.contains_key("event_service.name"),
            "Should contain flattened attributes"
        );

        // Check second event
        let second_event = &result[1];
        assert_eq!(
            second_event.get("event_name").unwrap(),
            &Value::String("request.end".to_string()),
            "Second event name should be preserved"
        );
        assert_eq!(
            second_event.get("event_dropped_attributes_count").unwrap(),
            &Value::Number(0.into()),
            "Second event dropped count should be zero"
        );
    }

    #[test]
    fn test_flatten_links_structure() {
        // Test that links are properly flattened with all expected fields
        let links = vec![Link {
            trace_id: sample_trace_id(),
            span_id: sample_span_id(),
            trace_state: "state1".to_string(),
            attributes: sample_attributes(),
            dropped_attributes_count: 1,
            flags: 0,
        }];

        let result = flatten_links(&links);

        assert_eq!(result.len(), 1, "Should have one flattened link");

        let link = &result[0];
        assert_eq!(
            link.get("link_trace_id").unwrap(),
            &Value::String("0102030405060708090a0b0c0d0e0f10".to_string()),
            "Trace ID should be hex encoded"
        );
        assert_eq!(
            link.get("link_span_id").unwrap(),
            &Value::String("0102030405060708".to_string()),
            "Span ID should be hex encoded"
        );
        assert_eq!(
            link.get("link_dropped_attributes_count").unwrap(),
            &Value::Number(1.into()),
            "Dropped attributes count should be preserved"
        );
        assert!(
            link.contains_key("link_service.name"),
            "Should contain flattened attributes"
        );
    }

    #[test]
    fn test_flatten_span_record_with_events_and_links() {
        // Test that span records with events and links are properly flattened
        let span = Span {
            trace_id: sample_trace_id(),
            span_id: sample_span_id(),
            trace_state: "test-state".to_string(),
            parent_span_id: vec![],
            flags: 0,
            name: "test-span".to_string(),
            kind: 2, // SERVER
            start_time_unix_nano: 1640995200000000000,
            end_time_unix_nano: 1640995201000000000,
            attributes: sample_attributes(),
            dropped_attributes_count: 0,
            events: vec![Event {
                time_unix_nano: 1640995200500000000,
                name: "middleware".to_string(),
                attributes: vec![],
                dropped_attributes_count: 0,
            }],
            dropped_events_count: 0,
            links: vec![Link {
                trace_id: sample_trace_id(),
                span_id: sample_span_id(),
                trace_state: "".to_string(),
                attributes: vec![],
                dropped_attributes_count: 0,
                flags: 0,
            }],
            dropped_links_count: 0,
            status: Some(Status {
                message: "OK".to_string(),
                code: 1,
            }),
        };

        let result = flatten_span_record(&span);

        // Should have 2 records: one for event and one for link
        assert_eq!(result.len(), 2, "Should have records for event and link");

        // Both records should contain span-level information
        for record in &result {
            assert_eq!(
                record.get("span_name").unwrap(),
                &Value::String("test-span".to_string()),
                "All records should contain span name"
            );
            assert_eq!(
                record.get("span_kind").unwrap(),
                &Value::Number(2.into()),
                "All records should contain span kind"
            );
            assert_eq!(
                record.get("span_kind_description").unwrap(),
                &Value::String("SERVER".to_string()),
                "All records should contain span kind description"
            );
            assert!(
                record.contains_key("span_trace_id"),
                "Should contain trace ID"
            );
            assert!(
                record.contains_key("span_span_id"),
                "Should contain span ID"
            );
            assert!(
                record.contains_key("span_start_time_unix_nano"),
                "Should contain start time"
            );
            assert!(
                record.contains_key("span_end_time_unix_nano"),
                "Should contain end time"
            );
            assert!(
                record.contains_key("service.name"),
                "Should contain span attributes"
            );
            assert!(
                record.contains_key("span_status_code"),
                "Should contain status"
            );
        }

        // One record should be an event, one should be a link
        let has_event = result.iter().any(|r| r.contains_key("event_name"));
        let has_link = result.iter().any(|r| r.contains_key("link_trace_id"));
        assert!(has_event, "Should have at least one event record");
        assert!(has_link, "Should have at least one link record");
    }

    #[test]
    fn test_flatten_span_record_without_events_and_links() {
        // Test that span records without events/links still produce a record
        let span = Span {
            trace_id: sample_trace_id(),
            span_id: sample_span_id(),
            trace_state: "".to_string(),
            parent_span_id: vec![],
            flags: 0,
            name: "simple-span".to_string(),
            kind: 1, // INTERNAL
            start_time_unix_nano: 1640995200000000000,
            end_time_unix_nano: 1640995201000000000,
            attributes: vec![],
            dropped_attributes_count: 0,
            events: vec![],
            dropped_events_count: 0,
            links: vec![],
            dropped_links_count: 0,
            status: None,
        };

        let result = flatten_span_record(&span);

        assert_eq!(
            result.len(),
            1,
            "Should have exactly one record for span without events/links"
        );

        let record = &result[0];
        assert_eq!(
            record.get("span_name").unwrap(),
            &Value::String("simple-span".to_string()),
            "Should contain span name"
        );
        assert!(
            !record.contains_key("event_name"),
            "Should not contain event fields"
        );
        assert!(
            !record.contains_key("link_trace_id"),
            "Should not contain link fields"
        );
        assert!(
            !record.contains_key("span_status_code"),
            "Should not contain status when none provided"
        );
    }

    #[test]
    fn test_hex_encoding_consistency() {
        // Test that trace and span IDs are consistently hex encoded
        let trace_id = vec![0xFF, 0xAB, 0xCD, 0xEF];
        let span_id = vec![0x12, 0x34, 0x56, 0x78];

        let span = Span {
            trace_id: trace_id.clone(),
            span_id: span_id.clone(),
            trace_state: "".to_string(),
            parent_span_id: vec![0x87, 0x65, 0x43, 0x21],
            flags: 0,
            name: "hex-test".to_string(),
            kind: 0,
            start_time_unix_nano: 0,
            end_time_unix_nano: 0,
            attributes: vec![],
            dropped_attributes_count: 0,
            events: vec![],
            dropped_events_count: 0,
            links: vec![Link {
                trace_id: trace_id.clone(),
                span_id: span_id.clone(),
                trace_state: "".to_string(),
                attributes: vec![],
                dropped_attributes_count: 0,
                flags: 0,
            }],
            dropped_links_count: 0,
            status: None,
        };

        let result = flatten_span_record(&span);

        for record in &result {
            if let Some(Value::String(hex_trace_id)) = record.get("span_trace_id") {
                assert_eq!(hex_trace_id, "ffabcdef", "Trace ID should be lowercase hex");
            }
            if let Some(Value::String(hex_span_id)) = record.get("span_span_id") {
                assert_eq!(hex_span_id, "12345678", "Span ID should be lowercase hex");
            }
            if let Some(Value::String(hex_parent_span_id)) = record.get("span_parent_span_id") {
                assert_eq!(
                    hex_parent_span_id, "87654321",
                    "Parent span ID should be lowercase hex"
                );
            }
            if let Some(Value::String(link_trace_id)) = record.get("link_trace_id") {
                assert_eq!(
                    link_trace_id, "ffabcdef",
                    "Link trace ID should be lowercase hex"
                );
            }
        }
    }

    #[test]
    fn test_flatten_otel_traces_complete_structure() {
        // Test the complete flattening of a TracesData structure
        let traces_data = TracesData {
            resource_spans: vec![ResourceSpans {
                resource: Some(Resource {
                        attributes: vec![KeyValue {
                            key: "deployment.environment".to_string(),
                            value: Some(AnyValue {
                                value: Some(opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue("production".to_string())),
                            }),
                            key_strindex: 0,
                        }],
                    dropped_attributes_count: 0,
                    entity_refs: vec![
                        EntityRef{
                            schema_url: "https://opentelemetry.io/schemas/1.21.0".to_string(),
                            r#type: "service".to_string(),
                            id_keys: vec!["service.name".to_string()],
                            description_keys: vec!["service.name".to_string()],
                        }
                    ]
                }),
                scope_spans: vec![ScopeSpans {
                    scope: Some(opentelemetry_proto::tonic::common::v1::InstrumentationScope {
                        name: "test-tracer".to_string(),
                        version: "1.0.0".to_string(),
                        attributes: vec![],
                        dropped_attributes_count: 0,
                    }),
                    spans: vec![Span {
                        trace_id: sample_trace_id(),
                        span_id: sample_span_id(),
                        trace_state: "".to_string(),
                        parent_span_id: vec![],
                        flags: 0,
                        name: "integration-test-span".to_string(),
                        kind: 3, // CLIENT
                        start_time_unix_nano: 1640995200000000000,
                        end_time_unix_nano: 1640995201000000000,
                        attributes: sample_attributes(),
                        dropped_attributes_count: 0,
                        events: vec![],
                        dropped_events_count: 0,
                        links: vec![],
                        dropped_links_count: 0,
                        status: Some(Status {
                            message: "Success".to_string(),
                            code: 1,
                        }),
                    }],
                    schema_url: "https://opentelemetry.io/schemas/1.21.0".to_string(),
                }],
                schema_url: "https://opentelemetry.io/schemas/1.21.0".to_string(),
            }],
        };

        let result = flatten_otel_traces(&traces_data, DEFAULT_TENANT);

        assert_eq!(result.len(), 1, "Should have one flattened record");

        let record = result[0].as_object().unwrap();

        // Verify resource-level fields
        assert_eq!(
            record.get("deployment.environment").unwrap(),
            &Value::String("production".to_string()),
            "Should contain resource attributes"
        );
        assert_eq!(
            record.get("resource_schema_url").unwrap(),
            &Value::String("https://opentelemetry.io/schemas/1.21.0".to_string()),
            "Should contain resource schema URL"
        );

        // Verify scope-level fields
        assert_eq!(
            record.get("scope_name").unwrap(),
            &Value::String("test-tracer".to_string()),
            "Should contain scope name"
        );
        assert_eq!(
            record.get("scope_version").unwrap(),
            &Value::String("1.0.0".to_string()),
            "Should contain scope version"
        );
        assert_eq!(
            record.get("scope_schema_url").unwrap(),
            &Value::String("https://opentelemetry.io/schemas/1.21.0".to_string()),
            "Should contain scope schema URL"
        );

        // Verify span-level fields
        assert_eq!(
            record.get("span_name").unwrap(),
            &Value::String("integration-test-span".to_string()),
            "Should contain span name"
        );
        assert_eq!(
            record.get("span_kind_description").unwrap(),
            &Value::String("CLIENT".to_string()),
            "Should contain span kind description"
        );
        assert_eq!(
            record.get("service.name").unwrap(),
            &Value::String("test-service".to_string()),
            "Should contain span attributes"
        );
        assert_eq!(
            record.get("span_status_description").unwrap(),
            &Value::String("OK".to_string()),
            "Should contain status description"
        );
    }

    #[test]
    fn test_known_field_list_completeness() {
        // Test that the OTEL_TRACES_KNOWN_FIELD_LIST contains all expected fields
        let expected_fields = [
            "scope_name",
            "scope_version",
            "scope_schema_url",
            "scope_dropped_attributes_count",
            "resource_schema_url",
            "resource_dropped_attributes_count",
            "span_trace_id",
            "span_span_id",
            "span_name",
            "span_parent_span_id",
            "name",
            "span_kind",
            "span_kind_description",
            "span_start_time_unix_nano",
            "span_end_time_unix_nano",
            "event_name",
            "event_time_unix_nano",
            "event_dropped_attributes_count",
            "event_duration_ns",
            "link_span_id",
            "link_trace_id",
            "link_dropped_attributes_count",
            "span_dropped_events_count",
            "span_dropped_links_count",
            "span_dropped_attributes_count",
            "span_duration_ns",
            "span_trace_state",
            "span_flags",
            "span_flags_description",
            "span_status_code",
            "span_status_description",
            "span_status_message",
        ];

        assert_eq!(
            OTEL_TRACES_KNOWN_FIELD_LIST.len(),
            expected_fields.len(),
            "Known field list should have correct length"
        );

        for field in &expected_fields {
            assert!(
                OTEL_TRACES_KNOWN_FIELD_LIST.contains(field),
                "Known field list should contain {}",
                field
            );
        }
    }

    #[test]
    fn test_flatten_events_empty_slice() {
        // flatten_events on an empty slice must return an empty Vec —
        // the caller (flatten_span_record) relies on this to detect
        // "no events" and fall back to a single span-only record.
        let result = flatten_events(&[], 1640995200000000000);
        assert!(
            result.is_empty(),
            "flatten_events on an empty slice should return an empty Vec"
        );
    }

    #[test]
    fn test_flatten_links_empty_slice() {
        // flatten_links on an empty slice must return an empty Vec —
        // the caller (flatten_span_record) relies on this to detect
        // "no links" and fall back to a single span-only record.
        let result = flatten_links(&[]);
        assert!(
            result.is_empty(),
            "flatten_links on an empty slice should return an empty Vec"
        );
    }

    #[test]
    fn test_flatten_span_record_events_only_no_links() {
        // A span with events but no links should produce one record per event,
        // each enriched with all span-level fields.
        let span = Span {
            trace_id: sample_trace_id(),
            span_id: sample_span_id(),
            trace_state: "".to_string(),
            parent_span_id: vec![],
            flags: 0,
            name: "events-only-span".to_string(),
            kind: 1,
            start_time_unix_nano: 1640995200000000000,
            end_time_unix_nano: 1640995201000000000,
            attributes: vec![],
            dropped_attributes_count: 0,
            events: vec![
                Event {
                    time_unix_nano: 1640995200100000000,
                    name: "evt-a".to_string(),
                    attributes: vec![],
                    dropped_attributes_count: 0,
                },
                Event {
                    time_unix_nano: 1640995200200000000,
                    name: "evt-b".to_string(),
                    attributes: vec![],
                    dropped_attributes_count: 0,
                },
            ],
            dropped_events_count: 0,
            links: vec![],
            dropped_links_count: 0,
            status: None,
        };

        let result = flatten_span_record(&span);

        assert_eq!(result.len(), 2, "One record per event when links are empty");
        assert_eq!(
            result[0].get("event_name").unwrap(),
            &Value::String("evt-a".to_string()),
        );
        assert_eq!(
            result[1].get("event_name").unwrap(),
            &Value::String("evt-b".to_string()),
        );
        // Each event record must also carry the span-level fields.
        for record in &result {
            assert_eq!(
                record.get("span_name").unwrap(),
                &Value::String("events-only-span".to_string()),
                "Event records must be enriched with span fields"
            );
        }
    }

    #[test]
    fn test_flatten_span_record_links_only_no_events() {
        // A span with links but no events should produce one record per link,
        // each enriched with all span-level fields.
        let span = Span {
            trace_id: sample_trace_id(),
            span_id: sample_span_id(),
            trace_state: "".to_string(),
            parent_span_id: vec![],
            flags: 0,
            name: "links-only-span".to_string(),
            kind: 3,
            start_time_unix_nano: 1640995200000000000,
            end_time_unix_nano: 1640995201000000000,
            attributes: vec![],
            dropped_attributes_count: 0,
            events: vec![],
            dropped_events_count: 0,
            links: vec![Link {
                trace_id: sample_trace_id(),
                span_id: sample_span_id(),
                trace_state: "".to_string(),
                attributes: vec![],
                dropped_attributes_count: 0,
                flags: 0,
            }],
            dropped_links_count: 0,
            status: None,
        };

        let result = flatten_span_record(&span);

        assert_eq!(result.len(), 1, "One record per link when events are empty");
        assert!(
            result[0].contains_key("link_trace_id"),
            "Link record must contain link fields"
        );
        assert_eq!(
            result[0].get("span_name").unwrap(),
            &Value::String("links-only-span".to_string()),
            "Link records must be enriched with span fields"
        );
    }

    // Release-profile micro-benchmarks. Run with a filter, for example:
    //   cargo test --release --lib -- --ignored --exact otel::traces::tests::benches::bench_flatten_otel_traces_protobuf --nocapture
    // They never touch PARSEABLE: every timestamp is set, so the rows are deterministic.
    mod benches {
        use crate::otel::bench;
        use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
        use opentelemetry_proto::tonic::common::v1::{
            AnyValue, InstrumentationScope, KeyValue, any_value,
        };
        use opentelemetry_proto::tonic::resource::v1::Resource;
        use opentelemetry_proto::tonic::trace::v1::span::{Event, Link};
        use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status};

        const SPANS_PER_SCOPE: usize = 250;
        const ITERS: usize = 20;

        fn string_kv(key: &str, value: impl Into<String>) -> KeyValue {
            KeyValue {
                key: key.to_string(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::StringValue(value.into())),
                }),
                ..Default::default()
            }
        }

        fn int_kv(key: &str, value: i64) -> KeyValue {
            KeyValue {
                key: key.to_string(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::IntValue(value)),
                }),
                ..Default::default()
            }
        }

        fn bool_kv(key: &str, value: bool) -> KeyValue {
            KeyValue {
                key: key.to_string(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::BoolValue(value)),
                }),
                ..Default::default()
            }
        }

        fn span(i: usize) -> Span {
            Span {
                trace_id: vec![0xab; 16],
                span_id: vec![0xcd; 8],
                trace_state: "congo=t61rcWkgMzE".to_string(),
                parent_span_id: vec![0xef; 8],
                flags: 256,
                name: format!("POST /api/v1/items/{i}"),
                kind: 2,
                start_time_unix_nano: 1_700_000_000_000_000_000 + i as u64 * 1_000_000,
                end_time_unix_nano: 1_700_000_000_005_000_000 + i as u64 * 1_000_000,
                attributes: vec![
                    string_kv("http.method", "POST"),
                    int_kv("http.status_code", (i % 500) as i64),
                    string_kv("http.route", format!("/api/v1/items/{i}")),
                    string_kv("net.peer.name", "checkout.internal"),
                    string_kv("user_agent.original", "bench/1.0"),
                    bool_kv("sampled", true),
                    string_kv("messaging.system", "kafka"),
                    int_kv("messaging.batch_size", (i % 32) as i64),
                ],
                dropped_attributes_count: 0,
                events: vec![Event {
                    time_unix_nano: 1_700_000_000_001_000_000 + i as u64 * 1_000_000,
                    name: "request.headers".to_string(),
                    attributes: vec![
                        string_kv("event.kind", "request"),
                        string_kv("event.target", format!("/api/v1/items/{i}")),
                        bool_kv("event.ok", i.is_multiple_of(2)),
                    ],
                    dropped_attributes_count: 0,
                }],
                dropped_events_count: 0,
                links: vec![Link {
                    trace_id: vec![0x12; 16],
                    span_id: vec![0x34; 8],
                    trace_state: String::new(),
                    attributes: vec![
                        string_kv("link.kind", "follows-from"),
                        int_kv("link.count", 1),
                    ],
                    dropped_attributes_count: 0,
                    flags: 0,
                }],
                dropped_links_count: 0,
                status: Some(Status {
                    message: String::new(),
                    code: 1,
                }),
            }
        }

        fn request() -> ExportTraceServiceRequest {
            let resource_spans = (0..2)
                .map(|resource_index| ResourceSpans {
                    resource: Some(Resource {
                        attributes: vec![
                            string_kv("service.name", "checkout"),
                            string_kv("service.version", "1.42.0"),
                            string_kv("deployment.environment", "production"),
                            string_kv("host.name", format!("checkout-{resource_index}")),
                            int_kv("process.pid", 4242 + resource_index as i64),
                        ],
                        dropped_attributes_count: 0,
                        entity_refs: vec![],
                    }),
                    scope_spans: (0..2)
                        .map(|scope_index| ScopeSpans {
                            scope: Some(InstrumentationScope {
                                name: "io.opentelemetry.contrib.bench".to_string(),
                                version: "0.31.0".to_string(),
                                attributes: vec![
                                    string_kv("scope.kind", "client"),
                                    string_kv(
                                        "scope.extra",
                                        format!("{resource_index}-{scope_index}"),
                                    ),
                                    int_kv("scope.ordinal", scope_index),
                                ],
                                dropped_attributes_count: 0,
                            }),
                            spans: (0..SPANS_PER_SCOPE)
                                .map(|span_index| {
                                    span(
                                        resource_index as usize * 1000
                                            + scope_index as usize * 100
                                            + span_index,
                                    )
                                })
                                .collect(),
                            schema_url: "https://opentelemetry.io/schemas/1.24.0".to_string(),
                        })
                        .collect(),
                    schema_url: "https://opentelemetry.io/schemas/1.24.0".to_string(),
                })
                .collect();
            ExportTraceServiceRequest { resource_spans }
        }

        /// What ingestion does with a decoded request: its rows handed over in
        /// chunks (collected here)
        fn flatten(request: &ExportTraceServiceRequest) -> Vec<serde_json::Value> {
            bench::chunked(|chunker| {
                super::super::flatten_traces_into(&request.resource_spans, chunker)
            })
        }

        #[test]
        #[ignore = "performance benchmark"]
        fn bench_flatten_otel_traces_protobuf() {
            let request = request();
            bench::run("bench_flatten_otel_traces_protobuf", ITERS, || {
                flatten(&request)
            });
        }

        /// The rows of the benchmark request, pinned so that a refactor changing
        /// them fails a normal `cargo test --lib` run. The digest is of
        /// `serde_json::to_vec` of the rows; it was first recorded from the
        /// unoptimised flatteners.
        #[test]
        fn benchmark_request_rows_are_stable() {
            let rows = flatten(&request());
            let bytes = serde_json::to_vec(&rows).unwrap();
            use std::hash::Hasher;
            let mut hasher = rustc_hash::FxHasher::default();
            hasher.write(&bytes);
            // One row per event and one per link of every span
            assert_eq!(rows.len(), 2000);
            assert_eq!(
                (bytes.len(), hasher.finish()),
                (3_329_399, 0xa2c6_61df_e91e_9cde),
                "flattened rows of the benchmark request changed"
            );
        }
    }
}

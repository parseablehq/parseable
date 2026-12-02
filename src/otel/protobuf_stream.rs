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

//! Decodes an OTLP/HTTP protobuf export request one leaf record (`LogRecord`,
//! `Span`, `Metric`) at a time, instead of decoding the whole request first.
//!
//! The request, resource and scope levels are walked as prost walks them: the same
//! keys, wire type checks, recursion limit, unknown-field skipping and error
//! messages (each error gets the `Message.field` path the generated code would
//! push). Each resource or scope level is read once, as an index: its singular
//! fields (`resource`, `scope`, `schema_url`) are merged as prost merges them, so
//! a field that occurs more than once ends up as whole-request decoding leaves it
//! whatever the field order, and its children are stepped over (which checks their
//! framing) and kept as references `(prefix, content start, content end)` into the
//! body, without reading their content. Once the level is read, its final
//! metadata is handed over, then its children in order. A level keeps at most
//! [`SCOPE_REFS`] or [`RECORD_REFS`] references, so what a walk holds does not
//! grow with the body; the children of a level past that are found again by a
//! second pass over the rest of the level. A child is decoded from the rest of the
//! body with the decode context prost would use for it where it occurs, so it fails
//! exactly as it fails in place.
//!
//! A request is read in two walks. [`outline`] walks only the levels above the
//! records and counts the records without decoding one, so a body whose framing
//! is broken there is refused before anything is staged. [`flatten_request`] then
//! walks it again and decodes every leaf record once, hands its rows to the sink
//! and drops it. A log record is read straight from its wire bytes into a record
//! that is reused from one to the next (`wire::decode_log_record`), falling back to
//! `prost::encoding::message::merge`, as whole-request decoding decodes it, for any
//! record that path does not read (an unusual or broken encoding), so a record that
//! does not decode fails with prost's error. A record whose decoded size could be
//! over [`max_record_bytes`] is measured first, and refused without being decoded
//! when it is over.

use std::convert::Infallible;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::{Buf, Bytes};
use opentelemetry_proto::tonic::common::v1::InstrumentationScope;
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::metrics::v1::Metric;
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::Span;
use prost::encoding::{
    DecodeContext, WireType, check_wire_type, decode_key, decode_varint, message, skip_field,
    string,
};
use prost::{DecodeError, Message};
use serde_json::Map;

use super::decoded_size::{Leaf, leaf_decoded_size, metric_points, needs_measuring};
use super::logs::{resource_log_fields, scalar_attributes, scope_log_fields};
use super::metrics::{MetricEnvelope, ResourceMetricFields};
use super::sink::RowSink;
use super::traces::{SpanParents, resource_span_fields, scope_span_fields, span_rows};
use super::wire::{decode_log_record, trim_log_record};
use crate::utils::json::flatten::FlattenBudget;

/// Most memory one leaf record may take once decoded, for a payload limit of
/// `max_payload` bytes: 16 bytes per payload byte. Realistic records decode to
/// 2.4-4.2 bytes per byte, exponential histograms with small buckets to 12.5; a
/// span of 2 million empty events decodes to 32 bytes per byte.
pub fn max_record_bytes(max_payload: usize) -> usize {
    max_payload.saturating_mul(16)
}

/// Why a body could not be read, or what the consumer of its records refused
#[derive(Debug)]
pub enum StreamError<E> {
    /// The body is not a valid request; the error prost gives for it
    Decode(DecodeError),
    /// A leaf record would take more than `limit` bytes once decoded
    RecordTooLarge { leaf: Leaf, limit: usize },
    /// The consumer refused a record
    Consumer(E),
}

impl<E> StreamError<E> {
    /// The same error, with a refusal of the consumer mapped by `f`
    pub fn map_consumer<F>(self, f: impl FnOnce(E) -> F) -> StreamError<F> {
        match self {
            Self::Decode(e) => StreamError::Decode(e),
            Self::RecordTooLarge { leaf, limit } => StreamError::RecordTooLarge { leaf, limit },
            Self::Consumer(e) => StreamError::Consumer(f(e)),
        }
    }
}

impl StreamError<Infallible> {
    /// The same error, as one of a consumer of any type
    pub fn widen<F>(self) -> StreamError<F> {
        self.map_consumer(|never| match never {})
    }
}

/// The names prost's error messages use for the levels of one signal
pub struct Names {
    request: &'static str,
    resources: &'static str,
    resource_level: &'static str,
    scopes: &'static str,
    scope_level: &'static str,
    records: &'static str,
}

pub const LOGS: Names = Names {
    request: "ExportLogsServiceRequest",
    resources: "resource_logs",
    resource_level: "ResourceLogs",
    scopes: "scope_logs",
    scope_level: "ScopeLogs",
    records: "log_records",
};

pub const TRACES: Names = Names {
    request: "ExportTraceServiceRequest",
    resources: "resource_spans",
    resource_level: "ResourceSpans",
    scopes: "scope_spans",
    scope_level: "ScopeSpans",
    records: "spans",
};

pub const METRICS: Names = Names {
    request: "ExportMetricsServiceRequest",
    resources: "resource_metrics",
    resource_level: "ResourceMetrics",
    scopes: "scope_metrics",
    scope_level: "ScopeMetrics",
    records: "metrics",
};

/// The signal of a protobuf body
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    Logs,
    Metrics,
    Traces,
}

impl Signal {
    fn names(self) -> &'static Names {
        match self {
            Self::Logs => &LOGS,
            Self::Metrics => &METRICS,
            Self::Traces => &TRACES,
        }
    }
}

/// A leaf record type and how it is measured
pub trait LeafRecord: Message + Default {
    const LEAF: Leaf;
}

impl LeafRecord for LogRecord {
    const LEAF: Leaf = Leaf::LogRecord;
}

impl LeafRecord for Span {
    const LEAF: Leaf = Leaf::Span;
}

impl LeafRecord for Metric {
    const LEAF: Leaf = Leaf::Metric;
}

/// A length-delimited child: where it starts in the body (at its length prefix)
/// and the context prost would decode it with there. It is decoded from the rest
/// of the body, as prost decodes it: a broken length inside it can run past its end
/// before decoding fails, and fails the way it fails in place.
#[derive(Clone)]
struct Child {
    start: usize,
    prefix: usize,
    len: usize,
    ctx: DecodeContext,
}

impl Child {
    /// Steps over the child at the front of `buf`, which ends at `end` in the body,
    /// failing like prost's `message::merge_repeated` on its framing
    fn take(
        wire_type: WireType,
        buf: &mut impl Buf,
        end: usize,
        ctx: DecodeContext,
    ) -> Result<Self, DecodeError> {
        check_wire_type(WireType::LengthDelimited, wire_type)?;
        let start = end - buf.remaining();
        let mut peek = buf.chunk();
        let contiguous = peek.len();
        let len = decode_varint(&mut peek)?;
        let prefix = contiguous - peek.len();
        if len > (buf.remaining() - prefix) as u64 {
            return Err(DecodeError::new("buffer underflow"));
        }
        buf.advance(prefix + len as usize);
        Ok(Self {
            start,
            prefix,
            len: len as usize,
            ctx,
        })
    }

    /// Decodes the child into `msg`, as prost decodes it where it occurs
    fn merge<M: Message>(&self, body: &Bytes, msg: &mut M) -> Result<(), DecodeError> {
        message::merge(
            WireType::LengthDelimited,
            msg,
            &mut body.slice(self.start..),
            self.ctx.clone(),
        )
    }

    /// Where the encoding of the child, without its length prefix, is in the body
    fn content(&self) -> Range<usize> {
        self.start + self.prefix..self.start + self.prefix + self.len
    }

    /// The encoding of the child, without its length prefix
    fn body<'b>(&self, body: &'b [u8]) -> &'b [u8] {
        &body[self.content()]
    }
}

fn push(mut error: DecodeError, message: &'static str, field: &'static str) -> DecodeError {
    error.push(message, field);
    error
}

/// Most scope levels one resource level keeps references to
pub const SCOPE_REFS: usize = 1024;

/// Most leaf records one scope level keeps references to. With [`SCOPE_REFS`],
/// at 12 bytes a reference, a walk holds under 64 KiB for them whatever the body.
pub const RECORD_REFS: usize = 2048;

/// Where a child of a level is in the body: at its length prefix, its content
/// and the end of its content. Kept for a body of at most `u32::MAX` bytes.
#[derive(Clone, Copy)]
struct Ref {
    start: u32,
    content: u32,
    end: u32,
}

impl Ref {
    fn of(child: &Child) -> Self {
        let content = child.content();
        Self {
            start: child.start as u32,
            content: content.start as u32,
            end: content.end as u32,
        }
    }

    /// The child, decoded with `ctx` where it occurs
    fn child(self, ctx: &DecodeContext) -> Child {
        Child {
            start: self.start as usize,
            prefix: (self.content - self.start) as usize,
            len: (self.end - self.content) as usize,
            ctx: ctx.clone(),
        }
    }
}

/// One resource or scope level, read once: its singular fields merged as prost
/// merges them, and its children (field 2) stepped over, which checks their
/// framing, and kept as references while there is room
struct Level<'r, P> {
    message: &'static str,
    parent_field: &'static str,
    children_field: &'static str,
    parent: Option<P>,
    schema_url: String,
    /// The context prost decodes the fields of the level with, once it has one
    ctx: Option<DecodeContext>,
    /// The length of the body, which the positions of the children count back from
    body_len: usize,
    /// The children met, in order, up to `cap` of them
    refs: &'r mut Vec<Ref>,
    cap: usize,
    /// A child was met once `refs` held `cap`
    overflowed: bool,
    /// The children met
    met: u64,
}

/// What reading a level found: its parent, its schema URL, the context of its
/// fields (`None` when it has none), whether children are left past its refs and
/// how many children it has
type Read<P> = (Option<P>, String, Option<DecodeContext>, bool, u64);

impl<'r, P> Level<'r, P> {
    fn new(
        message: &'static str,
        parent_field: &'static str,
        children_field: &'static str,
        body_len: usize,
        refs: &'r mut Vec<Ref>,
        cap: usize,
    ) -> Self {
        refs.clear();
        Self {
            message,
            parent_field,
            children_field,
            parent: None,
            schema_url: String::new(),
            ctx: None,
            body_len,
            refs,
            cap,
            overflowed: false,
            met: 0,
        }
    }

    fn finish(self) -> Read<P> {
        (
            self.parent,
            self.schema_url,
            self.ctx,
            self.overflowed,
            self.met,
        )
    }
}

impl<P: Message + Default> Message for Level<'_, P> {
    fn encode_raw(&self, _buf: &mut impl bytes::BufMut) {
        unreachable!("only decoded")
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        if self.ctx.is_none() {
            self.ctx = Some(ctx.clone());
        }
        match tag {
            1 => message::merge(
                wire_type,
                self.parent.get_or_insert_with(Default::default),
                buf,
                ctx,
            )
            .map_err(|e| push(e, self.message, self.parent_field)),
            2 => {
                // `buf` runs to the end of the body (see `Child::merge`)
                let child = Child::take(wire_type, buf, self.body_len, ctx)
                    .map_err(|e| push(e, self.message, self.children_field))?;
                self.met += 1;
                if self.overflowed || self.refs.len() == self.cap {
                    self.overflowed = true;
                } else {
                    self.refs.push(Ref::of(&child));
                }
                Ok(())
            }
            3 => string::merge(wire_type, &mut self.schema_url, buf, ctx)
                .map_err(|e| push(e, self.message, "schema_url")),
            _ => skip_field(wire_type, tag, buf, ctx),
        }
    }

    fn encoded_len(&self) -> usize {
        0
    }

    fn clear(&mut self) {
        self.parent = None;
        self.schema_url.clear();
        self.refs.clear();
        self.overflowed = false;
        self.met = 0;
    }
}

/// Where the children of `level` not kept in `refs` start: the end of the last
/// one kept, or the start of the level
fn resume(refs: &[Ref], level: &Child) -> usize {
    refs.last()
        .map_or(level.content().start, |last| last.end as usize)
}

/// Hands every child (fields numbered `tag`) of the level whose fields are
/// `body[range]` to `visit`, in order, stepping over its other fields as prost
/// does. `ctx` is the context prost decodes the fields of the level with; `path`
/// adds the field of the children to a framing error.
fn children<E>(
    body: &Bytes,
    range: Range<usize>,
    ctx: &DecodeContext,
    tag: u32,
    path: impl Fn(DecodeError) -> DecodeError,
    visit: &mut dyn FnMut(Child) -> Result<(), StreamError<E>>,
) -> Result<(), StreamError<E>> {
    let end = range.end;
    let mut buf = &body[range];
    while buf.has_remaining() {
        let (field, wire_type) = decode_key(&mut buf).map_err(StreamError::Decode)?;
        if field == tag {
            let child = Child::take(wire_type, &mut buf, end, ctx.clone())
                .map_err(|e| StreamError::Decode(path(e)))?;
            visit(child)?;
        } else {
            skip_field(wire_type, field, &mut buf, ctx.clone()).map_err(StreamError::Decode)?;
        }
    }
    Ok(())
}

/// What a request is made of, in the order of the body
enum Item {
    /// A resource level starts: its `resource` and `schema_url`
    Resource(Option<Resource>, String),
    /// A scope level of the current resource starts
    Scope(Option<InstrumentationScope>, String),
    /// A leaf record of the current scope, not decoded
    Record(Child),
    /// How many leaf records the current scope has, in place of them (see `walk`)
    Records(u64),
    /// The current resource level ends
    ResourceEnd,
}

/// Walks the levels of the request `body` above its leaf records and hands their
/// items to `consume`, in order. Each level is read once (see `Level`), then its
/// metadata and its children are handed over. Without `records`, the records of a
/// scope are only counted, and handed over as one count. Fails with prost's error
/// where one of those levels is broken (a record is only stepped over, so its
/// framing is checked but not its content), or with the first refusal of `consume`.
fn walk<E>(
    body: &Bytes,
    names: &'static Names,
    records: bool,
    consume: &mut dyn FnMut(Item) -> Result<(), StreamError<E>>,
) -> Result<(), StreamError<E>> {
    let in_request = |e| push(e, names.request, names.resources);
    let in_resource = |e| in_request(push(e, names.resource_level, names.scopes));
    let in_scope = |e| in_resource(push(e, names.scope_level, names.records));
    // `Message::merge` decodes the fields of a request with the default context
    let top = DecodeContext::default();
    // Positions are kept as `u32`; a larger body is walked twice per level
    let (scope_cap, record_cap) = match u32::try_from(body.len()) {
        Ok(_) => (SCOPE_REFS, RECORD_REFS),
        Err(_) => (0, 0),
    };
    let record_cap = if records { record_cap } else { 0 };
    let (mut scopes, mut kept) = (Vec::new(), Vec::new());
    children(body, 0..body.len(), &top, 1, in_request, &mut |resource| {
        let mut level = Level::<Resource>::new(
            names.resource_level,
            "resource",
            names.scopes,
            body.len(),
            &mut scopes,
            scope_cap,
        );
        resource
            .merge(body, &mut level)
            .map_err(|e| StreamError::Decode(in_request(e)))?;
        let (parent, url, ctx, overflowed, _) = level.finish();
        consume(Item::Resource(parent, url))?;
        if let Some(ctx) = ctx {
            let mut visit = |scope: Child| {
                let mut level = Level::<InstrumentationScope>::new(
                    names.scope_level,
                    "scope",
                    names.records,
                    body.len(),
                    &mut kept,
                    record_cap,
                );
                scope
                    .merge(body, &mut level)
                    .map_err(|e| StreamError::Decode(in_resource(e)))?;
                let (parent, url, ctx, overflowed, met) = level.finish();
                consume(Item::Scope(parent, url))?;
                if !records {
                    return consume(Item::Records(met));
                }
                let Some(ctx) = ctx else {
                    return Ok(());
                };
                for record in &kept {
                    consume(Item::Record(record.child(&ctx)))?;
                }
                if overflowed {
                    let from = resume(&kept, &scope);
                    children(
                        body,
                        from..scope.content().end,
                        &ctx,
                        2,
                        in_scope,
                        &mut |record| consume(Item::Record(record)),
                    )?;
                }
                Ok(())
            };
            for scope in &scopes {
                visit(scope.child(&ctx))?;
            }
            if overflowed {
                let from = resume(&scopes, &resource);
                children(
                    body,
                    from..resource.content().end,
                    &ctx,
                    2,
                    in_resource,
                    &mut visit,
                )?;
            }
        }
        consume(Item::ResourceEnd)
    })
}

/// What [`outline`] found in a request
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Outline {
    /// Leaf records (log records, spans or metrics) of the request
    pub records: u64,
}

/// Reads the levels of the request `body` above its leaf records, without decoding
/// a record, and counts the records. Needs no limit, so a body that is not a
/// request of the signal at all is refused before anything else is looked at.
/// The error is the first break met in those levels; [`refusal`] turns it into
/// the error whole-request decoding gives.
pub fn outline(body: &Bytes, signal: Signal) -> Result<Outline, DecodeError> {
    let mut outline = Outline::default();
    walk::<Infallible>(body, signal.names(), false, &mut |item| {
        if let Item::Records(records) = item {
            outline.records += records;
        }
        Ok(())
    })
    .map_err(|error| match error {
        StreamError::Decode(error) => error,
        StreamError::RecordTooLarge { .. } => unreachable!("no record is measured"),
        StreamError::Consumer(never) => match never {},
    })?;
    Ok(outline)
}

/// The error to refuse a body with that [`outline`] found broken (`error`): the one
/// whole-request decoding gives, found by decoding the body in wire order one record
/// at a time (`first_error`), or a record over the cap met before the break.
/// `max_record` is asked for only once a record is met, so a body that is not a
/// request is refused without it.
pub fn refusal(
    body: &Bytes,
    signal: Signal,
    error: DecodeError,
    max_record: impl FnOnce() -> usize,
) -> StreamError<Infallible> {
    let found = match first_error(body, signal, None) {
        FirstError::NeedsCap => first_error(body, signal, Some(max_record())),
        found => found,
    };
    match found {
        FirstError::Found(found) => found,
        // Not reached: a body broken above its records does not decode
        FirstError::None | FirstError::NeedsCap => StreamError::Decode(error),
    }
}

/// Refuses the leaf record `child` of `body` before it is decoded if it would
/// take more than `max_record` bytes
fn check_size<L: LeafRecord, E>(
    body: &[u8],
    child: &Child,
    max_record: usize,
) -> Result<(), StreamError<E>> {
    let encoded = child.body(body);
    if needs_measuring(encoded.len(), L::LEAF, max_record)
        && leaf_decoded_size(encoded, L::LEAF) > max_record
    {
        return Err(StreamError::RecordTooLarge {
            leaf: L::LEAF,
            limit: max_record,
        });
    }
    Ok(())
}

/// Decodes the leaf record `child` of `body` with prost, as whole-request decoding
/// decodes it where it occurs
fn merge_leaf<L: LeafRecord, E>(
    body: &Bytes,
    child: &Child,
    names: &'static Names,
) -> Result<L, StreamError<E>> {
    let mut record = L::default();
    child.merge(body, &mut record).map_err(|e| {
        let e = push(e, names.scope_level, names.records);
        let e = push(e, names.resource_level, names.scopes);
        StreamError::Decode(push(e, names.request, names.resources))
    })?;
    Ok(record)
}

/// Decodes the leaf record `child` of `body`, refusing it before it is decoded if
/// it would take more than `max_record` bytes
fn decode_leaf<L: LeafRecord, E>(
    body: &Bytes,
    child: &Child,
    names: &'static Names,
    max_record: usize,
) -> Result<L, StreamError<E>> {
    check_size::<L, E>(body, child, max_record)?;
    merge_leaf(body, child, names)
}

/// Hands the rows of the request `body` to `sink`, decoding one record at a time:
/// the same rows, in the same order, as decoding the whole request and flattening
/// it. `body` must have passed [`outline`]; then the only errors are those of a
/// record (it does not decode, or is over `max_record`) and refusals of `sink`,
/// and the rows of every record before it were handed over.
pub fn flatten_request<S: RowSink + ?Sized>(
    body: &Bytes,
    signal: Signal,
    max_record: usize,
    budget: &mut FlattenBudget,
    flatten_exemplars: bool,
    sink: &mut S,
) -> Result<(), StreamError<S::Error>> {
    let names = signal.names();
    match signal {
        Signal::Logs => {
            let (mut resource_fields, mut scope_fields) = (Map::new(), Map::new());
            let mut scalar_resource = false;
            // Every log record read directly is read into this one
            let mut scratch = LogRecord::default();
            walk(body, names, true, &mut |item| {
                match item {
                    Item::Resource(resource, url) => {
                        scalar_resource = resource
                            .as_ref()
                            .is_none_or(|r| scalar_attributes(&r.attributes));
                        resource_fields = resource_log_fields(resource.as_ref(), &url)
                    }
                    Item::Scope(scope, url) => {
                        scope_fields = scope_log_fields(scope.as_ref(), &url);
                        sink.log_scope(
                            scalar_resource
                                && scope
                                    .as_ref()
                                    .is_none_or(|s| scalar_attributes(&s.attributes)),
                        );
                    }
                    Item::Record(child) => {
                        check_size::<LogRecord, _>(body, &child, max_record)?;
                        let merged: LogRecord;
                        let record = if decode_log_record(child.body(body), &mut scratch) {
                            &scratch
                        } else {
                            merged = merge_leaf(body, &child, names)?;
                            &merged
                        };
                        sink.log_record(record, &scope_fields, &resource_fields, budget)
                            .map_err(StreamError::Consumer)?;
                        sink.record_end();
                        trim_log_record(&mut scratch);
                    }
                    Item::ResourceEnd | Item::Records(_) => {}
                }
                Ok(())
            })
        }
        Signal::Traces => {
            let (mut resource_fields, mut scope_fields) = (Map::new(), Map::new());
            let mut scope_url = String::new();
            walk(body, names, true, &mut |item| {
                match item {
                    Item::Resource(resource, url) => {
                        resource_fields = resource_span_fields(resource.as_ref(), &url)
                    }
                    Item::Scope(scope, url) => {
                        scope_fields = scope_span_fields(scope.as_ref());
                        scope_url = url;
                    }
                    Item::Record(child) => {
                        let span: Span = decode_leaf(body, &child, names, max_record)?;
                        span_rows(
                            &span,
                            &SpanParents {
                                scope_fields: &scope_fields,
                                scope_schema_url: &scope_url,
                                resource_fields: &resource_fields,
                            },
                            sink,
                        )
                        .map_err(StreamError::Consumer)?
                    }
                    Item::ResourceEnd | Item::Records(_) => {}
                }
                Ok(())
            })
        }
        Signal::Metrics => {
            let mut resource: Option<ResourceMetricFields> = None;
            let mut envelope = MetricEnvelope::default();
            let mut latest: Option<String> = None;
            walk(body, names, true, &mut |item| {
                match item {
                    Item::Resource(r, url) => {
                        resource = Some(ResourceMetricFields::new(r.as_ref(), &url));
                        latest = None;
                    }
                    Item::Scope(scope, url) => {
                        envelope = resource
                            .as_ref()
                            .expect("a scope is inside a resource")
                            .scope_envelope(scope.as_ref(), &url)
                            .into();
                    }
                    Item::Record(child) => {
                        let metric: Metric = decode_leaf(body, &child, names, max_record)?;
                        envelope
                            .emit(&metric, flatten_exemplars, &mut latest, sink)
                            .map_err(StreamError::Consumer)?
                    }
                    Item::Records(_) => {}
                    Item::ResourceEnd => {
                        if let Some(target) = resource
                            .take()
                            .and_then(|resource| resource.target_info(latest.take()))
                        {
                            sink.row(target).map_err(StreamError::Consumer)?;
                        }
                    }
                }
                Ok(())
            })
        }
    }
}

/// Data points of the metrics request `body`, counted from the wire without
/// decoding a metric (see `metric_points`). For the rejected count of a partial
/// success, so only read after a failure. `body` must have passed [`outline`].
pub fn count_points(body: &Bytes) -> u64 {
    let mut points = 0u64;
    let _ = walk::<Infallible>(body, &METRICS, true, &mut |item| {
        if let Item::Record(child) = item {
            points += metric_points(child.body(body));
        }
        Ok(())
    });
    points
}

/// One level of `first_error`'s walk: decodes everything in wire order, as prost
/// does, keeping nothing but one record at a time
struct WireOrder<'a> {
    names: &'static Names,
    leaf: Leaf,
    depth: u8,
    /// `None` until the cap on one record is known: the walk stops at the first record
    max_record: Option<usize>,
    stopped: &'a AtomicBool,
}

impl WireOrder<'_> {
    fn child(&self) -> WireOrder<'_> {
        WireOrder {
            names: self.names,
            leaf: self.leaf,
            depth: self.depth + 1,
            max_record: self.max_record,
            stopped: self.stopped,
        }
    }

    fn merge_leaf(
        &self,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        match self.leaf {
            Leaf::LogRecord => message::merge(wire_type, &mut LogRecord::default(), buf, ctx),
            Leaf::Span => message::merge(wire_type, &mut Span::default(), buf, ctx),
            Leaf::Metric => message::merge(wire_type, &mut Metric::default(), buf, ctx),
        }
    }
}

impl Message for WireOrder<'_> {
    fn encode_raw(&self, _buf: &mut impl bytes::BufMut) {
        unreachable!("only decoded")
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        let names = self.names;
        match (self.depth, tag) {
            (0, 1) => message::merge(wire_type, &mut self.child(), buf, ctx)
                .map_err(|e| push(e, names.request, names.resources)),
            (1, 1) => message::merge(wire_type, &mut Resource::default(), buf, ctx)
                .map_err(|e| push(e, names.resource_level, "resource")),
            (1, 2) => message::merge(wire_type, &mut self.child(), buf, ctx)
                .map_err(|e| push(e, names.resource_level, names.scopes)),
            (2, 1) => message::merge(wire_type, &mut InstrumentationScope::default(), buf, ctx)
                .map_err(|e| push(e, names.scope_level, "scope")),
            (2, 2) => {
                let Some(max_record) = self.max_record else {
                    self.stopped.store(true, Ordering::Relaxed);
                    return Err(DecodeError::new("stopped at the first record"));
                };
                // Measured where the framing allows, then decoded in place
                let mut peek = buf.chunk();
                if wire_type == WireType::LengthDelimited
                    && let Ok(len) = decode_varint(&mut peek)
                    && len <= peek.len() as u64
                    && needs_measuring(len as usize, self.leaf, max_record)
                    && leaf_decoded_size(&peek[..len as usize], self.leaf) > max_record
                {
                    self.stopped.store(true, Ordering::Relaxed);
                    return Err(DecodeError::new("record over the decoded size cap"));
                }
                self.merge_leaf(wire_type, buf, ctx)
                    .map_err(|e| push(e, names.scope_level, names.records))
            }
            (1 | 2, 3) => {
                let level = if self.depth == 1 {
                    names.resource_level
                } else {
                    names.scope_level
                };
                string::merge(wire_type, &mut String::new(), buf, ctx)
                    .map_err(|e| push(e, level, "schema_url"))
            }
            _ => skip_field(wire_type, tag, buf, ctx),
        }
    }

    fn encoded_len(&self) -> usize {
        0
    }

    fn clear(&mut self) {}
}

/// What `first_error` found
enum FirstError {
    /// The error whole-request decoding gives, or a record over the cap before it
    Found(StreamError<Infallible>),
    /// The walk met a record and needs the cap on one record to go on
    NeedsCap,
    /// The body decodes
    None,
}

/// The error whole-request decoding gives for `body`, found by decoding it in wire
/// order one record at a time (`walk` reads each level whole before its children,
/// so where a body is broken in more than one place it can meet another break first)
fn first_error(body: &Bytes, signal: Signal, max_record: Option<usize>) -> FirstError {
    let stopped = AtomicBool::new(false);
    let leaf = match signal {
        Signal::Logs => Leaf::LogRecord,
        Signal::Traces => Leaf::Span,
        Signal::Metrics => Leaf::Metric,
    };
    let mut walk = WireOrder {
        names: signal.names(),
        leaf,
        depth: 0,
        max_record,
        stopped: &stopped,
    };
    match walk.merge(body.clone()) {
        Ok(()) => FirstError::None,
        Err(_) if stopped.load(Ordering::Relaxed) => match max_record {
            None => FirstError::NeedsCap,
            Some(limit) => FirstError::Found(StreamError::RecordTooLarge { leaf, limit }),
        },
        Err(error) => FirstError::Found(StreamError::Decode(error)),
    }
}

/// Differential tests of the indexed walk and the direct log record path against
/// whole-request prost decoding: the same records with the same metadata in the
/// same order, the same error text, the rows of every record before a broken one
#[cfg(test)]
mod tests {
    use super::*;
    use crate::otel::logs::flatten_logs_into;
    use crate::utils::json::flatten::{FlattenLimits, JsonFlattenError};
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
    use opentelemetry_proto::tonic::logs::v1::{ResourceLogs, ScopeLogs};
    use prost::encoding::{encode_key, encode_varint};

    /// What a sink is handed. A record is kept as its encoding: `LogRecord` is not
    /// `Eq` (a NaN double), its encoding carries every bit.
    #[derive(Debug, PartialEq)]
    enum Event {
        Scope(bool),
        Record(Vec<u8>, Map<String, Value>, Map<String, Value>),
        End,
    }

    use serde_json::Value;

    #[derive(Default)]
    struct Recorder(Vec<Event>);

    impl RowSink for Recorder {
        type Error = JsonFlattenError;

        fn row(&mut self, _row: Map<String, Value>) -> Result<(), Self::Error> {
            unreachable!("log records are handed over whole")
        }

        fn log_scope(&mut self, scalar: bool) {
            self.0.push(Event::Scope(scalar));
        }

        fn log_record(
            &mut self,
            record: &LogRecord,
            scope: &Map<String, Value>,
            resource: &Map<String, Value>,
            _budget: &mut FlattenBudget,
        ) -> Result<(), Self::Error> {
            self.0.push(Event::Record(
                record.encode_to_vec(),
                scope.clone(),
                resource.clone(),
            ));
            Ok(())
        }

        fn record_end(&mut self) {
            self.0.push(Event::End);
        }
    }

    const MAX_RECORD: usize = 1 << 30;

    fn budget() -> FlattenBudget {
        FlattenBudget::new(FlattenLimits::DEFAULT)
    }

    fn text<E: std::fmt::Debug>(error: StreamError<E>) -> String {
        match error {
            StreamError::Decode(error) => error.to_string(),
            other => panic!("not a decode error: {other:?}"),
        }
    }

    /// Whole-request decoding: the events, or prost's error
    fn whole(body: &[u8]) -> Result<Vec<Event>, String> {
        let request = ExportLogsServiceRequest::decode(body).map_err(|e| e.to_string())?;
        let mut sink = Recorder::default();
        flatten_logs_into(&request.resource_logs, &mut budget(), &mut sink).unwrap();
        Ok(sink.0)
    }

    /// Streamed decoding as ingestion does it: `outline`, then `refusal` or
    /// `flatten_request`. The records outlined, the events and the error.
    fn streamed(body: &[u8]) -> (Option<u64>, Vec<Event>, Option<String>) {
        let body = Bytes::copy_from_slice(body);
        match outline(&body, Signal::Logs) {
            Err(error) => {
                let error = refusal(&body, Signal::Logs, error, || MAX_RECORD);
                (None, Vec::new(), Some(text(error)))
            }
            Ok(outline) => {
                let mut sink = Recorder::default();
                let result = flatten_request(
                    &body,
                    Signal::Logs,
                    MAX_RECORD,
                    &mut budget(),
                    false,
                    &mut sink,
                );
                (Some(outline.records), sink.0, result.err().map(text))
            }
        }
    }

    fn records_in(events: &[Event]) -> usize {
        events
            .iter()
            .filter(|e| matches!(e, Event::Record(..)))
            .count()
    }

    /// Checks `body` against whole decoding; `Ok(records)` where it decodes, else
    /// the error and the records streamed before it
    fn agree(name: &str, body: &[u8]) -> Result<usize, (String, usize)> {
        let (outlined, events, error) = streamed(body);
        match whole(body) {
            Ok(expected) => {
                assert_eq!(error, None, "{name}: streamed refused a body that decodes");
                assert_eq!(events, expected, "{name}: streamed events differ");
                let records = records_in(&events);
                assert_eq!(outlined, Some(records as u64), "{name}: outline count");
                Ok(records)
            }
            Err(expected) => {
                assert_eq!(error.as_deref(), Some(expected.as_str()), "{name}: error");
                // Every record handed over before the error decodes as in place
                for event in &events {
                    if let Event::Record(encoded, ..) = event {
                        LogRecord::decode(encoded.as_slice()).unwrap();
                    }
                }
                Err((expected, records_in(&events)))
            }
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

    fn ld(tag: u32, payload: &[u8]) -> Vec<u8> {
        field(tag, WireType::LengthDelimited, payload)
    }

    fn kv(key: &str, value: any_value::Value) -> KeyValue {
        KeyValue {
            key: key.into(),
            value: Some(AnyValue { value: Some(value) }),
            key_strindex: 0,
        }
    }

    fn string(text: &str) -> any_value::Value {
        any_value::Value::StringValue(text.into())
    }

    fn record(i: u64) -> LogRecord {
        LogRecord {
            time_unix_nano: 1_700_000_000_000_000_000 + i,
            observed_time_unix_nano: 1_700_000_000_000_000_001 + i,
            severity_number: (i % 25) as i32,
            severity_text: if i % 3 == 0 {
                "INFO".into()
            } else {
                String::new()
            },
            body: Some(AnyValue {
                value: Some(string(&format!("line {i}"))),
            }),
            attributes: (0..i % 4)
                .map(|a| kv(&format!("k{a}"), any_value::Value::IntValue(a as i64)))
                .collect(),
            trace_id: if i % 2 == 0 { vec![7; 16] } else { Vec::new() },
            span_id: vec![3; 8],
            ..Default::default()
        }
    }

    fn resource(i: usize) -> Resource {
        Resource {
            attributes: vec![kv("service.name", string(&format!("svc{i}")))],
            ..Default::default()
        }
    }

    fn scope(i: usize) -> InstrumentationScope {
        InstrumentationScope {
            name: format!("scope{i}"),
            version: "1".into(),
            ..Default::default()
        }
    }

    fn request(resources: usize, scopes: usize, records: u64) -> Vec<u8> {
        ExportLogsServiceRequest {
            resource_logs: (0..resources)
                .map(|r| ResourceLogs {
                    resource: Some(resource(r)),
                    scope_logs: (0..scopes)
                        .map(|s| ScopeLogs {
                            scope: Some(scope(s)),
                            log_records: (0..records).map(record).collect(),
                            schema_url: format!("https://scope/{s}"),
                        })
                        .collect(),
                    schema_url: format!("https://resource/{r}"),
                })
                .collect(),
        }
        .encode_to_vec()
    }

    /// A request of one resource of one scope, whose levels are given as raw fields
    fn levels(resource: &[u8], scope: &[u8]) -> Vec<u8> {
        ld(1, &[resource, &ld(2, scope)].concat())
    }

    #[test]
    fn empty_and_small_batches_match_whole_decoding() {
        let empty_record = ld(2, &[]);
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("empty body", Vec::new()),
            ("empty resource", ld(1, &[])),
            ("empty scope", ld(1, &ld(2, &[]))),
            ("empty record", levels(&[], &empty_record)),
            ("one of each", request(1, 1, 1)),
            ("several", request(3, 2, 5)),
        ];
        for (name, body) in cases {
            agree(name, &body).unwrap();
        }
    }

    /// Levels with more children than one pass keeps references to: the rest is
    /// found by a second pass, and metadata after the children still applies
    #[test]
    fn large_batches_past_the_kept_references_match_whole_decoding() {
        let records = RECORD_REFS as u64 * 2 + 3;
        assert_eq!(
            agree("records past the cap", &request(1, 1, records)).unwrap(),
            records as usize
        );
        let scopes = SCOPE_REFS * 2 + 3;
        assert_eq!(
            agree("scopes past the cap", &request(2, scopes, 1)).unwrap(),
            2 * scopes
        );
        // Metadata (scope, resource, schema URL) written again after the children
        let tail_scope = [
            ld(1, &scope(0).encode_to_vec()),
            ld(2, &record(0).encode_to_vec()).repeat(RECORD_REFS + 5),
            ld(3, b"late"),
            ld(1, &scope(9).encode_to_vec()),
        ]
        .concat();
        let tail_resource = [
            ld(2, &tail_scope).repeat(SCOPE_REFS + 2),
            ld(1, &resource(4).encode_to_vec()),
            ld(3, b"late-resource"),
        ]
        .concat();
        agree("late metadata", &ld(1, &tail_resource)).unwrap();
    }

    #[test]
    fn duplicate_singulars_and_oneof_switches_match_whole_decoding() {
        let string_value = ld(1, b"text");
        let int_value = field(3, WireType::Varint, &[5]);
        let array = |values: &[&[u8]]| {
            ld(
                5,
                &values.iter().map(|v| ld(1, v)).collect::<Vec<_>>().concat(),
            )
        };
        let records = [
            // A second body merges into the first
            [ld(5, &string_value), ld(5, &int_value)].concat(),
            [
                ld(5, &array(&[&int_value])),
                ld(5, &array(&[&string_value])),
            ]
            .concat(),
            // A oneof member replacing another, or merging into the same one
            ld(5, &[string_value.clone(), int_value.clone()].concat()),
            ld(
                5,
                &[array(&[&int_value]), array(&[&string_value, &int_value])].concat(),
            ),
            ld(5, &[string_value.clone(), ld(1, b"again")].concat()),
            // A key-value pair whose value occurs twice
            ld(
                6,
                &[
                    ld(1, b"k"),
                    ld(2, &string_value),
                    ld(2, &int_value),
                    ld(1, b"k2"),
                ]
                .concat(),
            ),
            // Scalars and strings occurring twice: the last wins
            [
                ld(3, b"WARN"),
                field(2, WireType::Varint, &[9]),
                ld(3, b"ERROR"),
                field(2, WireType::Varint, &[17]),
                ld(9, &[1; 16]),
                ld(9, &[2; 16]),
            ]
            .concat(),
        ];
        for (i, encoded) in records.iter().enumerate() {
            agree(&format!("record {i}"), &levels(&[], &ld(2, encoded))).unwrap();
        }
        // The levels above: `resource` and `scope` merged, `schema_url` replaced
        let resource_twice = [
            ld(1, &resource(1).encode_to_vec()),
            ld(3, b"first"),
            ld(1, &resource(2).encode_to_vec()),
            ld(3, b"second"),
        ]
        .concat();
        let scope_twice = [
            ld(1, &scope(1).encode_to_vec()),
            ld(2, &record(1).encode_to_vec()),
            ld(3, b"first"),
            ld(1, &scope(2).encode_to_vec()),
            ld(2, &record(2).encode_to_vec()),
            ld(3, b"second"),
        ]
        .concat();
        assert_eq!(
            agree("levels twice", &levels(&resource_twice, &scope_twice)),
            Ok(2)
        );
    }

    /// Breaks at every level: wrong wire types, overflowing varints, invalid
    /// UTF-8, groups, all refused with prost's error (or read, where prost reads them)
    #[test]
    fn malformed_wire_matches_whole_decoding() {
        let good = ld(2, &record(1).encode_to_vec());
        let overflow = [vec![0xff; 9], vec![0x02]].concat();
        let group = |tag: u32, inner: &[u8]| {
            [
                field(tag, WireType::StartGroup, inner),
                field(tag, WireType::EndGroup, &[]),
            ]
            .concat()
        };
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("resource_logs varint", field(1, WireType::Varint, &[1])),
            (
                "scope_logs fixed32",
                ld(1, &field(2, WireType::ThirtyTwoBit, &[0; 4])),
            ),
            (
                "log_records varint",
                levels(&[], &field(2, WireType::Varint, &[0])),
            ),
            (
                "resource varint",
                levels(&field(1, WireType::Varint, &[0]), &good),
            ),
            (
                "scope schema_url varint",
                levels(
                    &[],
                    &[good.clone(), field(3, WireType::Varint, &[0])].concat(),
                ),
            ),
            (
                "record time varint",
                levels(&[], &ld(2, &field(1, WireType::Varint, &[1]))),
            ),
            (
                "record body fixed64",
                levels(&[], &ld(2, &field(5, WireType::SixtyFourBit, &[0; 8]))),
            ),
            (
                "record severity overflow",
                levels(&[], &ld(2, &[vec![0x10], overflow.clone()].concat())),
            ),
            ("record key overflow", levels(&[], &ld(2, &overflow))),
            ("resource key overflow", ld(1, &overflow)),
            (
                "scope length overflow",
                ld(1, &[vec![0x12], overflow.clone()].concat()),
            ),
            ("request key overflow", overflow.clone()),
            (
                "ten-byte varint",
                levels(
                    &[],
                    &ld(2, &[vec![0x10], vec![0xff; 9], vec![0x01]].concat()),
                ),
            ),
            (
                "record severity_text utf-8",
                levels(&[], &ld(2, &ld(3, &[0xff, 0xfe]))),
            ),
            (
                "record attribute key utf-8",
                levels(&[], &ld(2, &ld(6, &ld(1, &[0xc3])))),
            ),
            (
                "record body utf-8",
                levels(&[], &ld(2, &ld(5, &ld(1, &[0xed, 0xa0, 0x80])))),
            ),
            (
                "scope schema_url utf-8",
                levels(&[], &[good.clone(), ld(3, &[0x80])].concat()),
            ),
            (
                "resource schema_url utf-8",
                levels(&ld(3, &[0xc0, 0x80]), &good),
            ),
            (
                "resource attribute utf-8",
                levels(&ld(1, &ld(1, &ld(1, &[0xff]))), &good),
            ),
            (
                "group in record",
                levels(
                    &[],
                    &ld(
                        2,
                        &[record(1).encode_to_vec(), group(20, &[0x08, 0x01])].concat(),
                    ),
                ),
            ),
            (
                "nested groups in record",
                levels(&[], &ld(2, &group(20, &group(21, &[])))),
            ),
            (
                "group in scope",
                levels(&[], &[good.clone(), group(9, &[])].concat()),
            ),
            ("group in resource", levels(&group(9, &ld(1, b"x")), &good)),
            (
                "group in request",
                [levels(&[], &good), group(9, &[])].concat(),
            ),
            (
                "unmatched end group",
                levels(
                    &[],
                    &[good.clone(), field(9, WireType::EndGroup, &[])].concat(),
                ),
            ),
            (
                "mismatched end group",
                levels(
                    &[],
                    &ld(
                        2,
                        &[
                            field(20, WireType::StartGroup, &[]),
                            field(21, WireType::EndGroup, &[]),
                        ]
                        .concat(),
                    ),
                ),
            ),
            ("tag zero in record", levels(&[], &ld(2, &[0x00]))),
            (
                "wire type 7 in scope",
                levels(&[], &[good.clone(), vec![0x0f]].concat()),
            ),
            (
                "record past its level",
                ld(
                    1,
                    &ld(2, &[vec![0x12, 0x7f], record(1).encode_to_vec()].concat()),
                ),
            ),
            (
                "string past its record",
                levels(
                    &[],
                    &[vec![0x12, 0x03, 0x1a, 0x09], vec![b'a'; 12]].concat(),
                ),
            ),
        ];
        let (mut read, mut refused) = (0, 0);
        for (name, body) in &cases {
            match agree(name, body) {
                Ok(_) => read += 1,
                Err(_) => refused += 1,
            }
        }
        assert!(read > 0 && refused > 10, "{read} read, {refused} refused");
    }

    /// Nesting around prost's recursion limit of 100, at the record (its body and
    /// attributes) and at the levels above it, by `AnyValue` arrays and by groups
    #[test]
    fn recursion_limits_match_whole_decoding() {
        /// An `AnyValue` inside `layers` array values
        fn nested(layers: usize) -> Vec<u8> {
            let mut value = field(3, WireType::Varint, &[1]);
            for _ in 0..layers {
                value = ld(5, &ld(1, &value));
            }
            value
        }
        fn groups(depth: usize) -> Vec<u8> {
            let mut inner = Vec::new();
            for _ in 0..depth {
                inner = [
                    field(20, WireType::StartGroup, &inner),
                    field(20, WireType::EndGroup, &[]),
                ]
                .concat();
            }
            inner
        }
        let pair = |value: &[u8]| [ld(1, b"deep"), ld(2, value)].concat();
        let mut deepest = std::collections::BTreeMap::new();
        for layers in 0..=60 {
            let bodies = [
                ("record body", levels(&[], &ld(2, &ld(5, &nested(layers))))),
                (
                    "record attribute",
                    levels(&[], &ld(2, &ld(6, &pair(&nested(layers))))),
                ),
                (
                    // `Resource.attributes` is field 1
                    "resource attribute",
                    levels(&ld(1, &ld(1, &pair(&nested(layers)))), &ld(2, &[])),
                ),
                (
                    "scope attribute",
                    levels(&[], &ld(1, &ld(3, &pair(&nested(layers))))),
                ),
            ];
            for (name, body) in bodies {
                if agree(name, &body).is_ok() {
                    deepest.insert(name, layers);
                }
            }
        }
        // Each array layer is two messages (`ArrayValue`, `AnyValue`). The fields
        // of a record, like those of a scope, are read three messages down, those
        // of a resource two; a pair and its value take two more, a body one.
        // (`nesting_depth_limits_of_both_encodings` finds the same 47.)
        assert_eq!(deepest["record attribute"], 47);
        assert_eq!(deepest["record body"], 48);
        assert_eq!(deepest["resource attribute"], 48);
        assert_eq!(deepest["scope attribute"], 47);
        // Groups count one level each: at the root, 100 nested groups are read and
        // 101 meet the limit, with no field path
        assert_eq!(agree("99 groups", &groups(99)), Ok(0));
        assert_eq!(agree("100 groups", &groups(100)), Ok(0));
        assert_eq!(
            agree("101 groups", &groups(101)),
            Err((
                "failed to decode Protobuf message: recursion limit reached".to_string(),
                0
            ))
        );
        // Inside a level, groups inherit its depth: a resource level's fields are
        // read one message down, a scope level's two, a record's three
        let deepest_groups = |wrap: &dyn Fn(Vec<u8>) -> Vec<u8>| {
            (90..=105)
                .filter(|&depth| agree("groups", &wrap(groups(depth))).is_ok())
                .max()
        };
        assert_eq!(deepest_groups(&|g| g), Some(100));
        assert_eq!(deepest_groups(&|g| ld(1, &g)), Some(99));
        assert_eq!(deepest_groups(&|g| levels(&[], &g)), Some(98));
        // The direct path leaves groups to prost
        assert_eq!(deepest_groups(&|g| levels(&[], &ld(2, &g))), Some(97));
    }

    /// A record that does not decode, late in a batch (also past the kept
    /// references): the records before it are handed over, then prost's error
    #[test]
    fn late_broken_records_keep_the_records_before_them() {
        let broken = ld(2, &ld(3, &[0xff]));
        for (count, at) in [(10, 7), (RECORD_REFS + 40, RECORD_REFS + 30), (3, 0)] {
            let scope: Vec<u8> = (0..count)
                .map(|i| {
                    if i == at {
                        broken.clone()
                    } else {
                        ld(2, &record(i as u64).encode_to_vec())
                    }
                })
                .collect::<Vec<_>>()
                .concat();
            let body = levels(&ld(1, &resource(0).encode_to_vec()), &scope);
            let (error, before) = agree("late broken", &body).unwrap_err();
            assert!(error.contains("LogRecord.severity_text"), "{error}");
            assert_eq!(before, at, "records handed over before the broken one");
        }
    }

    /// A record the direct path gives up on part-way, after records that filled
    /// the reused record with attributes, a body and ids, is decoded fresh by
    /// prost: nothing of the records before it leaks into it
    #[test]
    fn records_left_to_prost_are_decoded_fresh() {
        let full = ld(2, &record(3).encode_to_vec());
        let mut wide = record(5);
        wide.attributes = (0..50)
            .map(|a| kv(&format!("wide{a}"), string("value")))
            .collect();
        let wide = ld(2, &wide.encode_to_vec());
        // Fails the direct path after its attributes and body are read: a second
        // body, a oneof switch, a group, a body nested past the direct depth
        let int_value = field(3, WireType::Varint, &[5]);
        let mut deep = field(3, WireType::Varint, &[1]);
        for _ in 0..crate::otel::wire::MAX_NESTING {
            deep = ld(5, &ld(1, &deep));
        }
        let partial = |tail: &[u8]| {
            let attributes = ld(6, &[ld(1, b"only"), ld(2, &ld(1, b"one"))].concat());
            ld(
                2,
                &[attributes, ld(5, &ld(1, b"first")), tail.to_vec()].concat(),
            )
        };
        let tails = [
            ld(5, &int_value),
            ld(6, &ld(2, &[ld(1, b"s"), int_value.clone()].concat())),
            [
                field(20, WireType::StartGroup, &[]),
                field(20, WireType::EndGroup, &[]),
            ]
            .concat(),
            ld(6, &[ld(1, b"deep"), ld(2, &deep)].concat()),
        ];
        for (i, tail) in tails.iter().enumerate() {
            let scope = [wide.clone(), full.clone(), partial(tail), full.clone()].concat();
            assert_eq!(
                agree(&format!("fallback {i}"), &levels(&[], &scope)),
                Ok(4),
                "fallback {i}"
            );
        }
    }

    /// Every truncation and single-byte change of a small request
    #[test]
    fn damaged_requests_match_whole_decoding() {
        let body = request(2, 2, 3);
        let (mut read, mut refused) = (0, 0);
        let mut tally = |result: Result<usize, (String, usize)>| match result {
            Ok(_) => read += 1,
            Err(_) => refused += 1,
        };
        for cut in 0..body.len() {
            tally(agree("cut", &body[..cut]));
        }
        for at in 0..body.len() {
            for byte in [0x00, 0x01, 0x08, 0x0a, 0x12, 0x7f, 0x80, 0xff] {
                let mut damaged = body.clone();
                damaged[at] = byte;
                tally(agree("damaged", &damaged));
            }
        }
        assert!(read > 0 && refused > 0, "{read} read, {refused} refused");
    }

    /// Reading a realistic logs request from the wire: `outline`, then
    /// `flatten_request` into a sink that keeps nothing, and one record decoded by
    /// the direct path and by prost.
    ///
    /// ```text
    /// cargo test --release --lib -- --ignored --exact otel::protobuf_stream::tests::bench_read_otel_protobuf_logs --nocapture
    /// ```
    #[test]
    #[ignore = "performance benchmark"]
    fn bench_read_otel_protobuf_logs() {
        use std::time::Instant;

        struct Discard(u64);
        impl RowSink for Discard {
            type Error = JsonFlattenError;
            fn row(&mut self, _row: Map<String, Value>) -> Result<(), Self::Error> {
                Ok(())
            }
            fn log_record(
                &mut self,
                record: &LogRecord,
                _scope: &Map<String, Value>,
                _resource: &Map<String, Value>,
                _budget: &mut FlattenBudget,
            ) -> Result<(), Self::Error> {
                self.0 += record.attributes.len() as u64 + record.time_unix_nano % 2;
                Ok(())
            }
        }

        let realistic = |i: u64| {
            let mut record = record(i);
            record.attributes = (0..8)
                .map(|a| {
                    kv(
                        &format!("attribute.key.{a}"),
                        string(&format!("value {i} {a}")),
                    )
                })
                .collect();
            record
        };
        let body = Bytes::from(
            ExportLogsServiceRequest {
                resource_logs: (0..4)
                    .map(|r| ResourceLogs {
                        resource: Some(resource(r)),
                        scope_logs: (0..2)
                            .map(|s| ScopeLogs {
                                scope: Some(scope(s)),
                                log_records: (0..1000).map(realistic).collect(),
                                schema_url: "https://opentelemetry.io/schemas/1.24.0".into(),
                            })
                            .collect(),
                        schema_url: "https://opentelemetry.io/schemas/1.24.0".into(),
                    })
                    .collect(),
            }
            .encode_to_vec(),
        );
        let iters: u32 = std::env::var("OTEL_BENCH_ITERS")
            .ok()
            .and_then(|i| i.parse().ok())
            .unwrap_or(200);
        let records = outline(&body, Signal::Logs).unwrap().records;
        let time = |name: &str, f: &mut dyn FnMut() -> u64| {
            let mut check = 0u64;
            let start = Instant::now();
            for _ in 0..iters {
                check = check.wrapping_add(std::hint::black_box(f()));
            }
            let per = start.elapsed().as_nanos() as f64 / f64::from(iters) / records as f64;
            println!("BENCH {name}: {per:.1} ns/record ({records} records, check {check})");
        };
        time("outline", &mut || {
            outline(&body, Signal::Logs).unwrap().records
        });
        time("flatten_request (discarding sink)", &mut || {
            let mut sink = Discard(0);
            flatten_request(
                &body,
                Signal::Logs,
                MAX_RECORD,
                &mut budget(),
                false,
                &mut sink,
            )
            .unwrap();
            sink.0
        });
        let one = realistic(7).encode_to_vec();
        let mut scratch = LogRecord::default();
        time("direct record decode", &mut || {
            let mut n = 0;
            for _ in 0..records {
                assert!(decode_log_record(&one, &mut scratch));
                n += scratch.attributes.len() as u64;
            }
            n
        });
        let framed = Bytes::from(ld(2, &one));
        time("prost record decode", &mut || {
            let mut n = 0;
            for _ in 0..records {
                let mut record = LogRecord::default();
                message::merge(
                    WireType::LengthDelimited,
                    &mut record,
                    &mut framed.slice(1..),
                    DecodeContext::default(),
                )
                .unwrap();
                n += record.attributes.len() as u64;
            }
            n
        });
    }
}

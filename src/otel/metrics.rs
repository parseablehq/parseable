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
use once_cell::sync::Lazy;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::InstrumentationScope;
use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberDataPointValue;
use opentelemetry_proto::tonic::metrics::v1::{
    Exemplar, ExponentialHistogram, ExponentialHistogramDataPoint, Histogram, HistogramDataPoint,
    Metric, MetricsData, NumberDataPoint, ResourceMetrics, Sum, SummaryDataPoint,
    exemplar::Value as ExemplarValue, metric,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use serde_json::{Map, Value};

use itertools::Itertools;
use rustc_hash::{FxHashSet, FxHasher};
use std::{borrow::Cow, hash::Hasher, sync::Arc};
use tracing::info_span;

use crate::metrics::increment_metrics_collected_by_date;
use crate::parseable::PARSEABLE;
use crate::utils::json::flatten::{json_compact_len, string_json_len};

use super::logs::scalar_attributes;
use super::otel_utils::{
    attribute_capacity, convert_epoch_nano_to_timestamp, flatten_attributes, insert_attributes,
    insert_attributes_fitted, insert_number_if_some,
};
use super::sink::{
    ENTRY_BYTES, OtelTime, RowSink, VALUE_BYTES, heap_bytes, map_cloned_bytes,
    value_cloned_heap_bytes, value_heap_bytes,
};

pub const SERIES_HASH_COLUMN: &str = "__series_hash_u64";

pub const OTEL_METRICS_KNOWN_FIELD_LIST: [&str; 39] = [
    "metric_name",
    "metric_description",
    "metric_unit",
    "start_time_unix_nano",
    "time_unix_nano",
    // Nested array of exemplar objects (default). Kept out of the series
    // hash so exemplar contents never fragment physical-series identity.
    "exemplars",
    // Legacy flat per-exemplar columns, emitted only when the
    // `otel-flatten-exemplars` flag is set.
    "exemplar_time_unix_nano",
    "exemplar_span_id",
    "exemplar_trace_id",
    "exemplar_value",
    "data_point_value",
    "data_point_count",
    "data_point_sum",
    "data_point_bucket_counts",
    "data_point_explicit_bounds",
    "data_point_quantile_values",
    "data_point_quantile_values_quantile",
    "data_point_quantile_values_value",
    // Histogram per-sample min/max statistics.
    "data_point_min",
    "data_point_max",
    "data_point_scale",
    "data_point_zero_count",
    "data_point_flags",
    "data_point_flags_description",
    "positive_offset",
    "positive_bucket_count",
    "negative_offset",
    "negative_bucket_count",
    "is_monotonic",
    "aggregation_temporality",
    "aggregation_temporality_description",
    "metric_type",
    "scope_name",
    "scope_version",
    "scope_schema_url",
    "scope_dropped_attributes_count",
    "resource_dropped_attributes_count",
    "resource_schema_url",
    // Precomputed per-sample identity of the physical series. Stable
    // u64 hash of `metric_name` + sorted attribute key/value pairs.
    // Lets the query layer group samples into physical series via a
    // single column read instead of decoding every label column and
    // hashing per row.
    SERIES_HASH_COLUMN,
];

static OTEL_METRICS_KNOWN_FIELDS: Lazy<FxHashSet<&'static str>> =
    Lazy::new(|| OTEL_METRICS_KNOWN_FIELD_LIST.iter().copied().collect());

const SERVICE_NAME_ATTRIBUTE: &str = "service.name";
const SERVICE_NAMESPACE_ATTRIBUTE: &str = "service.namespace";
const SERVICE_INSTANCE_ID_ATTRIBUTE: &str = "service.instance.id";

/// Derive Prometheus target identity from the OTel service resource attributes.
/// A resource with either identifying attribute gets both labels; the missing
/// label has an empty value, matching Prometheus' OTLP translation.
fn prometheus_target_identity(resource_fields: &Map<String, Value>) -> Option<(String, String)> {
    let label_value = |key: &str| {
        resource_fields.get(key).and_then(|value| match value {
            Value::String(value) => Some(value.clone()),
            Value::Bool(value) => Some(value.to_string()),
            Value::Number(value) => Some(value.to_string()),
            _ => None,
        })
    };

    let service_name = label_value(SERVICE_NAME_ATTRIBUTE);
    let service_instance_id = label_value(SERVICE_INSTANCE_ID_ATTRIBUTE);
    if service_name.is_none() && service_instance_id.is_none() {
        return None;
    }

    let mut job = service_name.unwrap_or_default();
    if let Some(namespace) = label_value(SERVICE_NAMESPACE_ATTRIBUTE)
        && !namespace.is_empty()
    {
        job = format!("{namespace}/{job}");
    }

    Some((job, service_instance_id.unwrap_or_default()))
}

fn insert_prometheus_target_identity(fields: &mut Map<String, Value>, identity: &(String, String)) {
    fields.insert("job".to_string(), Value::String(identity.0.clone()));
    fields.insert("instance".to_string(), Value::String(identity.1.clone()));
}

fn target_info_record(
    resource_fields: &Map<String, Value>,
    timestamp: String,
) -> Map<String, Value> {
    let mut target = resource_fields.clone();
    target.insert(
        "metric_name".to_string(),
        Value::String("target_info".to_string()),
    );
    target.insert(
        "metric_description".to_string(),
        Value::String("Target metadata".to_string()),
    );
    target.insert("metric_unit".to_string(), Value::String(String::default()));
    target.insert(
        "metric_type".to_string(),
        Value::String("gauge".to_string()),
    );
    target.insert("time_unix_nano".to_string(), Value::String(timestamp));
    target.insert("data_point_value".to_string(), Value::Number(1.into()));
    let series_hash = compute_series_hash(&target);
    target.insert(
        SERIES_HASH_COLUMN.to_string(),
        Value::Number(series_hash.into()),
    );
    target
}

/// Compute a stable u64 identifier for an already-flattened physical series.
/// Protocol adapters can call this directly without constructing an
/// intermediate OTLP `MetricsData` tree.
///
/// Hashes `metric_name` plus every attribute key/value pair
/// that survived OTel flattening — everything in the flattened data
/// point that isn't a known sample-level field is treated as a label.
///
/// Hash output must be stable across process restarts and matching at
/// query time. Uses rustc-hash's FxHasher (fast, deterministic,
/// non-cryptographic) and feeds keys in sorted order so the hash
/// doesn't depend on JSON Map iteration order.
pub fn compute_series_hash(dp: &Map<String, Value>) -> u64 {
    // Only references are collected: a non-string label is hashed as the text
    // `Value` would print, not formatted into a string first (that allocated
    // one string per non-string label of every data point).
    let mut label_pairs: Vec<(&str, &Value)> = Vec::with_capacity(dp.len());
    let mut metric_name: Option<&str> = None;
    for (key, value) in dp {
        if key == "metric_name"
            && let Value::String(name) = value
        {
            metric_name = Some(name.as_str());
        }
        if OTEL_METRICS_KNOWN_FIELDS.contains(key.as_str()) {
            continue;
        }
        if key.starts_with("exemplars_") {
            continue;
        }
        label_pairs.push((key.as_str(), value));
    }
    // Keys are unique, so an unstable sort leaves the same order
    label_pairs.sort_unstable_by(|a, b| a.0.cmp(b.0));

    let mut hasher = FxHasher::default();
    // Include metric_name in the identity. Without it, two different
    // metrics with identical label sets would collide into one series.
    if let Some(name) = metric_name {
        hasher.write(name.as_bytes());
        hasher.write(b"\0");
    }
    let mut number = String::new();
    for (k, v) in &label_pairs {
        hasher.write(k.as_bytes());
        hasher.write(b"=");
        match v {
            Value::String(s) => hasher.write(s.as_bytes()),
            Value::Bool(b) => hasher.write(if *b { b"true" } else { b"false" }),
            Value::Null => hasher.write(b"null"),
            Value::Number(n) => {
                // `Value` prints a number as this `Display` does
                number.clear();
                std::fmt::Write::write_fmt(&mut number, format_args!("{n}")).unwrap();
                hasher.write(number.as_bytes());
            }
            // An array or object, as `Value` prints it
            other => hasher.write(other.to_string().as_bytes()),
        }
        hasher.write(b"\0");
    }
    hasher.finish()
}

/// Convert a single exemplar's value into a JSON number.
///
/// Both int and double exemplar values are emitted as `f64` so the flattened
/// `exemplars_exemplar_value` column has a stable `List<Float64>` type. If int
/// and double values were emitted as-is, the column would infer as
/// `List<Int64>` in some batches and `List<Float64>` in others; Parseable's
/// schema-conflict handling would then route the mismatched batch to a separate
/// `exemplars_exemplar_value_list` column, leaving the original empty
/// (reported in the PR #1720 review).
fn exemplar_value_to_json(value: &ExemplarValue) -> Value {
    let as_f64 = match value {
        ExemplarValue::AsDouble(double_val) => *double_val,
        ExemplarValue::AsInt(int_val) => *int_val as f64,
    };
    serde_json::Number::from_f64(as_f64)
        .map(Value::Number)
        .unwrap_or(Value::Null)
}

/// Build one JSON object for a single exemplar. Used to populate the nested
/// `exemplars` array so every exemplar of a data point is preserved. The field
/// names match the legacy flat columns, so switching representations via the
/// flag changes only the shape, not the field names.
fn exemplar_to_json(exemplar: &Exemplar) -> Value {
    let mut exemplar_json =
        Map::with_capacity(attribute_capacity(&exemplar.filtered_attributes) + 4);
    insert_attributes(&mut exemplar_json, &exemplar.filtered_attributes);
    exemplar_json.insert(
        "exemplar_time_unix_nano".to_string(),
        Value::String(convert_epoch_nano_to_timestamp(
            exemplar.time_unix_nano as i64,
        )),
    );
    exemplar_json.insert(
        "exemplar_span_id".to_string(),
        Value::String(hex::encode(&exemplar.span_id)),
    );
    exemplar_json.insert(
        "exemplar_trace_id".to_string(),
        Value::String(hex::encode(&exemplar.trace_id)),
    );
    if let Some(value) = &exemplar.value {
        exemplar_json.insert("exemplar_value".to_string(), exemplar_value_to_json(value));
    }
    Value::Object(exemplar_json)
}

/// Flatten a data point's exemplars into `map`.
///
/// By default every exemplar is preserved under a single nested `exemplars`
/// array column. With `flatten_exemplars` set, the legacy flat columns
/// (`exemplar_*`) are emitted instead; because they share static keys, only
/// the last exemplar of the data point survives (kept for backward
/// compatibility with deployments already querying those columns).
fn insert_exemplars(map: &mut Map<String, Value>, exemplars: &[Exemplar], flatten_exemplars: bool) {
    if exemplars.is_empty() {
        return;
    }

    if !flatten_exemplars {
        let exemplars_json = exemplars.iter().map(exemplar_to_json).collect();
        map.insert("exemplars".to_string(), Value::Array(exemplars_json));
        return;
    }

    // Legacy behavior: flatten each exemplar into shared columns. The final
    // exemplar wins as each iteration overwrites the previous one.
    for exemplar in exemplars {
        insert_attributes(map, &exemplar.filtered_attributes);
        map.insert(
            "exemplar_time_unix_nano".to_string(),
            Value::String(convert_epoch_nano_to_timestamp(
                exemplar.time_unix_nano as i64,
            )),
        );
        map.insert(
            "exemplar_span_id".to_string(),
            Value::String(hex::encode(&exemplar.span_id)),
        );
        map.insert(
            "exemplar_trace_id".to_string(),
            Value::String(hex::encode(&exemplar.trace_id)),
        );
        if let Some(value) = &exemplar.value {
            map.insert("exemplar_value".to_string(), exemplar_value_to_json(value));
        }
    }
}

/// The own fields of the row of one number data point (gauge or sum); `extra` is
/// the capacity the metric and envelope fields merged over it will take
fn number_data_point_row(
    data_point: &NumberDataPoint,
    flatten_exemplars: bool,
    extra: usize,
) -> Map<String, Value> {
    let capacity = attribute_capacity(&data_point.attributes) + 8 + extra;
    let mut data_point_json = Map::with_capacity(capacity);
    insert_attributes_fitted(&mut data_point_json, &data_point.attributes, capacity);
    data_point_json.insert(
        "start_time_unix_nano".to_string(),
        Value::String(convert_epoch_nano_to_timestamp(
            data_point.start_time_unix_nano as i64,
        )),
    );
    data_point_json.insert(
        "time_unix_nano".to_string(),
        Value::String(convert_epoch_nano_to_timestamp(
            data_point.time_unix_nano as i64,
        )),
    );

    insert_exemplars(
        &mut data_point_json,
        &data_point.exemplars,
        flatten_exemplars,
    );

    insert_data_point_flags(&mut data_point_json, data_point.flags);
    if let Some(value) = &data_point.value {
        match value {
            NumberDataPointValue::AsDouble(double_val) => {
                data_point_json.insert(
                    "data_point_value".to_string(),
                    serde_json::Number::from_f64(*double_val)
                        .map(Value::Number)
                        .unwrap_or(Value::Null),
                );
            }
            NumberDataPointValue::AsInt(int_val) => {
                data_point_json.insert(
                    "data_point_value".to_string(),
                    Value::Number(serde_json::Number::from(*int_val)),
                );
            }
        }
    }
    data_point_json
}

/// The own fields of the row of one sum data point
fn sum_data_point_row(
    sum: &Sum,
    data_point: &NumberDataPoint,
    flatten_exemplars: bool,
    extra: usize,
) -> Map<String, Value> {
    let mut dp = number_data_point_row(data_point, flatten_exemplars, extra);
    insert_aggregation_temporality(&mut dp, sum.aggregation_temporality);
    dp.insert("is_monotonic".to_string(), Value::Bool(sum.is_monotonic));
    dp
}

/// The own fields of the row of one histogram data point
fn histogram_data_point_row(
    histogram: &Histogram,
    data_point: &HistogramDataPoint,
    flatten_exemplars: bool,
    extra: usize,
) -> Map<String, Value> {
    let capacity = attribute_capacity(&data_point.attributes) + 10 + extra;
    let mut data_point_json = Map::with_capacity(capacity);
    insert_attributes_fitted(&mut data_point_json, &data_point.attributes, capacity);
    data_point_json.insert(
        "start_time_unix_nano".to_string(),
        Value::String(convert_epoch_nano_to_timestamp(
            data_point.start_time_unix_nano as i64,
        )),
    );
    data_point_json.insert(
        "time_unix_nano".to_string(),
        Value::String(convert_epoch_nano_to_timestamp(
            data_point.time_unix_nano as i64,
        )),
    );
    data_point_json.insert(
        "data_point_count".to_string(),
        Value::Number(data_point.count.into()),
    );
    insert_number_if_some(&mut data_point_json, "data_point_sum", &data_point.sum);
    let data_point_bucket_counts = Value::Array(
        data_point
            .bucket_counts
            .iter()
            .map(|&count| Value::Number(count.into()))
            .collect(),
    );
    data_point_json.insert(
        "data_point_bucket_counts".to_string(),
        data_point_bucket_counts,
    );
    let data_point_explicit_bounds = Value::Array(
        data_point
            .explicit_bounds
            .iter()
            .map(|bound| {
                serde_json::Number::from_f64(*bound)
                    .map(Value::Number)
                    .unwrap_or(Value::Null)
            })
            .collect(),
    );
    data_point_json.insert(
        "data_point_explicit_bounds".to_string(),
        data_point_explicit_bounds,
    );
    insert_exemplars(
        &mut data_point_json,
        &data_point.exemplars,
        flatten_exemplars,
    );

    insert_data_point_flags(&mut data_point_json, data_point.flags);
    insert_number_if_some(&mut data_point_json, "data_point_min", &data_point.min);
    insert_number_if_some(&mut data_point_json, "data_point_max", &data_point.max);
    insert_aggregation_temporality(&mut data_point_json, histogram.aggregation_temporality);
    data_point_json
}

/// The own fields of the row of one exponential histogram data point
fn exp_histogram_data_point_row(
    exp_histogram: &ExponentialHistogram,
    data_point: &ExponentialHistogramDataPoint,
    flatten_exemplars: bool,
    extra: usize,
) -> Map<String, Value> {
    let capacity = attribute_capacity(&data_point.attributes) + 14 + extra;
    let mut data_point_json = Map::with_capacity(capacity);
    insert_attributes_fitted(&mut data_point_json, &data_point.attributes, capacity);
    data_point_json.insert(
        "start_time_unix_nano".to_string(),
        Value::String(convert_epoch_nano_to_timestamp(
            data_point.start_time_unix_nano as i64,
        )),
    );
    data_point_json.insert(
        "time_unix_nano".to_string(),
        Value::String(convert_epoch_nano_to_timestamp(
            data_point.time_unix_nano as i64,
        )),
    );
    data_point_json.insert(
        "data_point_count".to_string(),
        Value::Number(data_point.count.into()),
    );
    insert_number_if_some(&mut data_point_json, "data_point_sum", &data_point.sum);
    data_point_json.insert(
        "data_point_scale".to_string(),
        Value::Number(data_point.scale.into()),
    );
    data_point_json.insert(
        "data_point_zero_count".to_string(),
        Value::Number(data_point.zero_count.into()),
    );
    if let Some(positive) = &data_point.positive {
        data_point_json.insert(
            "positive_offset".to_string(),
            Value::Number(positive.offset.into()),
        );
        data_point_json.insert(
            "positive_bucket_count".to_string(),
            Value::Array(
                positive
                    .bucket_counts
                    .iter()
                    .map(|&count| Value::Number(count.into()))
                    .collect(),
            ),
        );
    }
    if let Some(negative) = &data_point.negative {
        data_point_json.insert(
            "negative_offset".to_string(),
            Value::Number(negative.offset.into()),
        );
        data_point_json.insert(
            "negative_bucket_count".to_string(),
            Value::Array(
                negative
                    .bucket_counts
                    .iter()
                    .map(|&count| Value::Number(count.into()))
                    .collect(),
            ),
        );
    }
    insert_exemplars(
        &mut data_point_json,
        &data_point.exemplars,
        flatten_exemplars,
    );

    insert_data_point_flags(&mut data_point_json, data_point.flags);
    insert_aggregation_temporality(&mut data_point_json, exp_histogram.aggregation_temporality);
    data_point_json
}

/// The own fields of the row of one summary data point
fn summary_data_point_row(data_point: &SummaryDataPoint, extra: usize) -> Map<String, Value> {
    let capacity = attribute_capacity(&data_point.attributes) + 8 + extra;
    let mut data_point_json = Map::with_capacity(capacity);
    insert_attributes_fitted(&mut data_point_json, &data_point.attributes, capacity);
    data_point_json.insert(
        "start_time_unix_nano".to_string(),
        Value::String(convert_epoch_nano_to_timestamp(
            data_point.start_time_unix_nano as i64,
        )),
    );
    data_point_json.insert(
        "time_unix_nano".to_string(),
        Value::String(convert_epoch_nano_to_timestamp(
            data_point.time_unix_nano as i64,
        )),
    );
    data_point_json.insert(
        "data_point_count".to_string(),
        Value::Number(data_point.count.into()),
    );
    data_point_json.insert(
        "data_point_sum".to_string(),
        serde_json::Number::from_f64(data_point.sum)
            .map(Value::Number)
            .unwrap_or(Value::Null),
    );
    data_point_json.insert(
        "data_point_quantile_values".to_string(),
        Value::Array(
            data_point
                .quantile_values
                .iter()
                .map(|quantile_value| {
                    let mut quantile_map = Map::with_capacity(2);
                    quantile_map.insert(
                        "quantile".to_string(),
                        serde_json::Number::from_f64(quantile_value.quantile)
                            .map(Value::Number)
                            .unwrap_or(Value::Null),
                    );
                    quantile_map.insert(
                        "value".to_string(),
                        serde_json::Number::from_f64(quantile_value.value)
                            .map(Value::Number)
                            .unwrap_or(Value::Null),
                    );
                    Value::Object(quantile_map)
                })
                .collect(),
        ),
    );
    insert_data_point_flags(&mut data_point_json, data_point.flags);
    data_point_json
}

/// One row of a metric, handed to the caller of `metric_rows`
pub enum MetricRow {
    /// The row of one data point
    Point(Map<String, Value>),
    /// The one row of a metric that has data but no data points
    NoPoints(Map<String, Value>),
}

/// Fields every row of one metric gets, merged over the data point's own fields
struct MetricFields {
    name: Value,
    description: Value,
    unit: Value,
    metric_type: Value,
    metadata: Map<String, Value>,
}

impl MetricFields {
    fn apply(&self, mut dp: Map<String, Value>) -> Map<String, Value> {
        dp.insert("metric_name".to_string(), self.name.clone());
        dp.insert("metric_description".to_string(), self.description.clone());
        dp.insert("metric_unit".to_string(), self.unit.clone());
        dp.insert("metric_type".to_string(), self.metric_type.clone());
        for (k, v) in &self.metadata {
            dp.insert(k.clone(), v.clone());
        }
        dp
    }
}

/// Hands the rows of one metric to `emit` one at a time: one per data point, each
/// built once the one before it was handed over, or one for a metric that has data
/// but no data points. A metric without data has no rows. `merged` is the number of
/// fields the caller merges over every row after this (a scope's envelope); rows
/// are sized for them so that merging never has to grow a row map.
pub fn metric_rows<E>(
    metrics_record: &Metric,
    flatten_exemplars: bool,
    merged: usize,
    emit: impl FnMut(MetricRow) -> Result<(), E>,
) -> Result<(), E> {
    if metrics_record.data.is_none() {
        return Ok(());
    }
    let metadata = metric_metadata(metrics_record);
    metric_rows_with_metadata(metrics_record, flatten_exemplars, merged, metadata, emit)
}

fn metric_metadata(metric: &Metric) -> Map<String, Value> {
    let capacity = attribute_capacity(&metric.metadata);
    let mut metadata = Map::with_capacity(capacity);
    insert_attributes_fitted(&mut metadata, &metric.metadata, capacity);
    metadata
}

fn metric_rows_with_metadata<E>(
    metrics_record: &Metric,
    flatten_exemplars: bool,
    merged: usize,
    metadata: Map<String, Value>,
    mut emit: impl FnMut(MetricRow) -> Result<(), E>,
) -> Result<(), E> {
    let Some(data) = &metrics_record.data else {
        return Ok(());
    };
    let metric_type = match data {
        metric::Data::Gauge(_) => "gauge",
        metric::Data::Sum(_) => "sum",
        metric::Data::Histogram(_) => "histogram",
        metric::Data::ExponentialHistogram(_) => "exponential_histogram",
        metric::Data::Summary(_) => "summary",
    };

    let fields = MetricFields {
        name: Value::String(metrics_record.name.clone()),
        description: Value::String(metrics_record.description.clone()),
        unit: Value::String(metrics_record.unit.clone()),
        metric_type: Value::String(metric_type.to_string()),
        metadata,
    };
    let extra = 4 + fields.metadata.len() + merged;

    let points = match data {
        metric::Data::Gauge(gauge) => {
            for dp in &gauge.data_points {
                emit(MetricRow::Point(fields.apply(number_data_point_row(
                    dp,
                    flatten_exemplars,
                    extra,
                ))))?;
            }
            gauge.data_points.len()
        }
        metric::Data::Sum(sum) => {
            for dp in &sum.data_points {
                emit(MetricRow::Point(fields.apply(sum_data_point_row(
                    sum,
                    dp,
                    flatten_exemplars,
                    extra,
                ))))?;
            }
            sum.data_points.len()
        }
        metric::Data::Histogram(histogram) => {
            for dp in &histogram.data_points {
                emit(MetricRow::Point(fields.apply(histogram_data_point_row(
                    histogram,
                    dp,
                    flatten_exemplars,
                    extra,
                ))))?;
            }
            histogram.data_points.len()
        }
        metric::Data::ExponentialHistogram(exp_histogram) => {
            for dp in &exp_histogram.data_points {
                emit(MetricRow::Point(fields.apply(
                    exp_histogram_data_point_row(exp_histogram, dp, flatten_exemplars, extra),
                )))?;
            }
            exp_histogram.data_points.len()
        }
        metric::Data::Summary(summary) => {
            for dp in &summary.data_points {
                emit(MetricRow::Point(
                    fields.apply(summary_data_point_row(dp, extra)),
                ))?;
            }
            summary.data_points.len()
        }
    };

    if points == 0 {
        let MetricFields {
            name,
            description,
            unit,
            metric_type,
            metadata,
        } = fields;
        let mut single = Map::with_capacity(metadata.len() + 8 + merged);
        single.insert("metric_name".to_string(), name);
        single.insert("metric_description".to_string(), description);
        single.insert("metric_unit".to_string(), unit);
        single.insert("metric_type".to_string(), metric_type);
        match data {
            metric::Data::Sum(sum) => {
                insert_aggregation_temporality(&mut single, sum.aggregation_temporality);
                single.insert("is_monotonic".to_string(), Value::Bool(sum.is_monotonic));
            }
            metric::Data::Histogram(histogram) => {
                insert_aggregation_temporality(&mut single, histogram.aggregation_temporality);
            }
            metric::Data::ExponentialHistogram(exp_histogram) => {
                insert_aggregation_temporality(&mut single, exp_histogram.aggregation_temporality);
            }
            _ => {}
        }
        single.extend(metadata);
        emit(MetricRow::NoPoints(single))?;
    }
    Ok(())
}

/// this function flattens the `Metric` object
/// each metric object has json object for gauge, sum, histogram, exponential histogram, summary
/// this function flatten the metric json object
/// and returns a `Vec` of `Map` of the flattened json
pub fn flatten_metrics_record(
    metrics_record: &Metric,
    flatten_exemplars: bool,
) -> Vec<Map<String, Value>> {
    let mut rows = Vec::new();
    let Ok(()) =
        metric_rows::<std::convert::Infallible>(metrics_record, flatten_exemplars, 0, |row| {
            rows.push(match row {
                MetricRow::Point(row) | MetricRow::NoPoints(row) => row,
            });
            Ok(())
        });
    rows
}

/// Hash-ready labels keep each key and value in separate writes. FxHasher
/// incorporates write boundaries, even when concatenation gives the same bytes.
#[derive(Default)]
pub struct SharedMetricEnvelope {
    pub(crate) fields: Map<String, Value>,
    pub(crate) labels: Vec<(String, String)>,
    pub(crate) bytes: usize,
    pub(crate) json_fields_len: u64,
    pub(crate) arrow_data_bytes: usize,
    pub(crate) eligible: bool,
}

#[derive(Default)]
pub(crate) struct MetricEnvelope {
    shared: Arc<SharedMetricEnvelope>,
}

fn metric_or_dp_fixed_key(key: &str) -> bool {
    matches!(
        key,
        "metric_name"
            | "metric_description"
            | "metric_unit"
            | "start_time_unix_nano"
            | "time_unix_nano"
            | "exemplars"
            | "exemplar_time_unix_nano"
            | "exemplar_span_id"
            | "exemplar_trace_id"
            | "exemplar_value"
            | "exemplars_exemplar_time_unix_nano"
            | "exemplars_exemplar_span_id"
            | "exemplars_exemplar_trace_id"
            | "exemplars_exemplar_value"
            | "data_point_value"
            | "data_point_count"
            | "data_point_sum"
            | "data_point_bucket_counts"
            | "data_point_explicit_bounds"
            | "data_point_quantile_values"
            | "data_point_quantile_values_quantile"
            | "data_point_quantile_values_value"
            | "data_point_min"
            | "data_point_max"
            | "data_point_scale"
            | "data_point_zero_count"
            | "data_point_flags"
            | "data_point_flags_description"
            | "positive_offset"
            | "positive_bucket_count"
            | "negative_offset"
            | "negative_bucket_count"
            | "is_monotonic"
            | "aggregation_temporality"
            | "aggregation_temporality_description"
            | "metric_type"
            | SERIES_HASH_COLUMN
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

impl From<Map<String, Value>> for MetricEnvelope {
    fn from(fields: Map<String, Value>) -> Self {
        let labels = sorted_envelope_labels(&fields);
        let bytes = map_cloned_bytes(&fields);
        let mut eligible = true;
        let mut json_fields_len = 0u64;
        let mut arrow_data_bytes = 0usize;
        for (k, v) in &fields {
            if metric_or_dp_fixed_key(k) || !scalar_value(v) {
                eligible = false;
                break;
            }
            let Some(klen) = string_json_len(k) else {
                eligible = false;
                break;
            };
            let Some(next) = json_fields_len.checked_add(klen as u64 + 2 + json_compact_len(v))
            else {
                eligible = false;
                break;
            };
            json_fields_len = next;
            arrow_data_bytes += value_arrow_data_bytes(v);
        }
        Self {
            shared: Arc::new(SharedMetricEnvelope {
                fields,
                labels,
                bytes,
                json_fields_len,
                arrow_data_bytes,
                eligible,
            }),
        }
    }
}

fn sorted_envelope_labels(envelope: &Map<String, Value>) -> Vec<(String, String)> {
    let mut labels: Vec<_> = envelope
        .iter()
        .filter(|(key, _)| is_series_label(key))
        .map(|(key, v)| (key.clone(), label_text(v).into_owned()))
        .collect();
    labels.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    labels
}

fn is_series_label(key: &str) -> bool {
    !OTEL_METRICS_KNOWN_FIELDS.contains(key) && !key.starts_with("exemplars_")
}

fn label_text(value: &Value) -> Cow<'_, str> {
    match value {
        Value::String(s) => Cow::Borrowed(s),
        Value::Bool(true) => Cow::Borrowed("true"),
        Value::Bool(false) => Cow::Borrowed("false"),
        Value::Null => Cow::Borrowed("null"),
        value => Cow::Owned(value.to_string()),
    }
}

fn hash_sorted_labels<'a>(
    metric_name: Option<&str>,
    labels: impl Iterator<Item = (&'a str, &'a str)>,
) -> u64 {
    let mut hasher = FxHasher::default();
    if let Some(name) = metric_name {
        hasher.write(name.as_bytes());
        hasher.write(b"\0");
    }
    for (key, value) in labels {
        hasher.write(key.as_bytes());
        hasher.write(b"=");
        hasher.write(value.as_bytes());
        hasher.write(b"\0");
    }
    hasher.finish()
}

/// Fields every row of one `ResourceMetrics` gets, and its Prometheus target identity
pub struct ResourceMetricFields {
    fields: Map<String, Value>,
    target_identity: Option<(String, String)>,
}

impl ResourceMetricFields {
    pub fn new(resource: Option<&Resource>, schema_url: &str) -> Self {
        // Build resource-level fields once per resource
        let capacity = resource.map_or(0, |resource| attribute_capacity(&resource.attributes)) + 2;
        let mut resource_fields = Map::with_capacity(capacity);
        if let Some(resource) = resource {
            insert_attributes_fitted(&mut resource_fields, &resource.attributes, capacity);
            resource_fields.insert(
                "resource_dropped_attributes_count".to_string(),
                Value::Number(resource.dropped_attributes_count.into()),
            );
        }
        resource_fields.insert(
            "resource_schema_url".to_string(),
            Value::String(schema_url.to_string()),
        );

        // Prometheus uses these labels as the foreign key between every
        // metric from this resource and its generated target_info series.
        let target_identity = prometheus_target_identity(&resource_fields);
        if let Some(identity) = &target_identity {
            insert_prometheus_target_identity(&mut resource_fields, identity);
        }
        Self {
            fields: resource_fields,
            target_identity,
        }
    }

    /// Envelope = resource + scope fields, merged over every row of the scope
    pub fn scope_envelope(
        &self,
        scope: Option<&InstrumentationScope>,
        scope_schema_url: &str,
    ) -> Map<String, Value> {
        let mut envelope = self.fields.clone();

        if let Some(scope) = scope {
            envelope.insert("scope_name".to_string(), Value::String(scope.name.clone()));
            envelope.insert(
                "scope_version".to_string(),
                Value::String(scope.version.clone()),
            );
            insert_attributes(&mut envelope, &scope.attributes);
            envelope.insert(
                "scope_dropped_attributes_count".to_string(),
                Value::Number(scope.dropped_attributes_count.into()),
            );
        }
        envelope.insert(
            "scope_schema_url".to_string(),
            Value::String(scope_schema_url.to_string()),
        );
        // Scope attributes are merged after resource attributes. Reapply
        // the derived identity so they cannot shadow job or instance.
        if let Some(identity) = &self.target_identity {
            insert_prometheus_target_identity(&mut envelope, identity);
        }
        envelope
    }

    /// Whether the rows of this resource get Prometheus `job` and `instance`
    /// labels, and the resource a `target_info` row
    pub fn has_target_identity(&self) -> bool {
        self.target_identity.is_some()
    }

    /// The `target_info` row of this resource, at the latest data point
    /// timestamp of its rows, if it has a Prometheus target identity
    pub fn target_info(&self, latest: Option<String>) -> Option<Map<String, Value>> {
        // Emit one target_info sample per OTel resource, using its latest data
        // point timestamp so current metadata joins remain available.
        if self.target_identity.is_some()
            && let Some(timestamp) = latest
        {
            Some(target_info_record(&self.fields, timestamp))
        } else {
            None
        }
    }
}

/// Hands the rows of every metric of one scope to `sink`, tracking in `latest` the
/// latest `time_unix_nano` of the rows for the resource's `target_info` row
pub fn metric_rows_into<S: RowSink + ?Sized>(
    metric: &Metric,
    envelope: &Map<String, Value>,
    flatten_exemplars: bool,
    latest: &mut Option<String>,
    sink: &mut S,
) -> Result<(), S::Error> {
    metric_rows_with_labels(
        metric,
        envelope,
        &sorted_envelope_labels(envelope),
        flatten_exemplars,
        latest,
        sink,
    )
}

impl MetricEnvelope {
    pub(crate) fn emit<S: RowSink + ?Sized>(
        &self,
        metric: &Metric,
        flatten_exemplars: bool,
        latest: &mut Option<String>,
        sink: &mut S,
    ) -> Result<(), S::Error> {
        sink.metric(metric, &self.shared, flatten_exemplars, latest)
    }
}

pub(crate) fn metric_rows_fallback<S: RowSink + ?Sized>(
    metric: &Metric,
    envelope: &SharedMetricEnvelope,
    flatten_exemplars: bool,
    latest: &mut Option<String>,
    sink: &mut S,
) -> Result<(), S::Error> {
    metric_rows_with_labels(
        metric,
        &envelope.fields,
        &envelope.labels,
        flatten_exemplars,
        latest,
        sink,
    )
}

fn metric_rows_with_labels<S: RowSink + ?Sized>(
    metric: &Metric,
    envelope: &Map<String, Value>,
    envelope_labels: &[(String, String)],
    flatten_exemplars: bool,
    latest: &mut Option<String>,
    sink: &mut S,
) -> Result<(), S::Error> {
    if metric.data.is_none() {
        sink.record_end();
        return Ok(());
    }
    let metadata = metric_metadata(metric);
    metric_rows_with_labels_and_metadata(
        metric,
        envelope,
        envelope_labels,
        metadata,
        flatten_exemplars,
        latest,
        sink,
    )
}

fn metric_rows_with_labels_and_metadata<S: RowSink + ?Sized>(
    metric: &Metric,
    envelope: &Map<String, Value>,
    envelope_labels: &[(String, String)],
    metadata: Map<String, Value>,
    flatten_exemplars: bool,
    latest: &mut Option<String>,
    sink: &mut S,
) -> Result<(), S::Error> {
    let mut metric_labels = sorted_envelope_labels(&metadata);
    metric_labels.retain(|(key, _)| !envelope.contains_key(key));
    let shared: Vec<_> = envelope_labels
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .merge_by(
            metric_labels.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            |a, b| a.0 < b.0,
        )
        .collect();
    let mut shared_hash = None;
    metric_rows_with_metadata(metric, flatten_exemplars, envelope.len(), metadata, |row| {
        let (mut dp, point) = match row {
            MetricRow::Point(dp) => (dp, true),
            MetricRow::NoPoints(dp) => (dp, false),
        };
        if let Some(Value::String(timestamp)) = dp.get("time_unix_nano")
            && latest.as_ref().is_none_or(|latest| timestamp > latest)
        {
            *latest = Some(timestamp.clone());
        }
        let name = envelope
            .get("metric_name")
            .or_else(|| dp.get("metric_name"))
            .and_then(Value::as_str);
        let mut labels: Vec<_> = dp
            .iter()
            .filter(|(k, _)| {
                is_series_label(k)
                    && !envelope.contains_key(*k)
                    && metric_labels
                        .binary_search_by(|(key, _)| key.cmp(k))
                        .is_err()
            })
            .map(|(k, v)| (k.as_str(), label_text(v)))
            .collect();
        let series_hash = if labels.is_empty() {
            *shared_hash.get_or_insert_with(|| hash_sorted_labels(name, shared.iter().copied()))
        } else {
            labels.sort_unstable_by(|a, b| a.0.cmp(b.0));
            let pairs = labels.iter().map(|(k, v)| (*k, v.as_ref()));
            hash_sorted_labels(
                name,
                shared.iter().copied().merge_by(pairs, |a, b| a.0 < b.0),
            )
        };
        for (k, v) in envelope {
            dp.insert(k.clone(), v.clone());
        }
        dp.insert(
            SERIES_HASH_COLUMN.to_string(),
            Value::Number(series_hash.into()),
        );
        if point { sink.point(dp) } else { sink.row(dp) }
    })?;
    sink.record_end();
    Ok(())
}

/// Metric-level fields shared across every data point of one `Metric`.
pub(crate) struct SharedMetricMeta {
    pub(crate) envelope: Arc<SharedMetricEnvelope>,
    pub(crate) name: String,
    pub(crate) description: String,
    pub(crate) unit: String,
    pub(crate) metric_type: &'static str,
    pub(crate) metadata: Vec<(String, Value)>,
    pub(crate) temporality: Option<(i32, &'static str)>,
    pub(crate) is_monotonic: Option<bool>,
    pub(crate) bytes: usize,
    pub(crate) json_fields_len: u64,
    pub(crate) arrow_data_bytes: usize,
}

impl SharedMetricMeta {
    fn try_new(
        metric: &Metric,
        envelope: &Arc<SharedMetricEnvelope>,
        metadata: &Map<String, Value>,
    ) -> Option<Self> {
        if !envelope.eligible || !scalar_attributes(&metric.metadata) {
            return None;
        }
        let data = metric.data.as_ref()?;
        let (metric_type, temporality, is_monotonic, has_points) = match data {
            metric::Data::Gauge(g) => ("gauge", None, None, !g.data_points.is_empty()),
            metric::Data::Sum(s) => (
                "sum",
                Some((
                    s.aggregation_temporality,
                    aggregation_temporality_description(s.aggregation_temporality),
                )),
                Some(s.is_monotonic),
                !s.data_points.is_empty(),
            ),
            metric::Data::Histogram(h) => (
                "histogram",
                Some((
                    h.aggregation_temporality,
                    aggregation_temporality_description(h.aggregation_temporality),
                )),
                None,
                !h.data_points.is_empty(),
            ),
            metric::Data::ExponentialHistogram(e) => (
                "exponential_histogram",
                Some((
                    e.aggregation_temporality,
                    aggregation_temporality_description(e.aggregation_temporality),
                )),
                None,
                !e.data_points.is_empty(),
            ),
            metric::Data::Summary(s) => ("summary", None, None, !s.data_points.is_empty()),
        };
        if !has_points {
            return None;
        }
        if metadata.iter().any(|(k, v)| {
            metric_or_dp_fixed_key(k) || envelope.fields.contains_key(k) || !scalar_value(v)
        }) {
            return None;
        }

        let mut bytes = entry_bytes("metric_name".len(), metric.name.len())
            + entry_bytes("metric_description".len(), metric.description.len())
            + entry_bytes("metric_unit".len(), metric.unit.len())
            + entry_bytes("metric_type".len(), metric_type.len());
        let mut json_fields_len = (string_json_len("metric_name")? as u64
            + 2
            + string_json_len(&metric.name)? as u64)
            .checked_add(
                string_json_len("metric_description")? as u64
                    + 2
                    + string_json_len(&metric.description)? as u64,
            )?
            .checked_add(
                string_json_len("metric_unit")? as u64 + 2 + string_json_len(&metric.unit)? as u64,
            )?
            .checked_add(
                string_json_len("metric_type")? as u64 + 2 + string_json_len(metric_type)? as u64,
            )?;
        let mut arrow_data_bytes =
            metric.name.len() + metric.description.len() + metric.unit.len() + metric_type.len();

        if let Some((temp, desc)) = temporality {
            bytes += entry_bytes("aggregation_temporality".len(), 0)
                + entry_bytes("aggregation_temporality_description".len(), desc.len());
            json_fields_len = json_fields_len
                .checked_add(
                    string_json_len("aggregation_temporality")? as u64
                        + 2
                        + json_compact_len(&Value::Number(temp.into())),
                )?
                .checked_add(
                    string_json_len("aggregation_temporality_description")? as u64
                        + 2
                        + string_json_len(desc)? as u64,
                )?;
            arrow_data_bytes += desc.len();
        }
        if let Some(mono) = is_monotonic {
            bytes += entry_bytes("is_monotonic".len(), 0);
            json_fields_len = json_fields_len.checked_add(
                string_json_len("is_monotonic")? as u64 + 2 + if mono { 4 } else { 5 },
            )?;
        }

        let mut meta_vec = Vec::with_capacity(metadata.len());
        for (k, v) in metadata {
            bytes += ENTRY_BYTES + heap_bytes(k.len()) + value_cloned_heap_bytes(v);
            json_fields_len = json_fields_len
                .checked_add(string_json_len(k)? as u64 + 2 + json_compact_len(v))?;
            arrow_data_bytes += value_arrow_data_bytes(v);
            meta_vec.push((k.clone(), v.clone()));
        }

        Some(Self {
            envelope: Arc::clone(envelope),
            name: metric.name.clone(),
            description: metric.description.clone(),
            unit: metric.unit.clone(),
            metric_type,
            metadata: meta_vec,
            temporality,
            is_monotonic,
            bytes,
            json_fields_len,
            arrow_data_bytes,
        })
    }
}

pub(crate) enum MetricNumberValue {
    Float(f64),
    Int(i64),
    Null,
}

pub(crate) struct SimpleExemplar {
    pub(crate) time: OtelTime,
    pub(crate) span_id: Vec<u8>,
    pub(crate) trace_id: Vec<u8>,
    pub(crate) value: f64,
}

pub(crate) enum ColumnarExemplars {
    None,
    Nested(Vec<SimpleExemplar>),
    Flat(SimpleExemplar),
}

pub(crate) enum ColumnarMetricKind {
    Number {
        value: Option<MetricNumberValue>,
    },
    Histogram {
        count: u64,
        sum: Option<f64>,
        bucket_counts: Vec<u64>,
        explicit_bounds: Vec<f64>,
        min: Option<f64>,
        max: Option<f64>,
    },
    ExpHistogram {
        count: u64,
        sum: Option<f64>,
        scale: i32,
        zero_count: u64,
        positive: Option<(i32, Vec<u64>)>,
        negative: Option<(i32, Vec<u64>)>,
    },
    Summary {
        count: u64,
        sum: Option<f64>,
        quantiles: Vec<f64>,
        values: Vec<f64>,
    },
}

pub(crate) struct ColumnarMetricPoint {
    pub(crate) meta: Arc<SharedMetricMeta>,
    pub(crate) attrs: Vec<(String, Value)>,
    pub(crate) start_time: OtelTime,
    pub(crate) time: OtelTime,
    pub(crate) flags: u32,
    pub(crate) flags_description: &'static str,
    pub(crate) kind: ColumnarMetricKind,
    pub(crate) exemplars: ColumnarExemplars,
    pub(crate) series_hash: u64,
}

fn exemplar_finite_f64(value: &ExemplarValue) -> Option<f64> {
    let f = match value {
        ExemplarValue::AsDouble(d) => *d,
        ExemplarValue::AsInt(i) => *i as f64,
    };
    f.is_finite().then_some(f)
}

fn try_simple_exemplars(
    exemplars: &[Exemplar],
    flatten_exemplars: bool,
) -> Option<ColumnarExemplars> {
    if exemplars.is_empty() {
        return Some(ColumnarExemplars::None);
    }
    if flatten_exemplars {
        if exemplars.iter().any(|e| !e.filtered_attributes.is_empty()) {
            return None;
        }
        let ex = exemplars.last()?;
        if !matches!(ex.span_id.len(), 0 | 8) || !matches!(ex.trace_id.len(), 0 | 16) {
            return None;
        }
        let value = exemplar_finite_f64(ex.value.as_ref()?)?;
        return Some(ColumnarExemplars::Flat(SimpleExemplar {
            time: OtelTime::new(ex.time_unix_nano),
            span_id: ex.span_id.clone(),
            trace_id: ex.trace_id.clone(),
            value,
        }));
    }
    let mut out = Vec::with_capacity(exemplars.len());
    for ex in exemplars {
        if !ex.filtered_attributes.is_empty()
            || !matches!(ex.span_id.len(), 0 | 8)
            || !matches!(ex.trace_id.len(), 0 | 16)
        {
            return None;
        }
        let value = exemplar_finite_f64(ex.value.as_ref()?)?;
        out.push(SimpleExemplar {
            time: OtelTime::new(ex.time_unix_nano),
            span_id: ex.span_id.clone(),
            trace_id: ex.trace_id.clone(),
            value,
        });
    }
    Some(ColumnarExemplars::Nested(out))
}

fn update_latest_timestamp(latest: &mut Option<String>, time: &OtelTime) {
    time.with_text(|text| {
        if latest.as_ref().is_none_or(|cur| text > cur.as_str()) {
            *latest = Some(text.to_owned());
        }
    });
}

fn compute_point_series_hash(
    metric_name: &str,
    shared: &[(&str, &str)],
    shared_hash: &mut Option<u64>,
    attrs: &[(String, Value)],
) -> u64 {
    let mut labels: Vec<(&str, Cow<'_, str>)> = attrs
        .iter()
        .filter(|(k, _)| is_series_label(k))
        .map(|(k, v)| (k.as_str(), label_text(v)))
        .collect();
    if labels.is_empty() {
        *shared_hash
            .get_or_insert_with(|| hash_sorted_labels(Some(metric_name), shared.iter().copied()))
    } else {
        labels.sort_unstable_by(|a, b| a.0.cmp(b.0));
        let pairs = labels.iter().map(|(k, v)| (*k, v.as_ref()));
        hash_sorted_labels(
            Some(metric_name),
            shared.iter().copied().merge_by(pairs, |a, b| a.0 < b.0),
        )
    }
}

impl ColumnarMetricPoint {
    pub(crate) fn row_bytes(&self) -> usize {
        let mut local = entry_bytes("start_time_unix_nano".len(), self.start_time.capacity())
            + entry_bytes("time_unix_nano".len(), self.time.capacity())
            + entry_bytes("data_point_flags".len(), 0)
            + entry_bytes(
                "data_point_flags_description".len(),
                self.flags_description.len(),
            )
            + entry_bytes(SERIES_HASH_COLUMN.len(), 0);
        for (k, v) in &self.attrs {
            local += ENTRY_BYTES + heap_bytes(k.capacity()) + value_heap_bytes(v);
        }
        match &self.kind {
            ColumnarMetricKind::Number { value } => {
                if value.is_some() {
                    local += entry_bytes("data_point_value".len(), 0);
                }
            }
            ColumnarMetricKind::Histogram {
                sum,
                bucket_counts,
                explicit_bounds,
                min,
                max,
                ..
            } => {
                local += entry_bytes("data_point_count".len(), 0);
                if sum.is_some() {
                    local += entry_bytes("data_point_sum".len(), 0);
                }
                local += ENTRY_BYTES
                    + heap_bytes("data_point_bucket_counts".len())
                    + heap_bytes(bucket_counts.len() * VALUE_BYTES);
                local += ENTRY_BYTES
                    + heap_bytes("data_point_explicit_bounds".len())
                    + heap_bytes(explicit_bounds.len() * VALUE_BYTES);
                if min.is_some() {
                    local += entry_bytes("data_point_min".len(), 0);
                }
                if max.is_some() {
                    local += entry_bytes("data_point_max".len(), 0);
                }
            }
            ColumnarMetricKind::ExpHistogram {
                sum,
                positive,
                negative,
                ..
            } => {
                local += entry_bytes("data_point_count".len(), 0);
                if sum.is_some() {
                    local += entry_bytes("data_point_sum".len(), 0);
                }
                local += entry_bytes("data_point_scale".len(), 0);
                local += entry_bytes("data_point_zero_count".len(), 0);
                if let Some((_, counts)) = positive {
                    local += entry_bytes("positive_offset".len(), 0);
                    local += ENTRY_BYTES
                        + heap_bytes("positive_bucket_count".len())
                        + heap_bytes(counts.len() * VALUE_BYTES);
                }
                if let Some((_, counts)) = negative {
                    local += entry_bytes("negative_offset".len(), 0);
                    local += ENTRY_BYTES
                        + heap_bytes("negative_bucket_count".len())
                        + heap_bytes(counts.len() * VALUE_BYTES);
                }
            }
            ColumnarMetricKind::Summary { quantiles, .. } => {
                let n = quantiles.len();
                local += entry_bytes("data_point_count".len(), 0);
                local += entry_bytes("data_point_sum".len(), 0);
                let elem_bytes = entry_bytes("quantile".len(), 0) + entry_bytes("value".len(), 0);
                let array_mem = heap_bytes(n * VALUE_BYTES)
                    + n * elem_bytes
                    + 2 * (ENTRY_BYTES + n * VALUE_BYTES);
                local += ENTRY_BYTES + heap_bytes("data_point_quantile_values".len()) + array_mem;
            }
        }
        match &self.exemplars {
            ColumnarExemplars::None => {}
            ColumnarExemplars::Flat(ex) => {
                local += entry_bytes("exemplar_time_unix_nano".len(), ex.time.capacity())
                    + entry_bytes("exemplar_span_id".len(), ex.span_id.len() * 2)
                    + entry_bytes("exemplar_trace_id".len(), ex.trace_id.len() * 2)
                    + entry_bytes("exemplar_value".len(), 0);
            }
            ColumnarExemplars::Nested(list) => {
                let n = list.len();
                let mut array_mem = heap_bytes(n * VALUE_BYTES);
                for ex in list {
                    array_mem += entry_bytes("exemplar_time_unix_nano".len(), ex.time.capacity())
                        + entry_bytes("exemplar_span_id".len(), ex.span_id.len() * 2)
                        + entry_bytes("exemplar_trace_id".len(), ex.trace_id.len() * 2)
                        + entry_bytes("exemplar_value".len(), 0);
                }
                array_mem += 4 * (ENTRY_BYTES + n * VALUE_BYTES);
                local += ENTRY_BYTES + heap_bytes("exemplars".len()) + array_mem;
            }
        }
        VALUE_BYTES + local + self.meta.bytes + self.meta.envelope.bytes
    }

    pub(crate) fn arrow_data_bytes(&self) -> usize {
        let mut bytes = self.start_time.len()
            + self.time.len()
            + self.flags_description.len()
            + self
                .attrs
                .iter()
                .map(|(_, v)| value_arrow_data_bytes(v))
                .sum::<usize>()
            + self.meta.arrow_data_bytes
            + self.meta.envelope.arrow_data_bytes;
        match &self.kind {
            ColumnarMetricKind::Number { .. } => {}
            ColumnarMetricKind::Histogram {
                bucket_counts,
                explicit_bounds,
                ..
            } => {
                bytes += bucket_counts.len() * 8 + explicit_bounds.len() * 8;
            }
            ColumnarMetricKind::ExpHistogram {
                positive, negative, ..
            } => {
                if let Some((_, counts)) = positive {
                    bytes += counts.len() * 8;
                }
                if let Some((_, counts)) = negative {
                    bytes += counts.len() * 8;
                }
            }
            ColumnarMetricKind::Summary {
                quantiles, values, ..
            } => {
                bytes += quantiles.len() * 8 + values.len() * 8;
            }
        }
        match &self.exemplars {
            ColumnarExemplars::None => {}
            ColumnarExemplars::Flat(ex) => {
                bytes += ex.time.len() + ex.span_id.len() * 2 + ex.trace_id.len() * 2;
            }
            ColumnarExemplars::Nested(list) => {
                for ex in list {
                    bytes += ex.time.len() + ex.span_id.len() * 2 + ex.trace_id.len() * 2 + 8;
                }
            }
        }
        bytes
    }

    pub(crate) fn into_json(self) -> Value {
        let mut row = Map::with_capacity(
            self.attrs.len() + 16 + self.meta.metadata.len() + self.meta.envelope.fields.len(),
        );
        for (k, v) in self.attrs {
            row.insert(k, v);
        }
        row.insert(
            "start_time_unix_nano".to_string(),
            Value::String(self.start_time.into_string()),
        );
        row.insert(
            "time_unix_nano".to_string(),
            Value::String(self.time.into_string()),
        );

        let push_exemplars =
            |row: &mut Map<String, Value>, exemplars: ColumnarExemplars| match exemplars {
                ColumnarExemplars::None => {}
                ColumnarExemplars::Flat(ex) => {
                    row.insert(
                        "exemplar_time_unix_nano".to_string(),
                        Value::String(ex.time.into_string()),
                    );
                    row.insert(
                        "exemplar_span_id".to_string(),
                        Value::String(hex::encode(&ex.span_id)),
                    );
                    row.insert(
                        "exemplar_trace_id".to_string(),
                        Value::String(hex::encode(&ex.trace_id)),
                    );
                    row.insert(
                        "exemplar_value".to_string(),
                        serde_json::Number::from_f64(ex.value)
                            .map(Value::Number)
                            .unwrap_or(Value::Null),
                    );
                }
                ColumnarExemplars::Nested(list) => {
                    let arr = list
                        .into_iter()
                        .map(|ex| {
                            let mut m = Map::with_capacity(4);
                            m.insert(
                                "exemplar_time_unix_nano".to_string(),
                                Value::String(ex.time.into_string()),
                            );
                            m.insert(
                                "exemplar_span_id".to_string(),
                                Value::String(hex::encode(&ex.span_id)),
                            );
                            m.insert(
                                "exemplar_trace_id".to_string(),
                                Value::String(hex::encode(&ex.trace_id)),
                            );
                            m.insert(
                                "exemplar_value".to_string(),
                                serde_json::Number::from_f64(ex.value)
                                    .map(Value::Number)
                                    .unwrap_or(Value::Null),
                            );
                            Value::Object(m)
                        })
                        .collect();
                    row.insert("exemplars".to_string(), Value::Array(arr));
                }
            };

        match self.kind {
            ColumnarMetricKind::Number { value } => {
                push_exemplars(&mut row, self.exemplars);
                row.insert(
                    "data_point_flags".to_string(),
                    Value::Number(self.flags.into()),
                );
                row.insert(
                    "data_point_flags_description".to_string(),
                    Value::String(self.flags_description.to_string()),
                );
                if let Some(value) = value {
                    let json_val = match value {
                        MetricNumberValue::Float(f) => serde_json::Number::from_f64(f)
                            .map(Value::Number)
                            .unwrap_or(Value::Null),
                        MetricNumberValue::Int(i) => Value::Number(serde_json::Number::from(i)),
                        MetricNumberValue::Null => Value::Null,
                    };
                    row.insert("data_point_value".to_string(), json_val);
                }
                if let Some((temp, desc)) = self.meta.temporality {
                    row.insert(
                        "aggregation_temporality".to_string(),
                        Value::Number(temp.into()),
                    );
                    row.insert(
                        "aggregation_temporality_description".to_string(),
                        Value::String(desc.to_string()),
                    );
                }
                if let Some(mono) = self.meta.is_monotonic {
                    row.insert("is_monotonic".to_string(), Value::Bool(mono));
                }
            }
            ColumnarMetricKind::Histogram {
                count,
                sum,
                bucket_counts,
                explicit_bounds,
                min,
                max,
            } => {
                row.insert("data_point_count".to_string(), Value::Number(count.into()));
                insert_number_if_some(&mut row, "data_point_sum", &sum);
                row.insert(
                    "data_point_bucket_counts".to_string(),
                    Value::Array(
                        bucket_counts
                            .into_iter()
                            .map(|c| Value::Number(c.into()))
                            .collect(),
                    ),
                );
                row.insert(
                    "data_point_explicit_bounds".to_string(),
                    Value::Array(
                        explicit_bounds
                            .into_iter()
                            .map(|b| {
                                serde_json::Number::from_f64(b)
                                    .map(Value::Number)
                                    .unwrap_or(Value::Null)
                            })
                            .collect(),
                    ),
                );
                push_exemplars(&mut row, self.exemplars);
                row.insert(
                    "data_point_flags".to_string(),
                    Value::Number(self.flags.into()),
                );
                row.insert(
                    "data_point_flags_description".to_string(),
                    Value::String(self.flags_description.to_string()),
                );
                insert_number_if_some(&mut row, "data_point_min", &min);
                insert_number_if_some(&mut row, "data_point_max", &max);
                if let Some((temp, desc)) = self.meta.temporality {
                    row.insert(
                        "aggregation_temporality".to_string(),
                        Value::Number(temp.into()),
                    );
                    row.insert(
                        "aggregation_temporality_description".to_string(),
                        Value::String(desc.to_string()),
                    );
                }
            }
            ColumnarMetricKind::ExpHistogram {
                count,
                sum,
                scale,
                zero_count,
                positive,
                negative,
            } => {
                row.insert("data_point_count".to_string(), Value::Number(count.into()));
                insert_number_if_some(&mut row, "data_point_sum", &sum);
                row.insert("data_point_scale".to_string(), Value::Number(scale.into()));
                row.insert(
                    "data_point_zero_count".to_string(),
                    Value::Number(zero_count.into()),
                );
                if let Some((offset, counts)) = positive {
                    row.insert("positive_offset".to_string(), Value::Number(offset.into()));
                    row.insert(
                        "positive_bucket_count".to_string(),
                        Value::Array(
                            counts
                                .into_iter()
                                .map(|c| Value::Number(c.into()))
                                .collect(),
                        ),
                    );
                }
                if let Some((offset, counts)) = negative {
                    row.insert("negative_offset".to_string(), Value::Number(offset.into()));
                    row.insert(
                        "negative_bucket_count".to_string(),
                        Value::Array(
                            counts
                                .into_iter()
                                .map(|c| Value::Number(c.into()))
                                .collect(),
                        ),
                    );
                }
                push_exemplars(&mut row, self.exemplars);
                row.insert(
                    "data_point_flags".to_string(),
                    Value::Number(self.flags.into()),
                );
                row.insert(
                    "data_point_flags_description".to_string(),
                    Value::String(self.flags_description.to_string()),
                );
                if let Some((temp, desc)) = self.meta.temporality {
                    row.insert(
                        "aggregation_temporality".to_string(),
                        Value::Number(temp.into()),
                    );
                    row.insert(
                        "aggregation_temporality_description".to_string(),
                        Value::String(desc.to_string()),
                    );
                }
            }
            ColumnarMetricKind::Summary {
                count,
                sum,
                quantiles,
                values,
            } => {
                row.insert("data_point_count".to_string(), Value::Number(count.into()));
                row.insert(
                    "data_point_sum".to_string(),
                    sum.and_then(serde_json::Number::from_f64)
                        .map(Value::Number)
                        .unwrap_or(Value::Null),
                );
                row.insert(
                    "data_point_quantile_values".to_string(),
                    Value::Array(
                        quantiles
                            .into_iter()
                            .zip(values)
                            .map(|(q, v)| {
                                let mut m = Map::with_capacity(2);
                                m.insert(
                                    "quantile".to_string(),
                                    serde_json::Number::from_f64(q)
                                        .map(Value::Number)
                                        .unwrap_or(Value::Null),
                                );
                                m.insert(
                                    "value".to_string(),
                                    serde_json::Number::from_f64(v)
                                        .map(Value::Number)
                                        .unwrap_or(Value::Null),
                                );
                                Value::Object(m)
                            })
                            .collect(),
                    ),
                );
                row.insert(
                    "data_point_flags".to_string(),
                    Value::Number(self.flags.into()),
                );
                row.insert(
                    "data_point_flags_description".to_string(),
                    Value::String(self.flags_description.to_string()),
                );
            }
        }

        row.insert(
            "metric_name".to_string(),
            Value::String(self.meta.name.clone()),
        );
        row.insert(
            "metric_description".to_string(),
            Value::String(self.meta.description.clone()),
        );
        row.insert(
            "metric_unit".to_string(),
            Value::String(self.meta.unit.clone()),
        );
        row.insert(
            "metric_type".to_string(),
            Value::String(self.meta.metric_type.to_string()),
        );
        for (k, v) in &self.meta.metadata {
            row.insert(k.clone(), v.clone());
        }
        for (k, v) in &self.meta.envelope.fields {
            row.insert(k.clone(), v.clone());
        }
        row.insert(
            SERIES_HASH_COLUMN.to_string(),
            Value::Number(self.series_hash.into()),
        );
        Value::Object(row)
    }
}

/// Emits the data points of `metric` directly as `ColumnarMetricPoint` whenever
/// the metric and point are scalar/known-shape, falling back per point (or for
/// the whole metric on envelope/metadata collisions or `NoPoints`) to JSON maps.
pub(crate) fn emit_columnar_metric<S, E>(
    metric: &Metric,
    envelope: &Arc<SharedMetricEnvelope>,
    flatten_exemplars: bool,
    latest: &mut Option<String>,
    sink: &mut S,
    mut on_point: impl FnMut(&mut S, ColumnarMetricPoint) -> Result<(), E>,
) -> Result<(), E>
where
    S: RowSink<Error = E> + ?Sized,
{
    let Some(data) = &metric.data else {
        sink.record_end();
        return Ok(());
    };
    let metadata = metric_metadata(metric);
    let Some(meta) = SharedMetricMeta::try_new(metric, envelope, &metadata) else {
        return metric_rows_with_labels_and_metadata(
            metric,
            &envelope.fields,
            &envelope.labels,
            metadata,
            flatten_exemplars,
            latest,
            sink,
        );
    };
    let meta = Arc::new(meta);
    let mut metric_labels = sorted_envelope_labels(&metadata);
    metric_labels.retain(|(key, _)| !envelope.fields.contains_key(key));
    let shared: Vec<_> = envelope
        .labels
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .merge_by(
            metric_labels.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            |a, b| a.0 < b.0,
        )
        .collect();
    let mut shared_hash: Option<u64> = None;

    let try_dp_attrs = |attributes: &[opentelemetry_proto::tonic::common::v1::KeyValue]| -> Option<Vec<(String, Value)>> {
        if !scalar_attributes(attributes) {
            return None;
        }
        let flattened = flatten_attributes(attributes);
        if flattened.keys().any(|k| {
            metric_or_dp_fixed_key(k)
                || envelope.fields.contains_key(k)
                || metadata.contains_key(k)
        }) {
            return None;
        }
        Some(flattened.into_iter().collect())
    };

    let fallback_point = |mut dp: Map<String, Value>,
                          sink: &mut S,
                          latest: &mut Option<String>,
                          shared_hash: &mut Option<u64>|
     -> Result<(), E> {
        dp.insert("metric_name".to_string(), Value::String(meta.name.clone()));
        dp.insert(
            "metric_description".to_string(),
            Value::String(meta.description.clone()),
        );
        dp.insert("metric_unit".to_string(), Value::String(meta.unit.clone()));
        dp.insert(
            "metric_type".to_string(),
            Value::String(meta.metric_type.to_string()),
        );
        for (k, v) in &meta.metadata {
            dp.insert(k.clone(), v.clone());
        }
        if let Some(Value::String(timestamp)) = dp.get("time_unix_nano")
            && latest.as_ref().is_none_or(|cur| timestamp > cur)
        {
            *latest = Some(timestamp.clone());
        }
        let name = envelope
            .fields
            .get("metric_name")
            .or_else(|| dp.get("metric_name"))
            .and_then(Value::as_str);
        let mut labels: Vec<_> = dp
            .iter()
            .filter(|(k, _)| {
                is_series_label(k)
                    && !envelope.fields.contains_key(*k)
                    && metric_labels
                        .binary_search_by(|(key, _)| key.cmp(k))
                        .is_err()
            })
            .map(|(k, v)| (k.as_str(), label_text(v)))
            .collect();
        let series_hash = if labels.is_empty() {
            *shared_hash.get_or_insert_with(|| hash_sorted_labels(name, shared.iter().copied()))
        } else {
            labels.sort_unstable_by(|a, b| a.0.cmp(b.0));
            let pairs = labels.iter().map(|(k, v)| (*k, v.as_ref()));
            hash_sorted_labels(
                name,
                shared.iter().copied().merge_by(pairs, |a, b| a.0 < b.0),
            )
        };
        for (k, v) in &envelope.fields {
            dp.insert(k.clone(), v.clone());
        }
        dp.insert(
            SERIES_HASH_COLUMN.to_string(),
            Value::Number(series_hash.into()),
        );
        sink.point(dp)
    };

    let extra = 4 + metadata.len() + envelope.fields.len();
    match data {
        metric::Data::Gauge(gauge) => {
            for dp in &gauge.data_points {
                if let Some(attrs) = try_dp_attrs(&dp.attributes)
                    && let Some(exemplars) = try_simple_exemplars(&dp.exemplars, flatten_exemplars)
                {
                    let start_time = OtelTime::new(dp.start_time_unix_nano);
                    let time = OtelTime::new(dp.time_unix_nano);
                    update_latest_timestamp(latest, &time);
                    let series_hash =
                        compute_point_series_hash(&meta.name, &shared, &mut shared_hash, &attrs);
                    let value = dp.value.as_ref().map(|v| match v {
                        NumberDataPointValue::AsDouble(f) if f.is_finite() => {
                            MetricNumberValue::Float(*f)
                        }
                        NumberDataPointValue::AsDouble(_) => MetricNumberValue::Null,
                        NumberDataPointValue::AsInt(i) => MetricNumberValue::Int(*i),
                    });
                    on_point(
                        sink,
                        ColumnarMetricPoint {
                            meta: Arc::clone(&meta),
                            attrs,
                            start_time,
                            time,
                            flags: dp.flags,
                            flags_description: data_point_flags_description(dp.flags),
                            kind: ColumnarMetricKind::Number { value },
                            exemplars,
                            series_hash,
                        },
                    )?;
                } else {
                    fallback_point(
                        number_data_point_row(dp, flatten_exemplars, extra),
                        sink,
                        latest,
                        &mut shared_hash,
                    )?;
                }
            }
        }
        metric::Data::Sum(sum) => {
            for dp in &sum.data_points {
                if let Some(attrs) = try_dp_attrs(&dp.attributes)
                    && let Some(exemplars) = try_simple_exemplars(&dp.exemplars, flatten_exemplars)
                {
                    let start_time = OtelTime::new(dp.start_time_unix_nano);
                    let time = OtelTime::new(dp.time_unix_nano);
                    update_latest_timestamp(latest, &time);
                    let series_hash =
                        compute_point_series_hash(&meta.name, &shared, &mut shared_hash, &attrs);
                    let value = dp.value.as_ref().map(|v| match v {
                        NumberDataPointValue::AsDouble(f) if f.is_finite() => {
                            MetricNumberValue::Float(*f)
                        }
                        NumberDataPointValue::AsDouble(_) => MetricNumberValue::Null,
                        NumberDataPointValue::AsInt(i) => MetricNumberValue::Int(*i),
                    });
                    on_point(
                        sink,
                        ColumnarMetricPoint {
                            meta: Arc::clone(&meta),
                            attrs,
                            start_time,
                            time,
                            flags: dp.flags,
                            flags_description: data_point_flags_description(dp.flags),
                            kind: ColumnarMetricKind::Number { value },
                            exemplars,
                            series_hash,
                        },
                    )?;
                } else {
                    fallback_point(
                        sum_data_point_row(sum, dp, flatten_exemplars, extra),
                        sink,
                        latest,
                        &mut shared_hash,
                    )?;
                }
            }
        }
        metric::Data::Histogram(histogram) => {
            for dp in &histogram.data_points {
                if let Some(attrs) = try_dp_attrs(&dp.attributes)
                    && let Some(exemplars) = try_simple_exemplars(&dp.exemplars, flatten_exemplars)
                {
                    let start_time = OtelTime::new(dp.start_time_unix_nano);
                    let time = OtelTime::new(dp.time_unix_nano);
                    update_latest_timestamp(latest, &time);
                    let series_hash =
                        compute_point_series_hash(&meta.name, &shared, &mut shared_hash, &attrs);
                    on_point(
                        sink,
                        ColumnarMetricPoint {
                            meta: Arc::clone(&meta),
                            attrs,
                            start_time,
                            time,
                            flags: dp.flags,
                            flags_description: data_point_flags_description(dp.flags),
                            kind: ColumnarMetricKind::Histogram {
                                count: dp.count,
                                sum: dp.sum.filter(|v| v.is_finite()),
                                bucket_counts: dp.bucket_counts.clone(),
                                explicit_bounds: dp.explicit_bounds.clone(),
                                min: dp.min.filter(|v| v.is_finite()),
                                max: dp.max.filter(|v| v.is_finite()),
                            },
                            exemplars,
                            series_hash,
                        },
                    )?;
                } else {
                    fallback_point(
                        histogram_data_point_row(histogram, dp, flatten_exemplars, extra),
                        sink,
                        latest,
                        &mut shared_hash,
                    )?;
                }
            }
        }
        metric::Data::ExponentialHistogram(exp_histogram) => {
            for dp in &exp_histogram.data_points {
                if let Some(attrs) = try_dp_attrs(&dp.attributes)
                    && let Some(exemplars) = try_simple_exemplars(&dp.exemplars, flatten_exemplars)
                {
                    let start_time = OtelTime::new(dp.start_time_unix_nano);
                    let time = OtelTime::new(dp.time_unix_nano);
                    update_latest_timestamp(latest, &time);
                    let series_hash =
                        compute_point_series_hash(&meta.name, &shared, &mut shared_hash, &attrs);
                    on_point(
                        sink,
                        ColumnarMetricPoint {
                            meta: Arc::clone(&meta),
                            attrs,
                            start_time,
                            time,
                            flags: dp.flags,
                            flags_description: data_point_flags_description(dp.flags),
                            kind: ColumnarMetricKind::ExpHistogram {
                                count: dp.count,
                                sum: dp.sum.filter(|v| v.is_finite()),
                                scale: dp.scale,
                                zero_count: dp.zero_count,
                                positive: dp
                                    .positive
                                    .as_ref()
                                    .map(|b| (b.offset, b.bucket_counts.clone())),
                                negative: dp
                                    .negative
                                    .as_ref()
                                    .map(|b| (b.offset, b.bucket_counts.clone())),
                            },
                            exemplars,
                            series_hash,
                        },
                    )?;
                } else {
                    fallback_point(
                        exp_histogram_data_point_row(exp_histogram, dp, flatten_exemplars, extra),
                        sink,
                        latest,
                        &mut shared_hash,
                    )?;
                }
            }
        }
        metric::Data::Summary(summary) => {
            for dp in &summary.data_points {
                if !dp.quantile_values.is_empty()
                    && let Some(attrs) = try_dp_attrs(&dp.attributes)
                {
                    let start_time = OtelTime::new(dp.start_time_unix_nano);
                    let time = OtelTime::new(dp.time_unix_nano);
                    update_latest_timestamp(latest, &time);
                    let series_hash =
                        compute_point_series_hash(&meta.name, &shared, &mut shared_hash, &attrs);
                    let mut quantiles = Vec::with_capacity(dp.quantile_values.len());
                    let mut values = Vec::with_capacity(dp.quantile_values.len());
                    for qv in &dp.quantile_values {
                        quantiles.push(qv.quantile);
                        values.push(qv.value);
                    }
                    on_point(
                        sink,
                        ColumnarMetricPoint {
                            meta: Arc::clone(&meta),
                            attrs,
                            start_time,
                            time,
                            flags: dp.flags,
                            flags_description: data_point_flags_description(dp.flags),
                            kind: ColumnarMetricKind::Summary {
                                count: dp.count,
                                sum: dp.sum.is_finite().then_some(dp.sum),
                                quantiles,
                                values,
                            },
                            exemplars: ColumnarExemplars::None,
                            series_hash,
                        },
                    )?;
                } else {
                    fallback_point(
                        summary_data_point_row(dp, extra),
                        sink,
                        latest,
                        &mut shared_hash,
                    )?;
                }
            }
        }
    }
    sink.record_end();
    Ok(())
}

/// Hands the rows of every metric of `resource_metrics` to `sink`, one at a time,
/// with one `target_info` row after the rows of each resource that has a
/// Prometheus target identity
pub fn flatten_metrics_into<S: RowSink + ?Sized>(
    resource_metrics: &[ResourceMetrics],
    flatten_exemplars: bool,
    sink: &mut S,
) -> Result<(), S::Error> {
    for resource_metric in resource_metrics {
        let resource = ResourceMetricFields::new(
            resource_metric.resource.as_ref(),
            &resource_metric.schema_url,
        );
        let mut target_timestamp: Option<String> = None;
        for scope_metric in &resource_metric.scope_metrics {
            let envelope = MetricEnvelope::from(
                resource.scope_envelope(scope_metric.scope.as_ref(), &scope_metric.schema_url),
            );
            for metric in &scope_metric.metrics {
                envelope.emit(metric, flatten_exemplars, &mut target_timestamp, sink)?;
            }
        }
        if let Some(target) = resource.target_info(target_timestamp) {
            sink.row(target)?;
        }
    }
    Ok(())
}

/// All rows of `resource_metrics` at once, counting the metrics for `tenant_id`.
/// Ingestion streams the rows instead, see `flatten_metrics_into`.
fn process_resource_metrics(
    resource_metrics: &[ResourceMetrics],
    tenant_id: &str,
    flatten_exemplars: bool,
) -> Vec<Value> {
    let _span = info_span!(
        "process_resource_metrics",
        resource_count = resource_metrics.len(),
    )
    .entered();
    let mut rows = Vec::new();
    flatten_metrics_into(resource_metrics, flatten_exemplars, &mut rows)
        .expect("metric rows are never refused");
    let metrics: usize = resource_metrics
        .iter()
        .flat_map(|resource_metric| &resource_metric.scope_metrics)
        .map(|scope_metric| scope_metric.metrics.len())
        .sum();
    let date = chrono::Utc::now().date_naive().to_string();
    increment_metrics_collected_by_date(metrics as u64, &date, tenant_id);
    rows
}

/// this function performs the custom flattening of the otel metrics
/// and returns a `Vec` of `Value::Object` of the flattened json
#[cfg_attr(feature = "hotpath", hotpath::measure)]
pub fn flatten_otel_metrics(message: MetricsData, tenant_id: &str) -> Vec<Value> {
    flatten_otel_metrics_with_options(message, tenant_id, PARSEABLE.options.otel_flatten_exemplars)
}

/// Flattens a JSON-decoded metrics request with an explicit exemplar policy.
pub fn flatten_otel_metrics_with_options(
    message: MetricsData,
    tenant_id: &str,
    flatten_exemplars: bool,
) -> Vec<Value> {
    process_resource_metrics(&message.resource_metrics, tenant_id, flatten_exemplars)
}

/// Flattens OpenTelemetry metrics from protobuf format
pub fn flatten_otel_metrics_protobuf(
    message: &ExportMetricsServiceRequest,
    tenant_id: &str,
) -> Vec<Value> {
    flatten_otel_metrics_protobuf_with_options(
        message,
        tenant_id,
        PARSEABLE.options.otel_flatten_exemplars,
    )
}

/// Flattens a protobuf metrics request with an explicit exemplar policy.
pub fn flatten_otel_metrics_protobuf_with_options(
    message: &ExportMetricsServiceRequest,
    tenant_id: &str,
    flatten_exemplars: bool,
) -> Vec<Value> {
    let span = info_span!(
        "flatten_otel_metrics_protobuf",
        resource_metrics_count = message.resource_metrics.len(),
        output_count = tracing::field::Empty,
    );
    let _guard = span.enter();

    let result = process_resource_metrics(&message.resource_metrics, tenant_id, flatten_exemplars);

    span.record("output_count", result.len());
    result
}

fn aggregation_temporality_description(aggregation_temporality: i32) -> &'static str {
    match aggregation_temporality {
        0 => "UNSPECIFIED",
        1 => "DELTA",
        2 => "CUMULATIVE",
        _ => "",
    }
}

fn insert_aggregation_temporality(map: &mut Map<String, Value>, aggregation_temporality: i32) {
    map.insert(
        "aggregation_temporality".to_string(),
        Value::Number(aggregation_temporality.into()),
    );
    map.insert(
        "aggregation_temporality_description".to_string(),
        Value::String(aggregation_temporality_description(aggregation_temporality).to_string()),
    );
}

fn data_point_flags_description(flags: u32) -> &'static str {
    match flags {
        0 => "DO_NOT_USE",
        1 => "NO_RECORDED_VALUE_MASK",
        _ => "",
    }
}

fn insert_data_point_flags(map: &mut Map<String, Value>, flags: u32) {
    map.insert("data_point_flags".to_string(), Value::Number(flags.into()));
    map.insert(
        "data_point_flags_description".to_string(),
        Value::String(data_point_flags_description(flags).to_string()),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{
        AnyValue, InstrumentationScope, KeyValue, any_value,
    };
    use opentelemetry_proto::tonic::metrics::v1::Gauge;
    use opentelemetry_proto::tonic::metrics::v1::{ResourceMetrics, ScopeMetrics, Summary};
    use opentelemetry_proto::tonic::resource::v1::Resource;

    fn string_attribute(key: &str, value: &str) -> KeyValue {
        KeyValue {
            key: key.to_string(),
            value: Some(AnyValue {
                value: Some(any_value::Value::StringValue(value.to_string())),
            }),
            ..Default::default()
        }
    }

    fn gauge_metric(name: &str, timestamp: u64, attributes: Vec<KeyValue>) -> Metric {
        Metric {
            name: name.to_string(),
            data: Some(metric::Data::Gauge(Gauge {
                data_points: vec![NumberDataPoint {
                    attributes,
                    time_unix_nano: timestamp,
                    value: Some(NumberDataPointValue::AsDouble(1.0)),
                    ..Default::default()
                }],
            })),
            ..Default::default()
        }
    }

    fn flatten_for_test(message: &MetricsData) -> Vec<Value> {
        process_resource_metrics(&message.resource_metrics, "test-tenant", false)
    }

    #[test]
    fn summary_and_exponential_histogram_rows_keep_data_point_flags() {
        let named = |name: &str, data| Metric {
            name: name.to_string(),
            data: Some(data),
            ..Default::default()
        };
        let message = MetricsData {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![
                        named(
                            "summary",
                            metric::Data::Summary(Summary {
                                data_points: vec![SummaryDataPoint {
                                    flags: 1,
                                    ..Default::default()
                                }],
                            }),
                        ),
                        named(
                            "exponential",
                            metric::Data::ExponentialHistogram(ExponentialHistogram {
                                data_points: vec![ExponentialHistogramDataPoint {
                                    flags: 1,
                                    ..Default::default()
                                }],
                                ..Default::default()
                            }),
                        ),
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };

        // Through the row sink, as an ingest request goes
        let rows = flatten_for_test(&message);

        for name in ["summary", "exponential"] {
            let row = rows
                .iter()
                .find(|row| row["metric_name"] == name)
                .unwrap_or_else(|| panic!("a row for the {name} metric"));
            assert_eq!(
                row.get("data_point_flags").and_then(Value::as_u64),
                Some(1),
                "{name}"
            );
            assert_eq!(
                row.get("data_point_flags_description")
                    .and_then(Value::as_str),
                Some("NO_RECORDED_VALUE_MASK"),
                "{name}"
            );
        }
    }

    #[test]
    fn prometheus_identity_and_target_info_are_added_at_ingest() {
        let message = MetricsData {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: vec![
                        string_attribute(SERVICE_NAME_ATTRIBUTE, "kubelet"),
                        string_attribute(SERVICE_NAMESPACE_ATTRIBUTE, "monitoring"),
                        string_attribute(SERVICE_INSTANCE_ID_ATTRIBUTE, "node-a:10250"),
                        string_attribute("k8s.cluster.name", "prod-k8s"),
                        string_attribute("job", "resource-job-must-not-win"),
                    ],
                    ..Default::default()
                }),
                scope_metrics: vec![
                    ScopeMetrics {
                        scope: Some(InstrumentationScope {
                            name: "scope-a".to_string(),
                            attributes: vec![string_attribute("job", "scope-job-must-not-win")],
                            ..Default::default()
                        }),
                        metrics: vec![gauge_metric(
                            "up",
                            1_000_000_000,
                            vec![string_attribute("job", "point-job-must-not-win")],
                        )],
                        ..Default::default()
                    },
                    ScopeMetrics {
                        metrics: vec![gauge_metric("requests", 2_000_000_000, vec![])],
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }],
        };

        let output = flatten_for_test(&message);
        assert_eq!(output.len(), 3, "two input points plus one target_info");

        for metric_name in ["up", "requests"] {
            let metric = output
                .iter()
                .filter_map(Value::as_object)
                .find(|record| {
                    record.get("metric_name").and_then(Value::as_str) == Some(metric_name)
                })
                .expect("input metric present");
            assert_eq!(
                metric.get("job").and_then(Value::as_str),
                Some("monitoring/kubelet")
            );
            assert_eq!(
                metric.get("instance").and_then(Value::as_str),
                Some("node-a:10250")
            );
            assert_eq!(
                metric.get(SERIES_HASH_COLUMN).and_then(Value::as_u64),
                Some(compute_series_hash(metric)),
            );
        }

        let targets: Vec<_> = output
            .iter()
            .filter_map(Value::as_object)
            .filter(|record| {
                record.get("metric_name").and_then(Value::as_str) == Some("target_info")
            })
            .collect();
        assert_eq!(targets.len(), 1, "one target_info per OTel resource");
        let target = targets[0];
        assert_eq!(
            target.get("metric_type").and_then(Value::as_str),
            Some("gauge")
        );
        assert_eq!(
            target.get("data_point_value").and_then(Value::as_i64),
            Some(1)
        );
        assert_eq!(
            target.get("job").and_then(Value::as_str),
            Some("monitoring/kubelet")
        );
        assert_eq!(
            target.get("instance").and_then(Value::as_str),
            Some("node-a:10250")
        );
        assert_eq!(
            target.get("k8s.cluster.name").and_then(Value::as_str),
            Some("prod-k8s")
        );
        assert_eq!(
            target.get(SERVICE_NAME_ATTRIBUTE).and_then(Value::as_str),
            Some("kubelet")
        );
        assert_eq!(
            target.get("time_unix_nano").and_then(Value::as_str),
            Some("1970-01-01T00:00:02.000000000Z"),
        );
        assert!(target.get("scope_name").is_none());
        assert_eq!(
            target.get(SERIES_HASH_COLUMN).and_then(Value::as_u64),
            Some(compute_series_hash(target)),
        );
    }

    #[test]
    fn resource_without_service_identity_gets_no_prometheus_labels_or_target_info() {
        let message = MetricsData {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: vec![string_attribute("k8s.cluster.name", "prod-k8s")],
                    ..Default::default()
                }),
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![gauge_metric("up", 1_000_000_000, vec![])],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };

        let output = flatten_for_test(&message);
        assert_eq!(output.len(), 1);
        let metric = output[0].as_object().unwrap();
        assert!(metric.get("job").is_none());
        assert!(metric.get("instance").is_none());
        assert_ne!(
            metric.get("metric_name").and_then(Value::as_str),
            Some("target_info"),
        );
    }

    #[test]
    fn target_info_is_not_emitted_without_data_points() {
        let message = MetricsData {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: vec![string_attribute(SERVICE_NAME_ATTRIBUTE, "api")],
                    ..Default::default()
                }),
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "empty_gauge".to_string(),
                        data: Some(metric::Data::Gauge(Gauge::default())),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };

        let output = flatten_for_test(&message);
        assert!(
            output.iter().filter_map(Value::as_object).all(|record| {
                record.get("metric_name").and_then(Value::as_str) != Some("target_info")
            }),
            "target_info requires a real data-point timestamp",
        );
    }

    #[test]
    fn partial_service_identity_uses_empty_missing_label() {
        let mut only_name = Map::new();
        only_name.insert(
            SERVICE_NAME_ATTRIBUTE.to_string(),
            Value::String("api".to_string()),
        );
        assert_eq!(
            prometheus_target_identity(&only_name),
            Some(("api".to_string(), String::new())),
        );

        let mut only_instance = Map::new();
        only_instance.insert(
            SERVICE_INSTANCE_ID_ATTRIBUTE.to_string(),
            Value::String("instance-a".to_string()),
        );
        assert_eq!(
            prometheus_target_identity(&only_instance),
            Some((String::new(), "instance-a".to_string())),
        );
    }

    fn make_dp() -> Map<String, Value> {
        let mut dp = Map::new();
        dp.insert(
            "metric_name".to_string(),
            Value::String("counter.app.metric_0006".into()),
        );
        dp.insert(
            "time_unix_nano".to_string(),
            Value::String("2026-05-19T09:00:00Z".into()),
        );
        dp.insert("data_point_value".to_string(), Value::Number(1000.into()));
        dp.insert("is_monotonic".to_string(), Value::Bool(true));
        dp.insert("service.name".to_string(), Value::String("api".into()));
        dp.insert("http.method".to_string(), Value::String("GET".into()));
        dp.insert("request.id".to_string(), Value::String("req-1".into()));
        dp
    }

    #[test]
    fn empty_metric_retains_metadata_string_capacity_for_chunk_accounting() {
        let metric = Metric {
            data: Some(metric::Data::Gauge(Gauge::default())),
            metadata: vec![KeyValue {
                key: "array_label".into(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::ArrayValue(Default::default())),
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        let metadata = metric_metadata(&metric);
        let mut rows = vec![];
        metric_rows_into(&metric, &Map::new(), false, &mut None, &mut rows).unwrap();
        let (Value::String(input), Value::String(output)) =
            (&metadata["array_label"], &rows[0]["array_label"])
        else {
            unreachable!()
        };
        assert_eq!(output.capacity(), input.capacity());
    }

    #[test]
    fn merged_hash_matches_completed_rows_with_shadowed_labels() {
        let resource = Resource {
            attributes: vec![
                string_attribute("shadow", "resource"),
                string_attribute("middle", "resource"),
            ],
            ..Default::default()
        };
        let scope = InstrumentationScope {
            attributes: vec![
                string_attribute("middle", "scope"),
                string_attribute("last", "scope"),
            ],
            ..Default::default()
        };
        let env = ResourceMetricFields::new(Some(&resource), "").scope_envelope(Some(&scope), "");
        let mut metric = gauge_metric("metric", 10, vec![]);
        metric.metadata = vec![
            string_attribute("shadow", "metadata"),
            string_attribute("metric_name", "overridden"),
            string_attribute("label", "meta"),
            string_attribute("exemplars_extra", "ignored"),
        ];
        let Some(metric::Data::Gauge(gauge)) = &mut metric.data else {
            unreachable!()
        };
        gauge.data_points = (0..8)
            .map(|i| {
                let mut dp = NumberDataPoint {
                    time_unix_nano: i + 1,
                    ..Default::default()
                };
                if i % 2 == 0 {
                    dp.attributes = vec![
                        string_attribute("shadow", "point"),
                        string_attribute("label", "point"),
                        string_attribute("a", "x\0=y"),
                        string_attribute("zz", "unicode Ω"),
                        KeyValue {
                            key: "m".into(),
                            value: Some(AnyValue {
                                value: Some(any_value::Value::DoubleValue(i as f64 - 0.125)),
                            }),
                            ..Default::default()
                        },
                    ];
                }
                dp
            })
            .collect();
        let mut rows = vec![];
        metric_rows_into(&metric, &env, false, &mut None, &mut rows).unwrap();
        for row in rows {
            assert_eq!(
                row[SERIES_HASH_COLUMN].as_u64(),
                Some(compute_series_hash(row.as_object().unwrap()))
            );
        }
    }

    #[test]
    fn series_hash_stable_across_runs() {
        // Same input → same hash. Locks in the wire contract between
        // ingest and query layers; any algorithm change here breaks
        // grouping for already-ingested data.
        let dp = make_dp();
        let h1 = compute_series_hash(&dp);
        let h2 = compute_series_hash(&dp);
        assert_eq!(h1, h2);
    }

    #[test]
    fn series_hash_independent_of_label_insertion_order() {
        // serde_json::Map preserves insertion order; query side may see
        // labels in different order. Hash must be insertion-order-agnostic.
        let mut a = Map::new();
        a.insert("metric_name".to_string(), Value::String("m".into()));
        a.insert("service.name".to_string(), Value::String("api".into()));
        a.insert("http.method".to_string(), Value::String("GET".into()));

        let mut b = Map::new();
        b.insert("http.method".to_string(), Value::String("GET".into()));
        b.insert("metric_name".to_string(), Value::String("m".into()));
        b.insert("service.name".to_string(), Value::String("api".into()));

        assert_eq!(compute_series_hash(&a), compute_series_hash(&b));
    }

    #[test]
    fn series_hash_changes_with_label_value() {
        let dp = make_dp();
        let mut dp2 = dp.clone();
        dp2.insert("service.name".to_string(), Value::String("billing".into()));
        assert_ne!(compute_series_hash(&dp), compute_series_hash(&dp2));
    }

    #[test]
    fn series_hash_changes_with_metric_name() {
        // Two different metrics with identical labels must hash to
        // different values, otherwise samples for `requests_total` and
        // `latency_seconds` would collide into one logical series.
        let dp = make_dp();
        let mut dp2 = dp.clone();
        dp2.insert(
            "metric_name".to_string(),
            Value::String("other.metric".into()),
        );
        assert_ne!(compute_series_hash(&dp), compute_series_hash(&dp2));
    }

    #[test]
    fn series_hash_ignores_sample_level_fields() {
        // time_unix_nano and data_point_value belong to the SAMPLE, not
        // the series. Hash must be identical across samples of the same
        // physical series taken at different times with different values.
        let dp = make_dp();
        let mut dp_later = dp.clone();
        dp_later.insert(
            "time_unix_nano".to_string(),
            Value::String("2026-05-19T10:00:00Z".into()),
        );
        dp_later.insert("data_point_value".to_string(), Value::Number(2000.into()));
        assert_eq!(compute_series_hash(&dp), compute_series_hash(&dp_later));
    }

    #[test]
    fn series_hash_distinguishes_label_kv_swap() {
        // Pathological pair: {a=bc, d=e} vs {a=b, cd=e}. A naive
        // concatenation hash would emit identical bytes. Delimiters in
        // the hasher input prevent this — verify here so a future
        // optimisation can't silently regress collision resistance.
        let mut a = Map::new();
        a.insert("metric_name".to_string(), Value::String("m".into()));
        a.insert("a".to_string(), Value::String("bc".into()));
        a.insert("d".to_string(), Value::String("e".into()));

        let mut b = Map::new();
        b.insert("metric_name".to_string(), Value::String("m".into()));
        b.insert("a".to_string(), Value::String("b".into()));
        b.insert("cd".to_string(), Value::String("e".into()));

        assert_ne!(compute_series_hash(&a), compute_series_hash(&b));
    }

    fn make_exemplar(span_id: &[u8], trace_id: &[u8], time_ns: u64, value: f64) -> Exemplar {
        Exemplar {
            filtered_attributes: vec![],
            time_unix_nano: time_ns,
            span_id: span_id.to_vec(),
            trace_id: trace_id.to_vec(),
            value: Some(ExemplarValue::AsDouble(value)),
        }
    }

    #[test]
    fn exemplars_array_preserves_every_exemplar() {
        // Regression for #1662: two exemplars on one data point must BOTH
        // survive under the nested `exemplars` array (the old code kept only
        // the last one).
        let exemplars = vec![
            make_exemplar(b"\xaa\xaa", b"\x11\x11", 1_000_000_000, 1.5),
            make_exemplar(b"\xbb\xbb", b"\x22\x22", 2_000_000_000, 2.5),
        ];
        let mut map = Map::new();
        insert_exemplars(&mut map, &exemplars, false);

        let arr = map
            .get("exemplars")
            .and_then(Value::as_array)
            .expect("exemplars array column present");
        assert_eq!(arr.len(), 2, "both exemplars must be preserved");

        // No legacy flat columns in the default mode.
        assert!(map.get("exemplar_span_id").is_none());
        assert!(map.get("exemplar_value").is_none());

        let first = arr[0].as_object().unwrap();
        assert_eq!(
            first.get("exemplar_span_id").unwrap(),
            &Value::String(hex::encode(b"\xaa\xaa"))
        );
        assert_eq!(first.get("exemplar_value").unwrap().as_f64().unwrap(), 1.5);

        let second = arr[1].as_object().unwrap();
        assert_eq!(
            second.get("exemplar_span_id").unwrap(),
            &Value::String(hex::encode(b"\xbb\xbb"))
        );
        assert_eq!(second.get("exemplar_value").unwrap().as_f64().unwrap(), 2.5);
    }

    #[test]
    fn exemplars_legacy_flat_mode_keeps_last() {
        // With the flag set, the legacy flat columns are emitted and the last
        // exemplar wins (documented backward-compatible behavior).
        let exemplars = vec![
            make_exemplar(b"\xaa\xaa", b"\x11\x11", 1_000_000_000, 1.5),
            make_exemplar(b"\xbb\xbb", b"\x22\x22", 2_000_000_000, 2.5),
        ];
        let mut map = Map::new();
        insert_exemplars(&mut map, &exemplars, true);

        assert!(map.get("exemplars").is_none());
        assert_eq!(
            map.get("exemplar_span_id").unwrap(),
            &Value::String(hex::encode(b"\xbb\xbb"))
        );
        assert_eq!(map.get("exemplar_value").unwrap().as_f64().unwrap(), 2.5);
    }

    #[test]
    fn exemplars_empty_inserts_nothing() {
        let mut map = Map::new();
        insert_exemplars(&mut map, &[], false);
        assert!(map.is_empty());
        insert_exemplars(&mut map, &[], true);
        assert!(map.is_empty());
    }

    #[test]
    fn exemplar_int_value_emitted_as_float() {
        // Int and double exemplar values must both serialize as JSON floats so
        // the flattened `exemplars_exemplar_value` column stays List<Float64>.
        // Otherwise it infers as List<Int64> vs List<Float64> across batches and
        // Parseable's schema-conflict handling splits it into an empty column
        // plus an `exemplars_exemplar_value_list` sibling (PR #1720 review).
        let int_exemplar = Exemplar {
            filtered_attributes: vec![],
            time_unix_nano: 1_000_000_000,
            span_id: b"\xaa".to_vec(),
            trace_id: b"\x11".to_vec(),
            value: Some(ExemplarValue::AsInt(42)),
        };

        // Array (default) mode: nested exemplar_value is a float.
        let mut map = Map::new();
        insert_exemplars(&mut map, std::slice::from_ref(&int_exemplar), false);
        let arr = map.get("exemplars").and_then(Value::as_array).unwrap();
        let value = arr[0].as_object().unwrap().get("exemplar_value").unwrap();
        assert!(value.is_f64(), "expected f64, got {value:?}");
        assert_eq!(value.as_f64().unwrap(), 42.0);

        // Legacy flat mode: same normalization.
        let mut flat = Map::new();
        insert_exemplars(&mut flat, std::slice::from_ref(&int_exemplar), true);
        let flat_value = flat.get("exemplar_value").unwrap();
        assert!(flat_value.is_f64(), "expected f64, got {flat_value:?}");
        assert_eq!(flat_value.as_f64().unwrap(), 42.0);
    }

    #[test]
    fn flatten_sum_preserves_all_exemplars() {
        // End-to-end through flatten_metrics_record for a Sum: both exemplars
        // reach the flattened data point.
        let dp = NumberDataPoint {
            exemplars: vec![
                make_exemplar(b"\xaa", b"\x11", 1_000_000_000, 1.0),
                make_exemplar(b"\xbb", b"\x22", 2_000_000_000, 2.0),
            ],
            ..Default::default()
        };
        let metric = Metric {
            name: "requests_total".to_string(),
            data: Some(metric::Data::Sum(Sum {
                data_points: vec![dp],
                ..Default::default()
            })),
            ..Default::default()
        };

        let out = flatten_metrics_record(&metric, false);
        assert_eq!(out.len(), 1);
        let arr = out[0]
            .get("exemplars")
            .and_then(Value::as_array)
            .expect("exemplars array present");
        assert_eq!(arr.len(), 2);
    }

    #[test]
    fn exemplars_do_not_affect_series_hash() {
        // The array column is a known field, so differing exemplar contents
        // must NOT change the physical-series identity. This is the secondary
        // fix: previously exemplar attributes leaked into the series hash.
        let mut a = make_dp();
        a.insert(
            "exemplars".to_string(),
            Value::Array(vec![Value::String("ex-a".into())]),
        );
        let mut b = make_dp();
        b.insert(
            "exemplars".to_string(),
            Value::Array(vec![Value::String("ex-b-different".into())]),
        );
        assert_eq!(compute_series_hash(&a), compute_series_hash(&b));
    }

    fn number(value: f64) -> Value {
        serde_json::Number::from_f64(value)
            .map(Value::Number)
            .unwrap_or(Value::Null)
    }

    #[test]
    fn series_hash_ignores_histogram_min_max() {
        // `data_point_min`/`data_point_max` are per-sample histogram
        // statistics, not series labels. Two samples of the same series with
        // different min/max must hash identically, otherwise histogram
        // series fragment on every scrape.
        let mut a = make_dp();
        a.insert("data_point_min".to_string(), number(1.0));
        a.insert("data_point_max".to_string(), number(9.0));
        let mut b = make_dp();
        b.insert("data_point_min".to_string(), number(2.0));
        b.insert("data_point_max".to_string(), number(8.0));
        assert_eq!(compute_series_hash(&a), compute_series_hash(&b));
    }

    #[test]
    fn series_hash_ignores_summary_quantile_values() {
        // `data_point_quantile_values` is the nested per-sample quantile
        // array. Differing quantile values must not change series identity.
        let mut a = make_dp();
        a.insert(
            "data_point_quantile_values".to_string(),
            Value::Array(vec![number(0.5), number(0.9)]),
        );
        let mut b = make_dp();
        b.insert(
            "data_point_quantile_values".to_string(),
            Value::Array(vec![number(0.7), number(0.99)]),
        );
        assert_eq!(compute_series_hash(&a), compute_series_hash(&b));
    }

    #[test]
    fn known_field_list_contains_exemplars() {
        assert!(OTEL_METRICS_KNOWN_FIELDS.contains("exemplars"));
    }

    #[test]
    fn series_hash_distinguishes_attribute_named_value_or_quantile() {
        // `value` and `quantile` are only ever emitted nested inside the
        // quantile array, never as top-level fields. They must NOT be
        // treated as known fields: a user attribute literally named
        // `value` or `quantile` is a real label and must affect series
        // identity (previously it was wrongly excluded, colliding series).
        let mut a = make_dp();
        a.insert("value".to_string(), Value::String("x".into()));
        let mut b = make_dp();
        b.insert("value".to_string(), Value::String("y".into()));
        assert_ne!(compute_series_hash(&a), compute_series_hash(&b));

        let mut c = make_dp();
        c.insert("quantile".to_string(), Value::String("p50".into()));
        let mut d = make_dp();
        d.insert("quantile".to_string(), Value::String("p99".into()));
        assert_ne!(compute_series_hash(&c), compute_series_hash(&d));
    }

    #[test]
    fn series_hash_distinguishes_attribute_named_min_or_max() {
        // Histogram min/max statistics are emitted under the prefixed
        // `data_point_min`/`data_point_max` keys, not bare `min`/`max`. A
        // user attribute literally named `min` or `max` is a real label and
        // must affect series identity.
        let mut a = make_dp();
        a.insert("min".to_string(), Value::String("x".into()));
        let mut b = make_dp();
        b.insert("min".to_string(), Value::String("y".into()));
        assert_ne!(compute_series_hash(&a), compute_series_hash(&b));

        let mut c = make_dp();
        c.insert("max".to_string(), Value::String("x".into()));
        let mut d = make_dp();
        d.insert("max".to_string(), Value::String("y".into()));
        assert_ne!(compute_series_hash(&c), compute_series_hash(&d));
    }

    #[test]
    fn known_field_list_matches_emitted_keys() {
        // Guard the list against drifting from the keys the flatteners
        // actually emit as top-level data-point fields.
        assert_eq!(OTEL_METRICS_KNOWN_FIELD_LIST.len(), 39);
        for field in [
            "data_point_min",
            "data_point_max",
            "data_point_quantile_values",
            "data_point_quantile_values_quantile",
            "data_point_quantile_values_value",
            "exemplars",
        ] {
            assert!(
                OTEL_METRICS_KNOWN_FIELDS.contains(field),
                "expected `{field}` to be a known field"
            );
        }
        // Removed dead entries that were never emitted as top-level keys.
        for field in ["quantile", "value", "min", "max"] {
            assert!(
                !OTEL_METRICS_KNOWN_FIELDS.contains(field),
                "`{field}` must not be a known field"
            );
        }
    }

    // Release-profile micro-benchmarks. Run with a filter, for example:
    //   cargo test --release --lib -- --ignored --exact otel::metrics::tests::benches::bench_flatten_otel_metrics_protobuf --nocapture
    // They call `process_resource_metrics` directly with `flatten_exemplars`
    // false, as the PROTOBUF entry point does, so they never read PARSEABLE.
    mod benches {
        use crate::otel::bench;
        use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
        use opentelemetry_proto::tonic::common::v1::{
            AnyValue, InstrumentationScope, KeyValue, any_value,
        };
        use opentelemetry_proto::tonic::metrics::v1::{
            Exemplar, Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric,
            number_data_point,
        };
        use opentelemetry_proto::tonic::resource::v1::Resource;

        use super::super::compute_series_hash;

        const DATA_POINTS_PER_METRIC: usize = 10;
        const METRICS_PER_SCOPE: usize = 50;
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

        fn data_point(i: usize) -> NumberDataPoint {
            let exemplars = if i.is_multiple_of(5) {
                vec![Exemplar {
                    filtered_attributes: vec![
                        string_kv("exemplar.trace_id", format!("{i:032x}")),
                        string_kv("exemplar.span_id", format!("{i:016x}")),
                    ],
                    time_unix_nano: 1_700_000_000_000_000_000 + i as u64 * 1_000,
                    value: Some(
                        opentelemetry_proto::tonic::metrics::v1::exemplar::Value::AsDouble(1.5),
                    ),
                    span_id: vec![0x11; 8],
                    trace_id: vec![0x22; 16],
                }]
            } else {
                Vec::new()
            };
            NumberDataPoint {
                attributes: vec![
                    string_kv("http.method", "GET"),
                    string_kv("http.route", "/api/v1/items/:id"),
                    string_kv("http.status_code", format!("{}", 200 + i % 5)),
                    string_kv("net.peer.name", "checkout.internal"),
                    int_kv("retry.count", (i % 3) as i64),
                    bool_kv("cache.hit", i.is_multiple_of(2)),
                ],
                start_time_unix_nano: 1_700_000_000_000_000_000,
                time_unix_nano: 1_700_000_000_000_000_000 + i as u64 * 1_000_000,
                exemplars,
                flags: 0,
                value: Some(number_data_point::Value::AsDouble(i as f64 / 7.0)),
            }
        }

        fn metric(metric_index: usize, resource_index: usize) -> Metric {
            Metric {
                name: format!("http.server.request.duration.{metric_index}"),
                description: "Duration of HTTP server requests".to_string(),
                unit: "s".to_string(),
                data: Some(metric::Data::Gauge(Gauge {
                    data_points: (0..DATA_POINTS_PER_METRIC)
                        .map(|i| data_point(resource_index * 1000 + metric_index * 10 + i))
                        .collect(),
                })),
                metadata: vec![
                    string_kv("otel.scope.name", "bench"),
                    string_kv("otel.scope.version", "1.2.3"),
                ],
            }
        }

        fn request() -> ExportMetricsServiceRequest {
            let resource_metrics = (0..2)
                .map(|resource_index| ResourceMetrics {
                    resource: Some(Resource {
                        attributes: vec![
                            string_kv("service.name", "checkout"),
                            string_kv("service.namespace", "shop"),
                            string_kv("service.instance.id", format!("checkout-{resource_index}")),
                            string_kv("deployment.environment", "production"),
                            int_kv("process.pid", 4242 + resource_index as i64),
                        ],
                        dropped_attributes_count: 0,
                        entity_refs: vec![],
                    }),
                    scope_metrics: (0..2)
                        .map(|scope_index| ScopeMetrics {
                            scope: Some(InstrumentationScope {
                                name: "io.opentelemetry.contrib.bench".to_string(),
                                version: "0.31.0".to_string(),
                                attributes: vec![
                                    string_kv("scope.kind", "server"),
                                    string_kv(
                                        "scope.extra",
                                        format!("{resource_index}-{scope_index}"),
                                    ),
                                    int_kv("scope.ordinal", scope_index),
                                ],
                                dropped_attributes_count: 0,
                            }),
                            metrics: (0..METRICS_PER_SCOPE)
                                .map(|metric_index| {
                                    metric(
                                        metric_index,
                                        resource_index as usize * 10 + scope_index as usize,
                                    )
                                })
                                .collect(),
                            schema_url: "https://opentelemetry.io/schemas/1.24.0".to_string(),
                        })
                        .collect(),
                    schema_url: "https://opentelemetry.io/schemas/1.24.0".to_string(),
                })
                .collect();
            ExportMetricsServiceRequest { resource_metrics }
        }

        /// What ingestion does with a decoded request: its rows handed over in
        /// chunks (collected here)
        fn flatten(request: &ExportMetricsServiceRequest) -> Vec<serde_json::Value> {
            bench::chunked(|chunker| {
                super::super::flatten_metrics_into(&request.resource_metrics, false, chunker)
            })
        }

        #[test]
        #[ignore = "performance benchmark"]
        fn bench_flatten_otel_metrics_protobuf() {
            let request = request();
            bench::run("bench_flatten_otel_metrics_protobuf", ITERS, || {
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
            // 2000 data points plus one target_info sample per resource
            assert_eq!(rows.len(), 2002);
            assert_eq!(
                (bytes.len(), hasher.finish()),
                (2_357_124, 0xf123_85b9_f510_100b),
                "flattened rows of the benchmark request changed"
            );
        }

        /// Cost of the per-data-point series hash over a typical flattened row.
        #[test]
        #[ignore = "performance benchmark"]
        fn bench_compute_series_hash() {
            let rows = flatten(&request());
            let row = rows[0].as_object().expect("object row");
            let mut sum = 0u64;
            bench::time_calls("bench_compute_series_hash", 200_000, |_| {
                sum = sum.wrapping_add(compute_series_hash(row));
            });
            assert_ne!(sum, 0);
        }
    }
}

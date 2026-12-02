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

//! Progressive, certified-bounds TopK execution.
//!
//! Parseable never advertises a physical row order for its scans (see
//! `docs/query-ordering-performance.md`), so `ORDER BY <col> LIMIT n` always
//! plans a TopK `SortExec` over a `UnionExec` of staging and Parquet sources.
//! DataFusion starts every union input at once, so old Parquet files are opened
//! and decoded before the TopK has learned a useful threshold.
//!
//! [`ProgressiveTopKRule`] replaces such a TopK with [`ProgressiveTopKExec`],
//! which runs the sources ("units") in best-bound order and stops once the
//! remaining units provably cannot contribute:
//!
//! * A unit's bound is taken only from `Precision::Exact` min/max column
//!   statistics of a file scan (table level, or per file when every
//!   `PartitionedFile` carries statistics). Row order inside files is never
//!   trusted. Everything else (memory staging, staging files, sources without
//!   exact statistics, scans with a pushed-down `limit`) is *unbounded* and is
//!   always executed.
//! * After at least `fetch` rows are held, the `fetch`-th row's primary key is
//!   the threshold `t`. A unit is prunable when, for `DESC`, its exact
//!   `max < t` (for `ASC`, `min > t`), and, under `NULLS FIRST`, it provably
//!   holds no `NULL` keys. Ties never prune, so secondary sort keys stay exact.
//!   More rows can only move the `fetch`-th row earlier in the sort order, so a
//!   threshold learned from completed units is final-safe even while other
//!   (unbounded) units still run; the query itself only finishes once every
//!   unbounded unit has completed.
//! * Each unit is reduced with DataFusion's own TopK (`SortExec` with `fetch`),
//!   and the per-unit results are merged into at most `fetch` rows. Held rows
//!   and merge buffers are reserved in the query's memory pool. Wide,
//!   unordered local Parquet units can instead return sort keys and absolute
//!   file row numbers. Once all units finish, only global winners fetch their
//!   remaining columns. Stock TopK resolves ambiguous full-key ties.
//! * Every unit counts its output partitions against one shared budget of
//!   `target_partitions` running partitions. Unbounded units start first;
//!   bounded units start in best-bound order once the unbounded units finish
//!   or have run for [`OVERLAP_DELAY`] (so slow unbounded work does not
//!   serialize sparse queries), ramping 1, 2, then the full budget.
//! * Each execution drives its own fresh copy of the scans' TopK dynamic filter
//!   (pushed down by DataFusion for the original `SortExec`) from the global
//!   threshold, so in-flight scans keep pruning row groups, and marks it
//!   complete when the execution ends.
//!
//! Dropping the output stream aborts every running unit task.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::ByteViewType;
use arrow_select::interleave::interleave;
use bytes::Bytes;
use datafusion::arrow::array::{
    Array, ArrayRef, GenericByteViewArray, UInt64Array, new_null_array,
};
use datafusion::arrow::compute::kernels::partition::partition;
use datafusion::arrow::compute::{concat_batches, lexsort_to_indices, take};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::runtime::JoinSet;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{ColumnStatistics, DataFusionError, Result, ScalarValue, Statistics};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::FileSource;
use datafusion::datasource::physical_plan::parquet::{
    DefaultParquetFileReaderFactory, ParquetFileReaderFactory, ParquetRowSelection,
};
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::functions::core::file_row_index;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, IsNotNullExpr, IsNullExpr, Literal, lit,
};
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, PhysicalExpr, PhysicalSortExpr, split_conjunction,
};
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execution_plan::{Boundedness, CardinalityEffect, EmissionType};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::StreamingTableExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream, replace_children_if_necessary,
};
use futures::future::BoxFuture;
use futures::{StreamExt, TryStreamExt};
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::{ArrowReaderOptions, RowSelection};
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};

use crate::event::DEFAULT_TIMESTAMP_KEY;
use crate::query::stream_schema_provider::StagingDiskScanExec;

/// Largest `fetch` (LIMIT + OFFSET) the progressive TopK handles. It holds at
/// most `fetch` rows plus one in-flight batch per running unit. Above 1,000 rows,
/// stock parallel `SortExec` outperforms sequential progressive waves.
pub(crate) const MAX_PROGRESSIVE_FETCH: usize = 1_000;

/// How long unbounded units run alone before bounded units may use the spare
/// partition budget. Fast unbounded units (memory staging) usually fill the
/// limit within this window and prune every bounded unit unopened.
pub(crate) const OVERLAP_DELAY: Duration = Duration::from_millis(100);

/// Replaces bounded TopK sorts over multi-source scans with
/// [`ProgressiveTopKExec`] when at least one source has a certified bound.
#[derive(Debug, Default)]
pub struct ProgressiveTopKRule;

impl PhysicalOptimizerRule for ProgressiveTopKRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let max_concurrency = config.execution.target_partitions.max(1);
        plan.transform_down(|node| {
            Ok(match rewrite_topk(&node, max_concurrency)? {
                Some(rewritten) => Transformed::new(rewritten, true, TreeNodeRecursion::Jump),
                None => Transformed::no(node),
            })
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "progressive_certified_topk"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Matches `SortPreservingMergeExec(fetch) -> SortExec(fetch, preserve_partitioning)`
/// or a single-partition `SortExec(fetch)`.
fn rewrite_topk(
    node: &Arc<dyn ExecutionPlan>,
    max_concurrency: usize,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let (sort, fetch) = if let Some(merge) = node.downcast_ref::<SortPreservingMergeExec>() {
        let Some(fetch) = merge.fetch() else {
            return Ok(None);
        };
        let Some(sort) = merge.input().downcast_ref::<SortExec>() else {
            return Ok(None);
        };
        if sort.fetch().is_none_or(|sort_fetch| sort_fetch < fetch) || sort.expr() != merge.expr() {
            return Ok(None);
        }
        (sort, fetch)
    } else if let Some(sort) = node.downcast_ref::<SortExec>() {
        let Some(fetch) = sort.fetch() else {
            return Ok(None);
        };
        if sort.preserve_partitioning() && sort.input().output_partitioning().partition_count() > 1
        {
            return Ok(None);
        }
        (sort, fetch)
    } else {
        return Ok(None);
    };
    if fetch == 0 || fetch > MAX_PROGRESSIVE_FETCH {
        return Ok(None);
    }
    let input = sort.input();
    if input.boundedness().is_unbounded() {
        return Ok(None);
    }
    let schema = input.schema();
    for sort_expr in sort.expr().iter() {
        if !lexsort_supported(&sort_expr.expr.data_type(&schema)?) {
            return Ok(None);
        }
    }
    if PrimaryKey::try_new(sort.expr(), &schema)?.is_none() {
        return Ok(None);
    }
    let Some(sources) = distribute_over_union(input)? else {
        return Ok(None);
    };
    let dynamic_filter = sort
        .dynamic_expressions_produced()
        .into_iter()
        .find(|expr| expr.downcast_ref::<DynamicFilterPhysicalExpr>().is_some());
    let exec = ProgressiveTopKExec::try_new(
        sort.expr().clone(),
        fetch,
        schema,
        sources,
        dynamic_filter,
        max_concurrency,
    )?;
    if exec.units.len() < 2 || exec.bounded_units() == 0 || !exec.has_prunable_unit() {
        return Ok(None);
    }
    Ok(Some(Arc::new(exec)))
}

/// Types `lexsort_to_indices` sorts with the same semantics as DataFusion's
/// row-format TopK.
fn lexsort_supported(data_type: &DataType) -> bool {
    data_type.is_primitive()
        || matches!(
            data_type,
            DataType::Boolean
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
        )
}

/// Types whose Parquet/manifest min/max statistics are total-order bounds that
/// `ScalarValue` compares exactly as Arrow sorts them. Floating point is
/// excluded: footer statistics omit `NaN`, which sorts greatest.
fn bound_supported(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Duration(_)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
    )
}

/// The primary (first) sort key, which must be a plain column.
#[derive(Debug, Clone, Copy)]
struct PrimaryKey {
    index: usize,
    descending: bool,
    nulls_first: bool,
}

impl PrimaryKey {
    fn try_new(expr: &LexOrdering, schema: &SchemaRef) -> Result<Option<Self>> {
        let first = expr.first();
        let Some(column) = first.expr.downcast_ref::<Column>() else {
            return Ok(None);
        };
        if column.index() >= schema.fields().len()
            || schema.field(column.index()).name() != column.name()
            || !bound_supported(schema.field(column.index()).data_type())
        {
            return Ok(None);
        }
        Ok(Some(Self {
            index: column.index(),
            descending: first.options.descending,
            nulls_first: first.options.nulls_first,
        }))
    }
}

/// Operators that pass each input row through unchanged (or drop it) and whose
/// output partitioning is irrelevant once every partition is drained.
fn is_repartitioning(node: &Arc<dyn ExecutionPlan>) -> bool {
    (node.is::<CoalescePartitionsExec>() || node.is::<RepartitionExec>()) && node.fetch().is_none()
}

fn is_row_preserving(node: &Arc<dyn ExecutionPlan>) -> bool {
    (node.is::<FilterExec>() || node.is::<ProjectionExec>() || node.is::<CooperativeExec>())
        && node.fetch().is_none()
}

/// Splits `input` into per-source plans: the row-preserving chain above a
/// `UnionExec` is re-applied on top of each union input. Repartitioning nodes
/// are dropped since the progressive executor drains every partition.
fn distribute_over_union(
    input: &Arc<dyn ExecutionPlan>,
) -> Result<Option<Vec<Arc<dyn ExecutionPlan>>>> {
    let mut chain = Vec::new();
    let mut node = Arc::clone(input);
    let leaves = loop {
        if let Some(union) = node.downcast_ref::<UnionExec>() {
            let mut leaves = Vec::new();
            flatten_union(union, &mut leaves);
            break leaves;
        }
        if is_repartitioning(&node) {
            node = Arc::clone(node.children()[0]);
        } else if is_row_preserving(&node) {
            chain.push(Arc::clone(&node));
            node = Arc::clone(node.children()[0]);
        } else {
            // A single source: worthwhile only when it splits per file.
            break vec![node];
        }
    };
    let expected = input.schema();
    let mut sources = Vec::with_capacity(leaves.len());
    for leaf in leaves {
        let mut plan = leaf;
        for op in chain.iter().rev() {
            plan = replace_children_if_necessary(Arc::clone(op), vec![plan])?;
        }
        let schema = plan.schema();
        if schema.fields().len() != expected.fields().len()
            || schema
                .fields()
                .iter()
                .zip(expected.fields().iter())
                .any(|(a, b)| a.data_type() != b.data_type())
            || plan.boundedness().is_unbounded()
        {
            return Ok(None);
        }
        sources.push(plan);
    }
    Ok(Some(sources))
}

fn flatten_union(union: &UnionExec, out: &mut Vec<Arc<dyn ExecutionPlan>>) {
    for child in union.inputs() {
        match child.downcast_ref::<UnionExec>() {
            Some(nested) => flatten_union(nested, out),
            None => out.push(Arc::clone(child)),
        }
    }
}

/// A certified bound on a unit's primary key: `max` for descending order,
/// `min` for ascending order.
#[derive(Debug, Clone)]
struct UnitBound {
    value: ScalarValue,
    /// The unit provably produces no `NULL` primary keys.
    no_nulls: bool,
}

/// One independently executed piece of the input.
#[derive(Debug, Clone)]
struct Unit {
    plan: Arc<dyn ExecutionPlan>,
    bound: Option<UnitBound>,
}

/// The primary column traced from a source's top down to its file scan.
struct Traced {
    /// Nodes from the source top down to and including the `DataSourceExec`.
    path: Vec<Arc<dyn ExecutionPlan>>,
    /// Column index in the `DataSourceExec` output.
    leaf_index: usize,
    /// A filter on the path rejects rows whose key is `NULL`.
    null_rejected: bool,
}

fn trace_primary(source: &Arc<dyn ExecutionPlan>, mut index: usize) -> Option<Traced> {
    let mut path = Vec::new();
    let mut null_rejected = false;
    let mut node = Arc::clone(source);
    loop {
        path.push(Arc::clone(&node));
        if node.is::<DataSourceExec>() || node.is::<StagingDiskScanExec>() {
            return Some(Traced {
                path,
                leaf_index: index,
                null_rejected,
            });
        }
        if let Some(filter) = node.downcast_ref::<FilterExec>() {
            if filter.fetch().is_some() {
                return None;
            }
            if let Some(projection) = filter.projection() {
                index = *projection.get(index)?;
            }
            let input_schema = filter.input().schema();
            let name = input_schema.fields().get(index)?.name().clone();
            null_rejected |= rejects_nulls(filter.predicate(), index, &name);
        } else if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
            let column = projection
                .expr()
                .get(index)?
                .expr
                .downcast_ref::<Column>()?;
            index = column.index();
        } else if !(is_repartitioning(&node) || is_row_preserving(&node)) {
            return None;
        }
        let child = Arc::clone(node.children().first()?);
        node = child;
    }
}

/// Whether `predicate` evaluates to `NULL`/`false` whenever column `index` is
/// `NULL`, using only conjuncts of the form `col <op> literal` or
/// `col IS NOT NULL`.
fn rejects_nulls(predicate: &Arc<dyn PhysicalExpr>, index: usize, name: &str) -> bool {
    let is_key = |expr: &Arc<dyn PhysicalExpr>| {
        expr.downcast_ref::<Column>()
            .is_some_and(|column| column.index() == index && column.name() == name)
    };
    let is_value = |expr: &Arc<dyn PhysicalExpr>| {
        expr.downcast_ref::<Literal>()
            .is_some_and(|literal| !literal.value().is_null())
    };
    split_conjunction(predicate).into_iter().any(|conjunct| {
        if let Some(binary) = conjunct.downcast_ref::<BinaryExpr>() {
            matches!(
                binary.op(),
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
            ) && ((is_key(binary.left()) && is_value(binary.right()))
                || (is_value(binary.left()) && is_key(binary.right())))
        } else if let Some(not_null) = conjunct.downcast_ref::<IsNotNullExpr>() {
            is_key(not_null.arg())
        } else {
            false
        }
    })
}

/// Compares two bound/threshold values with Arrow's sort semantics, or `None`
/// when they are not comparable (different types, or a `NULL`).
fn compare_values(a: &ScalarValue, b: &ScalarValue) -> Option<Ordering> {
    if a.is_null() || b.is_null() {
        return None;
    }
    let as_str = |value: &ScalarValue| match value {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Some(s.clone()),
        _ => None,
    };
    if let (Some(a), Some(b)) = (as_str(a), as_str(b)) {
        return Some(a.as_bytes().cmp(b.as_bytes()));
    }
    if a.data_type() != b.data_type() || !bound_supported(&a.data_type()) {
        return None;
    }
    a.partial_cmp(b)
}

/// Whether a unit with `bound` provably holds no row that sorts before or ties
/// the current `fetch`-th row (whose primary key is `threshold`).
fn prunable(bound: &UnitBound, threshold: &ScalarValue, key: PrimaryKey) -> bool {
    if threshold.is_null() {
        // Every held row has a NULL key. Under NULLS FIRST only NULL keys can
        // tie or win; under NULLS LAST every non-NULL key wins.
        return key.nulls_first && bound.no_nulls;
    }
    if key.nulls_first && !bound.no_nulls {
        return false;
    }
    match compare_values(&bound.value, threshold) {
        Some(Ordering::Less) => key.descending,
        Some(Ordering::Greater) => !key.descending,
        _ => false,
    }
}

fn exact_bound(stats: Option<&ColumnStatistics>, key: PrimaryKey) -> Option<ScalarValue> {
    let stats = stats?;
    let value = if key.descending {
        &stats.max_value
    } else {
        &stats.min_value
    };
    match value {
        Precision::Exact(value) if !value.is_null() => Some(value.clone()),
        _ => None,
    }
}

fn exact_no_nulls(stats: Option<&ColumnStatistics>) -> bool {
    stats.is_some_and(|stats| stats.null_count == Precision::Exact(0))
}

/// Rebuilds `path` (top to leaf) over a replacement leaf.
fn rebuild_path(
    path: &[Arc<dyn ExecutionPlan>],
    leaf: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut plan = leaf;
    for node in path.iter().rev().skip(1) {
        plan = replace_children_if_necessary(Arc::clone(node), vec![plan])?;
    }
    Ok(plan)
}

/// Rebuilds `path` over a single-partition staging slice, dropping any
/// intermediate `RepartitionExec`/`CoalescePartitionsExec` so each slice stays
/// single-partition and never consumes the whole concurrency budget.
fn rebuild_staging_path(
    path: &[Arc<dyn ExecutionPlan>],
    leaf: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut plan = leaf;
    for node in path.iter().rev().skip(1) {
        if is_repartitioning(node) {
            continue;
        }
        plan = replace_children_if_necessary(Arc::clone(node), vec![plan])?;
    }
    Ok(plan)
}

/// Size used to balance file pieces across groups.
fn piece_size(file: &PartitionedFile) -> u64 {
    match &file.range {
        Some(range) => u64::try_from(range.end - range.start).unwrap_or(0),
        None => file.object_meta.size,
    }
}

/// Spreads `pieces` over at most `groups` file groups with similar byte sizes
/// (largest piece first onto the lightest group).
fn balanced_groups(mut pieces: Vec<PartitionedFile>, groups: usize) -> Vec<FileGroup> {
    let groups = groups.clamp(1, pieces.len().max(1));
    if groups == 1 {
        return vec![FileGroup::new(pieces)];
    }
    pieces.sort_by_key(|piece| std::cmp::Reverse(piece_size(piece)));
    let mut buckets = vec![(0_u64, Vec::new()); groups];
    for piece in pieces {
        let lightest = buckets
            .iter_mut()
            .min_by_key(|(bytes, _)| *bytes)
            .expect("at least one group");
        lightest.0 += piece_size(&piece);
        lightest.1.push(piece);
    }
    buckets
        .into_iter()
        .filter(|(_, files)| !files.is_empty())
        .map(|(_, files)| FileGroup::new(files))
        .collect()
}

/// Splits a source into units, attaching certified bounds where available.
///
/// Certified files become one unit each. Uncertified files of a split scan
/// stay together in one unit with at most `min(target_partitions, original
/// group count)` balanced file groups, so splitting never raises the scan's
/// partition count for files that cannot be pruned.
fn analyze_source(
    source: &Arc<dyn ExecutionPlan>,
    key: PrimaryKey,
    target_partitions: usize,
) -> Result<Vec<Unit>> {
    let unbounded = || {
        vec![Unit {
            plan: Arc::clone(source),
            bound: None,
        }]
    };
    let Some(traced) = trace_primary(source, key.index) else {
        return Ok(unbounded());
    };
    let leaf = traced.path.last().expect("path ends at the scan");
    if let Some(staging_exec) = leaf.downcast_ref::<StagingDiskScanExec>() {
        let output_schema = leaf.schema();
        let Some(output_field) = output_schema.fields().get(traced.leaf_index) else {
            return Ok(unbounded());
        };
        if output_field.name() != DEFAULT_TIMESTAMP_KEY {
            return Ok(unbounded());
        }
        let DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Millisecond, tz) =
            output_field.data_type()
        else {
            return Ok(unbounded());
        };
        let topk_units = staging_exec.topk_units();
        if topk_units.is_empty() || !topk_units.iter().any(|(b, _)| b.is_some()) {
            return Ok(unbounded());
        }
        let mut units = Vec::with_capacity(topk_units.len());
        for (bounds, slice_plan) in topk_units {
            let bound = bounds.map(|(min_ms, max_ms)| UnitBound {
                value: ScalarValue::TimestampMillisecond(
                    Some(if key.descending { max_ms } else { min_ms }),
                    tz.clone(),
                ),
                no_nulls: true,
            });
            units.push(Unit {
                plan: rebuild_staging_path(&traced.path, Arc::clone(slice_plan))?,
                bound,
            });
        }
        return Ok(units);
    }
    let exec = leaf
        .downcast_ref::<DataSourceExec>()
        .expect("trace ends at DataSourceExec");
    let Some(config) = exec.data_source().downcast_ref::<FileScanConfig>() else {
        return Ok(unbounded());
    };
    let output_schema = leaf.schema();
    let Some(output_field) = output_schema.fields().get(traced.leaf_index) else {
        return Ok(unbounded());
    };
    let table_schema = Arc::clone(config.file_source().table_schema().table_schema());
    let table_index = match config.file_source().projection() {
        Some(projection) => {
            let Some(column) = projection
                .iter()
                .nth(traced.leaf_index)
                .and_then(|projected| projected.expr.downcast_ref::<Column>())
            else {
                return Ok(unbounded());
            };
            column.index()
        }
        None => traced.leaf_index,
    };
    let Some(table_field) = table_schema.fields().get(table_index) else {
        return Ok(unbounded());
    };
    if !bound_supported(table_field.data_type()) {
        return Ok(unbounded());
    }

    // NULL keys are impossible when the scan's schema forbids them, a filter
    // above the scan rejects them, or the Parquet scan enforces a NULL-rejecting
    // row filter (`pushdown_filters`), as Parseable relies on for `Exact`
    // time-range filters.
    let scan_rejects_nulls = config
        .file_source()
        .downcast_ref::<ParquetSource>()
        .is_some_and(|parquet| parquet.table_parquet_options().global.pushdown_filters)
        && config
            .file_source()
            .filter()
            .is_some_and(|predicate| rejects_nulls(&predicate, table_index, table_field.name()));
    let path_no_nulls = traced.null_rejected || scan_rejects_nulls || !output_field.is_nullable();

    // Per-file units, when the files carry their own statistics. A scan with a
    // pushed-down `limit` stays whole: every per-file copy would apply the
    // limit again and return up to `units * limit` rows.
    let mut locations: Vec<(String, Vec<PartitionedFile>)> = Vec::new();
    let mut positions = HashMap::new();
    if config.limit.is_none() && config.output_partitioning.is_none() {
        for file in config.file_groups.iter().flat_map(|group| group.iter()) {
            let location = file.object_meta.location.to_string();
            let position = *positions.entry(location.clone()).or_insert_with(|| {
                locations.push((location, Vec::new()));
                locations.len() - 1
            });
            locations[position].1.push(file.clone());
        }
    }
    let file_bound = |pieces: &[PartitionedFile]| -> Option<UnitBound> {
        let stats = pieces.first()?.statistics.as_ref()?;
        let value = exact_bound(stats.column_statistics.get(table_index), key)?;
        // Every byte-range piece of a file must carry the same certificate.
        let mut no_nulls = true;
        for piece in pieces {
            let column = piece
                .statistics
                .as_ref()?
                .column_statistics
                .get(table_index);
            if exact_bound(column, key).as_ref() != Some(&value) {
                return None;
            }
            // The NULL certificate must hold for every piece, not just the
            // first one.
            no_nulls &= exact_no_nulls(column);
        }
        Some(UnitBound {
            value,
            no_nulls: path_no_nulls || no_nulls,
        })
    };
    if locations.len() == 1
        && let Some(bound) = file_bound(&locations[0].1)
    {
        return Ok(vec![Unit {
            plan: Arc::clone(source),
            bound: Some(bound),
        }]);
    }
    let split = locations.len() >= 2
        && locations
            .iter()
            .any(|(_, pieces)| file_bound(pieces).is_some());
    if split {
        // One template without files, cloned per unit: cloning `config` itself
        // would copy every file of the scan for every unit (quadratic).
        let mut template = config.clone();
        template.file_groups = Vec::new();
        let file_unit = |groups: Vec<FileGroup>, stats: Statistics| -> Result<_> {
            let scan = FileScanConfigBuilder::from(template.clone())
                .with_file_groups(groups)
                .with_statistics(stats)
                .build();
            let leaf: Arc<dyn ExecutionPlan> =
                Arc::new(exec.clone().with_data_source(Arc::new(scan)));
            rebuild_path(&traced.path, leaf)
        };
        let original_groups = config.file_groups.len().max(1);
        let mut units = Vec::new();
        let mut uncertified = Vec::new();
        for (_, pieces) in locations {
            match file_bound(&pieces) {
                Some(bound) => {
                    let stats = pieces[0]
                        .statistics
                        .as_deref()
                        .cloned()
                        .unwrap_or_else(|| Statistics::new_unknown(&table_schema));
                    let groups = pieces
                        .into_iter()
                        .map(|piece| FileGroup::new(vec![piece]))
                        .collect();
                    units.push(Unit {
                        plan: file_unit(groups, stats)?,
                        bound: Some(bound),
                    });
                }
                None => uncertified.extend(pieces),
            }
        }
        if !uncertified.is_empty() {
            let groups =
                balanced_groups(uncertified, target_partitions.max(1).min(original_groups));
            units.push(Unit {
                plan: file_unit(groups, Statistics::new_unknown(&table_schema))?,
                bound: None,
            });
        }
        return Ok(units);
    }

    // One unit for the whole scan. `FileScanConfig::statistics` marks every
    // statistic inexact once a predicate is pushed into the scan, although a
    // filter (or a limit) can only narrow the true range; read the unfiltered
    // table statistics through a predicate-free copy of the scan.
    let raw = FileScanConfigBuilder::from(config.clone())
        .with_source(Arc::new(ParquetSource::new(
            config.file_source().table_schema().clone(),
        )))
        .with_limit(None)
        .build()
        .statistics();
    let column = raw.column_statistics.get(table_index);
    let bound = exact_bound(column, key).map(|value| UnitBound {
        value,
        no_nulls: path_no_nulls || exact_no_nulls(column),
    });
    Ok(vec![Unit {
        plan: Arc::clone(source),
        bound,
    }])
}

/// Executes a TopK in waves over sources ordered by certified bounds; see the
/// module documentation.
#[derive(Debug)]
pub struct ProgressiveTopKExec {
    expr: LexOrdering,
    fetch: usize,
    key: PrimaryKey,
    schema: SchemaRef,
    sources: Vec<Arc<dyn ExecutionPlan>>,
    /// Unbounded units first (in source order), then bounded units best-first.
    units: Arc<Vec<Unit>>,
    /// The `SortExec`'s TopK dynamic filter as pushed into the scans. It is a
    /// template only: every execution rebinds the scans to a fresh copy.
    dynamic_filter: Option<Arc<dyn PhysicalExpr>>,
    /// Shared budget of concurrently running unit partitions.
    max_concurrency: usize,
    overlap_delay: Duration,
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    /// The per-execution dynamic filters, for tests.
    #[cfg(test)]
    run_filters: Arc<std::sync::Mutex<Vec<Arc<DynamicFilterPhysicalExpr>>>>,
}

impl ProgressiveTopKExec {
    fn try_new(
        expr: LexOrdering,
        fetch: usize,
        schema: SchemaRef,
        sources: Vec<Arc<dyn ExecutionPlan>>,
        dynamic_filter: Option<Arc<dyn PhysicalExpr>>,
        max_concurrency: usize,
    ) -> Result<Self> {
        let key = PrimaryKey::try_new(&expr, &schema)?;
        let mut unbounded = Vec::new();
        let mut bounded = Vec::new();
        for source in &sources {
            let units = match key {
                Some(key) => analyze_source(source, key, max_concurrency)?,
                None => vec![Unit {
                    plan: Arc::clone(source),
                    bound: None,
                }],
            };
            for unit in units {
                if unit.bound.is_some() {
                    bounded.push(unit);
                } else {
                    unbounded.push(unit);
                }
            }
        }
        // Keep only bounds comparable with each other so the ordering is total.
        let reference = bounded
            .first()
            .and_then(|unit: &Unit| unit.bound.as_ref())
            .map(|bound| bound.value.clone());
        if let Some(reference) = reference {
            for unit in &mut bounded {
                let comparable = unit
                    .bound
                    .as_ref()
                    .is_some_and(|bound| compare_values(&bound.value, &reference).is_some());
                if !comparable {
                    unit.bound = None;
                }
            }
        }
        let (still_bounded, demoted): (Vec<_>, Vec<_>) =
            bounded.into_iter().partition(|unit| unit.bound.is_some());
        unbounded.extend(demoted);
        let mut bounded = still_bounded;
        let descending = key.is_some_and(|key| key.descending);
        bounded.sort_by(|a, b| {
            let (a, b) = (
                &a.bound.as_ref().expect("bounded").value,
                &b.bound.as_ref().expect("bounded").value,
            );
            let ordering = compare_values(a, b).unwrap_or(Ordering::Equal);
            if descending {
                ordering.reverse()
            } else {
                ordering
            }
        });
        unbounded.extend(bounded);
        let units = unbounded;

        let eq_properties = EquivalenceProperties::new_with_orderings(
            Arc::clone(&schema),
            [expr.iter().cloned().collect::<Vec<PhysicalSortExpr>>()],
        );
        let cache = PlanProperties::new(
            eq_properties,
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Ok(Self {
            expr,
            fetch,
            key: key.unwrap_or(PrimaryKey {
                index: 0,
                descending: false,
                nulls_first: false,
            }),
            schema,
            sources,
            units: Arc::new(units),
            dynamic_filter,
            max_concurrency: max_concurrency.max(1),
            overlap_delay: OVERLAP_DELAY,
            cache: Arc::new(cache),
            metrics: ExecutionPlanMetricsSet::new(),
            #[cfg(test)]
            run_filters: Arc::default(),
        })
    }

    fn bounded_units(&self) -> usize {
        self.units
            .iter()
            .filter(|unit| unit.bound.is_some())
            .count()
    }

    /// Returns `true` when at least one bounded unit can theoretically be
    /// pruned by an earlier unit. When every unit is guaranteed to be scanned
    /// (e.g. all files share identical `min`/`max` sort bounds with no
    /// unbounded source, or `NULLS FIRST` has no NULL-free bounded unit),
    /// progressive waves add overhead with zero pruning upside.
    fn has_prunable_unit(&self) -> bool {
        let mut has_unbounded = false;
        let mut best_bound: Option<&ScalarValue> = None;
        let mut any_earlier_nullable = false;
        for unit in self.units.iter() {
            match &unit.bound {
                None => {
                    has_unbounded = true;
                }
                Some(bound) => {
                    if self.key.nulls_first && !bound.no_nulls {
                        any_earlier_nullable = true;
                        if best_bound.is_none() {
                            best_bound = Some(&bound.value);
                        }
                        continue;
                    }
                    if has_unbounded
                        || (self.key.nulls_first && any_earlier_nullable)
                        || best_bound.is_some_and(|best| prunable(bound, best, self.key))
                    {
                        return true;
                    }
                    if best_bound.is_none() {
                        best_bound = Some(&bound.value);
                    }
                }
            }
        }
        false
    }
}

impl DisplayAs for ProgressiveTopKExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let expr = self
            .expr
            .iter()
            .map(|e| e.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => write!(
                f,
                "ProgressiveTopKExec: fetch={}, expr=[{}], units={}, bounded_units={}",
                self.fetch,
                expr,
                self.units.len(),
                self.bounded_units()
            ),
            DisplayFormatType::TreeRender => {
                writeln!(f, "fetch={}", self.fetch)?;
                writeln!(f, "expr=[{expr}]")?;
                write!(
                    f,
                    "units={} bounded={}",
                    self.units.len(),
                    self.bounded_units()
                )
            }
        }
    }
}

impl ExecutionPlan for ProgressiveTopKExec {
    fn name(&self) -> &str {
        "ProgressiveTopKExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.sources.iter().collect()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let mut recursion = TreeNodeRecursion::Continue;
        for expr in self
            .expr
            .iter()
            .map(|sort_expr| &sort_expr.expr)
            .chain(self.dynamic_filter.iter())
        {
            recursion = f(expr)?;
            if recursion == TreeNodeRecursion::Stop {
                break;
            }
        }
        Ok(recursion)
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        self.dynamic_filter.iter().cloned().collect()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false; self.sources.len()]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false; self.sources.len()]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut exec = Self::try_new(
            self.expr.clone(),
            self.fetch,
            Arc::clone(&self.schema),
            children,
            self.dynamic_filter.clone(),
            self.max_concurrency,
        )?;
        exec.overlap_delay = self.overlap_delay;
        Ok(Arc::new(exec))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "ProgressiveTopKExec has a single partition, got {partition}"
            )));
        }
        // Every execution gets its own dynamic filter, bound into the units'
        // scans as they launch, so concurrent or repeated executions never
        // share (or reset) each other's thresholds.
        let filter = self
            .dynamic_filter
            .as_ref()
            .filter(|filter| filter.downcast_ref::<DynamicFilterPhysicalExpr>().is_some())
            .and_then(|template| {
                let template_id = template.expression_id()?;
                let children = template.children().into_iter().cloned().collect();
                Some(RunFilter {
                    template_id,
                    filter: Arc::new(DynamicFilterPhysicalExpr::new(children, lit(true))),
                })
            });
        #[cfg(test)]
        if let Some(filter) = &filter {
            self.run_filters
                .lock()
                .expect("run filters")
                .push(Arc::clone(&filter.filter));
        }
        let run = ProgressiveRun {
            expr: self.expr.clone(),
            fetch: self.fetch,
            key: self.key,
            schema: Arc::clone(&self.schema),
            units: Arc::clone(&self.units),
            filter: CompleteOnDrop(filter),
            max_concurrency: self.max_concurrency,
            overlap_delay: self.overlap_delay,
            executed: MetricBuilder::new(&self.metrics).counter("units_executed", partition),
            pruned: MetricBuilder::new(&self.metrics).counter("units_pruned", partition),
        };
        let batch_size = context.session_config().batch_size().max(1);
        let stream = futures::stream::once(run.run(context))
            .map_ok(move |batch| {
                let chunks = (0..batch.num_rows())
                    .step_by(batch_size)
                    .map(
                        |offset| Ok(batch.slice(offset, batch_size.min(batch.num_rows() - offset))),
                    )
                    .collect::<Vec<_>>();
                futures::stream::iter(chunks)
            })
            .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn fetch(&self) -> Option<usize> {
        Some(self.fetch)
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::LowerEqual
    }
}

/// One execution's dynamic filter. The scans' copies of the template filter
/// (`template_id`) are rebound to `filter` when a unit launches.
struct RunFilter {
    template_id: u64,
    filter: Arc<DynamicFilterPhysicalExpr>,
}

/// Marks the execution's dynamic filter complete however the run ends:
/// finished, failed or dropped.
struct CompleteOnDrop(Option<RunFilter>);

impl Drop for CompleteOnDrop {
    fn drop(&mut self) {
        if let Some(run) = &self.0 {
            run.filter.mark_complete();
        }
    }
}

/// Marks a unit-local dynamic filter complete however the unit ends.
struct MarkCompleteOnDrop(Option<Arc<DynamicFilterPhysicalExpr>>);

impl Drop for MarkCompleteOnDrop {
    fn drop(&mut self) {
        if let Some(filter) = &self.0 {
            filter.mark_complete();
        }
    }
}

/// Rebinds every copy of the template dynamic filter in `predicate` to the
/// execution's filter (and, when supplied, conjoins a unit-local TopK filter so
/// each Parquet scan also prunes its own row groups from its local `SortExec`).
fn rebind_predicate(
    predicate: &Arc<dyn PhysicalExpr>,
    filter: &RunFilter,
    unit_filter: Option<&Arc<DynamicFilterPhysicalExpr>>,
) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    let fresh: Arc<dyn PhysicalExpr> = Arc::clone(&filter.filter) as Arc<dyn PhysicalExpr>;
    let unit_fresh: Option<Arc<dyn PhysicalExpr>> =
        unit_filter.map(|f| Arc::clone(f) as Arc<dyn PhysicalExpr>);
    Arc::clone(predicate).transform_down(|node| {
        if node.downcast_ref::<DynamicFilterPhysicalExpr>().is_some()
            && node.expression_id() == Some(filter.template_id)
        {
            let children: Vec<Arc<dyn PhysicalExpr>> =
                node.children().into_iter().cloned().collect();
            let rebound = Arc::clone(&fresh).with_new_children(children.clone())?;
            let combined = match &unit_fresh {
                Some(unit) => {
                    let unit_rebound = Arc::clone(unit).with_new_children(children)?;
                    Arc::new(BinaryExpr::new(rebound, Operator::And, unit_rebound))
                        as Arc<dyn PhysicalExpr>
                }
                None => rebound,
            };
            Ok(Transformed::new(combined, true, TreeNodeRecursion::Jump))
        } else {
            Ok(Transformed::no(node))
        }
    })
}

/// Rebinds a Parquet scan's copy of the template dynamic filter.
fn rebind_scan(
    node: &Arc<dyn ExecutionPlan>,
    filter: &RunFilter,
    unit_filter: Option<&Arc<DynamicFilterPhysicalExpr>>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(exec) = node.downcast_ref::<DataSourceExec>() else {
        return Ok(None);
    };
    let Some(config) = exec.data_source().downcast_ref::<FileScanConfig>() else {
        return Ok(None);
    };
    let Some(parquet) = config.file_source().downcast_ref::<ParquetSource>() else {
        return Ok(None);
    };
    let Some(predicate) = config.file_source().filter() else {
        return Ok(None);
    };
    let rebound = rebind_predicate(&predicate, filter, unit_filter)?;
    if !rebound.transformed {
        return Ok(None);
    }
    let scan = FileScanConfigBuilder::from(config.clone())
        .with_source(Arc::new(parquet.with_predicate(rebound.data)))
        .build();
    Ok(Some(Arc::new(
        exec.clone().with_data_source(Arc::new(scan)),
    )))
}

fn is_staging_input(mut plan: &Arc<dyn ExecutionPlan>) -> bool {
    while is_row_preserving(plan) || is_repartitioning(plan) {
        plan = plan.children()[0];
    }
    plan.is::<StreamingTableExec>()
        || plan.is::<StagingDiskScanExec>()
        || plan
            .downcast_ref::<DataSourceExec>()
            .is_some_and(|scan| scan.data_source().is::<MemorySourceConfig>())
}

/// A fresh, executable copy of a unit's plan: per-execution node state (such
/// as a scan's shared work queue) is reset, and the scans use this
/// execution's dynamic filter (plus an optional unit-local TopK filter).
/// Returns `(prepared_plan, rebound_any_scan)`.
fn prepare_unit(
    plan: &Arc<dyn ExecutionPlan>,
    filter: Option<&RunFilter>,
    unit_filter: Option<&Arc<DynamicFilterPhysicalExpr>>,
) -> Result<(Arc<dyn ExecutionPlan>, bool)> {
    let staging = is_staging_input(plan);
    let mut rebound_any = false;
    let prepared = Arc::clone(plan)
        .transform_up(|node| {
            let node = node.reset_state()?;
            // FilterExec bypasses concatenation for batches larger than half
            // its target. A target of one forwards every nonempty filtered
            // batch intact to the staging unit's TopK.
            if staging && let Some(filter) = node.downcast_ref::<FilterExec>() {
                return Ok(Transformed::yes(Arc::new(filter.with_batch_size(1)?) as _));
            }
            let node = match filter {
                Some(filter) => match rebind_scan(&node, filter, unit_filter)? {
                    Some(rebound) => {
                        rebound_any = true;
                        rebound
                    }
                    None => node,
                },
                None => node,
            };
            Ok(Transformed::yes(node))
        })?
        .data;
    Ok((prepared, rebound_any))
}

/// At most `fetch` sorted rows, with their memory (and the merge buffers
/// needed to combine them with a new batch) reserved in the query's pool.
struct HeldRows {
    schema: SchemaRef,
    expr: LexOrdering,
    fetch: usize,
    rows: Option<RecordBatch>,
    reservation: MemoryReservation,
}

impl HeldRows {
    fn new(
        name: &str,
        schema: SchemaRef,
        expr: LexOrdering,
        fetch: usize,
        pool: &Arc<dyn MemoryPool>,
    ) -> Self {
        Self {
            schema,
            expr,
            fetch,
            rows: None,
            reservation: MemoryConsumer::new(name).register(pool),
        }
    }

    fn rows(&self) -> Option<&RecordBatch> {
        self.rows.as_ref()
    }

    fn push(&mut self, batch: RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let held = self
            .rows
            .as_ref()
            .map_or(0, RecordBatch::get_array_memory_size);
        // Both inputs plus their concatenation, which the merge sorts.
        self.reservation
            .try_resize(2 * (held + batch.get_array_memory_size()))?;
        let merged = merge_topk(
            &self.schema,
            &self.expr,
            self.fetch,
            self.rows.take(),
            batch,
        )?;
        self.reservation
            .try_resize(merged.get_array_memory_size())?;
        self.rows = Some(merged);
        Ok(())
    }

    fn into_rows(self) -> Option<RecordBatch> {
        self.rows
    }
}

struct UnitOutput {
    rows: Option<RecordBatch>,
    version: Option<ObjectMeta>,
}

struct ProgressiveRun {
    expr: LexOrdering,
    fetch: usize,
    key: PrimaryKey,
    schema: SchemaRef,
    units: Arc<Vec<Unit>>,
    filter: CompleteOnDrop,
    max_concurrency: usize,
    overlap_delay: Duration,
    executed: datafusion::physical_plan::metrics::Count,
    pruned: datafusion::physical_plan::metrics::Count,
}

impl ProgressiveRun {
    fn publish_filter(&self, predicate: Arc<dyn PhysicalExpr>) -> Result<()> {
        if let Some(run) = &self.filter.0 {
            run.filter.update(predicate)?;
        }
        Ok(())
    }

    /// A sound scan filter for rows that may still enter the TopK: rows tying
    /// the threshold are kept so secondary keys decide.
    fn threshold_filter(&self, threshold: &ScalarValue) -> Option<Arc<dyn PhysicalExpr>> {
        let column = Arc::clone(&self.expr.first().expr);
        let is_null = || Arc::new(IsNullExpr::new(Arc::clone(&column))) as Arc<dyn PhysicalExpr>;
        if threshold.is_null() {
            return self.key.nulls_first.then(is_null);
        }
        let op = if self.key.descending {
            Operator::GtEq
        } else {
            Operator::LtEq
        };
        let compare = Arc::new(BinaryExpr::new(
            Arc::clone(&column),
            op,
            lit(threshold.clone()),
        )) as Arc<dyn PhysicalExpr>;
        Some(if self.key.nulls_first {
            Arc::new(BinaryExpr::new(is_null(), Operator::Or, compare))
        } else {
            compare
        })
    }

    fn bound(&self, index: usize) -> &UnitBound {
        self.units[index].bound.as_ref().expect("bounded unit")
    }

    /// Whether bounded unit `a` has a strictly better bound than `b`.
    fn better(&self, a: usize, b: usize) -> bool {
        match compare_values(&self.bound(a).value, &self.bound(b).value) {
            Some(Ordering::Greater) => self.key.descending,
            Some(Ordering::Less) => !self.key.descending,
            _ => false,
        }
    }

    fn partitions(&self, index: usize) -> usize {
        self.units[index]
            .plan
            .output_partitioning()
            .partition_count()
            .max(1)
    }

    async fn run(self, context: Arc<TaskContext>) -> Result<RecordBatch> {
        let mut unbounded = VecDeque::new();
        // Pending bounded units, best bound first. Under NULLS FIRST a unit
        // without a no-NULL certificate can never be pruned, so those wait in
        // `pinned`: the prunable units of `pending` then always form a suffix
        // (bounds only get worse towards the back), removed from the back.
        let mut pending = VecDeque::new();
        let mut pinned = VecDeque::new();
        for (index, unit) in self.units.iter().enumerate() {
            match &unit.bound {
                None => unbounded.push_back(index),
                Some(bound) if self.key.nulls_first && !bound.no_nulls => pinned.push_back(index),
                Some(_) => pending.push_back(index),
            }
        }
        let mut tasks = JoinSet::new();
        let mut running: HashMap<tokio::task::Id, (usize, tokio::task::AbortHandle)> =
            HashMap::new();
        let mut aborted = HashSet::new();
        let mut running_unbounded = 0;
        // Every unit counts its partitions against one budget of
        // `max_concurrency` (`target_partitions`) running partitions. A unit
        // larger than the budget runs alone. Bounded units additionally ramp
        // 1, 2, then the full budget, so a query that cannot prune still
        // reaches full parallelism after two completions.
        let mut running_partitions = 0;
        let mut bounded_partitions = 0;
        let mut ramp = 1;
        // Bounded units may overlap still-running unbounded units once those
        // have had `overlap_delay` to fill the limit on their own.
        let overlap_at = tokio::time::Instant::now() + self.overlap_delay;
        let mut overlap = self.overlap_delay.is_zero();
        let layout = LateLayout::for_run(&self);
        let mut versions = HashMap::new();
        let mut held = HeldRows::new(
            "ProgressiveTopKExec",
            layout
                .as_ref()
                .map_or_else(|| Arc::clone(&self.schema), |l| Arc::clone(&l.held_schema)),
            self.expr.clone(),
            self.fetch,
            context.memory_pool(),
        );
        let mut threshold: Option<ScalarValue> = None;

        let spawn = |tasks: &mut JoinSet<Result<UnitOutput>>,
                     running: &mut HashMap<_, _>,
                     index: usize|
         -> Result<()> {
            self.executed.add(1);
            let unit_filter = self.filter.0.as_ref().map(|run| {
                let children = run.filter.children().into_iter().cloned().collect();
                Arc::new(DynamicFilterPhysicalExpr::new(children, lit(true)))
            });
            let (plan, rebound_any) = prepare_unit(
                &self.units[index].plan,
                self.filter.0.as_ref(),
                unit_filter.as_ref(),
            )?;
            let layout = layout.clone();
            let expr = self.expr.clone();
            let fetch = self.fetch;
            let schema = Arc::clone(&self.schema);
            let context = Arc::clone(&context);
            let unit_filter = rebound_any.then_some(unit_filter).flatten();
            let handle = tasks.spawn(async move {
                let _complete_guard = MarkCompleteOnDrop(unit_filter.clone());
                if let Some(layout) = &layout
                    && let Some(config) = late_scan(&plan)
                    && let Some(result) = layout
                        .scan_keys(config, index, fetch, &expr, &context)
                        .await?
                {
                    return Ok(result);
                }
                let rows = run_unit(plan, expr, fetch, schema, context, unit_filter).await?;
                let rows = match &layout {
                    Some(layout) => rows
                        .map(|batch| layout.with_identity(batch, None))
                        .transpose()?,
                    None => rows,
                };
                Ok(UnitOutput {
                    rows,
                    version: None,
                })
            });
            running.insert(handle.id(), (index, handle));
            Ok(())
        };

        loop {
            // Unbounded units can never be pruned and their rows may prune
            // every bounded unit, so they take the budget first.
            while let Some(&index) = unbounded.front() {
                let needed = self.partitions(index);
                if running_partitions > 0 && running_partitions + needed > self.max_concurrency {
                    break;
                }
                unbounded.pop_front();
                spawn(&mut tasks, &mut running, index)?;
                running_unbounded += 1;
                running_partitions += needed;
            }
            if unbounded.is_empty() && (running_unbounded == 0 || overlap) {
                loop {
                    let from_pinned = match (pending.front(), pinned.front()) {
                        (Some(&best), Some(&other)) => self.better(other, best),
                        (None, Some(_)) => true,
                        (Some(_), None) => false,
                        (None, None) => break,
                    };
                    let index = if from_pinned { pinned[0] } else { pending[0] };
                    let needed = self.partitions(index);
                    let fits = running_partitions == 0
                        || (running_partitions + needed <= self.max_concurrency
                            && (bounded_partitions == 0 || bounded_partitions + needed <= ramp));
                    if !fits {
                        break;
                    }
                    if from_pinned {
                        pinned.pop_front();
                    } else {
                        pending.pop_front();
                    }
                    spawn(&mut tasks, &mut running, index)?;
                    running_partitions += needed;
                    bounded_partitions += needed;
                }
            }
            let await_overlap = !overlap
                && running_unbounded > 0
                && unbounded.is_empty()
                && !(pending.is_empty() && pinned.is_empty());
            let joined = if await_overlap {
                tokio::select! {
                    joined = tasks.join_next_with_id() => joined,
                    () = tokio::time::sleep_until(overlap_at) => {
                        overlap = true;
                        continue;
                    }
                }
            } else {
                tasks.join_next_with_id().await
            };
            let Some(joined) = joined else {
                if !(unbounded.is_empty() && pending.is_empty() && pinned.is_empty()) {
                    return Err(DataFusionError::Internal(
                        "progressive TopK stopped with pending units".to_owned(),
                    ));
                }
                break;
            };
            let (id, result) = match joined {
                Ok(joined) => joined,
                Err(error) => {
                    if error.is_panic() {
                        std::panic::resume_unwind(error.into_panic());
                    }
                    if aborted.remove(&error.id()) {
                        continue;
                    }
                    return Err(DataFusionError::Execution(format!(
                        "progressive TopK unit failed: {error}"
                    )));
                }
            };
            aborted.remove(&id);
            let Some((index, _)) = running.remove(&id) else {
                continue;
            };
            let needed = self.partitions(index);
            running_partitions -= needed;
            if self.units[index].bound.is_some() {
                bounded_partitions -= needed;
                ramp = if ramp < 2 {
                    2
                } else {
                    self.max_concurrency.max(2)
                };
            } else {
                running_unbounded -= 1;
            }
            let UnitOutput {
                rows: batch,
                version,
            } = result?;
            if let Some(version) = version {
                versions.insert(index, version);
            }
            if let Some(batch) = batch {
                held.push(batch)?;
            }
            // Keep snapshots bounded even when thousands of overlapping files
            // contribute candidates but only a handful survive the merge.
            if versions.len() > 2 * self.fetch {
                let units = held
                    .rows()
                    .expect("versioned candidates")
                    .column(self.schema.fields().len())
                    .as_primitive::<arrow_array::types::UInt64Type>();
                let live: HashSet<_> = units.iter().flatten().map(|v| v as usize).collect();
                versions.retain(|unit, _| live.contains(unit));
            }

            let Some(rows) = held.rows().filter(|rows| rows.num_rows() >= self.fetch) else {
                continue;
            };
            let column = self.expr.first().evaluate_to_sort_column(rows)?.values;
            let current = ScalarValue::try_from_array(&column, self.fetch - 1)?;
            // Pending units were already checked against an unchanged
            // threshold. The threshold only ever moves earlier in the sort
            // order (more rows can only improve the `fetch`-th row), so a unit
            // prunable now stays prunable whatever the running units return.
            if threshold.as_ref() == Some(&current) {
                continue;
            }
            if let Some(predicate) = self.threshold_filter(&current) {
                self.publish_filter(predicate)?;
            }
            while let Some(&index) = pending.back() {
                if !prunable(self.bound(index), &current, self.key) {
                    break;
                }
                pending.pop_back();
                self.pruned.add(1);
            }
            let prunable_running = running
                .iter()
                .filter(|(_, (index, _))| {
                    self.units[*index]
                        .bound
                        .as_ref()
                        .is_some_and(|bound| prunable(bound, &current, self.key))
                })
                .map(|(id, _)| *id)
                .collect::<Vec<_>>();
            for id in prunable_running {
                if let Some((index, handle)) = running.remove(&id) {
                    handle.abort();
                    aborted.insert(id);
                    let needed = self.partitions(index);
                    running_partitions -= needed;
                    bounded_partitions -= needed;
                    self.pruned.add(1);
                }
            }
            threshold = Some(current);
        }
        match (layout, held.rows()) {
            (Some(layout), Some(rows)) => layout.materialize(rows, versions, &self, context).await,
            _ => Ok(held
                .into_rows()
                .unwrap_or_else(|| RecordBatch::new_empty(Arc::clone(&self.schema)))),
        }
    }
}

// File row numbers are absolute even when the Parquet reader prunes pages or
// reorders row groups. Only one immutable local file may supply a unit's IDs.
// A second remote open can cost an extra round trip even for clustered rows.
const ROW_ID: &str = "__parseable_topk_row";
const UNIT_ID: &str = "__parseable_topk_unit";

fn late_scan(mut plan: &Arc<dyn ExecutionPlan>) -> Option<&FileScanConfig> {
    while plan.is::<CooperativeExec>() {
        plan = plan.children()[0];
    }
    let scan = plan
        .downcast_ref::<DataSourceExec>()?
        .data_source()
        .downcast_ref::<FileScanConfig>()?;
    let source = scan.file_source().downcast_ref::<ParquetSource>()?;
    if scan.object_store_url.as_str() != "file:///"
        || scan.limit.is_some()
        || !scan.output_ordering.is_empty()
        || plan.output_ordering().is_some()
        || scan.output_partitioning.is_some()
        || scan.file_groups.len() != 1
        || scan.file_groups[0].len() != 1
        || scan.preserve_order
        || source
            .table_parquet_options()
            .crypto
            .file_decryption
            .is_some()
        || source.table_parquet_options().crypto.factory_id.is_some()
        || source.filter().as_ref().is_some_and(is_volatile)
        || source.projection()?.iter().any(|p| !p.expr.is::<Column>())
    {
        return None;
    }
    let file = &scan.file_groups[0].files()[0];
    (file.range.is_none()
        && file.ordering.is_none()
        && file.object_meta.size >= 64 * 1024
        && file.extensions.is_empty())
    .then_some(scan)
}

/// The merge uses its original sort expressions, with two extra columns for
/// provenance. Pending payload slots may be null even for required fields.
/// Eager rows carry null provenance and their real payload throughout.
struct LateLayout {
    held_schema: SchemaRef,
    keys: Vec<usize>,
    payload: Vec<usize>,
}

impl LateLayout {
    fn for_run(run: &ProgressiveRun) -> Option<Arc<Self>> {
        let schema = &run.schema;
        if !(1..=100).contains(&run.fetch)
            || schema.fields().len() < 8
            || !matches!(
                schema.field(run.key.index).data_type(),
                DataType::Timestamp(_, _)
            )
            || [ROW_ID, UNIT_ID]
                .iter()
                .any(|name| schema.index_of(name).is_ok())
        {
            return None;
        }
        let mut keys = run
            .expr
            .iter()
            .map(|e| Some(e.expr.downcast_ref::<Column>()?.index()))
            .collect::<Option<Vec<_>>>()?;
        keys.sort_unstable();
        keys.dedup();
        let payload = (0..schema.fields().len())
            .filter(|i| !keys.contains(i))
            .collect::<Vec<_>>();
        // The extra scan pays for itself only with several deferred columns.
        if payload.len() < 4 || !run.units.iter().any(|u| late_scan(&u.plan).is_some()) {
            return None;
        }
        let mut fields = schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect::<Vec<_>>();
        fields.push(Field::new(UNIT_ID, DataType::UInt64, true));
        fields.push(Field::new(ROW_ID, DataType::Int64, true));
        Some(Arc::new(Self {
            held_schema: Arc::new(Schema::new(fields)),
            keys,
            payload,
        }))
    }

    fn with_identity(
        &self,
        batch: RecordBatch,
        identity: Option<(usize, ArrayRef)>,
    ) -> Result<RecordBatch> {
        let n = batch.num_rows();
        let mut columns = match &identity {
            None => batch.columns().to_vec(),
            Some(_) => self
                .held_schema
                .fields()
                .iter()
                .take(self.keys.len() + self.payload.len())
                .enumerate()
                .map(|(i, field)| match self.keys.binary_search(&i) {
                    Ok(pos) => Arc::clone(batch.column(pos)),
                    Err(_) => new_null_array(field.data_type(), n),
                })
                .collect(),
        };
        let (unit, rows): (ArrayRef, ArrayRef) = match identity {
            Some((unit, rows)) => (Arc::new(UInt64Array::from_value(unit as u64, n)), rows),
            None => (
                new_null_array(&DataType::UInt64, n),
                new_null_array(&DataType::Int64, n),
            ),
        };
        columns.extend([unit, rows]);
        Ok(RecordBatch::try_new(
            Arc::clone(&self.held_schema),
            columns,
        )?)
    }

    /// None asks the caller to use the ordinary TopK. Include one extra key
    /// so a tie at the LIMIT boundary is visible even for LIMIT 1.
    async fn scan_keys(
        &self,
        config: &FileScanConfig,
        unit: usize,
        fetch: usize,
        expr: &LexOrdering,
        context: &Arc<TaskContext>,
    ) -> Result<Option<UnitOutput>> {
        let mut file = config.file_groups[0].files()[0].clone();
        if file
            .statistics
            .as_ref()
            .is_some_and(|stats| matches!(stats.num_rows, Precision::Exact(n) if n < 8 * fetch))
        {
            return Ok(None);
        }
        let source = config.file_source();
        if let Some(filter) = source.filter() {
            let filter_columns = datafusion::physical_expr::utils::collect_columns(&filter);
            let projected = source.projection().expect("plain Parquet projection");
            let deferred = self
                .payload
                .iter()
                .filter_map(|&i| projected.as_ref()[i].expr.downcast_ref::<Column>())
                .filter(|c| !filter_columns.contains(*c))
                .take(4)
                .count();
            if deferred < 4 {
                return Ok(None);
            }
        }
        let store = context
            .runtime_env()
            .object_store(&config.object_store_url)?;
        let version = store.head(&file.object_meta.location).await?;
        if file.object_meta.size != version.size
            || file
                .object_meta
                .e_tag
                .as_ref()
                .is_some_and(|v| Some(v) != version.e_tag.as_ref())
            || file
                .object_meta
                .version
                .as_ref()
                .is_some_and(|v| Some(v) != version.version.as_ref())
            || (file.object_meta.last_modified.timestamp_nanos_opt() != Some(0)
                && file.object_meta.last_modified != version.last_modified)
        {
            return Err(DataFusionError::Internal(format!(
                "Parquet object changed before TopK scan: {}",
                version.location
            )));
        }
        file.object_meta = version.clone();
        let scan = row_number_scan(
            config,
            file,
            &self.keys,
            config.file_source().clone(),
            context,
        )?;
        let schema = scan.schema();
        let narrow_order = LexOrdering::new(expr.iter().map(|e| {
            let i = self
                .keys
                .binary_search(&e.expr.downcast_ref::<Column>().unwrap().index())
                .unwrap();
            PhysicalSortExpr::new(Arc::new(Column::new(schema.field(i).name(), i)), e.options)
        }))
        .expect("order has at least one column");
        let rows = run_unit(
            scan,
            narrow_order,
            fetch + 1,
            schema,
            Arc::clone(context),
            None,
        )
        .await?;
        verify_version(store.as_ref(), &version).await?;
        let Some(rows) = rows else {
            return Ok(Some(UnitOutput {
                rows: None,
                version: None,
            }));
        };
        if partition(&rows.columns()[..self.keys.len()])?.len() != rows.num_rows() {
            return Ok(None);
        }
        let rows = rows.slice(0, fetch.min(rows.num_rows()));
        let ids = Arc::clone(rows.column(self.keys.len()));
        Ok(Some(UnitOutput {
            rows: Some(self.with_identity(rows, Some((unit, ids)))?),
            version: Some(version),
        }))
    }

    async fn materialize(
        self: Arc<Self>,
        held: &RecordBatch,
        mut versions: HashMap<usize, ObjectMeta>,
        run: &ProgressiveRun,
        context: Arc<TaskContext>,
    ) -> Result<RecordBatch> {
        let width = run.schema.fields().len();
        let units = held
            .column(width)
            .as_primitive::<arrow_array::types::UInt64Type>();
        let ids = held
            .column(width + 1)
            .as_primitive::<arrow_array::types::Int64Type>();
        let mut groups = HashMap::<usize, Vec<(i64, usize)>>::new();
        for (rank, unit) in units.iter().enumerate() {
            if let Some(unit) = unit {
                groups
                    .entry(unit as usize)
                    .or_default()
                    .push((ids.value(rank), rank));
            }
        }
        if groups.is_empty() {
            return Ok(RecordBatch::try_new(
                Arc::clone(&run.schema),
                held.columns()[..width].to_vec(),
            )?);
        }

        // All phase-one tasks have joined. Each whole-file payload scan uses
        // one partition, and dropping this run also aborts its payload tasks.
        let mut tasks = JoinSet::new();
        let mut groups = groups.into_iter();
        let mut batches = vec![held.project(&self.payload)?];
        let mut locations: Vec<_> = (0..held.num_rows()).map(|rank| (0, rank)).collect();
        let mut charges = Vec::new();
        let reservation = MemoryConsumer::new("ProgressiveTopKExec[payload merge]")
            .register(context.memory_pool());
        loop {
            while tasks.len() < run.max_concurrency.max(1) {
                let Some((unit, rows)) = groups.next() else {
                    break;
                };
                let config = late_scan(&run.units[unit].plan)
                    .expect("unit supplied row identities")
                    .clone();
                let version = versions.remove(&unit).expect("unit supplied a version");
                let layout = Arc::clone(&self);
                let context = Arc::clone(&context);
                tasks.spawn(
                    async move { layout.read_payload(config, version, rows, context).await },
                );
            }
            let Some(result) = tasks.join_next().await else {
                break;
            };
            let payload = result.map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??;
            for (batch, ranks) in payload.batches {
                for (offset, rank) in ranks.into_iter().enumerate() {
                    locations[rank] = (batches.len(), offset);
                }
                batches.push(batch);
            }
            charges.push(payload.reservation);
        }
        reservation.try_grow(batches.iter().map(RecordBatch::get_array_memory_size).sum())?;
        let mut columns = held.columns()[..width].to_vec();
        for (i, &output) in self.payload.iter().enumerate() {
            let arrays: Vec<_> = batches.iter().map(|b| b.column(i).as_ref()).collect();
            columns[output] = compact_view(interleave(&arrays, &locations)?);
        }
        Ok(RecordBatch::try_new(Arc::clone(&run.schema), columns)?)
    }

    async fn read_payload(
        &self,
        config: FileScanConfig,
        version: ObjectMeta,
        mut rows: Vec<(i64, usize)>,
        context: Arc<TaskContext>,
    ) -> Result<SelectedPayload> {
        let store = context
            .runtime_env()
            .object_store(&config.object_store_url)?;
        verify_version(store.as_ref(), &version).await?;
        let parquet = config
            .file_source()
            .downcast_ref::<ParquetSource>()
            .unwrap();
        let factory = parquet
            .parquet_file_reader_factory()
            .cloned()
            .unwrap_or_else(|| Arc::new(DefaultParquetFileReaderFactory::new(Arc::clone(&store))));
        let mut file = config.file_groups[0].files()[0].clone();
        file.object_meta = version.clone();
        file.range = None;
        let mut reader =
            factory.create_reader(0, file.clone(), file.metadata_size_hint, parquet.metrics())?;
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
        let metadata = reader.get_metadata(Some(&options)).await?;
        drop(reader);
        let count = metadata.file_metadata().num_rows();
        rows.sort_unstable();
        if rows.iter().any(|&(row, _)| row < 0 || row >= count)
            || rows.windows(2).any(|w| w[0].0 == w[1].0)
        {
            return Err(DataFusionError::Internal(
                "Invalid TopK Parquet row identity".into(),
            ));
        }
        let charge = MemoryConsumer::new("ProgressiveTopKExec[selected payload]")
            .register(context.memory_pool());
        let metadata_bytes = metadata.memory_size();
        charge.try_grow(metadata_bytes)?;
        let selection = RowSelection::from_consecutive_ranges(
            rows.iter().map(|&(row, _)| row as usize..row as usize + 1),
            count as usize,
        );
        file = file.with_extension(ParquetRowSelection::new(selection));
        // Rebuild from the table schema with NO predicate. A dynamic filter
        // may have advanced after ranking; reapplying it can lose winners.
        let source = ParquetSource::new(parquet.table_schema().clone())
            .with_table_parquet_options(parquet.table_parquet_options().clone())
            .with_parquet_file_reader_factory(Arc::new(PayloadFactory { factory, metadata }));
        let source = source
            .try_pushdown_projection(parquet.projection().unwrap())?
            .expect("Parquet supports column projections");
        let scan = row_number_scan(&config, file, &self.payload, source, &context)?;
        let mut stream = scan.execute(0, Arc::clone(&context))?;
        let payload_schema = Arc::new(config.projected_schema()?.project(&self.payload)?);
        let mut batches = Vec::new();
        let mut pending: HashMap<_, _> = rows.into_iter().collect();
        while let Some(batch) = stream.try_next().await? {
            let ids = batch
                .column(self.payload.len())
                .as_primitive::<arrow_array::types::Int64Type>();
            let ranks = ids
                .iter()
                .map(|id| {
                    id.and_then(|id| pending.remove(&id)).ok_or_else(|| {
                        DataFusionError::Internal("Unexpected TopK Parquet payload row".into())
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let columns = batch.columns()[..self.payload.len()]
                .iter()
                .map(|a| match a.data_type() {
                    DataType::Utf8View => Arc::new(a.as_string_view().gc()) as ArrayRef,
                    DataType::BinaryView => Arc::new(a.as_binary_view().gc()) as ArrayRef,
                    _ => Arc::clone(a),
                })
                .collect();
            let batch = RecordBatch::try_new(Arc::clone(&payload_schema), columns)?;
            charge.try_grow(batch.get_array_memory_size())?;
            batches.push((batch, ranks));
        }
        if !pending.is_empty() {
            return Err(DataFusionError::Internal(format!(
                "Missing {} selected TopK rows in {}",
                pending.len(),
                version.location
            )));
        }
        drop(stream);
        drop(scan);
        charge.shrink(metadata_bytes);
        verify_version(store.as_ref(), &version).await?;
        Ok(SelectedPayload {
            batches,
            reservation: charge,
        })
    }
}

async fn verify_version(store: &dyn ObjectStore, version: &ObjectMeta) -> Result<()> {
    match store.head(&version.location).await {
        Ok(current) if &current == version => Ok(()),
        Ok(_) | Err(object_store::Error::NotFound { .. }) => Err(DataFusionError::Internal(
            format!("Parquet object changed during TopK: {}", version.location),
        )),
        Err(e) => Err(e.into()),
    }
}

struct SelectedPayload {
    batches: Vec<(RecordBatch, Vec<usize>)>,
    reservation: MemoryReservation,
}

/// Push a projection through DataFusion's Parquet source so its own virtual
/// RowNumber tracks filtering, page pruning, and row-group reordering.
fn row_number_scan(
    config: &FileScanConfig,
    file: PartitionedFile,
    indices: &[usize],
    source: Arc<dyn FileSource>,
    context: &TaskContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = config.projected_schema()?;
    let mut projection = ProjectionExprs::from_indices(indices, &schema)
        .as_ref()
        .to_vec();
    let row = ScalarFunctionExpr::try_new(
        file_row_index(),
        vec![],
        &schema,
        Arc::clone(context.session_config().options()),
    )?;
    projection.push(ProjectionExpr::new(Arc::new(row), ROW_ID));
    let source = source
        .try_pushdown_projection(&projection.into())?
        .expect("Parquet supports row numbers");
    let scan = FileScanConfigBuilder::from(config.clone())
        .with_source(source)
        .with_file_groups(vec![FileGroup::new(vec![file])])
        .build();
    Ok(DataSourceExec::from_data_source(scan))
}

/// DataFusion initially requests a footer without page indexes. Supply the
/// footer already loaded for the selection so the decoder can skip pages.
#[derive(Debug)]
struct PayloadFactory {
    factory: Arc<dyn ParquetFileReaderFactory>,
    metadata: Arc<ParquetMetaData>,
}
impl ParquetFileReaderFactory for PayloadFactory {
    fn create_reader(
        &self,
        partition: usize,
        file: PartitionedFile,
        hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        Ok(Box::new(PayloadReader {
            inner: self.factory.create_reader(partition, file, hint, metrics)?,
            metadata: Arc::clone(&self.metadata),
        }))
    }
}

struct PayloadReader {
    inner: Box<dyn AsyncFileReader + Send>,
    metadata: Arc<ParquetMetaData>,
}
impl AsyncFileReader for PayloadReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        self.inner.get_bytes(range)
    }
    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        self.inner.get_byte_ranges(ranges)
    }
    fn get_metadata<'a>(
        &'a mut self,
        _: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        Box::pin(std::future::ready(Ok(Arc::clone(&self.metadata))))
    }
}

/// Runs DataFusion's TopK over one unit and returns at most `fetch` sorted rows.
async fn run_unit(
    plan: Arc<dyn ExecutionPlan>,
    expr: LexOrdering,
    fetch: usize,
    schema: SchemaRef,
    context: Arc<TaskContext>,
    unit_filter: Option<Arc<DynamicFilterPhysicalExpr>>,
) -> Result<Option<RecordBatch>> {
    let partitions = plan.output_partitioning().partition_count();
    let mut sort_exec = SortExec::new(expr.clone(), plan)
        .with_fetch(Some(fetch))
        .with_preserve_partitioning(true);
    if let Some(filter) = unit_filter {
        sort_exec = sort_exec.with_dynamic_filter_expr(filter)?;
    }
    let sort: Arc<dyn ExecutionPlan> = Arc::new(sort_exec);
    let top: Arc<dyn ExecutionPlan> = if partitions > 1 {
        Arc::new(CoalescePartitionsExec::new(sort))
    } else {
        sort
    };
    let mut stream = top.execute(0, Arc::clone(&context))?;
    let mut held = HeldRows::new(
        "ProgressiveTopKExec[unit]",
        schema,
        expr,
        fetch,
        context.memory_pool(),
    );
    while let Some(batch) = stream.next().await {
        held.push(batch?)?;
    }
    Ok(held.into_rows())
}

/// Keeps the best `fetch` rows of `held` and `batch`, sorted.
fn merge_topk(
    schema: &SchemaRef,
    expr: &LexOrdering,
    fetch: usize,
    held: Option<RecordBatch>,
    batch: RecordBatch,
) -> Result<RecordBatch> {
    let batch = RecordBatch::try_new(Arc::clone(schema), batch.columns().to_vec())?;
    let combined = match held {
        Some(held) if batch.num_rows() == 0 => return Ok(held),
        Some(held) => concat_batches(schema, [&held, &batch])?,
        None => batch,
    };
    if combined.num_rows() == 0 {
        return Ok(combined);
    }
    let columns = expr
        .iter()
        .map(|sort_expr| sort_expr.evaluate_to_sort_column(&combined))
        .collect::<Result<Vec<_>>>()?;
    let indices = lexsort_to_indices(&columns, Some(fetch))?;
    debug_assert!(indices.null_count() == 0);
    let winners = combined
        .columns()
        .iter()
        .map(|column| {
            let taken = take(column.as_ref(), &indices, None)?;
            Ok(compact_view(taken))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(Arc::clone(schema), winners)?)
}

fn compact_view(array: ArrayRef) -> ArrayRef {
    match array.data_type() {
        DataType::Utf8View => compact_sparse_view(array.as_string_view()),
        DataType::BinaryView => compact_sparse_view(array.as_binary_view()),
        _ => None,
    }
    .unwrap_or(array)
}

/// Arrow's take gathers the view descriptors but shares the original value
/// buffers. Release discarded rows before charging the winners to the pool.
fn compact_sparse_view<T: ByteViewType>(view: &GenericByteViewArray<T>) -> Option<ArrayRef> {
    let backing: usize = view.data_buffers().iter().map(|buf| buf.capacity()).sum();
    (backing != 0 && backing > view.total_buffer_bytes_used().saturating_mul(2))
        .then(|| Arc::new(view.gc()) as ArrayRef)
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::task::{Context, Poll};

    use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray, TimestampMillisecondArray};
    use datafusion::arrow::compute::SortOptions;
    use datafusion::arrow::datatypes::{Field, Schema, TimeUnit};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::catalog::{Session, TableProvider};
    use datafusion::common::ToDFSchema;
    use datafusion::config::TableParquetOptions;
    use datafusion::datasource::physical_plan::parquet::{
        DefaultParquetFileReaderFactory, ParquetFileReaderFactory,
    };
    use datafusion::execution::SessionStateBuilder;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::logical_expr::{
        BinaryExpr as LogicalBinary, TableProviderFilterPushDown, TableType,
    };
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::arrow::async_reader::AsyncFileReader;
    use datafusion::physical_plan::filter::FilterExecBuilder;
    use datafusion::physical_plan::{RecordBatchStream, collect, displayable};
    use datafusion::prelude::{Expr, SessionConfig, SessionContext};
    use object_store::local::LocalFileSystem;
    use tempfile::TempDir;

    const BASE: i64 = 1_700_000_000_000;
    const SPAN: i64 = 10_000;

    type Opens = Arc<Mutex<HashMap<String, usize>>>;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true),
            Field::new("id", DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
            Field::new("val", DataType::Int64, true),
        ]))
    }

    #[derive(Clone, Debug)]
    struct Row {
        ts: Option<i64>,
        id: i64,
        level: Option<&'static str>,
        val: Option<i64>,
    }

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            self.0 >> 33
        }
    }

    /// Unsorted rows with coarse timestamps (many ties) in `[lo, hi)`.
    fn rows(
        rng: &mut Rng,
        next_id: &mut i64,
        count: usize,
        lo: i64,
        hi: i64,
        null_every: Option<usize>,
    ) -> Vec<Row> {
        (0..count)
            .map(|i| {
                let r = rng.next();
                let ts = lo + ((r % ((hi - lo) as u64)) as i64 / 7) * 7;
                let level = match r % 10 {
                    0..=3 => Some("error"),
                    4..=6 => Some("info"),
                    7 => None,
                    8 => Some("warn"),
                    _ if r.is_multiple_of(17) => Some("rare"),
                    _ => Some("debug"),
                };
                let val = (!r.is_multiple_of(5)).then_some((r % 100) as i64);
                let id = *next_id;
                *next_id += 1;
                Row {
                    ts: if null_every.is_some_and(|n| i % n == 0) {
                        None
                    } else {
                        Some(ts)
                    },
                    id,
                    level,
                    val,
                }
            })
            .collect()
    }

    fn batch(rows: &[Row]) -> RecordBatch {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampMillisecondArray::from(
                rows.iter().map(|r| r.ts).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.id).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.level).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.val).collect::<Vec<_>>(),
            )),
        ];
        RecordBatch::try_new(schema(), columns).unwrap()
    }

    #[derive(Clone, Debug)]
    struct TestFile {
        path: String,
        size: u64,
        stats: Statistics,
    }

    fn column_stats(values: Vec<Option<ScalarValue>>, exact_null_count: bool) -> ColumnStatistics {
        let nulls = values.iter().filter(|v| v.is_none()).count();
        let present = values.into_iter().flatten().collect::<Vec<_>>();
        let mut stats = ColumnStatistics::new_unknown();
        let min = present.iter().min_by(|a, b| a.partial_cmp(b).unwrap());
        let max = present.iter().max_by(|a, b| a.partial_cmp(b).unwrap());
        if let (Some(min), Some(max)) = (min, max) {
            stats.min_value = Precision::Exact(min.clone());
            stats.max_value = Precision::Exact(max.clone());
        }
        if exact_null_count {
            stats.null_count = Precision::Exact(nulls);
        }
        stats
    }

    /// Exact per-file statistics for every column.
    fn file_stats(rows: &[Row], exact_null_count: bool) -> Statistics {
        let ts = rows
            .iter()
            .map(|r| {
                r.ts.map(|v| ScalarValue::TimestampMillisecond(Some(v), None))
            })
            .collect();
        let id = rows
            .iter()
            .map(|r| Some(ScalarValue::Int64(Some(r.id))))
            .collect();
        let level = rows
            .iter()
            .map(|r| r.level.map(|v| ScalarValue::Utf8(Some(v.to_owned()))))
            .collect();
        let val = rows
            .iter()
            .map(|r| r.val.map(|v| ScalarValue::Int64(Some(v))))
            .collect();
        Statistics {
            num_rows: Precision::Exact(rows.len()),
            total_byte_size: Precision::Absent,
            column_statistics: vec![
                column_stats(ts, exact_null_count),
                column_stats(id, exact_null_count),
                column_stats(level, exact_null_count),
                column_stats(val, exact_null_count),
            ],
        }
    }

    /// Table-level statistics merged the way Parseable merges manifest
    /// statistics: exact min/max, unknown null count.
    fn merged_stats(files: &[TestFile]) -> Statistics {
        let mut stats = Statistics::new_unknown(&schema());
        stats.num_rows = Precision::Exact(
            files
                .iter()
                .filter_map(|f| f.stats.num_rows.get_value().copied())
                .sum(),
        );
        for (column, merged) in stats.column_statistics.iter_mut().enumerate() {
            let pick =
                |ordering: Ordering, value: fn(&ColumnStatistics) -> &Precision<ScalarValue>| {
                    files
                        .iter()
                        .filter_map(|f| match value(&f.stats.column_statistics[column]) {
                            Precision::Exact(v) => Some(v.clone()),
                            _ => None,
                        })
                        .reduce(|a, b| {
                            if b.partial_cmp(&a) == Some(ordering) {
                                b
                            } else {
                                a
                            }
                        })
                };
            if let (Some(min), Some(max)) = (
                pick(Ordering::Less, |c| &c.min_value),
                pick(Ordering::Greater, |c| &c.max_value),
            ) {
                merged.min_value = Precision::Exact(min);
                merged.max_value = Precision::Exact(max);
            }
        }
        stats
    }

    struct Dataset {
        _dir: TempDir,
        staging: Vec<RecordBatch>,
        segments: Vec<Vec<TestFile>>,
    }

    #[derive(Clone, Copy, Debug)]
    struct Layout {
        staging: bool,
        per_file_stats: bool,
        exact_ts_filters: bool,
    }

    impl Default for Layout {
        fn default() -> Self {
            Self {
                staging: true,
                per_file_stats: true,
                exact_ts_filters: false,
            }
        }
    }

    fn write_file(dir: &TempDir, name: &str, rows: &[Row], exact_null_count: bool) -> TestFile {
        let path = dir.path().join(name);
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema(), None).unwrap();
        // Several small batches so files hold more than one row group page.
        for chunk in rows.chunks(37) {
            writer.write(&batch(chunk)).unwrap();
        }
        writer.close().unwrap();
        TestFile {
            path: path.to_string_lossy().into_owned(),
            size: std::fs::metadata(&path).unwrap().len(),
            stats: file_stats(rows, exact_null_count),
        }
    }

    /// Staging (newest), then six disjoint, progressively older files and one
    /// sparse file overlapping every range. Files listed in `null_files` hold
    /// NULL timestamps.
    fn dataset(
        seed: u64,
        exact_null_counts: bool,
        null_files: &[usize],
        staging_rows: usize,
    ) -> Dataset {
        let dir = TempDir::new().unwrap();
        let mut rng = Rng(seed);
        let mut next_id = 0;
        let staging_rows = rows(
            &mut rng,
            &mut next_id,
            staging_rows,
            BASE,
            BASE + SPAN,
            None,
        );
        let staging = staging_rows.chunks(50).map(batch).collect::<Vec<_>>();
        let mut files = Vec::new();
        for i in 0..6_i64 {
            let null_every = null_files.contains(&(i as usize)).then_some(9);
            let file_rows = rows(
                &mut rng,
                &mut next_id,
                150,
                BASE - (i + 1) * SPAN,
                BASE - i * SPAN,
                null_every,
            );
            files.push(write_file(
                &dir,
                &format!("f{i}.parquet"),
                &file_rows,
                exact_null_counts,
            ));
        }
        let wide = rows(&mut rng, &mut next_id, 40, BASE - 6 * SPAN, BASE, None);
        files.push(write_file(&dir, "wide.parquet", &wide, exact_null_counts));
        let remote = files.split_off(2);
        Dataset {
            _dir: dir,
            staging,
            segments: vec![files, remote],
        }
    }

    #[derive(Debug)]
    struct CountingFactory {
        inner: DefaultParquetFileReaderFactory,
        opens: Opens,
    }

    impl ParquetFileReaderFactory for CountingFactory {
        fn create_reader(
            &self,
            partition: usize,
            file: PartitionedFile,
            hint: Option<usize>,
            metrics: &ExecutionPlanMetricsSet,
        ) -> Result<Box<dyn AsyncFileReader + Send>> {
            let name = file
                .object_meta
                .location
                .filename()
                .unwrap_or_default()
                .to_owned();
            *self.opens.lock().unwrap().entry(name).or_default() += 1;
            self.inner.create_reader(partition, file, hint, metrics)
        }
    }

    #[derive(Debug)]
    struct TestTable {
        staging: Vec<RecordBatch>,
        segments: Vec<Vec<TestFile>>,
        layout: Layout,
        opens: Opens,
    }

    impl TestTable {
        fn new(data: &Dataset, layout: Layout) -> Arc<Self> {
            Arc::new(Self {
                staging: if layout.staging {
                    data.staging.clone()
                } else {
                    Vec::new()
                },
                segments: data.segments.clone(),
                layout,
                opens: Arc::default(),
            })
        }

        fn opened(&self, name: &str) -> usize {
            self.opens.lock().unwrap().get(name).copied().unwrap_or(0)
        }

        fn total_opens(&self) -> usize {
            self.opens.lock().unwrap().values().sum()
        }

        fn is_exact(&self, filter: &Expr) -> bool {
            self.layout.exact_ts_filters
                && matches!(
                    filter,
                    Expr::BinaryExpr(LogicalBinary { left, op, right })
                        if matches!(left.as_ref(), Expr::Column(c) if c.name == "ts")
                            && matches!(right.as_ref(), Expr::Literal(..))
                            && matches!(op, Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq)
                )
        }
    }

    #[async_trait::async_trait]
    impl TableProvider for TestTable {
        fn schema(&self) -> SchemaRef {
            schema()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            _limit: Option<usize>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            let schema = schema();
            let exact = filters
                .iter()
                .filter(|filter| self.is_exact(filter))
                .cloned()
                .reduce(Expr::and)
                .map(|expr| state.create_physical_expr(expr, &schema.clone().to_dfschema()?))
                .transpose()?;
            let mut children: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
            if !self.staging.is_empty() {
                let memory: Arc<dyn ExecutionPlan> = MemorySourceConfig::try_new_exec(
                    std::slice::from_ref(&self.staging),
                    schema.clone(),
                    None,
                )?;
                let memory: Arc<dyn ExecutionPlan> = match &exact {
                    Some(predicate) => Arc::new(
                        FilterExecBuilder::new(Arc::clone(predicate), memory)
                            .apply_projection(projection.cloned())?
                            .build()?,
                    ),
                    None => match projection {
                        Some(projection) => MemorySourceConfig::try_new_exec(
                            std::slice::from_ref(&self.staging),
                            schema.clone(),
                            Some(projection.clone()),
                        )?,
                        None => memory,
                    },
                };
                children.push(memory);
            }
            let target = state.config_options().execution.target_partitions;
            let options = TableParquetOptions {
                global: state.config_options().execution.parquet.clone(),
                ..Default::default()
            };
            for segment in &self.segments {
                let mut groups = vec![Vec::new(); target.min(segment.len()).max(1)];
                for (i, file) in segment.iter().enumerate() {
                    let mut partitioned = PartitionedFile::new(file.path.clone(), file.size);
                    if self.layout.per_file_stats {
                        partitioned = partitioned.with_statistics(Arc::new(file.stats.clone()));
                    }
                    let n = groups.len();
                    groups[i % n].push(partitioned);
                }
                let mut source = ParquetSource::new(schema.clone())
                    .with_table_parquet_options(options.clone())
                    .with_parquet_file_reader_factory(Arc::new(CountingFactory {
                        inner: DefaultParquetFileReaderFactory::new(Arc::new(
                            LocalFileSystem::new(),
                        )),
                        opens: Arc::clone(&self.opens),
                    }));
                if let Some(predicate) = &exact {
                    source = source.with_predicate(Arc::clone(predicate));
                }
                let mut builder = FileScanConfigBuilder::new(
                    ObjectStoreUrl::local_filesystem(),
                    Arc::new(source),
                )
                .with_file_groups(groups.into_iter().map(FileGroup::new).collect())
                .with_statistics(merged_stats(segment));
                if let Some(projection) = projection {
                    builder = builder.with_projection_indices(Some(projection.clone()))?;
                }
                children.push(DataSourceExec::from_data_source(builder.build()));
            }
            Ok(if children.len() == 1 {
                children.pop().unwrap()
            } else {
                UnionExec::try_new(children)?
            })
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> Result<Vec<TableProviderFilterPushDown>> {
            Ok(filters
                .iter()
                .map(|filter| {
                    if self.is_exact(filter) {
                        TableProviderFilterPushDown::Exact
                    } else {
                        TableProviderFilterPushDown::Inexact
                    }
                })
                .collect())
        }
    }

    /// Mirrors the options `Query::create_session_state` sets.
    fn session_config(target_partitions: usize) -> SessionConfig {
        let mut config = SessionConfig::default()
            .with_parquet_pruning(true)
            .with_prefer_existing_sort(true)
            .with_collect_statistics(true)
            .with_batch_size(64)
            .with_target_partitions(target_partitions);
        let options = config.options_mut();
        options.execution.parquet.pushdown_filters = true;
        options.execution.parquet.reorder_filters = true;
        options.execution.parquet.binary_as_string = true;
        options.execution.parquet.enable_page_index = true;
        options.execution.parquet.schema_force_view_types = true;
        options.execution.enable_file_stream_work_stealing = true;
        options.optimizer.repartition_file_scans = true;
        options.optimizer.enable_dynamic_filter_pushdown = true;
        options.optimizer.enable_topk_aggregation = true;
        options.optimizer.enable_topk_repartition = true;
        options.optimizer.enable_sort_pushdown = true;
        config
    }

    fn context(table: Arc<TestTable>, progressive: bool) -> SessionContext {
        let mut builder = SessionStateBuilder::new()
            .with_default_features()
            .with_config(session_config(4));
        if progressive {
            builder = builder.with_physical_optimizer_rule(Arc::new(ProgressiveTopKRule));
        }
        let ctx = SessionContext::new_with_state(builder.build());
        ctx.register_table("t", table).unwrap();
        ctx
    }

    async fn physical_plan(ctx: &SessionContext, sql: &str) -> String {
        let df = ctx.sql(sql).await.unwrap();
        let plan = df.create_physical_plan().await.unwrap();
        displayable(plan.as_ref()).indent(true).to_string()
    }

    async fn run(ctx: &SessionContext, sql: &str) -> String {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        pretty_format_batches(&batches).unwrap().to_string()
    }

    /// Runs `sql` on stock DataFusion and with the progressive rule; returns
    /// both results, the progressive plan and both tables.
    async fn differential(
        data: &Dataset,
        layout: Layout,
        sql: &str,
    ) -> (String, String, String, Arc<TestTable>, Arc<TestTable>) {
        let stock_table = TestTable::new(data, layout);
        let progressive_table = TestTable::new(data, layout);
        let stock = run(&context(Arc::clone(&stock_table), false), sql).await;
        let ctx = context(Arc::clone(&progressive_table), true);
        let plan = physical_plan(&ctx, sql).await;
        let progressive = run(&ctx, sql).await;
        assert_eq!(
            stock, progressive,
            "progressive TopK differs from DataFusion for {sql} with {layout:?}\nplan:\n{plan}"
        );
        (stock, progressive, plan, stock_table, progressive_table)
    }

    fn ts_literal(offset: i64) -> String {
        format!("to_timestamp_millis({})", BASE + offset)
    }

    const ORDERS: [&str; 6] = [
        "ts DESC NULLS LAST",
        "ts DESC NULLS FIRST",
        "ts ASC NULLS LAST",
        "ts ASC NULLS FIRST",
        "ts DESC",
        "ts ASC",
    ];

    fn queries(order: &str) -> Vec<String> {
        vec![
            format!("SELECT * FROM t ORDER BY {order}, id ASC LIMIT 25"),
            format!(
                "SELECT * FROM t WHERE level = 'error' ORDER BY {order}, id DESC LIMIT 40 OFFSET 5"
            ),
            format!("SELECT id, ts FROM t WHERE level = 'rare' ORDER BY {order}, id LIMIT 50"),
            format!("SELECT * FROM t WHERE level = 'fatal' ORDER BY {order} LIMIT 10"),
            format!("SELECT ts FROM t ORDER BY {order} LIMIT 30"),
            format!("SELECT ts FROM t WHERE val > 10 ORDER BY {order} LIMIT 7"),
            format!(
                "SELECT * FROM t WHERE ts >= {} AND ts < {} ORDER BY {order}, id LIMIT 20",
                ts_literal(-3 * SPAN),
                ts_literal(SPAN / 2)
            ),
            format!(
                "SELECT id AS ident, ts AS t2, level FROM t ORDER BY t2 {}, ident LIMIT 15",
                &order[3..]
            ),
            format!("SELECT * FROM t ORDER BY {order}, val DESC NULLS LAST, id ASC LIMIT 33"),
            format!("SELECT ts, id FROM t ORDER BY {order}, id LIMIT 10 OFFSET 5"),
            format!("SELECT ts, id FROM t ORDER BY {order}, id LIMIT 1000"),
            // Other columns and types: Int64 and Utf8 (read back as Utf8View).
            format!("SELECT * FROM t ORDER BY id {}, ts LIMIT 12", &order[3..]),
            format!(
                "SELECT * FROM t WHERE val < 50 ORDER BY level {}, id DESC LIMIT 9",
                &order[3..]
            ),
            format!(
                "SELECT val, id FROM t ORDER BY val {}, id LIMIT 21",
                &order[3..]
            ),
        ]
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn prints_and_rewrites_real_datafusion_plan() {
        let data = dataset(7, true, &[], 120);
        let sql = "SELECT * FROM t WHERE level = 'error' ORDER BY ts DESC LIMIT 100";
        let stock = physical_plan(
            &context(TestTable::new(&data, Layout::default()), false),
            sql,
        )
        .await;
        let progressive = physical_plan(
            &context(TestTable::new(&data, Layout::default()), true),
            sql,
        )
        .await;
        println!("stock plan:\n{stock}\nprogressive plan:\n{progressive}");
        assert!(stock.contains("SortExec: TopK(fetch=100)"), "{stock}");
        assert!(stock.contains("UnionExec"), "{stock}");
        assert!(
            progressive.starts_with("ProgressiveTopKExec: fetch=100, expr=[ts@0 DESC]"),
            "{progressive}"
        );
        assert!(!progressive.contains("UnionExec"), "{progressive}");
        assert!(!progressive.contains("SortExec"), "{progressive}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn matches_datafusion_for_every_order_query_and_layout() {
        let layouts = [
            Layout::default(),
            Layout {
                per_file_stats: false,
                ..Layout::default()
            },
            Layout {
                staging: false,
                ..Layout::default()
            },
            Layout {
                staging: false,
                per_file_stats: false,
                ..Layout::default()
            },
            Layout {
                exact_ts_filters: true,
                ..Layout::default()
            },
            Layout {
                staging: false,
                per_file_stats: false,
                exact_ts_filters: true,
            },
        ];
        let mut rewritten = 0;
        let mut checked = 0;
        for (seed, null_files) in [(11_u64, &[][..]), (23, &[1, 4][..])] {
            for exact_null_counts in [true, false] {
                let data = dataset(seed, exact_null_counts, null_files, 120);
                for layout in layouts {
                    for order in ORDERS {
                        for sql in queries(order) {
                            let (_, _, plan, _, _) = differential(&data, layout, &sql).await;
                            checked += 1;
                            rewritten += usize::from(plan.contains("ProgressiveTopKExec"));
                        }
                    }
                }
            }
        }
        // The comparison must exercise the progressive operator, not just the
        // stock plan.
        assert!(
            rewritten * 2 > checked,
            "only {rewritten} of {checked} plans rewritten"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn older_files_are_never_opened_when_newer_files_fill_the_limit() {
        let data = dataset(3, true, &[], 0);
        let layout = Layout {
            staging: false,
            ..Layout::default()
        };
        for (order, kept) in [
            ("ts DESC NULLS LAST", "f0.parquet"),
            ("ts DESC NULLS FIRST", "f0.parquet"),
            ("ts ASC NULLS LAST", "f5.parquet"),
            ("ts ASC NULLS FIRST", "f5.parquet"),
        ] {
            let sql = format!("SELECT * FROM t ORDER BY {order}, id LIMIT 50");
            let (_, _, plan, stock, progressive) = differential(&data, layout, &sql).await;
            assert!(plan.contains("bounded_units=7"), "{plan}");
            assert!(stock.total_opens() >= 7, "stock opens every file");
            assert!(progressive.opened(kept) > 0, "{order}");
            // The sparse overlapping file is executed (its range covers the
            // threshold); every other disjoint file is pruned unopened.
            for i in 0..6 {
                let name = format!("f{i}.parquet");
                if name != kept {
                    assert_eq!(progressive.opened(&name), 0, "{order}: {name} was opened");
                }
            }
        }
    }

    fn staging_batch(times: &[Option<i64>], first_id: i64) -> RecordBatch {
        let ts_type = DataType::Timestamp(TimeUnit::Millisecond, None);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(DEFAULT_TIMESTAMP_KEY, ts_type.clone(), true),
            Field::new("event_time", ts_type, true),
            Field::new("payload", DataType::Int64, false),
            Field::new("message", DataType::Utf8, false),
        ]));
        let ids = first_id..first_id + times.len() as i64;
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values(ids.clone())),
                Arc::new(TimestampMillisecondArray::from(times.to_vec())),
                Arc::new(TimestampMillisecondArray::from_iter_values(ids.clone())),
                Arc::new(Int64Array::from_iter_values(ids.clone().map(|id| 3 * id))),
                Arc::new(StringArray::from_iter_values(
                    ids.map(|id| format!("log {id}")),
                )),
            ],
        )
        .unwrap()
    }

    fn staging_captures(
        dir: &TempDir,
        batches: &[RecordBatch],
    ) -> [(&'static str, crate::parseable::StagingCapture); 3] {
        use crate::parseable::staging::writer::{MemWriter, Writer};
        use crate::parseable::{StagingCapture, StagingDiskSource, StagingMemoryBudget};
        use crate::utils::time::TimeRange;

        let mut writer = Writer {
            mem: Some(MemWriter::with_budget(StagingMemoryBudget::new(0))),
            disk: Default::default(),
        };
        let range =
            TimeRange::granularity_range(chrono::Utc::now(), crate::OBJECT_STORE_DATA_GRANULARITY);
        for batch in batches {
            writer
                .push_disk_and_memory(
                    "test.arrows",
                    "k",
                    batch,
                    dir.path().join("test.arrows"),
                    range.clone(),
                )
                .unwrap();
        }
        let indexed = writer.capture(&batches[0].schema()).unwrap();
        let file = &indexed.disk[0];
        let unindexed =
            StagingDiskSource::open_first(&[file.path()], file.start(), file.len()).unwrap();
        [
            (
                "memory",
                StagingCapture {
                    memory: batches.to_vec(),
                    disk: vec![],
                },
            ),
            ("indexed", indexed),
            (
                "unindexed",
                StagingCapture {
                    memory: vec![],
                    disk: vec![unindexed],
                },
            ),
        ]
    }

    #[tokio::test]
    async fn staging_certification_respects_inclusive_and_exclusive_bounds_before_the_epoch() {
        use crate::parseable::StagingCapture;
        use crate::query::stream_schema_provider::staging_execution_plans;
        use datafusion::prelude::{col, lit};

        let ctx = SessionContext::new();
        let batch = staging_batch(&[Some(-2), Some(-1)], 0);
        for (predicate, inside) in [
            (col(DEFAULT_TIMESTAMP_KEY).gt_eq(lit(ts(-2))), true),
            (col(DEFAULT_TIMESTAMP_KEY).gt_eq(lit(ts(-1))), false),
            (col(DEFAULT_TIMESTAMP_KEY).gt(lit(ts(-2))), false),
            (col(DEFAULT_TIMESTAMP_KEY).lt(lit(ts(0))), true),
            (col(DEFAULT_TIMESTAMP_KEY).lt_eq(lit(ts(-2))), false),
            (col(DEFAULT_TIMESTAMP_KEY).eq(lit(ts(-2))), false),
        ] {
            let mut plans = Vec::new();
            staging_execution_plans(
                &batch.schema(),
                &mut plans,
                None,
                std::slice::from_ref(&predicate),
                None,
                &ctx.state(),
                (
                    StagingCapture {
                        memory: vec![batch.clone()],
                        disk: vec![],
                    },
                    vec![],
                ),
                64,
                None,
            )
            .await
            .unwrap();
            assert_eq!(!plans[0].is::<FilterExec>(), inside, "{predicate}");
        }
    }

    #[tokio::test]
    async fn staging_topk_matches_vanilla_for_time_bounds_nulls_and_ties() {
        use crate::query::stream_schema_provider::staging_execution_plans;
        use datafusion::datasource::MemTable;
        use datafusion::prelude::{col, lit};

        let dir = TempDir::new().unwrap();
        // The first and last timestamp in a batch can agree despite a backdated
        // or NULL row between them. Each source uses the same projected schema.
        let mut files = Vec::new();
        let mut persisted = Vec::new();
        for i in 0..6 {
            let time = 10 + i;
            let batch = staging_batch(&[Some(time)], i);
            let path = dir.path().join(format!("{i}.parquet"));
            let mut writer =
                ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None)
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let mut stats = Statistics::new_unknown(&batch.schema());
            stats.column_statistics[1] = ColumnStatistics {
                min_value: Precision::Exact(ts(time)),
                max_value: Precision::Exact(ts(time)),
                null_count: Precision::Exact(0),
                ..ColumnStatistics::new_unknown()
            };
            files.push(
                PartitionedFile::new(path.to_str().unwrap(), path.metadata().unwrap().len())
                    .with_statistics(Arc::new(stats)),
            );
            persisted.push(batch);
        }

        for (middle, custom, residual, expect_time_filter) in [
            (Some(12), false, false, false), // strictly interior
            (Some(10), false, false, false), // inclusive start
            (Some(9), false, false, true),   // crosses start
            (Some(20), false, false, true),  // exclusive end
            (None, false, false, true),      // no non-NULL certificate
            (Some(12), true, true, true),    // custom partition
            (Some(12), false, true, false),  // independent residual
        ] {
            let ctx = SessionContext::new_with_config(session_config(1));
            let batch = staging_batch(&[Some(18), middle, Some(18), Some(15), Some(18)], 100);
            let staged = vec![batch.slice(0, 3), batch.slice(3, 1), batch.slice(4, 1)];
            let schema = batch.schema();
            let raw = persisted.iter().chain(&staged).cloned().collect();
            ctx.register_table(
                "raw",
                Arc::new(MemTable::try_new(schema.clone(), vec![raw]).unwrap()),
            )
            .unwrap();
            let mut filters = vec![
                col(DEFAULT_TIMESTAMP_KEY).gt_eq(lit(ts(10))),
                col(DEFAULT_TIMESTAMP_KEY).lt(lit(ts(20))),
            ];
            let mut predicate =
                "p_timestamp >= to_timestamp_millis(10) AND p_timestamp < to_timestamp_millis(20)"
                    .to_owned();
            if residual {
                filters.push(col("event_time").lt(lit(ts(104))));
                predicate.push_str(" AND event_time < to_timestamp_millis(104)");
            }
            let ipc_dir = TempDir::new().unwrap();
            for (source, capture) in staging_captures(&ipc_dir, &staged) {
                let mut sources = Vec::new();
                let projection = vec![3, 1, 0, 4]; // residual event_time is filter-only
                staging_execution_plans(
                    &schema,
                    &mut sources,
                    Some(&projection),
                    &filters,
                    None,
                    &ctx.state(),
                    (capture, files.clone()),
                    64,
                    custom.then_some("event_time"),
                )
                .await
                .unwrap();
                let order = LexOrdering::new([
                    PhysicalSortExpr::new_default(Arc::new(Column::new(DEFAULT_TIMESTAMP_KEY, 1)))
                        .desc(),
                    PhysicalSortExpr::new_default(Arc::new(Column::new("id", 2))).desc(),
                ])
                .unwrap();
                let union = UnionExec::try_new(sources).unwrap();
                for fetch in [2, 4, 8] {
                    let sort: Arc<dyn ExecutionPlan> = Arc::new(
                        SortExec::new(order.clone(), Arc::clone(&union)).with_fetch(Some(fetch)),
                    );
                    let plan = rewrite_topk(&sort, 1).unwrap().expect("mixed TopK");
                    let exec = plan.downcast_ref::<ProgressiveTopKExec>().unwrap();
                    let staging_units: Vec<_> = exec
                        .units
                        .iter()
                        .filter(|unit| is_staging_input(&unit.plan))
                        .collect();
                    let n_units = staging_units.len();
                    assert_eq!(n_units, if source == "indexed" { 2 } else { 1 });
                    let mut time_filters = 0;
                    for unit in staging_units {
                        let (prepared, _) = prepare_unit(&unit.plan, None, None).unwrap();
                        let mut predicates = Vec::new();
                        prepared
                            .apply(|node| {
                                if let Some(filter) = node.downcast_ref::<FilterExec>() {
                                    assert_eq!(filter.batch_size(), 1);
                                    predicates.push(filter.predicate().to_string());
                                }
                                Ok(TreeNodeRecursion::Continue)
                            })
                            .unwrap();
                        let predicates = predicates.join(" AND ");
                        time_filters += usize::from(predicates.contains(DEFAULT_TIMESTAMP_KEY));
                        assert_eq!(predicates.contains("event_time"), residual);
                        if source == "memory" && expect_time_filter && !residual && fetch == 2 {
                            let filtered = collect(prepared, ctx.task_ctx()).await.unwrap();
                            assert_eq!(filtered.len(), 3, "surviving input batches pass through");
                            assert!(
                                filtered[1].column(0).to_data().buffers()[0]
                                    .ptr_eq(&staged[1].column(3).to_data().buffers()[0])
                            );
                        }
                    }
                    let expected_filters = if source == "unindexed" || custom {
                        n_units
                    } else {
                        usize::from(expect_time_filter)
                    };
                    assert_eq!(
                        time_filters, expected_filters,
                        "{source} {middle:?} custom={custom}"
                    );
                    let sql = format!(
                        "SELECT payload, p_timestamp, id, message FROM raw WHERE {predicate} ORDER BY p_timestamp DESC, id DESC LIMIT {fetch}"
                    );
                    let expected = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
                    let actual = collect(Arc::clone(&plan), ctx.task_ctx()).await.unwrap();
                    assert_eq!(
                        pretty_format_batches(&actual).unwrap().to_string(),
                        pretty_format_batches(&expected).unwrap().to_string(),
                        "{sql}"
                    );
                    if fetch == 2 {
                        assert_eq!(
                            exec.metrics()
                                .unwrap()
                                .sum_by_name("units_pruned")
                                .unwrap()
                                .as_usize(),
                            6
                        );
                    }
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn staging_satisfying_the_limit_skips_table_level_parquet_sources() {
        // Parseable today: no per-file statistics, one bounded source per scan.
        let data = dataset(5, false, &[], 400);
        let layout = Layout {
            per_file_stats: false,
            ..Layout::default()
        };
        let sql = "SELECT * FROM t ORDER BY ts DESC NULLS LAST, id LIMIT 100";
        let (_, _, plan, stock, progressive) = differential(&data, layout, sql).await;
        assert!(plan.contains("units=3, bounded_units=2"), "{plan}");
        assert!(stock.total_opens() > 0);
        assert_eq!(progressive.total_opens(), 0, "{:?}", progressive.opens);

        // Default `DESC` is `NULLS FIRST`: the unknown null count blocks
        // pruning unless a filter rejects NULL timestamps.
        let sql = "SELECT * FROM t ORDER BY ts DESC, id LIMIT 100";
        let (_, _, _, _, progressive) = differential(&data, layout, sql).await;
        assert!(progressive.total_opens() > 0, "NULLS FIRST must not prune");
        let sql = format!(
            "SELECT * FROM t WHERE ts > {} ORDER BY ts DESC, id LIMIT 100",
            ts_literal(-100 * SPAN)
        );
        let (_, _, _, _, progressive) = differential(&data, layout, &sql).await;
        assert_eq!(
            progressive.total_opens(),
            0,
            "a NULL-rejecting filter certifies no NULLs"
        );
        let exact = Layout {
            exact_ts_filters: true,
            ..layout
        };
        let (_, _, plan, _, progressive) = differential(&data, exact, &sql).await;
        // The time filter is enforced inside the Parquet scans only.
        assert_eq!(plan.matches("FilterExec").count(), 1, "{plan}");
        assert_eq!(progressive.total_opens(), 0, "{plan}");

        // Too few staging rows: the newest Parquet source must be read.
        let sql = "SELECT * FROM t WHERE level = 'warn' ORDER BY ts DESC NULLS LAST, id LIMIT 100";
        let (_, _, _, _, progressive) = differential(&data, layout, sql).await;
        assert!(progressive.total_opens() > 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nulls_first_never_prunes_a_source_that_may_hold_nulls() {
        // f4 (old) holds NULL timestamps; its null count is exact.
        let data = dataset(9, true, &[4], 0);
        let layout = Layout {
            staging: false,
            ..Layout::default()
        };
        for order in ["ts DESC NULLS FIRST", "ts ASC NULLS FIRST"] {
            let sql = format!("SELECT * FROM t ORDER BY {order}, id LIMIT 20");
            let (result, _, _, _, progressive) = differential(&data, layout, &sql).await;
            assert!(
                result
                    .lines()
                    .nth(3)
                    .unwrap()
                    .starts_with("|                         |"),
                "{result}"
            );
            // DataFusion may open a file more than once (metadata, then data);
            // only whether it was opened at all matters here.
            assert!(progressive.opened("f4.parquet") > 0, "{order}");
            // NULL-free files outside the threshold are still pruned.
            assert_eq!(progressive.opened("f2.parquet"), 0, "{order}");
        }
        // Unknown null counts: nothing can be pruned under NULLS FIRST.
        let data = dataset(9, false, &[4], 0);
        let sql = "SELECT * FROM t ORDER BY ts DESC NULLS FIRST, id LIMIT 20";
        let (_, _, _, _, progressive) = differential(&data, layout, sql).await;
        for i in 0..6 {
            assert!(progressive.opened(&format!("f{i}.parquet")) > 0);
        }
        // NULLS LAST ignores NULLs, so the same files prune.
        let sql = "SELECT * FROM t ORDER BY ts DESC NULLS LAST, id LIMIT 20";
        let (_, _, _, _, progressive) = differential(&data, layout, sql).await;
        assert_eq!(progressive.opened("f4.parquet"), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn ties_at_the_threshold_keep_sources_with_equal_bounds() {
        let dir = TempDir::new().unwrap();
        let tie = BASE;
        let make = |ids: std::ops::Range<i64>, ts: &dyn Fn(i64) -> i64| {
            ids.map(|id| Row {
                ts: Some(ts(id)),
                id,
                level: Some("error"),
                val: Some(id % 3),
            })
            .collect::<Vec<_>>()
        };
        // `a` alone fills every limit with tied rows. `b` reaches the same
        // value (equal bound: never prunable), `c` is strictly older.
        let a = write_file(&dir, "a.parquet", &make(0..50, &|_| tie), true);
        let b = write_file(
            &dir,
            "b.parquet",
            &make(100..160, &|id| if id % 2 == 0 { tie } else { tie - id }),
            true,
        );
        let c = write_file(
            &dir,
            "c.parquet",
            &make(200..260, &|id| tie - 10_000 - id),
            true,
        );
        let data = Dataset {
            _dir: dir,
            staging: Vec::new(),
            segments: vec![vec![a, b, c]],
        };
        let layout = Layout {
            staging: false,
            ..Layout::default()
        };
        for (sql, from_b) in [
            ("SELECT * FROM t ORDER BY ts DESC, id ASC LIMIT 40", false),
            // Higher ids win the tie, so `b`'s tied rows must be returned.
            ("SELECT * FROM t ORDER BY ts DESC, id DESC LIMIT 40", true),
            (
                "SELECT * FROM t ORDER BY ts DESC NULLS LAST, val DESC, id DESC LIMIT 45",
                true,
            ),
            ("SELECT ts FROM t ORDER BY ts DESC LIMIT 30", false),
        ] {
            let (result, _, _, _, progressive) = differential(&data, layout, sql).await;
            assert!(
                progressive.opened("b.parquet") > 0,
                "{sql}: equal bound must run"
            );
            assert_eq!(progressive.opened("c.parquet"), 0, "{sql}");
            assert_eq!(result.contains("| 158 "), from_b, "{sql}\n{result}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sparse_queries_run_every_unit() {
        let data = dataset(13, true, &[], 60);
        for sql in [
            "SELECT * FROM t WHERE level = 'fatal' ORDER BY ts DESC LIMIT 10",
            "SELECT * FROM t WHERE level = 'rare' ORDER BY ts ASC NULLS LAST, id LIMIT 500",
        ] {
            let (_, _, _, stock, progressive) = differential(&data, Layout::default(), sql).await;
            assert_eq!(progressive.total_opens(), stock.total_opens(), "{sql}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn offset_explain_and_metrics() {
        let data = dataset(17, true, &[], 120);
        let ctx = context(TestTable::new(&data, Layout::default()), true);
        let sql = "SELECT id, ts FROM t WHERE level = 'info' ORDER BY ts DESC NULLS LAST LIMIT 10 OFFSET 5";
        let explain = run(&ctx, &format!("EXPLAIN {sql}")).await;
        assert!(
            explain.contains("GlobalLimitExec: skip=5, fetch=10"),
            "{explain}"
        );
        assert!(
            explain.contains("ProgressiveTopKExec: fetch=15, expr=[ts@1 DESC NULLS LAST]"),
            "{explain}"
        );
        let tree = run(&ctx, &format!("EXPLAIN FORMAT TREE {sql}")).await;
        assert!(tree.contains("ProgressiveTopKExec"), "{tree}");
        let analyze = run(&ctx, &format!("EXPLAIN ANALYZE {sql}")).await;
        assert!(analyze.contains("units_pruned="), "{analyze}");
        differential(&data, Layout::default(), sql).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn unsupported_shapes_keep_the_stock_plan() {
        let data = dataset(19, true, &[], 50);
        let ctx = context(TestTable::new(&data, Layout::default()), true);
        for sql in [
            "SELECT * FROM t ORDER BY ts DESC, id",
            "SELECT * FROM t ORDER BY ts DESC, id LIMIT 1001",
            "SELECT * FROM t ORDER BY val + 1 DESC, id LIMIT 10",
            "SELECT * FROM t ORDER BY CAST(val AS DOUBLE) DESC, id LIMIT 10",
        ] {
            let plan = physical_plan(&ctx, sql).await;
            assert!(!plan.contains("ProgressiveTopKExec"), "{sql}\n{plan}");
            differential(&data, Layout::default(), sql).await;
        }
        // When there is no unbounded live source and every Parquet file shares
        // the exact same sort bound (e.g. `level` has min='debug', max='warn'
        // in every file), pruning is impossible so the stock parallel SortExec
        // must be kept.
        let closed_layout = Layout {
            staging: false,
            ..Layout::default()
        };
        let closed_ctx = context(TestTable::new(&data, closed_layout), true);
        for sql in [
            "SELECT * FROM t ORDER BY level ASC, id LIMIT 10",
            "SELECT * FROM t ORDER BY level DESC, id LIMIT 10",
        ] {
            let plan = physical_plan(&closed_ctx, sql).await;
            assert!(!plan.contains("ProgressiveTopKExec"), "{sql}\n{plan}");
            differential(&data, closed_layout, sql).await;
        }
        // Under `NULLS FIRST` (including `DESC` default), when every bounded
        // unit may hold NULLs, no unit can be pruned even with an unbounded
        // staging source, so the stock parallel SortExec must be kept.
        for sql in [
            "SELECT * FROM t ORDER BY level DESC, id LIMIT 10",
            "SELECT * FROM t ORDER BY val ASC NULLS FIRST, id LIMIT 10",
        ] {
            let plan = physical_plan(&ctx, sql).await;
            assert!(!plan.contains("ProgressiveTopKExec"), "{sql}\n{plan}");
            differential(&data, Layout::default(), sql).await;
        }
        // Any plain column of a supported type with exact statistics and a
        // potentially prunable unit is eligible.
        for sql in [
            "SELECT * FROM t ORDER BY ts DESC NULLS LAST, id LIMIT 1000",
            "SELECT * FROM t ORDER BY id ASC LIMIT 10",
            "SELECT * FROM t ORDER BY level DESC NULLS LAST, id LIMIT 10",
            "SELECT * FROM t WHERE val IS NOT NULL ORDER BY val ASC NULLS FIRST, id LIMIT 10",
        ] {
            let plan = physical_plan(&ctx, sql).await;
            assert!(plan.contains("ProgressiveTopKExec"), "{sql}\n{plan}");
            differential(&data, Layout::default(), sql).await;
        }
        // The smallest ids live in staging, so ordering by id prunes every file.
        let sql = "SELECT * FROM t ORDER BY id ASC LIMIT 10";
        let (_, _, _, _, progressive) = differential(&data, Layout::default(), sql).await;
        assert_eq!(progressive.total_opens(), 0);
    }

    #[test]
    fn prune_decisions_follow_direction_and_null_order() {
        let ts = |v| ScalarValue::TimestampMillisecond(Some(v), None);
        let key = |descending, nulls_first| PrimaryKey {
            index: 0,
            descending,
            nulls_first,
        };
        let bound = |v, no_nulls| UnitBound {
            value: ts(v),
            no_nulls,
        };
        // DESC: prune only strictly below the threshold.
        assert!(prunable(&bound(9, false), &ts(10), key(true, false)));
        assert!(!prunable(&bound(10, false), &ts(10), key(true, false)));
        assert!(!prunable(&bound(11, false), &ts(10), key(true, false)));
        // ASC: prune only strictly above.
        assert!(prunable(&bound(11, false), &ts(10), key(false, false)));
        assert!(!prunable(&bound(10, false), &ts(10), key(false, false)));
        // NULLS FIRST needs proof that the unit has no NULL keys.
        assert!(!prunable(&bound(9, false), &ts(10), key(true, true)));
        assert!(prunable(&bound(9, true), &ts(10), key(true, true)));
        // A NULL threshold: under NULLS FIRST only NULL-free units prune,
        // under NULLS LAST nothing prunes.
        let null = ScalarValue::TimestampMillisecond(None, None);
        assert!(prunable(&bound(100, true), &null, key(true, true)));
        assert!(!prunable(&bound(100, false), &null, key(true, true)));
        assert!(!prunable(&bound(1, true), &null, key(true, false)));
        assert!(!prunable(&bound(1, true), &null, key(false, false)));
        // Incomparable types never prune.
        let other = UnitBound {
            value: ScalarValue::Int64(Some(1)),
            no_nulls: true,
        };
        assert!(!prunable(&other, &ts(10), key(true, false)));
        // Strings compare across Utf8 representations.
        let s = UnitBound {
            value: ScalarValue::Utf8(Some("abc".into())),
            no_nulls: true,
        };
        assert!(prunable(
            &s,
            &ScalarValue::Utf8View(Some("abd".into())),
            key(true, false)
        ));
    }

    #[test]
    fn merge_keeps_the_best_fetch_rows() {
        let expr = LexOrdering::new([PhysicalSortExpr::new(
            Arc::new(Column::new("ts", 0)),
            SortOptions {
                descending: true,
                nulls_first: true,
            },
        )])
        .unwrap();
        let mut rng = Rng(1);
        let mut id = 0;
        let mut held = None;
        let mut all = Vec::new();
        for _ in 0..10 {
            let rows = rows(&mut rng, &mut id, 50, 0, 1_000, Some(13));
            all.extend(rows.clone());
            held = Some(merge_topk(&schema(), &expr, 17, held, batch(&rows)).unwrap());
            assert!(held.as_ref().unwrap().num_rows() <= 17);
        }
        let mut expected = all.iter().map(|r| r.ts).collect::<Vec<_>>();
        expected.sort_by(|a, b| match (a, b) {
            (None, None) => Ordering::Equal,
            (None, _) => Ordering::Less,
            (_, None) => Ordering::Greater,
            (Some(a), Some(b)) => b.cmp(a),
        });
        expected.truncate(17);
        let held = held.unwrap();
        let got = held
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>();
        assert_eq!(got, expected);
    }

    /// A slow source: never produces a batch, or produces `release`'s batch
    /// after its delay. Records starts and stream drops.
    #[derive(Debug)]
    struct PendingExec {
        cache: Arc<PlanProperties>,
        started: Arc<AtomicUsize>,
        dropped: Arc<AtomicUsize>,
        release: Option<(Duration, RecordBatch)>,
    }

    struct PendingStream {
        dropped: Arc<AtomicUsize>,
        release: Option<(Pin<Box<tokio::time::Sleep>>, Option<RecordBatch>)>,
    }

    impl futures::Stream for PendingStream {
        type Item = Result<RecordBatch>;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            match &mut self.release {
                None => Poll::Pending,
                Some((sleep, batch)) => {
                    std::task::ready!(sleep.as_mut().poll(cx));
                    Poll::Ready(batch.take().map(Ok))
                }
            }
        }
    }

    impl RecordBatchStream for PendingStream {
        fn schema(&self) -> SchemaRef {
            schema()
        }
    }

    impl Drop for PendingStream {
        fn drop(&mut self) {
            self.dropped.fetch_add(1, AtomicOrdering::SeqCst);
        }
    }

    impl DisplayAs for PendingExec {
        fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "PendingExec")
        }
    }

    impl ExecutionPlan for PendingExec {
        fn name(&self) -> &str {
            "PendingExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.cache
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            _: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(&self, _: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
            self.started.fetch_add(1, AtomicOrdering::SeqCst);
            Ok(Box::pin(PendingStream {
                dropped: Arc::clone(&self.dropped),
                release: self.release.as_ref().map(|(delay, batch)| {
                    (Box::pin(tokio::time::sleep(*delay)), Some(batch.clone()))
                }),
            }))
        }
    }

    fn pending_exec(
        started: &Arc<AtomicUsize>,
        dropped: &Arc<AtomicUsize>,
        release: Option<(Duration, RecordBatch)>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(PendingExec {
            cache: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            started: Arc::clone(started),
            dropped: Arc::clone(dropped),
            release,
        })
    }

    fn ts_order(descending: bool, nulls_first: bool) -> LexOrdering {
        LexOrdering::new([PhysicalSortExpr::new(
            Arc::new(Column::new("ts", 0)),
            SortOptions {
                descending,
                nulls_first,
            },
        )])
        .unwrap()
    }

    /// The stock `SortPreservingMergeExec -> SortExec -> UnionExec` TopK.
    fn stock_topk(
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        expr: LexOrdering,
        fetch: usize,
    ) -> Arc<dyn ExecutionPlan> {
        let union = UnionExec::try_new(inputs).unwrap();
        let sort = Arc::new(
            SortExec::new(expr.clone(), union)
                .with_fetch(Some(fetch))
                .with_preserve_partitioning(true),
        );
        Arc::new(SortPreservingMergeExec::new(expr, sort).with_fetch(Some(fetch)))
    }

    async fn wait_for(counter: &AtomicUsize, expected: usize) {
        for _ in 0..200 {
            if counter.load(AtomicOrdering::SeqCst) == expected {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(counter.load(AtomicOrdering::SeqCst), expected);
    }

    async fn parquet_scan(table: &Arc<TestTable>) -> Arc<dyn ExecutionPlan> {
        let ctx = context(Arc::clone(table), false);
        table.scan(&ctx.state(), None, &[], None).await.unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn bounded_units_overlap_a_slow_unbounded_unit_and_drop_cancels() {
        let data = dataset(29, true, &[], 0);
        let layout = Layout {
            staging: false,
            ..Layout::default()
        };
        let table = TestTable::new(&data, layout);
        let ctx = context(Arc::clone(&table), false);
        let parquet = parquet_scan(&table).await;
        let started = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicUsize::new(0));
        let pending = pending_exec(&started, &dropped, None);
        let merge = stock_topk(vec![pending, parquet], ts_order(true, false), 5);
        let plan = ProgressiveTopKRule
            .optimize(merge, ctx.state().config_options())
            .unwrap();
        assert!(plan.is::<ProgressiveTopKExec>());
        let mut stream = plan.execute(0, ctx.task_ctx()).unwrap();
        let next = tokio::time::timeout(OVERLAP_DELAY * 6, stream.next()).await;
        assert!(next.is_err(), "the pending unbounded unit blocks the TopK");
        assert_eq!(started.load(AtomicOrdering::SeqCst), 1);
        // Bounded units used the spare budget while the unbounded unit ran,
        // best bound first; the threshold they set pruned every older
        // disjoint file unopened.
        assert!(table.total_opens() > 0, "bounded units did not overlap");
        for i in 1..6 {
            let name = format!("f{i}.parquet");
            assert_eq!(table.opened(&name), 0, "{name} was opened");
        }
        drop(stream);
        wait_for(&dropped, 1).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pruning_while_an_unbounded_unit_runs_matches_datafusion() {
        let data = dataset(37, true, &[], 0);
        let layout = Layout {
            staging: false,
            ..Layout::default()
        };
        // The slow unit returns the newest row and NULL keys, which win under
        // NULLS FIRST, after the bounded units have set a threshold.
        let late = [
            Row {
                ts: None,
                id: 100_000,
                level: Some("error"),
                val: None,
            },
            Row {
                ts: Some(BASE + 5),
                id: 100_001,
                level: Some("info"),
                val: Some(1),
            },
            Row {
                ts: None,
                id: 100_002,
                level: None,
                val: Some(2),
            },
        ];
        for (descending, nulls_first) in [(true, true), (true, false), (false, true)] {
            // `id` breaks ties between the late NULL keys.
            let expr = LexOrdering::new(ts_order(descending, nulls_first).iter().cloned().chain([
                PhysicalSortExpr::new(Arc::new(Column::new("id", 1)), SortOptions::default()),
            ]))
            .unwrap();
            let release = || Some((OVERLAP_DELAY * 4, batch(&late)));
            let unused = Arc::new(AtomicUsize::new(0));
            let stock_table = TestTable::new(&data, layout);
            let stock = stock_topk(
                vec![
                    pending_exec(&unused, &unused, release()),
                    parquet_scan(&stock_table).await,
                ],
                expr.clone(),
                6,
            );
            let progressive_table = TestTable::new(&data, layout);
            let ctx = context(Arc::clone(&progressive_table), false);
            let plan = ProgressiveTopKRule
                .optimize(
                    stock_topk(
                        vec![
                            pending_exec(&unused, &unused, release()),
                            parquet_scan(&progressive_table).await,
                        ],
                        expr,
                        6,
                    ),
                    ctx.state().config_options(),
                )
                .unwrap();
            assert!(plan.is::<ProgressiveTopKExec>());
            let format =
                |batches: Vec<RecordBatch>| pretty_format_batches(&batches).unwrap().to_string();
            let expected = format(collect(stock, ctx.task_ctx()).await.unwrap());
            let got = format(collect(plan, ctx.task_ctx()).await.unwrap());
            assert_eq!(
                expected, got,
                "descending={descending} nulls_first={nulls_first}"
            );
            if descending {
                for i in 1..6 {
                    let name = format!("f{i}.parquet");
                    assert_eq!(progressive_table.opened(&name), 0, "{name} was opened");
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn unbounded_units_share_the_partition_budget() {
        let data = dataset(41, true, &[], 0);
        let table = TestTable::new(
            &data,
            Layout {
                staging: false,
                ..Layout::default()
            },
        );
        let ctx = context(Arc::clone(&table), false);
        let started = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicUsize::new(0));
        let mut sources = (0..6)
            .map(|_| pending_exec(&started, &dropped, None))
            .collect::<Vec<_>>();
        sources.extend(
            distribute_over_union(&parquet_scan(&table).await)
                .unwrap()
                .unwrap(),
        );
        let exec =
            ProgressiveTopKExec::try_new(ts_order(true, false), 5, schema(), sources, None, 4)
                .unwrap();
        assert_eq!(exec.units.len(), 6 + 7);
        assert_eq!(exec.bounded_units(), 7);
        let mut stream = exec.execute(0, ctx.task_ctx()).unwrap();
        let next = tokio::time::timeout(OVERLAP_DELAY * 4, stream.next()).await;
        assert!(next.is_err());
        assert_eq!(
            started.load(AtomicOrdering::SeqCst),
            4,
            "unbounded units must stay within `target_partitions`"
        );
        assert_eq!(
            table.total_opens(),
            0,
            "no budget is left for bounded units"
        );
        drop(stream);
        wait_for(&dropped, 4).await;
    }

    #[test]
    fn held_rows_are_reserved_in_the_memory_pool() {
        let mut rng = Rng(3);
        let mut id = 0;
        let rows = rows(&mut rng, &mut id, 300, 0, 10_000, None);
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 << 20));
        let mut held = HeldRows::new(
            "ProgressiveTopKExec",
            schema(),
            ts_order(true, false),
            50,
            &pool,
        );
        for chunk in rows.chunks(100) {
            held.push(batch(chunk)).unwrap();
            assert_eq!(
                pool.reserved(),
                held.rows().unwrap().get_array_memory_size()
            );
        }
        assert_eq!(held.rows().unwrap().num_rows(), 50);
        drop(held);
        assert_eq!(pool.reserved(), 0);

        let tiny: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024));
        let mut held = HeldRows::new(
            "ProgressiveTopKExec",
            schema(),
            ts_order(true, false),
            50,
            &tiny,
        );
        let error = held.push(batch(&rows)).unwrap_err();
        assert!(error.to_string().contains("ProgressiveTopKExec"), "{error}");
        assert!(held.rows().is_none());
        assert_eq!(tiny.reserved(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn queries_run_within_the_session_memory_pool() {
        let data = dataset(43, true, &[], 120);
        let sql = "SELECT * FROM t ORDER BY ts DESC NULLS LAST, id LIMIT 200";
        let expected = run(
            &context(TestTable::new(&data, Layout::default()), false),
            sql,
        )
        .await;
        let with_pool = |pool: Arc<dyn MemoryPool>| {
            let runtime = RuntimeEnvBuilder::new()
                .with_memory_pool(pool)
                .build_arc()
                .unwrap();
            let state = SessionStateBuilder::new()
                .with_default_features()
                .with_config(session_config(4))
                .with_runtime_env(runtime)
                .with_physical_optimizer_rule(Arc::new(ProgressiveTopKRule))
                .build();
            let ctx = SessionContext::new_with_state(state);
            ctx.register_table("t", TestTable::new(&data, Layout::default()))
                .unwrap();
            ctx
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(256 << 20));
        let ctx = with_pool(Arc::clone(&pool));
        assert!(
            physical_plan(&ctx, sql)
                .await
                .contains("ProgressiveTopKExec")
        );
        assert_eq!(run(&ctx, sql).await, expected);
        assert_eq!(pool.reserved(), 0, "every reservation is released");

        let ctx = with_pool(Arc::new(GreedyMemoryPool::new(2048)));
        let result = ctx.sql(sql).await.unwrap().collect().await;
        let error = result.expect_err("a tiny pool must fail the TopK");
        assert!(error.to_string().contains("Resources exhausted"), "{error}");
    }

    fn ts(value: i64) -> ScalarValue {
        ScalarValue::TimestampMillisecond(Some(value), None)
    }

    fn ts_stats(min: i64, max: i64, nulls: usize) -> Statistics {
        let mut stats = Statistics::new_unknown(&schema());
        let column = &mut stats.column_statistics[0];
        column.min_value = Precision::Exact(ts(min));
        column.max_value = Precision::Exact(ts(max));
        column.null_count = Precision::Exact(nulls);
        stats
    }

    fn fake_file(i: usize, stats: Option<Statistics>) -> PartitionedFile {
        let file = PartitionedFile::new(format!("/fake/f{i}.parquet"), 1_000 + i as u64);
        match stats {
            Some(stats) => file.with_statistics(Arc::new(stats)),
            None => file,
        }
    }

    /// A Parquet scan that is planned but never executed.
    fn fake_scan(
        groups: Vec<Vec<PartitionedFile>>,
        limit: Option<usize>,
    ) -> Arc<dyn ExecutionPlan> {
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema())),
        )
        .with_file_groups(groups.into_iter().map(FileGroup::new).collect())
        .with_limit(limit)
        .build();
        DataSourceExec::from_data_source(config)
    }

    fn round_robin(files: Vec<PartitionedFile>, groups: usize) -> Vec<Vec<PartitionedFile>> {
        let mut out = vec![Vec::new(); groups];
        for (i, file) in files.into_iter().enumerate() {
            out[i % groups].push(file);
        }
        out
    }

    fn scan_config(plan: &Arc<dyn ExecutionPlan>) -> &FileScanConfig {
        plan.downcast_ref::<DataSourceExec>()
            .unwrap()
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .unwrap()
    }

    const DESC_NULLS_LAST: PrimaryKey = PrimaryKey {
        index: 0,
        descending: true,
        nulls_first: false,
    };

    #[test]
    fn a_limited_scan_is_never_split_per_file() {
        let files = (0..3)
            .map(|i| fake_file(i, Some(ts_stats(i as i64 * 10, i as i64 * 10 + 9, 0))))
            .collect::<Vec<_>>();
        let limited = fake_scan(vec![files.clone()], Some(5));
        let units = analyze_source(&limited, DESC_NULLS_LAST, 4).unwrap();
        assert_eq!(units.len(), 1, "a per-file split would multiply the limit");
        assert!(Arc::ptr_eq(&units[0].plan, &limited));
        assert_eq!(scan_config(&units[0].plan).limit, Some(5));
        let unlimited = fake_scan(vec![files], None);
        assert_eq!(
            analyze_source(&unlimited, DESC_NULLS_LAST, 4)
                .unwrap()
                .len(),
            3
        );
    }

    #[test]
    fn uncertified_files_keep_the_scan_partition_count() {
        let files = (0..2000)
            .map(|i| fake_file(i, (i % 200 == 0).then(|| ts_stats(i as i64, i as i64, 0))))
            .collect::<Vec<_>>();
        let scan = fake_scan(round_robin(files, 4), None);
        for target in [1, 2, 4, 16] {
            let units = analyze_source(&scan, DESC_NULLS_LAST, target).unwrap();
            assert_eq!(units.len(), 11);
            let uncertified = units
                .iter()
                .filter(|unit| unit.bound.is_none())
                .collect::<Vec<_>>();
            assert_eq!(uncertified.len(), 1);
            let plan = &uncertified[0].plan;
            assert_eq!(
                plan.output_partitioning().partition_count(),
                target.min(4),
                "target_partitions={target}"
            );
            let groups = &scan_config(plan).file_groups;
            assert_eq!(groups.iter().map(|g| g.len()).sum::<usize>(), 1990);
            let bytes = groups
                .iter()
                .map(|g| g.iter().map(piece_size).sum::<u64>())
                .collect::<Vec<_>>();
            let spread = bytes.iter().max().unwrap() - bytes.iter().min().unwrap();
            assert!(spread <= 3_000, "unbalanced groups: {bytes:?}");
            for unit in units.iter().filter(|unit| unit.bound.is_some()) {
                assert_eq!(unit.plan.output_partitioning().partition_count(), 1);
            }
        }
    }

    #[test]
    fn planning_thousands_of_certified_files_is_linear() {
        let plan_files = |count: usize| {
            let files = (0..count)
                .map(|i| fake_file(i, Some(ts_stats(i as i64 * 10, i as i64 * 10 + 9, 0))))
                .collect::<Vec<_>>();
            let scan = fake_scan(round_robin(files, 4), None);
            let started = std::time::Instant::now();
            let units = analyze_source(&scan, DESC_NULLS_LAST, 4).unwrap();
            let elapsed = started.elapsed();
            assert_eq!(units.len(), count);
            for unit in &units {
                let groups = &scan_config(&unit.plan).file_groups;
                assert_eq!(groups.len(), 1);
                assert_eq!(groups[0].len(), 1);
            }
            elapsed
        };
        let small = (0..3).map(|_| plan_files(500)).min().unwrap();
        let large = (0..3).map(|_| plan_files(2000)).min().unwrap();
        println!("500 files: {small:?}, 2000 files: {large:?}");
        // 4x the files: ~4x the time when linear, ~16x when quadratic.
        assert!(
            large < small * 10 + Duration::from_millis(50),
            "planning is not linear: 500 files {small:?}, 2000 files {large:?}"
        );
        assert!(large < Duration::from_secs(2), "{large:?}");

        let files = (0..2000)
            .map(|i| fake_file(i, Some(ts_stats(i as i64 * 10, i as i64 * 10 + 9, 0))))
            .collect::<Vec<_>>();
        let exec = ProgressiveTopKExec::try_new(
            ts_order(true, false),
            10,
            schema(),
            vec![fake_scan(round_robin(files, 4), None)],
            None,
            4,
        )
        .unwrap();
        assert_eq!(exec.bounded_units(), 2000);
    }

    #[test]
    fn every_piece_of_a_file_must_certify_no_nulls() {
        let key = PrimaryKey {
            index: 0,
            descending: true,
            nulls_first: true,
        };
        let piece = |start, end, nulls| {
            PartitionedFile::new("/fake/split.parquet", 1_000)
                .with_range(start, end)
                .with_statistics(Arc::new(ts_stats(0, 99, nulls)))
        };
        for (first, second, no_nulls) in [(0, 0, true), (0, 3, false), (3, 0, false)] {
            let other = fake_file(1, Some(ts_stats(100, 199, 0)));
            let scan = fake_scan(
                vec![
                    vec![piece(0, 500, first), other],
                    vec![piece(500, 1_000, second)],
                ],
                None,
            );
            let units = analyze_source(&scan, key, 4).unwrap();
            assert_eq!(units.len(), 2);
            let split = units
                .iter()
                .find(|unit| unit.bound.as_ref().unwrap().value == ts(99))
                .unwrap();
            assert_eq!(split.plan.output_partitioning().partition_count(), 2);
            let bound = split.bound.as_ref().unwrap();
            assert_eq!(
                bound.no_nulls, no_nulls,
                "pieces with {first}/{second} NULLs"
            );
            // `ts DESC NULLS FIRST` with a threshold above the file's max: a
            // NULL in any piece could still enter the TopK.
            assert_eq!(prunable(bound, &ts(150), key), no_nulls);
        }
    }

    fn find_progressive(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let mut found = None;
        plan.apply(|node| {
            if node.is::<ProgressiveTopKExec>() {
                found = Some(Arc::clone(node));
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        found.expect("plan has a ProgressiveTopKExec")
    }

    /// Expression ids of the dynamic filters in the plan's file scans.
    fn scan_filter_ids(plan: &Arc<dyn ExecutionPlan>) -> Vec<u64> {
        let mut ids = Vec::new();
        plan.apply(|node| {
            let config = node
                .downcast_ref::<DataSourceExec>()
                .and_then(|exec| exec.data_source().downcast_ref::<FileScanConfig>());
            if let Some(predicate) = config.and_then(|config| config.file_source().filter()) {
                predicate.apply(|expr| {
                    if expr.downcast_ref::<DynamicFilterPhysicalExpr>().is_some() {
                        ids.extend(expr.expression_id());
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        ids
    }

    #[test]
    fn topk_winners_release_discarded_string_and_binary_view_buffers() {
        use arrow_array::{BinaryViewArray, StringViewArray};

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("text", DataType::Utf8View, false),
            Field::new("bytes", DataType::BinaryView, false),
        ]));
        let payload = "x".repeat(512);
        let batch = |start: i64| {
            let ids = start..start + 128;
            let values: Vec<_> = ids.clone().map(|id| format!("{id}/{payload}")).collect();
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(ids)),
                    Arc::new(StringViewArray::from_iter_values(&values)),
                    Arc::new(BinaryViewArray::from_iter_values(
                        values.iter().map(String::as_bytes),
                    )),
                ],
            )
            .unwrap()
        };
        let order =
            LexOrdering::new([
                PhysicalSortExpr::new_default(Arc::new(Column::new("id", 0))).desc(),
            ])
            .unwrap();
        let input_size = batch(0).get_array_memory_size();
        // Enough for one merge and a compact winner set. Retaining even one
        // discarded input's buffers makes the next merge exceed this budget.
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(3 * input_size));
        let mut held = HeldRows::new("view winners", schema.clone(), order, 3, &pool);
        for start in (0..2048).step_by(128) {
            held.push(batch(start)).unwrap();
            let winners = held.rows().unwrap();
            assert!(held.reservation.size() < input_size / 8);
            for row in 0..3 {
                let id = start + 127 - row as i64;
                let expected = format!("{id}/{payload}");
                assert_eq!(
                    winners
                        .column(0)
                        .as_primitive::<arrow_array::types::Int64Type>()
                        .value(row),
                    id
                );
                assert_eq!(winners.column(1).as_string_view().value(row), expected);
                assert_eq!(
                    winners.column(2).as_binary_view().value(row),
                    expected.as_bytes()
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn repeated_and_concurrent_executions_use_fresh_state() {
        let data = dataset(31, true, &[], 120);
        let sql = "SELECT * FROM t ORDER BY ts DESC NULLS LAST, id LIMIT 30";
        let expected = run(
            &context(TestTable::new(&data, Layout::default()), false),
            sql,
        )
        .await;
        let ctx = context(TestTable::new(&data, Layout::default()), true);
        let plan = ctx
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let node = find_progressive(&plan);
        let exec = node.downcast_ref::<ProgressiveTopKExec>().unwrap();
        let format =
            |batches: Vec<RecordBatch>| pretty_format_batches(&batches).unwrap().to_string();
        for _ in 0..2 {
            let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await.unwrap();
            assert_eq!(format(batches), expected, "repeated execution");
        }
        let (a, b) = tokio::join!(
            collect(Arc::clone(&plan), ctx.task_ctx()),
            collect(Arc::clone(&plan), ctx.task_ctx())
        );
        assert_eq!(format(a.unwrap()), expected, "concurrent execution");
        assert_eq!(format(b.unwrap()), expected, "concurrent execution");

        // The TopK dynamic filter was pushed into the Parquet scans; each run
        // rebinds the scans to its own filter and the template stays untouched.
        let template = exec
            .dynamic_filter
            .as_ref()
            .expect("SortExec dynamic filter");
        let template_id = template.expression_id().unwrap();
        assert!(
            exec.units
                .iter()
                .any(|unit| scan_filter_ids(&unit.plan).contains(&template_id)),
            "the dynamic filter reached the scans"
        );
        assert_eq!(
            template
                .downcast_ref::<DynamicFilterPhysicalExpr>()
                .unwrap()
                .current()
                .unwrap()
                .to_string(),
            "true"
        );
        let filters = exec.run_filters.lock().unwrap().clone();
        assert_eq!(filters.len(), 4);
        let ids = filters
            .iter()
            .map(|filter| filter.expression_id().unwrap())
            .collect::<HashSet<_>>();
        assert_eq!(ids.len(), 4, "every execution has its own filter");
        assert!(!ids.contains(&template_id));
        for filter in &filters {
            tokio::time::timeout(Duration::from_secs(1), filter.wait_complete())
                .await
                .expect("the run marked its filter complete");
            assert_ne!(filter.current().unwrap().to_string(), "true");
        }
        let run = RunFilter {
            template_id,
            filter: Arc::clone(&filters[0]),
        };
        let fresh = filters[0].expression_id().unwrap();
        let unit_local = Arc::new(DynamicFilterPhysicalExpr::new(
            filters[0].children().into_iter().cloned().collect(),
            lit(true),
        ));
        let unit_local_id = unit_local.expression_id().unwrap();
        for unit in exec.units.iter() {
            let before = scan_filter_ids(&unit.plan);
            let expected_count = before.iter().filter(|id| **id == template_id).count();
            let (prepared_global, rebound_global) =
                prepare_unit(&unit.plan, Some(&run), None).unwrap();
            let after = scan_filter_ids(&prepared_global);
            assert_eq!(rebound_global, expected_count > 0);
            assert!(!after.contains(&template_id));
            assert_eq!(
                after.iter().filter(|id| **id == fresh).count(),
                expected_count
            );

            let (prepared_both, rebound_both) =
                prepare_unit(&unit.plan, Some(&run), Some(&unit_local)).unwrap();
            let after_both = scan_filter_ids(&prepared_both);
            assert_eq!(rebound_both, expected_count > 0);
            assert!(!after_both.contains(&template_id));
            assert_eq!(
                after_both.iter().filter(|id| **id == fresh).count(),
                expected_count
            );
            assert_eq!(
                after_both.iter().filter(|id| **id == unit_local_id).count(),
                expected_count
            );
        }
    }

    #[derive(Debug, Default)]
    struct SelectionRecorder {
        rows: Mutex<Vec<usize>>,
        change_version: bool,
    }

    impl ParquetFileReaderFactory for SelectionRecorder {
        fn create_reader(
            &self,
            partition: usize,
            file: PartitionedFile,
            hint: Option<usize>,
            metrics: &ExecutionPlanMetricsSet,
        ) -> Result<Box<dyn AsyncFileReader + Send>> {
            if let Some(selection) = file.extensions.get::<ParquetRowSelection>() {
                assert!(file.range.is_none());
                self.rows
                    .lock()
                    .unwrap()
                    .push(selection.selection().row_count());
                if self.change_version {
                    let path = LocalFileSystem::new()
                        .path_to_filesystem(&file.object_meta.location)
                        .unwrap();
                    let f = std::fs::File::open(path).unwrap();
                    f.set_modified(
                        f.metadata().unwrap().modified().unwrap() + Duration::from_secs(1),
                    )
                    .unwrap();
                }
            }
            DefaultParquetFileReaderFactory::new(Arc::new(LocalFileSystem::new()))
                .create_reader(partition, file, hint, metrics)
        }
    }

    // Reorder the scan projection so neither the primary key nor the view
    // payload can accidentally be looked up in table-schema coordinates.
    const WIDE_PROJECTION: [usize; 10] = [2, 1, 6, 0, 3, 4, 5, 7, 8, 9];

    fn wide_parquet(
        dir: &TempDir,
        number: i64,
        indexed: bool,
        scattered: bool,
        recorder: Arc<SelectionRecorder>,
    ) -> (Arc<dyn ExecutionPlan>, RecordBatch) {
        use arrow_array::{BinaryViewArray, StringViewArray};
        use parquet::file::properties::{EnabledStatistics, WriterProperties};
        let n = 2048;
        let mut fields = vec![
            Field::new(
                "event_time",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("id", DataType::Int64, false),
            Field::new("message", DataType::Utf8View, false),
            Field::new("raw", DataType::BinaryView, false),
        ];
        fields.extend((0..6).map(|i| Field::new(format!("value{i}"), DataType::Int64, false)));
        let schema = Arc::new(Schema::new(fields));
        let times = TimestampMillisecondArray::from_iter((0..n).map(|i| {
            let rank = if scattered { (i * 127) % n } else { i };
            (i % 31 != 3).then_some((rank / 2) * 2 + number)
        }));
        let labels = (0..n)
            .map(|i| format!("payload for file {number}, physical row {i:06}"))
            .collect::<Vec<_>>();
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(times),
            Arc::new(Int64Array::from_iter_values((0..n).map(|i| i * 2 + number))),
            Arc::new(StringViewArray::from_iter_values(&labels)),
            Arc::new(BinaryViewArray::from_iter_values(
                labels.iter().map(|s| s.as_bytes()),
            )),
        ];
        columns.extend((0..6).map(|j| {
            Arc::new(Int64Array::from_iter_values(
                (0..n).map(|i| i * (j + 1) + number),
            )) as ArrayRef
        }));
        let data = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let path = dir.path().join(format!("wide{number}.parquet"));
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(256))
            .set_data_page_row_count_limit(32)
            .set_write_batch_size(32)
            .set_offset_index_disabled(!indexed)
            .set_statistics_enabled(if indexed {
                EnabledStatistics::Page
            } else {
                EnabledStatistics::Chunk
            })
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            Arc::clone(&schema),
            Some(props),
        )
        .unwrap();
        writer.write(&data).unwrap();
        let metadata = writer.close().unwrap();
        assert_eq!(metadata.num_row_groups(), 8);
        for column in metadata.row_group(0).columns() {
            assert_eq!(column.offset_index_offset().is_some(), indexed);
            assert_eq!(column.column_index_offset().is_some(), indexed);
        }
        let mut stats = Statistics::new_unknown(&schema);
        stats.column_statistics[0].max_value = Precision::Exact(ts(n - 2 + number));
        let file = PartitionedFile::new(path.to_str().unwrap(), path.metadata().unwrap().len())
            .with_statistics(Arc::new(stats));
        // This predicate removes physical rows before the chosen winners.
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 1)),
            Operator::Gt,
            lit(700_i64),
        ));
        let source = ParquetSource::new(schema)
            .with_pushdown_filters(true)
            .with_enable_page_index(true)
            .with_predicate(predicate)
            .with_parquet_file_reader_factory(recorder);
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .with_file(file)
                .with_projection_indices(Some(WIDE_PROJECTION.to_vec()))
                .unwrap()
                .build();
        (
            DataSourceExec::from_data_source(config),
            data.project(&WIDE_PROJECTION).unwrap(),
        )
    }

    fn wide_order(nulls_first: bool, secondary: bool) -> LexOrdering {
        let opts = SortOptions {
            descending: true,
            nulls_first,
        };
        let mut exprs = vec![PhysicalSortExpr::new(
            Arc::new(Column::new("event_time", 3)),
            opts,
        )];
        if secondary {
            exprs.push(PhysicalSortExpr::new(Arc::new(Column::new("id", 1)), opts));
        }
        LexOrdering::new(exprs).unwrap()
    }

    #[tokio::test]
    async fn late_materialization_matches_stock_and_reads_only_global_winners() {
        for (indexed, scattered) in [(true, false), (true, true), (false, true)] {
            let dir = TempDir::new().unwrap();
            let recorder = Arc::new(SelectionRecorder::default());
            let (a, data) = wide_parquet(&dir, 0, indexed, scattered, Arc::clone(&recorder));
            let (b, _) = wide_parquet(&dir, 1, indexed, scattered, Arc::clone(&recorder));
            let schema = data.schema();
            // Include an eager source with a distinct winning row.
            let mut columns = data.slice(0, 1).columns().to_vec();
            columns[3] = Arc::new(TimestampMillisecondArray::from(vec![999_999]));
            let memory = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
            let memory =
                MemorySourceConfig::try_new_exec(&[vec![memory]], Arc::clone(&schema), None)
                    .unwrap();
            let inputs = vec![a, b, memory];
            let ctx = SessionContext::new_with_config(session_config(2)).task_ctx();
            for nulls_first in [false, true] {
                for fetch in [0, 1, 100] {
                    // The stock executor consumes its per-execution file work queues.
                    let fresh = inputs
                        .iter()
                        .map(|p| Arc::clone(p).reset_state().unwrap())
                        .collect();
                    let stock = stock_topk(fresh, wide_order(nulls_first, true), fetch);
                    let rewritten = rewrite_topk(&stock, 2).unwrap();
                    if fetch == 0 {
                        assert!(rewritten.is_none());
                        continue;
                    }
                    if !nulls_first {
                        assert!(rewritten.is_some());
                    }
                    // NULLS FIRST needs one no-NULL certificate to qualify for
                    // the plan rewrite; the execution itself accepts both null orders.
                    let plan = rewritten.unwrap_or_else(|| {
                        Arc::new(
                            ProgressiveTopKExec::try_new(
                                wide_order(nulls_first, true),
                                fetch,
                                Arc::clone(&schema),
                                inputs.clone(),
                                None,
                                2,
                            )
                            .unwrap(),
                        )
                    });
                    let expected = collect(stock, Arc::clone(&ctx)).await.unwrap();
                    let actual = collect(plan, Arc::clone(&ctx)).await.unwrap();
                    let actual = concat_batches(&schema, &actual).unwrap();
                    assert_eq!(actual, concat_batches(&schema, &expected).unwrap());
                    let selected: usize = recorder.rows.lock().unwrap().drain(..).sum();
                    assert_eq!(
                        selected,
                        fetch - usize::from(!nulls_first),
                        "indexed={indexed} scattered={scattered} fetch={fetch}"
                    );
                    assert_eq!(ctx.memory_pool().reserved(), 0);
                }
            }
        }
    }

    #[tokio::test]
    async fn limit_zero_skips_all_parquet_readers() {
        let data = dataset(17, true, &[], 0);
        let (_, _, _, stock, progressive) = differential(
            &data,
            Layout::default(),
            "SELECT * FROM t ORDER BY ts DESC LIMIT 0",
        )
        .await;
        assert_eq!(stock.total_opens(), 0);
        assert_eq!(progressive.total_opens(), 0);
    }

    #[test]
    fn late_materialization_rejects_remote_ordered_ranged_and_limited_scans() {
        let dir = TempDir::new().unwrap();
        let (plan, _) = wide_parquet(&dir, 0, true, false, Arc::new(SelectionRecorder::default()));
        let config = late_scan(&plan).unwrap();
        let mut candidates = Vec::new();
        let mut remote = config.clone();
        remote.object_store_url = ObjectStoreUrl::parse("s3://bucket").unwrap();
        candidates.push(remote);
        candidates.push(
            FileScanConfigBuilder::from(config.clone())
                .with_output_ordering(vec![wide_order(false, true)])
                .build(),
        );
        candidates.push(
            FileScanConfigBuilder::from(config.clone())
                .with_limit(Some(1))
                .build(),
        );
        let file = config.file_groups[0].files()[0].clone().with_range(0, 1024);
        candidates.push(
            FileScanConfigBuilder::from(config.clone())
                .with_file_groups(vec![FileGroup::new(vec![file])])
                .build(),
        );
        for config in candidates {
            let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
            assert!(late_scan(&scan).is_none());
        }
    }

    #[tokio::test]
    async fn equal_full_keys_retain_stock_tie_handling() {
        let dir = TempDir::new().unwrap();
        let recorder = Arc::new(SelectionRecorder::default());
        let (scan, data) = wide_parquet(&dir, 0, true, false, Arc::clone(&recorder));
        let schema = data.schema();
        let ctx = SessionContext::new_with_config(session_config(1)).task_ctx();
        let expr = wide_order(false, false);
        let stock: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(expr.clone(), Arc::clone(&scan)).with_fetch(Some(1)));
        let progressive: Arc<dyn ExecutionPlan> = Arc::new(
            ProgressiveTopKExec::try_new(expr, 1, Arc::clone(&schema), vec![scan], None, 1)
                .unwrap(),
        );
        let expected = collect(stock, Arc::clone(&ctx)).await.unwrap();
        let actual = collect(progressive, ctx).await.unwrap();
        assert_eq!(
            concat_batches(&schema, &actual).unwrap(),
            concat_batches(&schema, &expected).unwrap()
        );
        assert!(recorder.rows.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn late_materialization_fails_closed_if_file_changes_during_payload_read() {
        let dir = TempDir::new().unwrap();
        let recorder = Arc::new(SelectionRecorder {
            change_version: true,
            ..Default::default()
        });
        let (scan, data) = wide_parquet(&dir, 0, true, true, Arc::clone(&recorder));
        let plan = ProgressiveTopKExec::try_new(
            wide_order(false, true),
            1,
            data.schema(),
            vec![scan],
            None,
            1,
        )
        .unwrap();
        let ctx = SessionContext::new().task_ctx();
        let error = collect(Arc::new(plan), Arc::clone(&ctx)).await.unwrap_err();
        assert!(
            error.to_string().contains("Parquet object changed"),
            "{error}"
        );
        assert_eq!(*recorder.rows.lock().unwrap(), vec![1]);
        assert_eq!(ctx.memory_pool().reserved(), 0);
    }

    #[test]
    fn single_file_scan_with_per_file_stats_is_certified_bounded() {
        let file = fake_file(0, Some(ts_stats(100, 200, 0)));
        let scan = fake_scan(vec![vec![file]], None);
        let units = analyze_source(&scan, DESC_NULLS_LAST, 4).unwrap();
        assert_eq!(units.len(), 1);
        let bound = units[0]
            .bound
            .as_ref()
            .expect("single file with exact per-file stats must be bounded");
        assert_eq!(
            bound.value,
            ScalarValue::TimestampMillisecond(Some(200), None)
        );
        assert!(bound.no_nulls);
    }
}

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
//!   exact statistics) is *unbounded* and always runs first.
//! * After at least `fetch` rows are held, the `fetch`-th row's primary key is
//!   the threshold `t`. A unit is prunable when, for `DESC`, its exact
//!   `max < t` (for `ASC`, `min > t`), and, under `NULLS FIRST`, it provably
//!   holds no `NULL` keys. Ties never prune, so secondary sort keys stay exact.
//! * Each unit is reduced with DataFusion's own TopK (`SortExec` with `fetch`),
//!   and the per-unit results are merged into at most `fetch` rows.
//! * Bounded units are started with a ramp (1, 2, then `target_partitions`
//!   concurrent units) so sparse queries keep full parallelism.
//! * The scans' TopK dynamic filter (pushed down by DataFusion for the original
//!   `SortExec`) is driven from the global threshold, so in-flight scans keep
//!   pruning row groups.
//!
//! Dropping the output stream aborts every running unit task.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::Arc;

use datafusion::arrow::array::Array;
use datafusion::arrow::compute::{concat_batches, lexsort_to_indices, take_record_batch};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::runtime::JoinSet;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{ColumnStatistics, DataFusionError, Result, ScalarValue, Statistics};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, IsNotNullExpr, IsNullExpr, Literal, lit,
};
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, PhysicalExpr, PhysicalSortExpr, split_conjunction,
};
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
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream, replace_children_if_necessary,
};
use futures::{StreamExt, TryStreamExt};

/// Largest `fetch` (LIMIT + OFFSET) the progressive TopK handles. It holds at
/// most `fetch` rows plus one in-flight batch per running unit.
pub(crate) const MAX_PROGRESSIVE_FETCH: usize = 10_000;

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
    if exec.units.len() < 2 || exec.bounded_units() == 0 {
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
        if node.is::<DataSourceExec>() {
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

/// Splits a source into units, attaching certified bounds where available.
fn analyze_source(source: &Arc<dyn ExecutionPlan>, key: PrimaryKey) -> Result<Vec<Unit>> {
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

    // Per-file units, when the files carry their own statistics.
    let mut locations: Vec<(String, Vec<PartitionedFile>)> = Vec::new();
    let mut positions = HashMap::new();
    for file in config.file_groups.iter().flat_map(|group| group.iter()) {
        let location = file.object_meta.location.to_string();
        let position = *positions.entry(location.clone()).or_insert_with(|| {
            locations.push((location, Vec::new()));
            locations.len() - 1
        });
        locations[position].1.push(file.clone());
    }
    let file_bound = |pieces: &[PartitionedFile]| -> Option<UnitBound> {
        let stats = pieces.first()?.statistics.as_ref()?;
        let column = stats.column_statistics.get(table_index);
        let value = exact_bound(column, key)?;
        // Every byte-range piece of a file must carry the same certificate.
        for piece in &pieces[1..] {
            let other = piece.statistics.as_ref()?;
            if exact_bound(other.column_statistics.get(table_index), key).as_ref() != Some(&value) {
                return None;
            }
        }
        Some(UnitBound {
            value,
            no_nulls: path_no_nulls || exact_no_nulls(column),
        })
    };
    let split = locations.len() >= 2
        && config.output_partitioning.is_none()
        && locations
            .iter()
            .any(|(_, pieces)| file_bound(pieces).is_some());
    if split {
        let file_unit = |pieces: Vec<PartitionedFile>, stats: Statistics| -> Result<_> {
            let groups = pieces
                .into_iter()
                .map(|piece| FileGroup::new(vec![piece]))
                .collect();
            let scan = FileScanConfigBuilder::from(config.clone())
                .with_file_groups(groups)
                .with_statistics(stats)
                .build();
            let leaf: Arc<dyn ExecutionPlan> =
                Arc::new(exec.clone().with_data_source(Arc::new(scan)));
            rebuild_path(&traced.path, leaf)
        };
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
                    units.push(Unit {
                        plan: file_unit(pieces, stats)?,
                        bound: Some(bound),
                    });
                }
                None => uncertified.extend(pieces),
            }
        }
        if !uncertified.is_empty() {
            units.push(Unit {
                plan: file_unit(uncertified, Statistics::new_unknown(&table_schema))?,
                bound: None,
            });
        }
        return Ok(units);
    }

    // One unit for the whole scan. `FileScanConfig::statistics` marks every
    // statistic inexact once a predicate is pushed into the scan, although a
    // filter can only narrow the true range; read the unfiltered table
    // statistics through a predicate-free copy of the scan.
    let raw = FileScanConfigBuilder::from(config.clone())
        .with_source(Arc::new(ParquetSource::new(
            config.file_source().table_schema().clone(),
        )))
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
    dynamic_filter: Option<Arc<dyn PhysicalExpr>>,
    max_concurrency: usize,
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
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
                Some(key) => analyze_source(source, key)?,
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
            cache: Arc::new(cache),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    fn bounded_units(&self) -> usize {
        self.units
            .iter()
            .filter(|unit| unit.bound.is_some())
            .count()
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
        Ok(Arc::new(Self::try_new(
            self.expr.clone(),
            self.fetch,
            Arc::clone(&self.schema),
            children,
            self.dynamic_filter.clone(),
            self.max_concurrency,
        )?))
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
        let run = ProgressiveRun {
            expr: self.expr.clone(),
            fetch: self.fetch,
            key: self.key,
            schema: Arc::clone(&self.schema),
            units: Arc::clone(&self.units),
            dynamic_filter: self.dynamic_filter.clone(),
            max_concurrency: self.max_concurrency,
            executed: MetricBuilder::new(&self.metrics).counter("units_executed", partition),
            pruned: MetricBuilder::new(&self.metrics).counter("units_pruned", partition),
        };
        // A re-executed plan must not start from a previous run's threshold.
        run.publish_filter(lit(true))?;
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

struct ProgressiveRun {
    expr: LexOrdering,
    fetch: usize,
    key: PrimaryKey,
    schema: SchemaRef,
    units: Arc<Vec<Unit>>,
    dynamic_filter: Option<Arc<dyn PhysicalExpr>>,
    max_concurrency: usize,
    executed: datafusion::physical_plan::metrics::Count,
    pruned: datafusion::physical_plan::metrics::Count,
}

impl ProgressiveRun {
    fn publish_filter(&self, predicate: Arc<dyn PhysicalExpr>) -> Result<()> {
        if let Some(filter) = self
            .dynamic_filter
            .as_ref()
            .and_then(|filter| filter.downcast_ref::<DynamicFilterPhysicalExpr>())
        {
            filter.update(predicate)?;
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

    async fn run(self, context: Arc<TaskContext>) -> Result<RecordBatch> {
        let mut unbounded = VecDeque::new();
        let mut bounded = VecDeque::new();
        for (index, unit) in self.units.iter().enumerate() {
            if unit.bound.is_some() {
                bounded.push_back(index);
            } else {
                unbounded.push_back(index);
            }
        }
        let mut tasks = JoinSet::new();
        let mut running: HashMap<tokio::task::Id, (usize, tokio::task::AbortHandle)> =
            HashMap::new();
        let mut aborted = HashSet::new();
        let mut running_unbounded = 0;
        let mut running_bounded = 0;
        // Bounded units start under a partition budget that ramps 1, 2, then
        // `max_concurrency` (`target_partitions`), so a query that cannot
        // prune still reaches full parallelism after two completions.
        let mut running_partitions = 0;
        let mut budget = 1;
        let partitions = |index: usize| {
            self.units[index]
                .plan
                .output_partitioning()
                .partition_count()
                .max(1)
        };
        let mut held: Option<RecordBatch> = None;
        let mut threshold: Option<ScalarValue> = None;

        let spawn = |tasks: &mut JoinSet<Result<Option<RecordBatch>>>,
                     running: &mut HashMap<_, _>,
                     index: usize| {
            self.executed.add(1);
            let handle = tasks.spawn(run_unit(
                Arc::clone(&self.units[index].plan),
                self.expr.clone(),
                self.fetch,
                Arc::clone(&self.schema),
                Arc::clone(&context),
            ));
            running.insert(handle.id(), (index, handle));
        };

        // Unbounded units can never be pruned, and their rows may prune every
        // bounded unit, so they all start first.
        while let Some(index) = unbounded.pop_front() {
            spawn(&mut tasks, &mut running, index);
            running_unbounded += 1;
        }
        loop {
            if running_unbounded == 0 {
                while let Some(&index) = bounded.front() {
                    if running_bounded > 0 && running_partitions + partitions(index) > budget {
                        break;
                    }
                    bounded.pop_front();
                    spawn(&mut tasks, &mut running, index);
                    running_bounded += 1;
                    running_partitions += partitions(index);
                }
            }
            let Some(joined) = tasks.join_next_with_id().await else {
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
            if self.units[index].bound.is_some() {
                running_bounded -= 1;
                running_partitions -= partitions(index);
                budget = if budget < 2 {
                    2
                } else {
                    self.max_concurrency.max(2)
                };
            } else {
                running_unbounded -= 1;
            }
            if let Some(batch) = result? {
                held = Some(merge_topk(
                    &self.schema,
                    &self.expr,
                    self.fetch,
                    held,
                    batch,
                )?);
            }

            let Some(rows) = held.as_ref().filter(|rows| rows.num_rows() >= self.fetch) else {
                continue;
            };
            let column = self.expr.first().evaluate_to_sort_column(rows)?.values;
            let current = ScalarValue::try_from_array(&column, self.fetch - 1)?;
            if threshold.as_ref() != Some(&current) {
                if let Some(predicate) = self.threshold_filter(&current) {
                    self.publish_filter(predicate)?;
                }
                threshold = Some(current.clone());
            }
            let before = bounded.len();
            bounded.retain(|&index| {
                let bound = self.units[index].bound.as_ref().expect("bounded unit");
                !prunable(bound, &current, self.key)
            });
            self.pruned.add(before - bounded.len());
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
                    running_bounded -= 1;
                    running_partitions -= partitions(index);
                    self.pruned.add(1);
                }
            }
        }
        Ok(held.unwrap_or_else(|| RecordBatch::new_empty(Arc::clone(&self.schema))))
    }
}

/// Runs DataFusion's TopK over one unit and returns at most `fetch` sorted rows.
async fn run_unit(
    plan: Arc<dyn ExecutionPlan>,
    expr: LexOrdering,
    fetch: usize,
    schema: SchemaRef,
    context: Arc<TaskContext>,
) -> Result<Option<RecordBatch>> {
    let partitions = plan.output_partitioning().partition_count();
    let sort: Arc<dyn ExecutionPlan> = Arc::new(
        SortExec::new(expr.clone(), plan)
            .with_fetch(Some(fetch))
            .with_preserve_partitioning(true),
    );
    let top: Arc<dyn ExecutionPlan> = if partitions > 1 {
        Arc::new(CoalescePartitionsExec::new(sort))
    } else {
        sort
    };
    let mut stream = top.execute(0, context)?;
    let mut held = None;
    while let Some(batch) = stream.next().await {
        held = Some(merge_topk(&schema, &expr, fetch, held, batch?)?);
    }
    Ok(held)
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
    Ok(take_record_batch(&combined, &indices)?)
}

#[cfg(test)]
mod tests {
    use super::*;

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
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::physical_plan::parquet::{
        DefaultParquetFileReaderFactory, ParquetFileReaderFactory,
    };
    use datafusion::execution::SessionStateBuilder;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::{
        BinaryExpr as LogicalBinary, TableProviderFilterPushDown, TableType,
    };
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::arrow::async_reader::AsyncFileReader;
    use datafusion::physical_plan::filter::FilterExecBuilder;
    use datafusion::physical_plan::{RecordBatchStream, displayable};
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
            "SELECT * FROM t ORDER BY ts DESC, id LIMIT 10001",
            "SELECT * FROM t ORDER BY val + 1 DESC, id LIMIT 10",
            "SELECT * FROM t ORDER BY CAST(val AS DOUBLE) DESC, id LIMIT 10",
        ] {
            let plan = physical_plan(&ctx, sql).await;
            assert!(!plan.contains("ProgressiveTopKExec"), "{sql}\n{plan}");
            differential(&data, Layout::default(), sql).await;
        }
        // Any plain column of a supported type with exact statistics is eligible.
        for sql in [
            "SELECT * FROM t ORDER BY id ASC LIMIT 10",
            "SELECT * FROM t ORDER BY level DESC, id LIMIT 10",
            "SELECT * FROM t ORDER BY val ASC NULLS FIRST, id LIMIT 10",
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

    /// A source that never produces a batch and records when its stream drops.
    #[derive(Debug)]
    struct PendingExec {
        cache: Arc<PlanProperties>,
        started: Arc<AtomicUsize>,
        dropped: Arc<AtomicUsize>,
    }

    struct PendingStream {
        dropped: Arc<AtomicUsize>,
    }

    impl futures::Stream for PendingStream {
        type Item = Result<RecordBatch>;

        fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Pending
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
            }))
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dropping_the_stream_cancels_running_units() {
        let data = dataset(29, true, &[], 0);
        let table = TestTable::new(
            &data,
            Layout {
                staging: false,
                ..Layout::default()
            },
        );
        let ctx = context(Arc::clone(&table), false);
        let state = ctx.state();
        let parquet = table.scan(&state, None, &[], None).await.unwrap();
        let started = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicUsize::new(0));
        let pending = Arc::new(PendingExec {
            cache: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            started: Arc::clone(&started),
            dropped: Arc::clone(&dropped),
        });
        let expr = LexOrdering::new([PhysicalSortExpr::new(
            Arc::new(Column::new("ts", 0)),
            SortOptions {
                descending: true,
                nulls_first: false,
            },
        )])
        .unwrap();
        let union = UnionExec::try_new(vec![pending as Arc<dyn ExecutionPlan>, parquet]).unwrap();
        let sort = Arc::new(
            SortExec::new(expr.clone(), union)
                .with_fetch(Some(5))
                .with_preserve_partitioning(true),
        );
        let merge = Arc::new(SortPreservingMergeExec::new(expr, sort).with_fetch(Some(5)));
        let plan = ProgressiveTopKRule
            .optimize(merge, state.config_options())
            .unwrap();
        assert!(plan.is::<ProgressiveTopKExec>());
        let mut stream = plan.execute(0, ctx.task_ctx()).unwrap();
        let next = tokio::time::timeout(std::time::Duration::from_millis(200), stream.next()).await;
        assert!(next.is_err(), "the pending unbounded unit blocks the TopK");
        assert_eq!(started.load(AtomicOrdering::SeqCst), 1);
        // Bounded units wait for the unbounded unit, so no file was opened.
        assert_eq!(table.total_opens(), 0);
        drop(stream);
        for _ in 0..100 {
            if dropped.load(AtomicOrdering::SeqCst) == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(
            dropped.load(AtomicOrdering::SeqCst),
            1,
            "running unit was not cancelled"
        );
    }
}

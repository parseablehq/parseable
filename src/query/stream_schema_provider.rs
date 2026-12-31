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

use std::{
    any::Any,
    cmp::Reverse,
    collections::{HashMap, HashSet},
    io::BufReader,
    ops::Bound,
    path::PathBuf,
    sync::Arc,
};

use arrow_array::{ArrayRef, BooleanArray, UInt64Array};
use arrow_ipc::reader::StreamReader;
use arrow_schema::{SchemaRef, SortOptions};
use chrono::{DateTime, NaiveDateTime, TimeDelta, Timelike, Utc};
use datafusion::{
    catalog::{SchemaProvider, Session},
    common::{
        Column as DFColumn, Constraints, ToDFSchema,
        pruning::PruningStatistics,
        stats::Precision,
        tree_node::{TreeNode, TreeNodeRecursion},
    },
    config::ConfigOptions,
    datasource::{
        DefaultTableSource, TableProvider,
        file_format::parquet::ParquetFormat,
        listing::PartitionedFile,
        physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource},
        provider_as_source,
    },
    error::{DataFusionError, Result as DataFusionResult},
    execution::{TaskContext, object_store::ObjectStoreUrl},
    logical_expr::{
        BinaryExpr, Operator, TableProviderFilterPushDown, TableSource, TableType,
        physical_planning_context::PhysicalPlanningContext, utils::conjunction,
    },
    physical_expr::{
        Distribution, EquivalenceProperties, LexOrdering, OrderingRequirements, PhysicalExpr,
        PhysicalSortExpr, create_physical_expr,
        expressions::{Column as PhysicalColumn, col},
    },
    physical_optimizer::pruning::PruningPredicateBuilder,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
        PlanProperties, SendableRecordBatchStream, SortOrderPushdownResult, Statistics,
        coalesce_partitions::CoalescePartitionsExec,
        empty::EmptyExec,
        execution_plan::{Boundedness, EmissionType},
        filter::FilterExecBuilder,
        filter_pushdown::{
            ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
        },
        metrics::MetricsSet,
        projection::ProjectionExec,
        sorts::{sort::SortExec, sort_preserving_merge::SortPreservingMergeExec},
        statistics::{ChildStats, StatisticsArgs},
        stream::RecordBatchStreamAdapter,
        streaming::{PartitionStream, StreamingTableExec},
        union::UnionExec,
    },
    prelude::Expr,
    scalar::ScalarValue,
};
use futures_util::{StreamExt, TryFutureExt, TryStreamExt};
use itertools::Itertools;
use rayon::prelude::*;

/// Number of manifest files fetched from the metastore in parallel while
/// planning a query. Each fetch is one object store GET followed by a decode
/// on the blocking pool, so this bounds both the in-flight transfers and the
/// manifests held decompressed in memory at once.
const MANIFEST_FETCH_CONCURRENCY: usize = 64;

use crate::{
    catalog::{
        ManifestFile, Snapshot as CatalogSnapshot,
        column::{Column, TypedStatistics},
        manifest::File,
        snapshot::{ManifestItem, Snapshot},
    },
    event::DEFAULT_TIMESTAMP_KEY,
    hottier::{GLOBAL_HOTTIER, HotTierManager},
    metrics::{
        QUERY_CACHE_HIT, increment_files_scanned_in_hottier_by_date,
        increment_files_scanned_in_query_by_date,
    },
    option::Mode,
    parseable::{DEFAULT_TENANT, PARSEABLE, STREAM_EXISTS},
    storage::{ObjectStorage, ObjectStoreFormat, object_storage::staged_file_manifest_path},
    utils::arrow::batch_adapter::adapt_batch_fallible,
};

use super::listing_table_builder::ListingTableBuilder;
use crate::parseable::data_format::{DataFormat, ScanComponents};

// schema provider for stream based on global data
#[derive(Debug)]
pub struct GlobalSchemaProvider {
    pub storage: Arc<dyn ObjectStorage>,
    pub tenant_id: Option<String>,
}

#[async_trait::async_trait]
impl SchemaProvider for GlobalSchemaProvider {
    fn table_names(&self) -> Vec<String> {
        PARSEABLE.streams.list(&self.tenant_id)
    }

    async fn table(&self, name: &str) -> DataFusionResult<Option<Arc<dyn TableProvider>>> {
        if self.table_exist(name) {
            let stream = PARSEABLE
                .get_stream(name, &self.tenant_id)
                .expect(STREAM_EXISTS);
            let data_format = stream
                .data_format()
                .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            Ok(Some(Arc::new(StandardTableProvider {
                schema: stream.get_schema(),
                stream: name.to_owned(),
                tenant_id: self.tenant_id.clone(),
                hot_tier_guarded: false,
                data_format,
            })))
        } else {
            Ok(None)
        }
    }

    fn table_exist(&self, name: &str) -> bool {
        PARSEABLE.get_stream(name, &self.tenant_id).is_ok()
    }
}

#[derive(Debug)]
struct StandardTableProvider {
    schema: SchemaRef,
    // prefix under which to find snapshot
    stream: String,
    tenant_id: Option<String>,
    hot_tier_guarded: bool,
    data_format: Arc<dyn DataFormat>,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct HotTierStreamKey {
    pub tenant_id: Option<String>,
    pub stream: String,
}

fn standard_table_provider(source: &Arc<dyn TableSource>) -> Option<&StandardTableProvider> {
    let source = (source.as_ref() as &dyn Any).downcast_ref::<DefaultTableSource>()?;
    (source.table_provider.as_ref() as &dyn Any).downcast_ref::<StandardTableProvider>()
}

pub(super) fn hot_tier_stream_key(source: &Arc<dyn TableSource>) -> Option<HotTierStreamKey> {
    let provider = standard_table_provider(source)?;
    Some(HotTierStreamKey {
        tenant_id: provider.tenant_id.clone(),
        stream: provider.stream.clone(),
    })
}

/// Creates a query-specific source that may read hot-tier files because its guard is held.
pub(super) fn guarded_hot_tier_table_source(
    source: &Arc<dyn TableSource>,
) -> Option<Arc<dyn TableSource>> {
    let provider = standard_table_provider(source)?;
    Some(provider_as_source(Arc::new(StandardTableProvider {
        schema: provider.schema.clone(),
        stream: provider.stream.clone(),
        tenant_id: provider.tenant_id.clone(),
        hot_tier_guarded: true,
        data_format: provider.data_format.clone(),
    })))
}

pub fn exact_source_filters(filters: &[Expr]) -> Vec<Expr> {
    filters
        .iter()
        .filter(|filter| expr_in_boundary(filter))
        .cloned()
        .collect()
}

/// Filters for staging scans. The query end is truncated to the minute, which would drop
/// rows still arriving in the current minute, so an exact (minute-aligned) upper time
/// bound near now is pushed to the next minute. Older bounds (explicit SQL cutoffs) stay
/// exact. Staging only; object-store scans keep the bound as is.
pub fn staging_filters(filters: &[Expr]) -> Vec<Expr> {
    staging_filters_at(filters, Utc::now())
}

fn staging_filters_at(filters: &[Expr], now: DateTime<Utc>) -> Vec<Expr> {
    // One minute of slack covers a minute rollover between parsing and scanning
    // (e.g. querier parses at 12:00:59, ingestor scans at 12:01:00).
    let cutoff = (now - TimeDelta::minutes(1))
        .with_second(0)
        .and_then(|t| t.with_nanosecond(0))
        .expect("zeroed value is valid")
        .naive_utc();
    filters
        .iter()
        .map(|filter| round_up_end_bound(filter, cutoff).unwrap_or_else(|| filter.clone()))
        .collect()
}

fn round_up_end_bound(filter: &Expr, cutoff: NaiveDateTime) -> Option<Expr> {
    let Expr::BinaryExpr(binexpr) = filter else {
        return None;
    };
    if !expr_in_boundary(filter) || !matches!(binexpr.op, Operator::Lt | Operator::LtEq) {
        return None;
    }
    let (_, time) = extract_timestamp_bound(binexpr, &None)?;
    if time < cutoff {
        return None;
    }
    let value = match binexpr.right.as_ref() {
        Expr::Literal(ScalarValue::TimestampMillisecond(Some(v), tz), None) => {
            ScalarValue::TimestampMillisecond(Some(v.saturating_add(60_000)), tz.clone())
        }
        Expr::Literal(ScalarValue::TimestampNanosecond(Some(v), tz), None) => {
            ScalarValue::TimestampNanosecond(Some(v.saturating_add(60_000_000_000)), tz.clone())
        }
        _ => return None,
    };
    Some(Expr::BinaryExpr(BinaryExpr::new(
        binexpr.left.clone(),
        Operator::Lt,
        Box::new(Expr::Literal(value, None)),
    )))
}

pub fn build_parquet_scan_components(
    schema: SchemaRef,
    filters: &[Expr],
    state: &dyn Session,
) -> Result<(ParquetFormat, ParquetSource), DataFusionError> {
    build_parquet_scan_components_with_filters(schema, exact_source_filters(filters), state)
}

/// Build Parquet scan components with every filter attached to the source.
///
/// Use this only when the caller still retains DataFusion's filter above the
/// scan (for example, filters reported as `Inexact` by a table provider). The
/// source predicate is then an additional, safe pruning/pushdown opportunity,
/// while the retained filter remains responsible for exact query semantics.
pub fn build_parquet_scan_components_with_full_filters(
    schema: SchemaRef,
    filters: &[Expr],
    state: &dyn Session,
) -> Result<(ParquetFormat, ParquetSource), DataFusionError> {
    build_parquet_scan_components_with_filters(schema, filters.to_vec(), state)
}

fn build_parquet_scan_components_with_filters(
    schema: SchemaRef,
    source_filters: Vec<Expr>,
    state: &dyn Session,
) -> Result<(ParquetFormat, ParquetSource), DataFusionError> {
    let predicate = scan_predicate(&schema, source_filters, state)?;
    Ok(parquet_scan_components(schema, predicate, state))
}

/// Parquet format and source for a scan, with an optional predicate on the source.
pub fn parquet_scan_components(
    schema: SchemaRef,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    state: &dyn Session,
) -> (ParquetFormat, ParquetSource) {
    let parquet_options = state.default_table_options().parquet;
    let file_format = ParquetFormat::default().with_options(parquet_options.clone());
    let mut file_source = ParquetSource::new(schema).with_table_parquet_options(parquet_options);
    if let Some(predicate) = predicate {
        file_source = file_source.with_predicate(predicate);
    }
    (file_format, file_source)
}

/// Physical predicate for the conjunction of `filters`, if any.
pub fn scan_predicate(
    schema: &SchemaRef,
    filters: Vec<Expr>,
    state: &dyn Session,
) -> Result<Option<Arc<dyn PhysicalExpr>>, DataFusionError> {
    let Some(expr) = conjunction(filters) else {
        return Ok(None);
    };
    let table_df_schema = schema.as_ref().clone().to_dfschema()?;
    Ok(Some(create_physical_expr(
        &expr,
        &table_df_schema,
        state.execution_props(),
        &PhysicalPlanningContext::default(),
    )?))
}

/// Scan components of `data_format`, with only the exact filters pushed to the source.
pub fn build_scan_components(
    data_format: &dyn DataFormat,
    object_store_url: &ObjectStoreUrl,
    schema: SchemaRef,
    filters: &[Expr],
    state: &dyn Session,
) -> Result<ScanComponents, DataFusionError> {
    let predicate = scan_predicate(&schema, exact_source_filters(filters), state)?;
    data_format.scan_components(state, object_store_url, schema, predicate)
}

/// Like [`build_scan_components`], with every filter pushed to the source.
/// The caller must keep DataFusion's filter above the scan.
pub fn build_scan_components_with_full_filters(
    data_format: &dyn DataFormat,
    object_store_url: &ObjectStoreUrl,
    schema: SchemaRef,
    filters: &[Expr],
    state: &dyn Session,
) -> Result<ScanComponents, DataFusionError> {
    let predicate = scan_predicate(&schema, filters.to_vec(), state)?;
    data_format.scan_components(state, object_store_url, schema, predicate)
}

pub fn balanced_file_groups(manifest_files: Vec<File>, target_partitions: usize) -> Vec<Vec<File>> {
    let group_count = target_partitions.min(manifest_files.len());
    if group_count == 0 {
        return Vec::new();
    }

    // Longest-processing-time scheduling avoids a large file being assigned near the end and
    // leaving one scan partition as the tail. Keep each group's original file order after the
    // assignment to retain the manifests' newest-first scan preference, without claiming row order.
    let mut files = manifest_files.into_iter().enumerate().collect_vec();
    files.sort_by_key(|(original_index, file)| (Reverse(file.file_size), *original_index));

    let mut groups = Vec::from_iter((0..group_count).map(|_| Vec::new()));
    let mut group_bytes = vec![0_u64; group_count];
    for (original_index, file) in files {
        let group = group_bytes
            .iter()
            .enumerate()
            .min_by_key(|(index, bytes)| (**bytes, *index))
            .map(|(index, _)| index)
            .expect("at least one file group");
        group_bytes[group] = group_bytes[group].saturating_add(file.file_size);
        groups[group].push((original_index, file));
    }

    groups
        .into_iter()
        .map(|mut group| {
            group.sort_by_key(|(original_index, _)| *original_index);
            group.into_iter().map(|(_, file)| file).collect()
        })
        .collect()
}

/// Discard unverified footer ordering so sorts and TopK cannot trust the scan.
pub fn without_output_ordering(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    without_output_ordering_with_sort_input(plan, None)
}

/// Hide unverified scan ordering while retaining a serial, statistics-ordered
/// scan that can be selected only when DataFusion pushes down a matching sort.
pub fn without_output_ordering_with_sort_input(
    plan: Arc<dyn ExecutionPlan>,
    sort_input: Option<(String, Arc<dyn ExecutionPlan>)>,
) -> Arc<dyn ExecutionPlan> {
    if plan.output_ordering().is_none() && sort_input.is_none() {
        return plan;
    }
    let properties = PlanProperties::new(
        EquivalenceProperties::new(plan.schema()),
        plan.output_partitioning().clone(),
        plan.properties().emission_type,
        plan.properties().boundedness,
    );
    Arc::new(UnorderedExec {
        input: plan,
        sort_input,
        properties: Arc::new(properties),
    })
}

#[derive(Debug)]
struct UnorderedExec {
    input: Arc<dyn ExecutionPlan>,
    /// Alternative one-partition scan selected only for descending TopK on
    /// the stream time column. The outer Sort remains for correctness.
    sort_input: Option<(String, Arc<dyn ExecutionPlan>)>,
    properties: Arc<PlanProperties>,
}

/// UnionExec intentionally does not push sort requirements into its children:
/// concatenating individually sorted inputs is not globally sorted. For TopK,
/// inexact branch pushdown is still useful and safe because the outer SortExec
/// remains. This wrapper enables that optimization without advertising order.
#[derive(Debug)]
pub struct SortPushdownUnionExec {
    input: Arc<dyn ExecutionPlan>,
}

impl SortPushdownUnionExec {
    pub fn try_new(
        inputs: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: UnionExec::try_new(inputs)?,
        }))
    }
}

impl DisplayAs for SortPushdownUnionExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "SortPushdownUnionExec")
    }
}

impl ExecutionPlan for SortPushdownUnionExec {
    fn name(&self) -> &str {
        "SortPushdownUnionExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.input.children()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Self::try_new(children)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        self.input.apply_expressions(f)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.input.metrics()
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        self.input.child_stats_requests(partition)
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> DataFusionResult<Arc<Statistics>> {
        self.input.statistics_from_inputs(input_stats, args)
    }

    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        config: &ConfigOptions,
    ) -> DataFusionResult<FilterDescription> {
        self.input
            .gather_filters_for_pushdown(phase, parent_filters, config)
    }

    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        config: &ConfigOptions,
    ) -> DataFusionResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let mut propagation =
            self.input
                .handle_child_pushdown_result(phase, child_pushdown_result, config)?;
        if let Some(updated) = propagation.updated_node.take() {
            propagation.updated_node = Some(Arc::new(Self { input: updated }));
        }
        Ok(propagation)
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> DataFusionResult<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        let mut changed = false;
        let mut inputs = Vec::with_capacity(self.children().len());
        for input in self.children() {
            match input.try_pushdown_sort(order)? {
                SortOrderPushdownResult::Exact { inner }
                | SortOrderPushdownResult::Inexact { inner } => {
                    changed = true;
                    inputs.push(inner);
                }
                SortOrderPushdownResult::Unsupported => inputs.push(Arc::clone(input)),
            }
        }
        if !changed {
            return Ok(SortOrderPushdownResult::Unsupported);
        }
        Ok(SortOrderPushdownResult::Inexact {
            inner: UnionExec::try_new(inputs)?,
        })
    }
}

impl DisplayAs for UnorderedExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "UnorderedExec")
    }
}

impl ExecutionPlan for UnorderedExec {
    fn name(&self) -> &str {
        "UnorderedExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(
                "UnorderedExec requires one child".to_owned(),
            ));
        }
        Ok(without_output_ordering_with_sort_input(
            children.remove(0),
            self.sort_input.clone(),
        ))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }

    // Only the advertised ordering changes, so statistics, repartitioning
    // and filter pushdown pass through to the wrapped scan. Input order is
    // not reported as kept, or sort pushdown would trust the child ordering.
    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DataFusionResult<Arc<Statistics>> {
        Ok(Arc::clone(&input_stats[0]))
    }

    fn repartitioned(
        &self,
        target_partitions: usize,
        config: &ConfigOptions,
    ) -> DataFusionResult<Option<Arc<dyn ExecutionPlan>>> {
        Ok(self
            .input
            .repartitioned(target_partitions, config)?
            .map(|input| without_output_ordering_with_sort_input(input, self.sort_input.clone())))
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> DataFusionResult<Option<Arc<dyn ExecutionPlan>>> {
        let Some(input) = self.input.try_swapping_with_projection(projection)? else {
            return Ok(None);
        };

        let sort_input = match &self.sort_input {
            Some((column, alternative)) => alternative
                .try_swapping_with_projection(projection)?
                .map(|alternative| (column.clone(), alternative)),
            None => None,
        };

        Ok(Some(without_output_ordering_with_sort_input(
            input, sort_input,
        )))
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> DataFusionResult<FilterDescription> {
        FilterDescription::from_children(parent_filters, &self.children())
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> DataFusionResult<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        let Some((_, input)) = self
            .sort_input
            .as_ref()
            .filter(|(column, _)| sort_starts_with_desc_column(order, column))
        else {
            return Ok(SortOrderPushdownResult::Unsupported);
        };
        Ok(SortOrderPushdownResult::Inexact {
            inner: Arc::clone(input),
        })
    }
}

fn sort_starts_with_desc_column(order: &[PhysicalSortExpr], column: &str) -> bool {
    order.first().is_some_and(|sort| {
        sort.options.descending
            && sort
                .expr
                .downcast_ref::<PhysicalColumn>()
                .is_some_and(|expr| expr.name() == column)
    })
}

fn timestamp_sort_key(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::TimestampSecond(Some(value), _) => Some(i128::from(*value) * 1_000_000_000),
        ScalarValue::TimestampMillisecond(Some(value), _) => Some(i128::from(*value) * 1_000_000),
        ScalarValue::TimestampMicrosecond(Some(value), _) => Some(i128::from(*value) * 1_000),
        ScalarValue::TimestampNanosecond(Some(value), _) => Some(i128::from(*value)),
        _ => None,
    }
}

/// Flatten balanced scan groups into one lazy stream ordered by the exact
/// maximum stream timestamp of each file. The outer TopK remains responsible
/// for correctness when file time ranges overlap.
pub fn topk_time_file_group(
    partitions: &[Vec<PartitionedFile>],
    time_column_index: usize,
) -> Option<Vec<FileGroup>> {
    let mut files = partitions.iter().flatten().cloned().collect_vec();
    if files.len() < 2 {
        return None;
    }

    let keys = files
        .iter()
        .map(|file| {
            let statistics = file.statistics.as_ref()?;
            let column = statistics.column_statistics.get(time_column_index)?;
            let Precision::Exact(maximum) = &column.max_value else {
                return None;
            };
            timestamp_sort_key(maximum)
        })
        .collect::<Option<Vec<_>>>()?;
    files = files
        .into_iter()
        .zip(keys)
        .sorted_by_key(|(_, maximum)| Reverse(*maximum))
        .map(|(file, _)| file)
        .collect();

    Some(vec![FileGroup::new(files)])
}

impl StandardTableProvider {
    #[allow(clippy::too_many_arguments)]
    async fn create_parquet_physical_plan(
        &self,
        execution_plans: &mut Vec<Arc<dyn ExecutionPlan>>,
        object_store_url: ObjectStoreUrl,
        partitions: Vec<Vec<PartitionedFile>>,
        statistics: Statistics,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
        state: &dyn Session,
        time_partition: Option<String>,
        output_ordered_by_time: bool,
    ) -> Result<(), DataFusionError> {
        let (file_format, file_source) = build_scan_components(
            self.data_format.as_ref(),
            &object_store_url,
            self.schema.clone(),
            filters,
            state,
        )?;

        let time_column = time_partition.as_deref().unwrap_or(DEFAULT_TIMESTAMP_KEY);
        let topk_file_groups = self
            .schema
            .index_of(time_column)
            .ok()
            .filter(|index| projection.is_none_or(|projection| projection.contains(index)))
            .and_then(|index| topk_time_file_group(&partitions, index));

        // create file groups from vec file partitions
        let file_groups = partitions.into_iter().map(FileGroup::new).collect_vec();

        // Unit scans must not initialize the global server or parse its CLI.
        #[cfg(test)]
        let batch_size: usize = state.config_options().execution.batch_size.into();
        #[cfg(not(test))]
        let batch_size = PARSEABLE.options.execution_batch_size;

        let mut conf_builder =
            FileScanConfigBuilder::new(object_store_url.clone(), file_source.clone())
                .with_statistics(statistics.clone())
                .with_batch_size(Some(batch_size))
                .with_constraints(Constraints::default())
                .with_file_groups(file_groups);

        if output_ordered_by_time {
            let sort_expr = PhysicalSortExpr {
                expr: col(time_column, &self.schema)?,
                options: SortOptions {
                    descending: true,
                    nulls_first: false,
                },
            };
            conf_builder = conf_builder
                .with_preserve_order(true)
                .with_output_ordering(vec![LexOrdering::new([sort_expr]).unwrap()]);
        }

        // Set projection if provided
        if let Some(proj_indices) = projection {
            conf_builder = conf_builder.with_projection_indices(Some(proj_indices.to_vec()))?;
        }

        // Set limit if provided
        if let Some(lim) = limit {
            conf_builder = conf_builder.with_limit(Some(lim));
        }

        let conf = conf_builder.build();

        // create the execution plan
        let plan = file_format
            .create_physical_plan(
                state,
                // .as_any().downcast_ref::<SessionState>().unwrap(), // Remove this when ParquetFormat catches up
                conf,
            )
            .await?;

        let sort_input = if let Some(file_groups) = topk_file_groups {
            let mut builder = FileScanConfigBuilder::new(object_store_url, file_source)
                .with_statistics(statistics)
                .with_batch_size(Some(batch_size))
                .with_constraints(Constraints::default())
                .with_file_groups(file_groups)
                // Keep one sequential file stream. Its order is only a
                // TopK search preference; no output ordering is claimed.
                .with_preserve_order(true)
                .with_output_partitioning(Some(Partitioning::UnknownPartitioning(1)));
            // An exact filter below may reference columns omitted from the
            // query output. In that case FilterExecBuilder applies projection
            // after filtering and retains every predicate column in the scan.
            if filters.is_empty()
                && let Some(proj_indices) = projection
            {
                builder = builder.with_projection_indices(Some(proj_indices.to_vec()))?;
            }
            if let Some(lim) = limit {
                builder = builder.with_limit(Some(lim));
            }
            let alternative = file_format
                .create_physical_plan(state, builder.build())
                .await?;
            // The primary branch may absorb an inexact logical filter during
            // physical filter pushdown. The alternative branch is not an
            // execution-plan child and therefore does not participate in that
            // rewrite. Retain an exact filter on the alternative itself so
            // selecting it during sort pushdown can never drop predicates.
            let alternative: Arc<dyn ExecutionPlan> =
                if let Some(expr) = conjunction(filters.to_vec()) {
                    let predicate = create_physical_expr(
                        &expr,
                        &alternative.schema().as_ref().clone().to_dfschema()?,
                        state.execution_props(),
                        &PhysicalPlanningContext::default(),
                    )?;
                    Arc::new(
                        FilterExecBuilder::new(predicate, alternative)
                            .apply_projection(projection.map(<[usize]>::to_vec))?
                            .build()?,
                    )
                } else {
                    alternative
                };
            Some((time_column.to_owned(), alternative))
        } else {
            None
        };

        execution_plans.push(without_output_ordering_with_sort_input(plan, sort_input));

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn get_hottier_exectuion_plan(
        &self,
        execution_plans: &mut Vec<Arc<dyn ExecutionPlan>>,
        hot_tier_manager: &HotTierManager,
        manifest_files: &mut Vec<File>,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
        state: &dyn Session,
        time_partition: Option<String>,
    ) -> Result<(), DataFusionError> {
        let hot_tier_files = hot_tier_manager
            .get_hot_tier_manifest_files(manifest_files)
            .await
            .map_err(|err| DataFusionError::External(Box::new(err)))?;

        increment_files_scanned_in_hottier_by_date(
            hot_tier_files.len() as u64,
            &chrono::Utc::now().date_naive().to_string(),
            self.tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
            &self.stream,
        );

        let hot_tier_files: Vec<File> = hot_tier_files
            .into_iter()
            .map(|mut file| {
                let disk_path = hot_tier_manager
                    .disk_path(&file.file_path)
                    .map_err(|error| DataFusionError::External(Box::new(error)))?;
                #[cfg(windows)]
                {
                    file.file_path = object_store::path::Path::from_absolute_path(disk_path)
                        .map_err(|error| DataFusionError::External(Box::new(error)))?
                        .to_string();
                }
                #[cfg(not(windows))]
                {
                    file.file_path = disk_path.to_string_lossy().into_owned();
                }
                Ok(file)
            })
            .collect::<Result<_, DataFusionError>>()?;

        let (partitioned_files, statistics, output_ordered_by_time) = self.partitioned_files(
            hot_tier_files,
            state.config_options().execution.target_partitions,
            true,
            time_partition.as_deref().unwrap_or(DEFAULT_TIMESTAMP_KEY),
        );

        self.create_parquet_physical_plan(
            execution_plans,
            ObjectStoreUrl::parse("file:///").unwrap(),
            partitioned_files,
            statistics,
            projection,
            filters,
            limit,
            state,
            time_partition.clone(),
            output_ordered_by_time,
        )
        .await?;

        Ok(())
    }

    /// Create an execution plan over the records in arrows and parquet that are still in staging, awaiting push to object storage.
    /// `committed` holds the manifest paths of the query's snapshot files: a staged file
    /// among them is read from the object store instead.
    #[allow(clippy::too_many_arguments)]
    async fn get_staging_execution_plan(
        &self,
        execution_plans: &mut Vec<Arc<dyn ExecutionPlan>>,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
        state: &dyn Session,
        time_partition: Option<&String>,
        committed: &HashSet<&str>,
        snapshot: StagingSnapshot,
    ) -> Result<(), DataFusionError> {
        let (arrow_files, partitioned_files) = snapshot.pin(Some((&self.tenant_id, committed)))?;
        if !arrow_files.is_empty() {
            let predicate = match conjunction(staging_filters(filters)) {
                Some(expr) => Some(create_physical_expr(
                    &expr,
                    &self.schema.as_ref().clone().to_dfschema()?,
                    state.execution_props(),
                    &PhysicalPlanningContext::default(),
                )?),
                None => None,
            };

            // Result ordering is a logical-query requirement. Event-list
            // queries receive an explicit default p_timestamp sort before
            // physical planning; aggregate/time-series queries stay
            // unordered. Do not impose a staging-only order here because it
            // cannot provide global ordering across the other scan sources.
            execution_plans.push(staging_arrow_exec(
                arrow_files,
                self.schema.clone(),
                predicate,
                projection,
                limit,
            )?);
        }

        if partitioned_files.is_empty() {
            return Ok(());
        }

        let object_store_url = "file:///";
        // Same rounded end as the mem scan, so both staging sources agree.
        self.create_parquet_physical_plan(
            execution_plans,
            ObjectStoreUrl::parse(object_store_url).unwrap(),
            vec![partitioned_files],
            Statistics::new_unknown(&self.schema),
            projection,
            &staging_filters(filters),
            limit,
            state,
            time_partition.cloned(),
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn legacy_listing_table(
        &self,
        execution_plans: &mut Vec<Arc<dyn ExecutionPlan>>,
        glob_storage: Arc<dyn ObjectStorage>,
        time_filters: &[PartialTimeFilter],
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<(), DataFusionError> {
        ListingTableBuilder::new(self.stream.to_owned())
            .populate_via_listing(glob_storage.clone(), time_filters)
            .and_then(|builder| async {
                let table =
                    builder.build(self.schema.clone(), |x| glob_storage.query_prefixes(x))?;
                if let Some(table) = table {
                    let plan = table.scan(state, projection, filters, limit).await?;
                    execution_plans.push(without_output_ordering(plan));
                }

                Ok(())
            })
            .await?;

        Ok(())
    }

    /// `staging` holds staging plans, newest first; with a limit each is read in
    /// turn ahead of `execution_plans`.
    fn final_plan(
        &self,
        staging: Vec<Arc<dyn ExecutionPlan>>,
        execution_plans: Vec<Arc<dyn ExecutionPlan>>,
        projection: Option<&[usize]>,
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        if let Some(plan) = staging_first_or_union(staging, execution_plans, limit)? {
            return Ok(plan);
        }
        let schema = match projection {
            Some(projection) => Arc::new(self.schema.project(projection)?),
            None => self.schema.to_owned(),
        };
        Ok(Arc::new(EmptyExec::new(schema)))
    }

    fn partitioned_files(
        &self,
        manifest_files: Vec<File>,
        target_partitions: usize,
        _is_hot_tier: bool,
        time_column: &str,
    ) -> (
        Vec<Vec<PartitionedFile>>,
        datafusion::common::Statistics,
        bool,
    ) {
        partitioned_files(
            &self.schema,
            &self.tenant_id,
            manifest_files,
            target_partitions,
            _is_hot_tier,
            time_column,
        )
    }
}

#[derive(Default)]
struct AggregatedColumnStatistics {
    range: Option<TypedStatistics>,
    null_count: Option<u64>,
    present_rows: u64,
    uncompressed_size: u64,
}

fn manifest_file_statistics(
    schema: &SchemaRef,
    schema_indices: &HashMap<&str, usize>,
    file: &File,
) -> Statistics {
    // A missing top-level entry may represent a nested Parquet leaf such as
    // `tags.list.element`, not an all-null `tags` column. Keep unknown stats
    // until the manifest can distinguish nested fields from absent fields.
    let mut column_statistics =
        vec![datafusion::common::ColumnStatistics::default(); schema.fields().len()];
    for column in &file.columns {
        let Some(index) = schema_indices.get(column.name.as_str()).copied() else {
            continue;
        };
        let min_max = column
            .stats
            .clone()
            .and_then(|stats| stats.min_max_as_scalar(schema.field(index).data_type()));
        column_statistics[index] = datafusion::common::ColumnStatistics {
            null_count: column
                .null_count
                .map_or(Precision::Absent, |count| Precision::Exact(count as usize)),
            min_value: min_max
                .as_ref()
                .map_or(Precision::Absent, |(min, _)| Precision::Exact(min.clone())),
            max_value: min_max.map_or(Precision::Absent, |(_, max)| Precision::Exact(max)),
            distinct_count: Precision::Absent,
            sum_value: Precision::Absent,
            byte_size: Precision::Exact(column.uncompressed_size as usize),
        };
    }
    Statistics {
        num_rows: Precision::Exact(file.num_rows as usize),
        total_byte_size: Precision::Exact(
            file.columns
                .iter()
                .map(|column| column.uncompressed_size as usize)
                .sum(),
        ),
        column_statistics,
    }
}

struct ManifestPruningStatistics<'a> {
    files: &'a [File],
    schema: &'a SchemaRef,
}

impl ManifestPruningStatistics<'_> {
    fn bounds(&self, column: &DFColumn, use_max: bool) -> Option<ArrayRef> {
        let field = self.schema.field_with_name(&column.name).ok()?;
        let null = ScalarValue::try_from(field.data_type()).ok()?;
        let mut any_known = false;
        let values = self.files.iter().map(|file| {
            let value = file
                .columns
                .iter()
                .find(|candidate| candidate.name == column.name)
                .and_then(|candidate| candidate.stats.clone())
                .and_then(|stats| stats.min_max_as_scalar(field.data_type()))
                .map(|(min, max)| if use_max { max } else { min });
            any_known |= value.is_some();
            value.unwrap_or_else(|| null.clone())
        });
        let array = ScalarValue::iter_to_array(values).ok()?;
        any_known.then_some(array)
    }
}

impl PruningStatistics for ManifestPruningStatistics<'_> {
    fn min_values(&self, column: &DFColumn) -> Option<ArrayRef> {
        self.bounds(column, false)
    }

    fn max_values(&self, column: &DFColumn) -> Option<ArrayRef> {
        self.bounds(column, true)
    }

    fn num_containers(&self) -> usize {
        self.files.len()
    }

    fn null_counts(&self, column: &DFColumn) -> Option<ArrayRef> {
        let mut any_known = false;
        let values = self.files.iter().map(|file| {
            let value = file
                .columns
                .iter()
                .find(|candidate| candidate.name == column.name)
                .and_then(|candidate| candidate.null_count);
            any_known |= value.is_some();
            value
        });
        let array: ArrayRef = Arc::new(UInt64Array::from_iter(values));
        any_known.then_some(array)
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        Some(Arc::new(UInt64Array::from_iter_values(
            self.files.iter().map(|file| file.num_rows),
        )))
    }

    fn contained(
        &self,
        _column: &DFColumn,
        _values: &HashSet<ScalarValue>,
    ) -> Option<BooleanArray> {
        None
    }
}

fn prune_manifest_files(
    manifest_files: Vec<File>,
    filters: &[Expr],
    schema: &SchemaRef,
    state: &dyn Session,
) -> Vec<File> {
    let Some(expr) = conjunction(filters.to_vec()) else {
        return manifest_files;
    };
    let predicate = schema
        .as_ref()
        .clone()
        .to_dfschema()
        .and_then(|schema| {
            create_physical_expr(
                &expr,
                &schema,
                state.execution_props(),
                &PhysicalPlanningContext::default(),
            )
        })
        .and_then(|predicate| {
            PruningPredicateBuilder::new()
                .with_file_schema(schema.clone())
                .with_max_in_list_size(state.config_options().execution.parquet.max_in_list_size)
                .try_build(predicate)
        });
    let Ok(predicate) = predicate else {
        tracing::debug!("Could not build manifest pruning predicate");
        return manifest_files;
    };
    let statistics = ManifestPruningStatistics {
        files: &manifest_files,
        schema,
    };
    let Ok(keep) = predicate.prune(&statistics) else {
        tracing::debug!("Could not evaluate manifest pruning predicate");
        return manifest_files;
    };

    manifest_files
        .into_par_iter()
        .zip(keep)
        .filter_map(|(file, keep)| keep.then_some(file))
        .collect()
}

#[inline(always)]
pub fn partitioned_files(
    schema: &SchemaRef,
    tenant_id: &Option<String>,
    manifest_files: Vec<File>,
    target_partitions: usize,
    _is_hot_tier: bool,
    _time_column: &str,
) -> (
    Vec<Vec<PartitionedFile>>,
    datafusion::common::Statistics,
    bool,
) {
    let file_groups = balanced_file_groups(manifest_files, target_partitions);
    let schema_indices: HashMap<_, _> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| (field.name().as_str(), index))
        .collect();
    // Writer metadata does not prove intra-file order, even for a single file.
    let output_ordered_by_time = false;
    let mut partitioned_files = Vec::with_capacity(file_groups.len());
    let mut column_statistics = HashMap::<String, AggregatedColumnStatistics>::new();
    let mut count = 0;
    let mut total_byte_size = 0usize;
    let mut file_count = 0u64;
    for group in file_groups {
        let mut partition = Vec::with_capacity(group.len());
        for file in group {
            let file_statistics = manifest_file_statistics(schema, &schema_indices, &file);
            let File {
                file_path,
                num_rows,
                columns,
                file_size,
                ..
            } = file;

            // Track billing metrics for files scanned in query
            file_count += 1;

            // object_store::path::Path doesn't automatically deal with Windows path separators
            // to do that, we are using from_absolute_path() which takes into consideration the underlying filesystem
            // before sending the file path to PartitionedFile
            // the github issue- https://github.com/parseablehq/parseable/issues/824
            // For some reason, the `from_absolute_path()` doesn't work for macos, hence the ugly solution
            // TODO: figure out an elegant solution to this
            #[cfg(windows)]
            let file_path = {
                if !_is_hot_tier && PARSEABLE.storage.name() == "drive" {
                    object_store::path::Path::from_absolute_path(file_path)
                        .unwrap()
                        .to_string()
                } else {
                    file_path
                }
            };
            let pf = PartitionedFile::new(file_path, file_size)
                .with_statistics(Arc::new(file_statistics));
            partition.push(pf);

            columns.into_iter().for_each(|col| {
                total_byte_size = total_byte_size.saturating_add(col.uncompressed_size as usize);
                column_statistics
                    .entry(col.name)
                    .and_modify(|aggregate| {
                        aggregate.range = aggregate
                            .range
                            .take()
                            .zip(col.stats.clone())
                            .and_then(|(stats, col_stats)| stats.update(col_stats));
                        aggregate.null_count = aggregate
                            .null_count
                            .zip(col.null_count)
                            .map(|(left, right)| left.saturating_add(right));
                        aggregate.present_rows = aggregate.present_rows.saturating_add(num_rows);
                        aggregate.uncompressed_size = aggregate
                            .uncompressed_size
                            .saturating_add(col.uncompressed_size);
                    })
                    .or_insert_with(|| AggregatedColumnStatistics {
                        range: col.stats,
                        null_count: col.null_count,
                        present_rows: num_rows,
                        uncompressed_size: col.uncompressed_size,
                    });
            });
            count += num_rows;
        }
        partitioned_files.push(partition);
    }
    let statistics = schema
        .fields()
        .iter()
        .map(|field| {
            let Some(stats) = column_statistics.get(field.name()) else {
                return datafusion::common::ColumnStatistics::default();
            };
            let min_max = stats
                .range
                .clone()
                .and_then(|range| range.min_max_as_scalar(field.data_type()));
            // Missing entries are ambiguous for nested fields, so aggregate
            // null counts are exact only when every row had this exact name.
            let null_count = (stats.present_rows == count)
                .then_some(stats.null_count)
                .flatten();
            datafusion::common::ColumnStatistics {
                null_count: null_count
                    .map_or(Precision::Absent, |count| Precision::Exact(count as usize)),
                max_value: min_max
                    .as_ref()
                    .map_or(Precision::Absent, |(_, max)| Precision::Exact(max.clone())),
                min_value: min_max.map_or(Precision::Absent, |(min, _)| Precision::Exact(min)),
                distinct_count: Precision::Absent,
                sum_value: Precision::Absent,
                byte_size: Precision::Exact(stats.uncompressed_size as usize),
            }
        })
        .collect();

    let statistics = datafusion::common::Statistics {
        num_rows: Precision::Exact(count as usize),
        total_byte_size: Precision::Exact(total_byte_size),
        column_statistics: statistics,
    };

    // Track billing metrics for query scan
    let current_date = chrono::Utc::now().date_naive().to_string();
    increment_files_scanned_in_query_by_date(
        file_count,
        &current_date,
        tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
    );

    (partitioned_files, statistics, output_ordered_by_time)
}

#[allow(clippy::too_many_arguments)]
pub async fn collect_from_snapshot(
    snapshot: &Snapshot,
    time_filters: &[PartialTimeFilter],
    filters: &[Expr],
    limit: Option<usize>,
    stream_name: &str,
    tenant_id: &Option<String>,
    schema: &SchemaRef,
    state: &dyn Session,
    time_partition: Option<&str>,
) -> Result<Vec<File>, DataFusionError> {
    let manifest_files = snapshot_files(snapshot, time_filters, stream_name, tenant_id).await?;
    Ok(select_snapshot_files(
        manifest_files,
        filters,
        limit,
        schema,
        state,
        time_partition,
    ))
}

/// Every file the snapshot's manifests in the time range list, newest first,
/// before pruning or limiting.
pub async fn snapshot_files(
    snapshot: &Snapshot,
    time_filters: &[PartialTimeFilter],
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<Vec<File>, DataFusionError> {
    // Manifest fetches are one object store GET each and are pure round trip
    // latency, so run them concurrently instead of serially. `buffered` keeps
    // the snapshot ordering, which the `rev()` below depends on.
    let manifest_files = futures_util::stream::iter(snapshot.manifests(time_filters))
        .map(|manifest_item| {
            let ManifestItem {
                time_lower_bound,
                time_upper_bound,
                manifest_path,
                ..
            } = manifest_item;
            async move {
                let manifest_opt = PARSEABLE
                    .metastore
                    .get_manifest(
                        stream_name,
                        time_lower_bound,
                        time_upper_bound,
                        Some(manifest_path),
                        tenant_id,
                    )
                    .await
                    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
                if manifest_opt.is_none() {
                    tracing::warn!(
                        "Manifest missing for stream={} [{:?} - {:?}]",
                        stream_name,
                        time_lower_bound,
                        time_upper_bound
                    );
                }
                Ok::<_, DataFusionError>(manifest_opt)
            }
        })
        .buffered(MANIFEST_FETCH_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;

    Ok(manifest_files
        .into_iter()
        .flatten()
        .flat_map(|manifest| manifest.files)
        .rev()
        .collect())
}

/// The files of `snapshot_files` a query must read: pruned by `filters`, then cut
/// at `limit`.
pub fn select_snapshot_files(
    manifest_files: Vec<File>,
    filters: &[Expr],
    limit: Option<usize>,
    schema: &SchemaRef,
    state: &dyn Session,
    time_partition: Option<&str>,
) -> Vec<File> {
    let manifest_files = prune_manifest_files(manifest_files, filters, schema, state);
    limit_manifest_files(manifest_files, filters, limit, time_partition)
}

/// Statistics pruning, then file-level limit pruning, over files already read
/// from manifests (newest first). For callers that read manifests themselves.
pub fn prune_and_limit_manifest_files(
    manifest_files: Vec<File>,
    filters: &[Expr],
    limit: Option<usize>,
    schema: &SchemaRef,
    state: &dyn Session,
    time_partition: Option<&str>,
) -> Vec<File> {
    let manifest_files = prune_manifest_files(manifest_files, filters, schema, state);
    limit_manifest_files(manifest_files, filters, limit, time_partition)
}

fn limit_manifest_files(
    mut manifest_files: Vec<File>,
    filters: &[Expr],
    limit: Option<usize>,
    time_partition: Option<&str>,
) -> Vec<File> {
    // Pruning only rules out files that cannot match. Count a file towards the
    // limit only for rows its statistics prove will satisfy every filter.
    if let Some(limit) = limit {
        let limit = limit as u64;
        let mut curr_limit = 0_u64;
        let mut pos = None;

        for (index, file) in manifest_files.iter().enumerate() {
            curr_limit =
                curr_limit.saturating_add(matching_rows_lower_bound(file, filters, time_partition));
            if curr_limit >= limit {
                pos = Some(index);
                break;
            }
        }

        if let Some(pos) = pos {
            manifest_files.truncate(pos + 1);
        }
    }

    manifest_files
}

fn matching_rows_lower_bound(file: &File, filters: &[Expr], time_partition: Option<&str>) -> u64 {
    let Some(first_filter) = filters.first() else {
        return file.num_rows();
    };
    let Some(column) = file.find_matching_column(first_filter) else {
        return 0;
    };
    let Some(TypedStatistics::Int(stats)) = &column.stats else {
        return 0;
    };
    if (column.name != DEFAULT_TIMESTAMP_KEY && Some(column.name.as_str()) != time_partition)
        || stats.min > stats.max
    {
        return 0;
    }

    let first_column_name = column.name.as_str();
    let matches = |value| {
        filters.iter().all(|filter| {
            let Expr::BinaryExpr(expr) = filter else {
                return false;
            };
            let Expr::Column(column) = expr.left.as_ref() else {
                return false;
            };
            if column.name != first_column_name {
                return false;
            }
            let Expr::Literal(ScalarValue::TimestampMillisecond(Some(bound), _), None) =
                expr.right.as_ref()
            else {
                return false;
            };
            match expr.op {
                Operator::Gt => value > *bound,
                Operator::GtEq => value >= *bound,
                Operator::Lt => value < *bound,
                Operator::LtEq => value <= *bound,
                _ => false,
            }
        })
    };
    let min_matches = matches(stats.min);
    let max_matches = matches(stats.max);
    if !min_matches || !max_matches {
        return if min_matches || max_matches {
            // A matching endpoint establishes one non-null row.
            file.num_rows()
                .saturating_sub(column.null_count.unwrap_or(0))
                .min(1)
        } else {
            0
        };
    }

    // Ingestion fills p_timestamp for every row. A custom time column does not
    // have that guarantee: without a null count only the endpoint is proven.
    if column.name != DEFAULT_TIMESTAMP_KEY && column.null_count.is_none() {
        return file.num_rows().min(1);
    }
    file.num_rows()
        .saturating_sub(column.null_count.unwrap_or(0))
}

#[async_trait::async_trait]
impl TableProvider for StandardTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    // skipcq: RS-R1000
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        let mut execution_plans = vec![];
        let mut staging_plans = vec![];
        let glob_storage = PARSEABLE.storage.get_object_store();

        let staging_snapshot = if matches!(PARSEABLE.options.mode, Mode::All)
            && let Ok(stream) = PARSEABLE.get_stream(&self.stream, &self.tenant_id)
        {
            Some(StagingSnapshot::new(stream).await)
        } else {
            None
        };
        let object_store_format: ObjectStoreFormat = serde_json::from_slice(
            &PARSEABLE
                .metastore
                .get_stream_json(&self.stream, false, &self.tenant_id, false)
                .await
                .map_err(|e| DataFusionError::Plan(e.to_string()))?,
        )
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;

        let time_partition = object_store_format.time_partition;
        let mut time_filters = extract_primary_filter(filters, &time_partition);
        // Only standalone reads local staging; distributed nodes don't. Checked before
        // the listing split below narrows `time_filters`.
        let read_staging =
            PARSEABLE.options.mode == Mode::All && is_within_staging_window(&time_filters);
        let mut merged_snapshot = Snapshot::default();
        if PARSEABLE.options.mode == Mode::Query || PARSEABLE.options.mode == Mode::Prism {
            let obs = PARSEABLE
                .metastore
                .get_all_stream_jsons(&self.stream, None, &self.tenant_id, false)
                .await;
            if let Ok(obs) = obs {
                for ob in obs {
                    if let Ok(object_store_format) =
                        serde_json::from_slice::<ObjectStoreFormat>(&ob)
                    {
                        let snapshot = object_store_format.snapshot;
                        for manifest in snapshot.manifest_list {
                            merged_snapshot.manifest_list.push(manifest);
                        }
                    }
                }
            }
        } else {
            merged_snapshot = object_store_format.snapshot;
        }

        // Is query timerange is overlapping with older data.
        // if true, then get listing table time filters and execution plan separately
        if is_overlapping_query(&merged_snapshot.manifest_list, &time_filters) {
            let listing_time_fiters =
                return_listing_time_filters(&merged_snapshot.manifest_list, &mut time_filters);

            if let Some(listing_time_filter) = listing_time_fiters {
                self.legacy_listing_table(
                    &mut execution_plans,
                    glob_storage.clone(),
                    &listing_time_filter,
                    state,
                    projection,
                    filters,
                    limit,
                )
                .await?;
            }
        }

        let manifest_files = snapshot_files(
            &merged_snapshot,
            &time_filters,
            &self.stream,
            &self.tenant_id,
        )
        .await?;

        if let Some(snapshot) = staging_snapshot.filter(|_| read_staging) {
            let committed: HashSet<&str> = manifest_files
                .iter()
                .map(|file| file.file_path.as_str())
                .collect();
            self.get_staging_execution_plan(
                &mut staging_plans,
                projection,
                filters,
                limit,
                state,
                time_partition.as_ref(),
                &committed,
                snapshot,
            )
            .await?;
        };

        let mut manifest_files = select_snapshot_files(
            manifest_files,
            filters,
            limit,
            &self.schema,
            state,
            time_partition.as_deref(),
        );

        if manifest_files.is_empty() {
            return self.final_plan(staging_plans, execution_plans, projection, limit);
        }

        // Hot tier data fetch
        if self.hot_tier_guarded
            && let Some(hot_tier_manager) = GLOBAL_HOTTIER.get()
            && hot_tier_manager.check_stream_hot_tier_exists(&self.stream, &self.tenant_id)
        {
            self.get_hottier_exectuion_plan(
                &mut execution_plans,
                hot_tier_manager,
                &mut manifest_files,
                projection,
                filters,
                limit,
                state,
                time_partition.clone(),
            )
            .await?;
        }
        if manifest_files.is_empty() {
            QUERY_CACHE_HIT
                .with_label_values(&[
                    &self.stream,
                    self.tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
                ])
                .inc();
            return self.final_plan(staging_plans, execution_plans, projection, limit);
        }

        let (partitioned_files, statistics, output_ordered_by_time) = self.partitioned_files(
            manifest_files,
            state.config_options().execution.target_partitions,
            false,
            time_partition.as_deref().unwrap_or(DEFAULT_TIMESTAMP_KEY),
        );

        let object_store_url = glob_storage.store_url();

        self.create_parquet_physical_plan(
            &mut execution_plans,
            ObjectStoreUrl::parse(object_store_url).unwrap(),
            partitioned_files,
            statistics,
            projection,
            filters,
            limit,
            state,
            time_partition.clone(),
            output_ordered_by_time,
        )
        .await?;

        Ok(self.final_plan(staging_plans, execution_plans, projection, limit)?)
    }

    /*
    Updated the function signature (and name)
    Now it handles multiple filters
    */
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>, DataFusionError> {
        let res_vec = filters
            .iter()
            .map(|filter| {
                if expr_in_boundary(filter) {
                    // if filter can be handled by time partiton pruning, it is exact
                    TableProviderFilterPushDown::Exact
                } else {
                    // otherwise, we still might be able to handle the filter with file
                    // level mechanisms such as Parquet row group pruning.
                    TableProviderFilterPushDown::Inexact
                }
            })
            .collect_vec();
        Ok(res_vec)
    }
}

/// Acquire before fetching manifests. Upload can publish and rename while the
/// snapshot is read, but must leave the local copy until selection finishes.
pub struct StagingSnapshot {
    stream: Arc<crate::parseable::Stream>,
    _cleanup: tokio::sync::OwnedRwLockReadGuard<()>,
}

#[derive(Debug)]
pub struct StagingArrows {
    files: Vec<PathBuf>,
    pins: Option<Arc<tempfile::TempDir>>,
}

impl From<Vec<PathBuf>> for StagingArrows {
    fn from(files: Vec<PathBuf>) -> Self {
        Self { files, pins: None }
    }
}

impl StagingArrows {
    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }
}

impl StagingSnapshot {
    pub async fn new(stream: Arc<crate::parseable::Stream>) -> Self {
        let cleanup = stream.upload_cleanup.clone().read_owned().await;
        Self {
            stream,
            _cleanup: cleanup,
        }
    }

    /// Local queries also need uploaded files absent from their earlier snapshot.
    pub fn pin(
        self,
        snapshot: Option<(&Option<String>, &HashSet<&str>)>,
    ) -> Result<(StagingArrows, Vec<PartitionedFile>), DataFusionError> {
        self.pin_with(snapshot, true, staged_file_manifest_path)
    }

    /// Flight requests exclude files in the querier's snapshot and, like local
    /// queries, include uploaded files that snapshot predates. Without a
    /// snapshot, uploaded files stay hidden.
    pub fn pin_for_flight(
        self,
        tenant: &Option<String>,
        committed: Option<&HashSet<String>>,
    ) -> Result<(StagingArrows, Vec<PartitionedFile>), DataFusionError> {
        let paths = committed.map(|paths| paths.iter().map(String::as_str).collect());
        self.pin_with(
            paths.as_ref().map(|paths| (tenant, paths)),
            true,
            staged_file_manifest_path,
        )
    }

    fn pin_with(
        self,
        snapshot: Option<(&Option<String>, &HashSet<&str>)>,
        include_uploaded: bool,
        manifest_path: impl Fn(
            &str,
            &std::path::Path,
            &Option<String>,
            &Option<String>,
        ) -> Option<String>,
    ) -> Result<(StagingArrows, Vec<PartitionedFile>), DataFusionError> {
        let stream = &self.stream;
        let custom_partition = stream.get_custom_partition();
        // DiskWriter finalizes .arrows.part under the writer lock.
        let _writer = stream
            .writer
            .lock()
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;
        let _paths = stream.staging_paths.lock();
        let (mut arrows, mut data) = stream.query_files();
        if let Some((tenant, committed)) = snapshot {
            if include_uploaded {
                data.extend(stream.uploaded_data_files());
            }
            data.retain(|file| {
                manifest_path(&stream.stream_name, file, &custom_partition, tenant)
                    .is_none_or(|path| !committed.contains(path.as_str()))
            });
        }
        if arrows.is_empty() && data.is_empty() {
            return Ok((arrows.into(), Vec::new()));
        }

        // Hard links survive moves and unlinks without opening every file.
        // Each lazy scan owns the directory until its last plan reference drops.
        let pins = Arc::new(
            tempfile::Builder::new()
                .prefix(".query-pins-")
                .tempdir_in(&stream.data_path)?,
        );
        for (idx, path) in arrows.iter_mut().enumerate() {
            let target = pins.path().join(format!("{idx}.arrows"));
            std::fs::hard_link(&*path, &target)?;
            *path = target;
        }
        data.sort_unstable_by(|a, b| b.cmp(a));
        let mut files = Vec::with_capacity(data.len());
        for path in data {
            let target = pins
                .path()
                .join(path.file_name().expect("listed staging file"));
            std::fs::hard_link(&path, &target)?;
            files.push(
                PartitionedFile::new(target.display().to_string(), target.metadata()?.len())
                    .with_extension(pins.clone()),
            );
        }
        Ok((
            StagingArrows {
                files: arrows,
                pins: Some(pins),
            },
            files,
        ))
    }
}

/// Streams one staging arrow file, adapted to the table schema. Stops at a torn
/// tail (file still being written), skips batches that don't fit the schema, and
/// yields nothing if the file was renamed or converted since listing.
#[derive(Debug)]
struct StagingArrowPartition {
    _pins: Option<Arc<tempfile::TempDir>>,
    path: PathBuf,
    schema: SchemaRef,
}

impl PartitionStream for StagingArrowPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = self.schema.clone();
        let path = self.path.clone();

        let reader = std::fs::File::open(&path)
            .map_err(Into::into)
            .and_then(|file| StreamReader::try_new(BufReader::new(file), None));
        let batches: Box<dyn Iterator<Item = _> + Send> = match reader {
            Ok(reader) => {
                let tail_path = path.clone();
                Box::new(
                    reader
                        .map_while(move |batch| {
                            batch
                                .inspect_err(|e| {
                                    tracing::debug!(path = ?tail_path, "stopping staging read: {e}")
                                })
                                .ok()
                        })
                        .filter_map(move |batch| {
                            adapt_batch_fallible(schema.clone(), &batch)
                                .inspect_err(|e| {
                                    tracing::warn!(?path, "skipping staging batch: {e}")
                                })
                                .ok()
                        })
                        .map(Ok),
                )
            }
            Err(e) => {
                tracing::debug!(?path, "skipping staging file: {e}");
                Box::new(std::iter::empty())
            }
        };

        Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            futures_util::stream::iter(batches),
        ))
    }
}

/// Scan of staging arrow files (`.arrows` and in-progress `.arrows.part`), one
/// partition per file. `predicate` is applied before `projection`, so it may
/// reference columns outside the projection. `limit` is only pushed when there is
/// no predicate.
pub fn staging_arrow_exec(
    files: impl Into<StagingArrows>,
    schema: SchemaRef,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    projection: Option<&[usize]>,
    limit: Option<usize>,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let StagingArrows { files, pins } = files.into();
    let partitions = files
        .into_iter()
        .map(|path| {
            Arc::new(StagingArrowPartition {
                _pins: pins.clone(),
                path,
                schema: schema.clone(),
            }) as Arc<dyn PartitionStream>
        })
        .collect();

    let Some(predicate) = predicate else {
        return Ok(Arc::new(StreamingTableExec::try_new(
            schema,
            partitions,
            projection,
            [],
            false,
            limit,
        )?));
    };

    let scan = Arc::new(StreamingTableExec::try_new(
        schema,
        partitions,
        None,
        [],
        false,
        None,
    )?);
    Ok(Arc::new(
        FilterExecBuilder::new(predicate, scan)
            .apply_projection(projection.map(<[usize]>::to_vec))?
            .build()?,
    ))
}

/// Staging arrow scan sorted newest first on `time_column` for a pushed-down bare
/// limit. Unlimited scans, empty projections (e.g. `count(*)`), and schemas without
/// the time column stay unsorted because their consumers do not benefit from order.
pub fn sorted_staging_arrow_exec(
    files: impl Into<StagingArrows>,
    schema: SchemaRef,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    projection: Option<&[usize]>,
    limit: Option<usize>,
    time_column: &str,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    if limit.is_none() {
        return staging_arrow_exec(files, schema, predicate, projection, None);
    }
    let time_idx = match (schema.index_of(time_column), projection) {
        (Ok(idx), None) => idx,
        (Ok(idx), Some(projection)) if !projection.is_empty() => idx,
        _ => return staging_arrow_exec(files, schema, predicate, projection, limit),
    };

    // Scan the time column too when the projection drops it.
    let mut scan_projection = projection.map(<[usize]>::to_vec);
    let mut drop_time = false;
    if let Some(cols) = scan_projection.as_mut()
        && !cols.contains(&time_idx)
    {
        cols.push(time_idx);
        drop_time = true;
    }

    let scan = staging_arrow_exec(files, schema, predicate, scan_projection.as_deref(), None)?;
    let scan_schema = scan.schema();
    let ordering = LexOrdering::new(vec![PhysicalSortExpr {
        expr: col(time_column, &scan_schema)?,
        options: SortOptions {
            descending: true,
            nulls_first: false,
        },
    }])
    .expect("one sort expression");
    // One partition per file: sort each, then merge into one newest-first stream.
    let sorted_files = SortExec::new(ordering.clone(), scan)
        .with_preserve_partitioning(true)
        .with_fetch(limit);
    let merged =
        SortPreservingMergeExec::new(ordering.clone(), Arc::new(sorted_files)).with_fetch(limit);
    let sorted: Arc<dyn ExecutionPlan> = StagingOrderExec::new(Arc::new(merged), ordering);
    if !drop_time {
        return Ok(sorted);
    }

    let exprs = scan_schema
        .fields()
        .iter()
        .take(scan_schema.fields().len() - 1)
        .map(|field| Ok((col(field.name(), &scan_schema)?, field.name().clone())))
        .collect::<Result<Vec<_>, DataFusionError>>()?;
    Ok(Arc::new(ProjectionExec::try_new(exprs, sorted)?))
}

/// Passthrough that retains newest-first staging order for a pushed-down bare
/// limit even when the SQL query has no explicit `ORDER BY`.
#[derive(Debug)]
struct StagingOrderExec {
    input: Arc<dyn ExecutionPlan>,
    ordering: LexOrdering,
    properties: Arc<PlanProperties>,
}

impl StagingOrderExec {
    fn new(input: Arc<dyn ExecutionPlan>, ordering: LexOrdering) -> Arc<Self> {
        let properties = Arc::clone(input.properties());
        Arc::new(Self {
            input,
            ordering,
            properties,
        })
    }
}

impl DisplayAs for StagingOrderExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "StagingOrderExec: [{}]", self.ordering)
    }
}

impl ExecutionPlan for StagingOrderExec {
    fn name(&self) -> &str {
        "StagingOrderExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(
                "StagingOrderExec requires one child".to_owned(),
            ));
        }
        Ok(Self::new(children.remove(0), self.ordering.clone()))
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![Some(OrderingRequirements::from(self.ordering.clone()))]
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
}

/// Joins scan plans. Without a limit: one union, all read in parallel. With a
/// limit: each staging plan in order, then the rest, so the newest rows fill the
/// limit and older sources are only read when staging falls short.
pub fn staging_first_or_union(
    staging: Vec<Arc<dyn ExecutionPlan>>,
    rest: Vec<Arc<dyn ExecutionPlan>>,
    limit: Option<usize>,
) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
    fn union(mut plans: Vec<Arc<dyn ExecutionPlan>>) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if plans.len() == 1 {
            return Ok(plans.remove(0));
        }
        SortPushdownUnionExec::try_new(plans)
    }

    if limit.is_none() {
        let plans: Vec<_> = staging.into_iter().chain(rest).collect();
        return match plans.len() {
            0 => Ok(None),
            _ => union(plans).map(Some),
        };
    }
    let mut steps = staging;
    if !rest.is_empty() {
        steps.push(union(rest)?);
    }
    match steps.len() {
        0 => Ok(None),
        1 => Ok(steps.pop()),
        _ => Ok(Some(StagingFirstExec::new(steps))),
    }
}

/// Reads its children one after another into a single partition; a child is
/// only started once the previous one is done. Each child's own partitions are
/// still read in parallel.
#[derive(Debug)]
struct StagingFirstExec {
    children: Vec<Arc<dyn ExecutionPlan>>,
    properties: Arc<PlanProperties>,
}

impl StagingFirstExec {
    fn new(children: Vec<Arc<dyn ExecutionPlan>>) -> Arc<Self> {
        // Some callers execute without the optimizer, so merge partitions here.
        let children: Vec<Arc<dyn ExecutionPlan>> = children
            .into_iter()
            .map(|child| {
                if child.output_partitioning().partition_count() > 1 {
                    Arc::new(CoalescePartitionsExec::new(child)) as Arc<dyn ExecutionPlan>
                } else {
                    child
                }
            })
            .collect();
        let properties = PlanProperties::new(
            EquivalenceProperties::new(children[0].schema()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Arc::new(Self {
            children,
            properties: Arc::new(properties),
        })
    }
}

impl DisplayAs for StagingFirstExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "StagingFirstExec")
    }
}

impl ExecutionPlan for StagingFirstExec {
    fn name(&self) -> &str {
        "StagingFirstExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.children.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Self::new(children))
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition; self.children.len()]
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "StagingFirstExec has one partition, got {partition}"
            )));
        }
        let children = self.children.clone();
        // `map` runs lazily: the next child is executed only when the previous ends.
        let stream = futures_util::stream::iter(children)
            .map(move |child| child.execute(0, Arc::clone(&context)))
            .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

#[derive(Debug, Clone)]
pub enum PartialTimeFilter {
    Low(Bound<NaiveDateTime>),
    High(Bound<NaiveDateTime>),
    Eq(NaiveDateTime),
}

impl PartialTimeFilter {
    pub fn try_from_expr(expr: &Expr, time_partition: &Option<String>) -> Option<Self> {
        let Expr::BinaryExpr(binexpr) = expr else {
            return None;
        };

        let is_p_timestamp = expr
            .column_refs()
            .iter()
            .map(|c| &c.name)
            .contains(&DEFAULT_TIMESTAMP_KEY.to_string());
        let (op, time) = extract_timestamp_bound(binexpr, time_partition)?;
        let value = match op {
            Operator::Gt => PartialTimeFilter::Low(Bound::Excluded(time)),
            Operator::GtEq => PartialTimeFilter::Low(Bound::Included(time)),
            Operator::Lt => PartialTimeFilter::High(Bound::Excluded(time)),
            Operator::LtEq => PartialTimeFilter::High(Bound::Included(time)),
            Operator::Eq => PartialTimeFilter::Eq(time),
            Operator::IsNotDistinctFrom => PartialTimeFilter::Eq(time),
            _ => return None,
        };
        if is_p_timestamp { Some(value) } else { None }
    }

    pub fn binary_expr(&self, left: Expr) -> Expr {
        let (op, right) = match self {
            PartialTimeFilter::Low(Bound::Excluded(time)) => {
                (Operator::Gt, time.and_utc().timestamp_millis())
            }
            PartialTimeFilter::Low(Bound::Included(time)) => {
                (Operator::GtEq, time.and_utc().timestamp_millis())
            }
            PartialTimeFilter::High(Bound::Excluded(time)) => {
                (Operator::Lt, time.and_utc().timestamp_millis())
            }
            PartialTimeFilter::High(Bound::Included(time)) => {
                (Operator::LtEq, time.and_utc().timestamp_millis())
            }
            PartialTimeFilter::Eq(time) => (Operator::Eq, time.and_utc().timestamp_millis()),
            _ => unimplemented!(),
        };

        Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            op,
            Box::new(Expr::Literal(
                ScalarValue::TimestampMillisecond(Some(right), None),
                None,
            )),
        ))
    }
}

fn is_overlapping_query(
    manifest_list: &[ManifestItem],
    time_filters: &[PartialTimeFilter],
) -> bool {
    // This is for backwards compatiblity. Older table format relies on listing.
    // if the start time is lower than lower bound of first file then we consider it overlapping
    let Some(first_entry_lower_bound) =
        manifest_list.iter().map(|file| file.time_lower_bound).min()
    else {
        return true;
    };

    for filter in time_filters {
        match filter {
            PartialTimeFilter::Low(Bound::Excluded(time))
            | PartialTimeFilter::Low(Bound::Included(time))
                if time < &first_entry_lower_bound.naive_utc() =>
            {
                return true;
            }
            _ => {}
        }
    }

    false
}

/// This function will accept time filters provided to the query and will split them
/// into listing time filters and manifest time filters
/// This makes parseable backwards compatible for when it did not have manifests
/// Logic-
/// The control flow will only come to this function if there exists data without manifest files
/// Two new time filter vec![] are created
/// For listing table time filters, we will use OG time filter low bound and either OG time filter upper bound
/// or manifest lower bound
/// For manifest time filter, we will manifest lower bound and OG upper bound
fn return_listing_time_filters(
    manifest_list: &[ManifestItem],
    time_filters: &mut Vec<PartialTimeFilter>,
) -> Option<Vec<PartialTimeFilter>> {
    if manifest_list.is_empty() {
        return Some(time_filters.clone());
    }

    // vec to hold timestamps for listing
    let mut vec_listing_timestamps = Vec::new();

    let mut first_entry_lower_bound = manifest_list
        .iter()
        .map(|file| file.time_lower_bound.naive_utc())
        .min()?;

    let mut new_time_filters = vec![PartialTimeFilter::Low(Bound::Included(
        first_entry_lower_bound,
    ))];

    time_filters.iter_mut().for_each(|filter| {
        match filter {
            // since we've already determined that there is a need to list tables,
            // we just need to check whether the filter's upper bound is < manifest lower bound
            PartialTimeFilter::High(Bound::Included(upper))
            | PartialTimeFilter::High(Bound::Excluded(upper)) => {
                if upper.lt(&&mut first_entry_lower_bound) {
                    // filter upper bound is less than manifest lower bound, continue using filter upper bound
                    vec_listing_timestamps.push(filter.clone());
                } else {
                    // use manifest lower bound as excluded
                    vec_listing_timestamps.push(PartialTimeFilter::High(Bound::Excluded(
                        first_entry_lower_bound,
                    )));
                }
                new_time_filters.push(filter.clone());
            }
            _ => {
                vec_listing_timestamps.push(filter.clone());
            }
        }
    });

    // update time_filters
    *time_filters = new_time_filters;

    if vec_listing_timestamps.len().gt(&0) {
        Some(vec_listing_timestamps)
    } else {
        None
    }
}

/// We should consider data in staging for queries concerning a time period,
/// ending within 5 minutes from now. e.g. If current time is 5
pub fn is_within_staging_window(time_filters: &[PartialTimeFilter]) -> bool {
    let five_minutes_back = (Utc::now() - TimeDelta::minutes(5))
        .with_second(0)
        .and_then(|x| x.with_nanosecond(0))
        .expect("zeroed value is valid")
        .naive_utc();

    if time_filters.iter().any(|filter| match filter {
        PartialTimeFilter::High(Bound::Excluded(time))
        | PartialTimeFilter::High(Bound::Included(time))
        | PartialTimeFilter::Eq(time) => time >= &five_minutes_back,
        _ => false,
    }) {
        return true;
    }

    // does it even have a higher bound
    let has_upper_bound = time_filters
        .iter()
        .any(|filter| matches!(filter, PartialTimeFilter::High(_)));

    !has_upper_bound
}

pub fn expr_in_boundary(filter: &Expr) -> bool {
    let Expr::BinaryExpr(binexpr) = filter else {
        return false;
    };
    let Some((op, time)) = extract_timestamp_bound(binexpr, &None) else {
        return false;
    };

    // this is due to knowlege of prefixes being minute long always.
    // Without a consistent partition spec this cannot be guarenteed.
    time.second() == 0
        && time.nanosecond() == 0
        && matches!(
            op,
            Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq
        )
}

pub fn extract_timestamp_bound(
    binexpr: &BinaryExpr,
    time_partition: &Option<String>,
) -> Option<(Operator, NaiveDateTime)> {
    let Expr::Literal(value, None) = binexpr.right.as_ref() else {
        return None;
    };

    let is_time_partition = match (binexpr.left.as_ref(), time_partition) {
        (Expr::Column(column), Some(time_partition)) => &column.name == time_partition,
        _ => false,
    };

    match value {
        ScalarValue::TimestampMillisecond(Some(value), _) => Some((
            binexpr.op,
            DateTime::from_timestamp_millis(*value)?.naive_utc(),
        )),
        ScalarValue::TimestampNanosecond(Some(value), _) => Some((
            binexpr.op,
            DateTime::from_timestamp_nanos(*value).naive_utc(),
        )),
        ScalarValue::Utf8(Some(str_value)) if is_time_partition => {
            match str_value.parse::<NaiveDateTime>() {
                Ok(dt) => Some((binexpr.op, dt)),
                Err(_) => None,
            }
        }
        _ => None,
    }
}

// Extract start time and end time from filter predicate
pub fn extract_primary_filter(
    filters: &[Expr],
    time_partition: &Option<String>,
) -> Vec<PartialTimeFilter> {
    filters
        .iter()
        .filter_map(|expr| {
            let mut time_filter = None;
            let _ = expr.apply(&mut |expr| {
                if let Some(time) = PartialTimeFilter::try_from_expr(expr, time_partition) {
                    time_filter = Some(time);
                    Ok(TreeNodeRecursion::Stop) // Stop further traversal
                } else {
                    Ok(TreeNodeRecursion::Jump) // Skip this node
                }
            });
            time_filter
        })
        .collect()
}

pub trait ManifestExt: ManifestFile {
    fn find_matching_column(&self, partial_filter: &Expr) -> Option<&Column> {
        let name = match partial_filter {
            Expr::BinaryExpr(binary_expr) => {
                let Expr::Column(col) = binary_expr.left.as_ref() else {
                    return None;
                };
                &col.name
            }
            _ => {
                return None;
            }
        };

        self.columns().iter().find(|col| &col.name == name)
    }

    fn can_be_pruned(&self, partial_filter: &Expr) -> bool {
        fn extract_op_scalar(expr: &Expr) -> Option<(Operator, &ScalarValue)> {
            let Expr::BinaryExpr(expr) = expr else {
                return None;
            };
            let Expr::Literal(value, None) = &*expr.right else {
                return None;
            };
            /* `BinaryExp` doesn't implement `Copy` */
            Some((expr.op, value))
        }

        let Some(col) = self.find_matching_column(partial_filter) else {
            return false;
        };

        let Some((op, value)) = extract_op_scalar(partial_filter) else {
            return false;
        };

        let Some(value) = cast_or_none(value) else {
            return false;
        };

        let Some(stats) = &col.stats else {
            return false;
        };

        !satisfy_constraints(value, op, stats).unwrap_or(true)
    }
}

impl<T: ManifestFile> ManifestExt for T {}

enum CastRes<'a> {
    Bool(bool),
    Int(i64),
    Float(f64),
    String(&'a str),
}

fn cast_or_none(scalar: &ScalarValue) -> Option<CastRes<'_>> {
    match scalar {
        ScalarValue::Null => None,
        ScalarValue::Boolean(val) => val.map(CastRes::Bool),
        ScalarValue::Float32(val) => val.map(|val| CastRes::Float(val as f64)),
        ScalarValue::Float64(val) => val.map(CastRes::Float),
        ScalarValue::Int8(val) => val.map(|val| CastRes::Int(val as i64)),
        ScalarValue::Int16(val) => val.map(|val| CastRes::Int(val as i64)),
        ScalarValue::Int32(val) => val.map(|val| CastRes::Int(val as i64)),
        ScalarValue::Int64(val) => val.map(CastRes::Int),
        ScalarValue::UInt8(val) => val.map(|val| CastRes::Int(val as i64)),
        ScalarValue::UInt16(val) => val.map(|val| CastRes::Int(val as i64)),
        ScalarValue::UInt32(val) => val.map(|val| CastRes::Int(val as i64)),
        ScalarValue::UInt64(val) => val.map(|val| CastRes::Int(val as i64)),
        ScalarValue::Utf8(val) => val.as_ref().map(|val| CastRes::String(val)),
        ScalarValue::Date32(val) => val.map(|val| CastRes::Int(val as i64)),
        ScalarValue::TimestampMillisecond(val, _) => val.map(CastRes::Int),
        _ => None,
    }
}

fn satisfy_constraints(value: CastRes, op: Operator, stats: &TypedStatistics) -> Option<bool> {
    fn matches<T: std::cmp::PartialOrd>(value: T, min: T, max: T, op: Operator) -> Option<bool> {
        let val = match op {
            Operator::Eq | Operator::IsNotDistinctFrom => value >= min && value <= max,
            Operator::Lt => value > min,
            Operator::LtEq => value >= min,
            Operator::Gt => value < max,
            Operator::GtEq => value <= max,
            _ => return None,
        };
        Some(val)
    }

    match (value, stats) {
        (CastRes::Bool(val), TypedStatistics::Bool(stats)) => {
            matches(val, stats.min, stats.max, op)
        }
        (CastRes::Int(val), TypedStatistics::Int(stats)) => matches(val, stats.min, stats.max, op),
        (CastRes::Float(val), TypedStatistics::Float(stats)) => {
            matches(val, stats.min, stats.max, op)
        }
        (CastRes::String(val), TypedStatistics::String(stats)) => {
            matches(val, &stats.min, &stats.max, op)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::{ops::Add, sync::Arc};

    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use chrono::{DateTime, Duration, NaiveDate, NaiveDateTime, NaiveTime, Utc};
    use datafusion::{
        common::stats::Precision,
        datasource::{
            TableProvider,
            empty::EmptyTable,
            listing::PartitionedFile,
            physical_plan::{FileScanConfigBuilder, FileSource},
            provider_as_source,
            source::DataSourceExec,
        },
        execution::context::{SessionConfig, SessionContext},
        execution::object_store::ObjectStoreUrl,
        logical_expr::{BinaryExpr, Operator, TableProviderFilterPushDown, TableType},
        physical_plan::{
            ExecutionPlan, displayable,
            statistics::{StatisticsArgs, StatisticsContext},
        },
        prelude::Expr,
        scalar::ScalarValue,
    };

    use crate::event::DEFAULT_TIMESTAMP_KEY;
    use crate::{
        catalog::{
            column::{Column, Int64Type, TypedStatistics, Utf8Type},
            manifest::{File, SortOrder},
            snapshot::ManifestItem,
        },
        parseable::data_format::parquet_data_format::ParquetDataFormat,
    };

    use super::{
        HotTierStreamKey, PartialTimeFilter, StandardTableProvider, balanced_file_groups,
        build_parquet_scan_components, build_parquet_scan_components_with_full_filters,
        exact_source_filters, extract_timestamp_bound, guarded_hot_tier_table_source,
        hot_tier_stream_key, is_overlapping_query, standard_table_provider,
    };

    #[test]
    fn guarded_hot_tier_source_preserves_provider_identity() {
        let source = provider_as_source(Arc::new(StandardTableProvider {
            schema: Arc::new(Schema::empty()),
            stream: "logs".to_owned(),
            tenant_id: Some("other-tenant".to_owned()),
            hot_tier_guarded: false,
            data_format: Arc::new(
                crate::parseable::data_format::parquet_data_format::ParquetDataFormat,
            ),
        }));

        assert_eq!(
            hot_tier_stream_key(&source),
            Some(HotTierStreamKey {
                tenant_id: Some("other-tenant".to_owned()),
                stream: "logs".to_owned(),
            })
        );

        let guarded_source = guarded_hot_tier_table_source(&source).unwrap();
        let guarded_provider = standard_table_provider(&guarded_source).unwrap();
        assert_eq!(guarded_provider.stream, "logs");
        assert_eq!(guarded_provider.tenant_id.as_deref(), Some("other-tenant"));
        assert!(guarded_provider.hot_tier_guarded);
    }

    #[test]
    fn hot_tier_source_rewrite_ignores_non_standard_providers() {
        let source = provider_as_source(Arc::new(EmptyTable::new(Arc::new(Schema::empty()))));

        assert!(hot_tier_stream_key(&source).is_none());
        assert!(guarded_hot_tier_table_source(&source).is_none());
    }

    fn file(path: &str, size: u64) -> File {
        File {
            file_path: path.to_owned(),
            file_size: size,
            ..File::default()
        }
    }

    fn time_sorted_file(path: &str, size: u64, min: i64, max: i64) -> File {
        File {
            file_path: path.to_owned(),
            file_size: size,
            columns: vec![Column {
                name: "p_timestamp".to_owned(),
                stats: Some(TypedStatistics::Int(Int64Type { min, max })),
                null_count: Some(0),
                uncompressed_size: 0,
                compressed_size: 0,
            }],
            sort_order_id: vec![("p_timestamp".to_owned(), SortOrder::DescNullsLast)],
            ..File::default()
        }
    }

    fn group_paths(groups: &[Vec<File>]) -> Vec<Vec<&str>> {
        groups
            .iter()
            .map(|group| group.iter().map(|file| file.file_path.as_str()).collect())
            .collect()
    }

    #[derive(Debug)]
    struct TestParquetProvider {
        schema: Arc<Schema>,
    }

    #[async_trait::async_trait]
    impl TableProvider for TestParquetProvider {
        fn schema(&self) -> Arc<Schema> {
            Arc::clone(&self.schema)
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            state: &dyn datafusion::catalog::Session,
            projection: Option<&[usize]>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            let (_, source) =
                build_parquet_scan_components(Arc::clone(&self.schema), filters, state)?;
            let mut builder =
                FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source.into())
                    .with_file(PartitionedFile::new("test.parquet", 10))
                    .with_limit(limit);
            if let Some(projection) = projection {
                builder = builder.with_projection_indices(Some(projection.to_vec()))?;
            }
            Ok(DataSourceExec::from_data_source(builder.build()))
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
            Ok(filters
                .iter()
                .map(|filter| {
                    if super::expr_in_boundary(filter) {
                        TableProviderFilterPushDown::Exact
                    } else {
                        TableProviderFilterPushDown::Inexact
                    }
                })
                .collect())
        }
    }

    #[test]
    fn parquet_scan_components_preserve_session_options() {
        let mut config = SessionConfig::new();
        let parquet = &mut config.options_mut().execution.parquet;
        parquet.pruning = false;
        parquet.pushdown_filters = true;
        parquet.reorder_filters = true;
        parquet.binary_as_string = true;
        parquet.metadata_size_hint = Some(2 * 1024 * 1024);
        parquet.enable_page_index = true;
        parquet.max_predicate_cache_size = Some(987_654);
        parquet.schema_force_view_types = true;
        let context = SessionContext::new_with_config(config);
        let state = context.state();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "p_timestamp",
            DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
            false,
        )]));

        let (format, source) =
            build_parquet_scan_components(schema, &[], &state).expect("components build");

        let format_options = format.options();
        let source_options = source.table_parquet_options();
        for options in [format_options, source_options] {
            assert!(!options.global.pruning);
            assert!(options.global.pushdown_filters);
            assert!(options.global.reorder_filters);
            assert!(options.global.binary_as_string);
            assert_eq!(options.global.metadata_size_hint, Some(2 * 1024 * 1024));
            assert!(options.global.enable_page_index);
            assert_eq!(options.global.max_predicate_cache_size, Some(987_654));
            assert!(options.global.schema_force_view_types);
        }
    }

    #[test]
    fn only_exact_time_filters_are_preinstalled_in_parquet_source() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "p_timestamp",
                DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("job", DataType::Utf8, false),
        ]));
        let exact_time = Expr::Column("p_timestamp".into()).gt_eq(Expr::Literal(
            ScalarValue::TimestampMillisecond(Some(1_672_531_200_000), None),
            None,
        ));
        let inexact_label = Expr::Column("job".into()).eq(Expr::Literal(
            ScalarValue::Utf8(Some("api".to_owned())),
            None,
        ));
        let filters = vec![exact_time.clone(), inexact_label.clone()];

        assert_eq!(exact_source_filters(&filters), vec![exact_time]);

        let context = SessionContext::new();
        let state = context.state();
        let (_, source) =
            build_parquet_scan_components(schema, &filters, &state).expect("components build");
        let predicate = source.filter().expect("exact predicate").to_string();
        assert!(predicate.contains("p_timestamp"));
        assert!(!predicate.contains("job"));
        assert!(!predicate.contains("api"));
    }

    #[test]
    fn full_filters_are_preinstalled_in_parquet_source_when_requested() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "p_timestamp",
                DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("job", DataType::Utf8, false),
        ]));
        let filters = vec![
            Expr::Column("p_timestamp".into()).gt_eq(Expr::Literal(
                ScalarValue::TimestampMillisecond(Some(1_672_531_200_000), None),
                None,
            )),
            Expr::Column("job".into()).eq(Expr::Literal(
                ScalarValue::Utf8(Some("api".to_owned())),
                None,
            )),
        ];

        let context = SessionContext::new();
        let state = context.state();
        let (_, source) = build_parquet_scan_components_with_full_filters(schema, &filters, &state)
            .expect("components build");
        let predicate = source.filter().expect("full predicate").to_string();
        assert!(predicate.contains("p_timestamp"));
        assert!(predicate.contains("job"));
        assert!(predicate.contains("api"));
    }

    #[tokio::test]
    async fn optimized_plan_enforces_exact_time_once_without_duplicating_inexact_filter() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "p_timestamp",
                DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("job", DataType::Utf8, false),
        ]));
        let context = SessionContext::new();
        context
            .register_table(
                "metrics",
                Arc::new(TestParquetProvider {
                    schema: Arc::clone(&schema),
                }),
            )
            .unwrap();
        let exact_time = Expr::Column("p_timestamp".into()).gt_eq(Expr::Literal(
            ScalarValue::TimestampMillisecond(Some(1_672_531_200_000), None),
            None,
        ));
        let inexact_label = Expr::Column("job".into()).eq(Expr::Literal(
            ScalarValue::Utf8(Some("api".to_owned())),
            None,
        ));

        let plan = context
            .table("metrics")
            .await
            .unwrap()
            .filter(exact_time.and(inexact_label))
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let plan = displayable(plan.as_ref()).indent(true).to_string();
        let filter_lines = plan
            .lines()
            .filter(|line| line.contains("FilterExec"))
            .collect::<Vec<_>>();
        let source_line = plan
            .lines()
            .find(|line| line.contains("DataSourceExec"))
            .expect("parquet source line");

        assert_eq!(filter_lines.len(), 1, "{plan}");
        assert!(filter_lines[0].contains("job"), "{plan}");
        assert!(!filter_lines[0].contains("p_timestamp"), "{plan}");
        assert!(source_line.contains("predicate=p_timestamp"), "{plan}");
        assert!(!source_line.contains("predicate=job"), "{plan}");
    }

    #[test]
    fn byte_balancing_uses_least_loaded_group_and_preserves_input_order() {
        let files = vec![
            file("z.parquet", 10),
            file("y.parquet", 9),
            file("x.parquet", 8),
            file("w.parquet", 7),
            file("v.parquet", 6),
        ];

        let groups = balanced_file_groups(files, 3);

        assert_eq!(
            group_paths(&groups),
            vec![
                vec!["z.parquet"],
                vec!["y.parquet", "v.parquet"],
                vec!["x.parquet", "w.parquet"],
            ]
        );
        assert_eq!(
            groups
                .iter()
                .map(|group| group.iter().map(|file| file.file_size).sum::<u64>())
                .collect::<Vec<_>>(),
            vec![10, 15, 15]
        );
    }

    #[test]
    fn byte_balancing_omits_empty_groups_and_handles_empty_input() {
        assert_eq!(
            group_paths(&balanced_file_groups(
                vec![file("z.parquet", 2), file("y.parquet", 1)],
                8,
            )),
            vec![vec!["z.parquet"], vec!["y.parquet"]]
        );
        assert!(balanced_file_groups(Vec::new(), 4).is_empty());
        assert!(balanced_file_groups(vec![file("z.parquet", 1)], 0).is_empty());
    }

    #[test]
    fn byte_balancing_uses_largest_files_first_without_reordering_each_group() {
        let files = vec![
            file("first.parquet", 6),
            file("second.parquet", 10),
            file("third.parquet", 7),
            file("fourth.parquet", 9),
            file("fifth.parquet", 8),
        ];

        let groups = balanced_file_groups(files, 3);

        assert_eq!(
            group_paths(&groups),
            vec![
                vec!["second.parquet"],
                vec!["first.parquet", "fourth.parquet"],
                vec!["third.parquet", "fifth.parquet"],
            ]
        );
        assert_eq!(
            groups
                .iter()
                .map(|group| group.iter().map(|file| file.file_size).sum::<u64>())
                .collect::<Vec<_>>(),
            vec![10, 15, 15]
        );
    }

    #[test]
    fn topk_file_group_is_single_and_newest_first() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            DEFAULT_TIMESTAMP_KEY,
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )]));
        let (groups, ..) = super::partitioned_files(
            &schema,
            &None,
            vec![
                time_sorted_file("middle.parquet", 10, 100, 199),
                time_sorted_file("old.parquet", 10, 0, 99),
                time_sorted_file("new.parquet", 10, 200, 299),
            ],
            2,
            false,
            DEFAULT_TIMESTAMP_KEY,
        );

        let topk = super::topk_time_file_group(&groups, 0).unwrap();
        assert_eq!(topk.len(), 1);
        assert_eq!(
            topk[0]
                .iter()
                .map(|file| file.object_meta.location.as_ref())
                .collect::<Vec<_>>(),
            vec!["new.parquet", "middle.parquet", "old.parquet"]
        );

        let mut without_stats = groups;
        without_stats[0][0].statistics = None;
        assert!(super::topk_time_file_group(&without_stats, 0).is_none());
    }

    #[tokio::test]
    async fn topk_filter_can_use_column_outside_projection() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                "event_time",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]));
        let manifest_file = |path: &str, offset: i64| File {
            file_path: path.to_owned(),
            file_size: 10,
            num_rows: 10,
            columns: vec![
                Column {
                    name: DEFAULT_TIMESTAMP_KEY.to_owned(),
                    stats: Some(TypedStatistics::Int(Int64Type {
                        min: offset,
                        max: offset + 99,
                    })),
                    null_count: Some(0),
                    uncompressed_size: 80,
                    compressed_size: 40,
                },
                Column {
                    name: "event_time".to_owned(),
                    stats: Some(TypedStatistics::Int(Int64Type {
                        min: offset,
                        max: offset + 99,
                    })),
                    null_count: Some(0),
                    uncompressed_size: 80,
                    compressed_size: 40,
                },
            ],
            ..Default::default()
        };
        let provider = StandardTableProvider {
            schema: schema.clone(),
            stream: "logs".to_owned(),
            tenant_id: None,
            hot_tier_guarded: false,
            data_format: Arc::new(ParquetDataFormat),
        };
        let (partitions, statistics, ordered) = provider.partitioned_files(
            vec![
                manifest_file("old.parquet", 0),
                manifest_file("new.parquet", 100),
            ],
            2,
            false,
            DEFAULT_TIMESTAMP_KEY,
        );
        let filter = datafusion::prelude::col("event_time").gt_eq(Expr::Literal(
            ScalarValue::TimestampMillisecond(Some(0), None),
            None,
        ));
        let context = SessionContext::new();
        let mut plans = Vec::new();

        provider
            .create_parquet_physical_plan(
                &mut plans,
                ObjectStoreUrl::local_filesystem(),
                partitions,
                statistics,
                Some(&[0]),
                &[filter],
                Some(10),
                &context.state(),
                None,
                ordered,
            )
            .await
            .unwrap();

        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].schema().fields()[0].name(), DEFAULT_TIMESTAMP_KEY);
        assert_eq!(plans[0].schema().fields().len(), 1);
    }

    #[test]
    fn manifest_sort_metadata_does_not_advertise_time_order() {
        for time_column in ["p_timestamp", "event_time"] {
            let schema = Arc::new(Schema::new(vec![Field::new(
                time_column,
                DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                true,
            )]));
            let files = [(200, 299), (100, 199)]
                .into_iter()
                .map(|(min, max)| {
                    let mut file = time_sorted_file("test.parquet", 10, min, max);
                    file.columns[0].name = time_column.to_owned();
                    file.sort_order_id[0].0 = time_column.to_owned();
                    file
                })
                .collect();
            assert!(!super::partitioned_files(&schema, &None, files, 1, false, time_column).2);
        }
    }

    #[test]
    fn partitioned_files_attach_exact_file_statistics() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            true,
        )]));
        let files = vec![File {
            file_path: "test.parquet".to_owned(),
            file_size: 50,
            num_rows: 10,
            columns: vec![Column {
                name: "value".to_owned(),
                stats: Some(TypedStatistics::Int(Int64Type { min: 3, max: 9 })),
                null_count: Some(2),
                uncompressed_size: 80,
                compressed_size: 40,
            }],
            ..Default::default()
        }];

        let (groups, statistics, _) =
            super::partitioned_files(&schema, &None, files, 1, false, DEFAULT_TIMESTAMP_KEY);
        let file_statistics = groups[0][0].statistics.as_ref().unwrap();
        assert_eq!(file_statistics.num_rows, Precision::Exact(10));
        assert_eq!(file_statistics.total_byte_size, Precision::Exact(80));
        assert_eq!(
            file_statistics.column_statistics[0].min_value,
            Precision::Exact(ScalarValue::Int64(Some(3)))
        );
        assert_eq!(
            file_statistics.column_statistics[0].null_count,
            Precision::Exact(2)
        );
        assert_eq!(statistics.total_byte_size, Precision::Exact(80));
    }

    #[test]
    fn nested_manifest_leaf_does_not_mark_parent_all_null() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "tags",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        )]));
        let file = File {
            file_path: "nested.parquet".to_owned(),
            file_size: 50,
            num_rows: 10,
            columns: vec![Column {
                name: "tags.list.element".to_owned(),
                stats: Some(TypedStatistics::String(Utf8Type {
                    min: "a".to_owned(),
                    max: "z".to_owned(),
                })),
                null_count: Some(0),
                uncompressed_size: 80,
                compressed_size: 40,
            }],
            ..Default::default()
        };

        let (groups, statistics, _) = super::partitioned_files(
            &schema,
            &None,
            vec![file.clone()],
            1,
            false,
            DEFAULT_TIMESTAMP_KEY,
        );
        assert_eq!(
            groups[0][0].statistics.as_ref().unwrap().column_statistics[0].null_count,
            Precision::Absent
        );
        assert_eq!(
            statistics.column_statistics[0].null_count,
            Precision::Absent
        );

        let context = SessionContext::new();
        let kept = super::prune_manifest_files(
            vec![file],
            &[datafusion::prelude::col("tags").is_not_null()],
            &schema,
            &context.state(),
        );
        assert_eq!(kept.len(), 1);
    }

    #[test]
    fn datafusion_manifest_pruning_handles_compound_predicates() {
        fn manifest_file(path: &str, min: i64, max: i64, level: &str) -> File {
            File {
                file_path: path.to_owned(),
                num_rows: 10,
                columns: vec![
                    Column {
                        name: DEFAULT_TIMESTAMP_KEY.to_owned(),
                        stats: Some(TypedStatistics::Int(Int64Type { min, max })),
                        null_count: Some(0),
                        uncompressed_size: 80,
                        compressed_size: 40,
                    },
                    Column {
                        name: "level".to_owned(),
                        stats: Some(TypedStatistics::String(Utf8Type {
                            min: level.to_owned(),
                            max: level.to_owned(),
                        })),
                        null_count: Some(0),
                        uncompressed_size: 50,
                        compressed_size: 25,
                    },
                ],
                ..Default::default()
            }
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("level", DataType::Utf8, false),
        ]));
        let time_filter = datafusion::prelude::col(DEFAULT_TIMESTAMP_KEY).gt_eq(Expr::Literal(
            ScalarValue::TimestampMillisecond(Some(120), None),
            None,
        ));
        let level_filter = datafusion::prelude::col("level")
            .eq(datafusion::prelude::lit("error"))
            .or(datafusion::prelude::col("level").eq(datafusion::prelude::lit("warn")));
        let context = SessionContext::new();
        let state = context.state();

        let kept = super::prune_manifest_files(
            vec![
                manifest_file("old-error.parquet", 0, 99, "error"),
                manifest_file("new-error.parquet", 100, 199, "error"),
                manifest_file("new-info.parquet", 100, 199, "info"),
            ],
            &[time_filter.and(level_filter)],
            &schema,
            &state,
        );

        assert_eq!(
            kept.into_iter()
                .map(|file| file.file_path)
                .collect::<Vec<_>>(),
            vec!["new-error.parquet"]
        );
    }

    #[tokio::test]
    async fn writer_parquet_requires_sort_even_with_footer_ordering() {
        use crate::{
            cli::Options, metadata::LogStreamMetadata, parseable::Stream, storage::StreamType,
        };
        use arrow_array::{Int32Array, RecordBatch, TimestampMillisecondArray};
        use datafusion::{
            datasource::{
                file_format::parquet::ParquetFormat,
                listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl},
            },
            physical_plan::{ExecutionPlanProperties, collect},
        };

        #[derive(Debug)]
        struct WriterParquetProvider {
            provider: StandardTableProvider,
            file: File,
            listing: Option<ListingTable>,
        }

        #[async_trait::async_trait]
        impl TableProvider for WriterParquetProvider {
            fn schema(&self) -> Arc<Schema> {
                self.provider.schema.clone()
            }
            fn table_type(&self) -> TableType {
                TableType::Base
            }
            async fn scan(
                &self,
                state: &dyn datafusion::catalog::Session,
                projection: Option<&[usize]>,
                filters: &[Expr],
                limit: Option<usize>,
            ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
                if let Some(listing) = &self.listing {
                    return Ok(super::without_output_ordering(
                        listing.scan(state, projection, filters, limit).await?,
                    ));
                }
                let (files, stats, ordered) = self.provider.partitioned_files(
                    vec![self.file.clone()],
                    1,
                    false,
                    "p_timestamp",
                );
                assert!(!ordered);
                let mut plans = Vec::new();
                self.provider
                    .create_parquet_physical_plan(
                        &mut plans,
                        ObjectStoreUrl::local_filesystem(),
                        files,
                        stats,
                        projection,
                        filters,
                        limit,
                        state,
                        None,
                        ordered,
                    )
                    .await?;
                assert!(plans[0].output_ordering().is_none());
                Ok(plans.remove(0))
            }
        }

        for (values, nullable) in [
            ([1000, 1002, 1001], false),
            ([1002, 1001, 1000], false),
            ([1000, 1002, 1001], true),
        ] {
            let temp_dir = tempfile::TempDir::new().unwrap();
            let staging = Stream::new(
                Arc::new(Options {
                    local_staging_path: temp_dir.path().to_path_buf(),
                    row_group_size: 3,
                    ..Default::default()
                }),
                "sort_test",
                LogStreamMetadata::default(),
                None,
                &None,
            );
            let schema = Arc::new(Schema::new(vec![
                Field::new(
                    "p_timestamp",
                    DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                    nullable,
                ),
                Field::new("id", DataType::Int32, false),
            ]));
            let time = (Utc::now() - Duration::minutes(2)).naive_utc();
            for (index, value) in values.into_iter().enumerate() {
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(TimestampMillisecondArray::from(vec![
                            Some(value),
                            if nullable { None } else { Some(value) },
                            Some(value),
                        ])),
                        Arc::new(Int32Array::from(vec![
                            index as i32 * 3,
                            index as i32 * 3 + 1,
                            index as i32 * 3 + 2,
                        ])),
                    ],
                )
                .unwrap();
                staging
                    .push(
                        "sort",
                        &batch,
                        time,
                        &std::collections::HashMap::new(),
                        StreamType::UserDefined,
                    )
                    .unwrap();
            }
            staging.flush(true).unwrap();
            assert_eq!(staging.arrow_files().len(), 1);
            staging
                .convert_disk_files(None, None, false, true, &None)
                .unwrap();
            let paths = staging.data_files();
            assert_eq!(paths.len(), 1);
            let file = crate::catalog::manifest::create_from_parquet_file(
                paths[0].display().to_string(),
                &paths[0],
            )
            .unwrap();
            assert_eq!(
                file.sort_order_id,
                vec![("p_timestamp".to_owned(), SortOrder::DescNullsLast)]
            );
            let mut config = SessionConfig::new();
            config.options_mut().optimizer.prefer_existing_sort = true;
            let context = SessionContext::new_with_config(config);
            context
                .register_table(
                    "logs",
                    Arc::new(WriterParquetProvider {
                        provider: StandardTableProvider {
                            schema: schema.clone(),
                            stream: "sort_test".to_owned(),
                            tenant_id: None,
                            hot_tier_guarded: false,
                        data_format: Arc::new(crate::parseable::data_format::parquet_data_format::ParquetDataFormat),
                        },
                        file: file.clone(),
                        listing: None,
                    }),
                )
                .unwrap();
            let listing = ListingTable::try_new(
                ListingTableConfig::new(
                    ListingTableUrl::parse(paths[0].display().to_string()).unwrap(),
                )
                .with_listing_options(
                    ListingOptions::new(Arc::new(
                        ParquetFormat::default().with_enable_pruning(true),
                    ))
                    .with_file_extension(".parquet"),
                )
                .with_schema(schema.clone()),
            )
            .unwrap();
            let raw = listing
                .scan(&context.state(), None, &[], None)
                .await
                .unwrap();
            assert!(raw.output_ordering().is_some());
            let requested_order = raw.output_ordering().unwrap().to_vec();
            let stats = StatisticsContext::new();
            let raw_stats = stats.compute(raw.as_ref(), &StatisticsArgs::new()).unwrap();
            let stripped = super::without_output_ordering(raw);
            assert_eq!(
                stripped.limit_behavior(),
                datafusion::physical_plan::execution_plan::LimitBehavior::Stops
            );
            assert!(stripped.output_ordering().is_none());
            assert!(matches!(
                stripped.try_pushdown_sort(&requested_order).unwrap(),
                datafusion::physical_plan::SortOrderPushdownResult::Unsupported
            ));
            let union = super::SortPushdownUnionExec::try_new(vec![
                Arc::clone(&stripped),
                Arc::clone(&stripped),
            ])
            .unwrap();
            assert!(matches!(
                union.try_pushdown_sort(&requested_order).unwrap(),
                datafusion::physical_plan::SortOrderPushdownResult::Unsupported
            ));
            stats.reset_cache();
            assert_eq!(
                stats
                    .compute(stripped.as_ref(), &StatisticsArgs::new())
                    .unwrap(),
                raw_stats
            );
            context
                .register_table(
                    "legacy",
                    Arc::new(WriterParquetProvider {
                        provider: StandardTableProvider {
                            schema,
                            stream: "sort_test".to_owned(),
                            tenant_id: None,
                            hot_tier_guarded: false,
                        data_format: Arc::new(crate::parseable::data_format::parquet_data_format::ParquetDataFormat),
                        },
                        file,
                        listing: Some(listing),
                    }),
                )
                .unwrap();

            let non_time_plan = context
                .sql("SELECT id FROM logs")
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let non_time_display = displayable(non_time_plan.as_ref()).indent(true).to_string();
            assert!(
                !non_time_display.contains("UnorderedExec"),
                "a scan that does not project p_timestamp must not build the TopK alternative: {non_time_display}"
            );

            for table in ["logs", "legacy"] {
                for limit in ["", " LIMIT 2"] {
                    let plan = context.sql(&format!("SELECT p_timestamp FROM {table} ORDER BY p_timestamp DESC NULLS LAST{limit}")).await.unwrap().create_physical_plan().await.unwrap();
                    let display = displayable(plan.as_ref()).indent(true).to_string();
                    assert!(display.contains("SortExec"), "{display}");
                    if table == "logs" {
                        assert!(
                            !display.contains("output_ordering=[p_timestamp"),
                            "{display}"
                        );
                    }
                    let batches = collect(plan, context.task_ctx()).await.unwrap();
                    let actual: Vec<_> = batches
                        .iter()
                        .flat_map(|batch| {
                            batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<TimestampMillisecondArray>()
                                .unwrap()
                                .iter()
                        })
                        .collect();
                    let mut expected = vec![Some(1002); if nullable { 2 } else { 3 }];
                    expected.extend(vec![Some(1001); if nullable { 2 } else { 3 }]);
                    expected.extend(vec![Some(1000); if nullable { 2 } else { 3 }]);
                    if nullable {
                        expected.extend([None; 3]);
                    }
                    if !limit.is_empty() {
                        expected.truncate(2);
                    }
                    assert_eq!(actual, expected, "table={table} limit={limit}\n{display}");
                }
            }
        }
    }

    #[test]
    fn manifest_limit_counts_only_guaranteed_matches() {
        let mut mixed = time_sorted_file("mixed.parquet", 10, 0, 1);
        mixed.num_rows = 2;
        let mut matching = time_sorted_file("matching.parquet", 10, 2, 2);
        matching.num_rows = 1;
        let mut later = time_sorted_file("later.parquet", 10, 3, 3);
        later.num_rows = 1;
        let files = vec![mixed, matching, later];
        let filter = Expr::Column("p_timestamp".into()).gt(Expr::Literal(
            ScalarValue::TimestampMillisecond(Some(0), None),
            None,
        ));

        // Both files can match, but the first file alone has only one matching row.
        let selected = super::limit_manifest_files(files.clone(), &[filter.clone()], Some(2), None);
        assert_eq!(
            selected.len(),
            2,
            "a raw row count cannot satisfy a filtered limit"
        );
        assert_eq!(selected[0].file_path, "mixed.parquet");
        assert_eq!(selected[1].file_path, "matching.parquet");

        // A fully matching file can still cover a small limit on its own.
        let selected =
            super::limit_manifest_files(files[1..].to_vec(), &[filter.clone()], Some(1), None);
        assert_eq!(selected.len(), 1);

        // Legacy manifests omit null counts; explicit null counts still reduce the bound.
        for (null_count, expected) in [(None, 1), (Some(1), 2)] {
            let mut files = files[1..].to_vec();
            files[0].num_rows = 2;
            files[0].columns[0].null_count = null_count;
            let selected = super::limit_manifest_files(files, &[filter.clone()], Some(2), None);
            assert_eq!(selected.len(), expected);
        }
        let mut unknown = files[1..].to_vec();
        unknown[0].columns[0].stats = None;
        let selected = super::limit_manifest_files(unknown, &[filter.clone()], Some(1), None);
        assert_eq!(selected.len(), 2);

        // Every filter must be proven, including filters on other columns.
        let unknown_filter =
            Expr::Column("id".into()).eq(Expr::Literal(ScalarValue::Int32(Some(1)), None));
        let selected = super::limit_manifest_files(
            files.clone(),
            &[filter.clone(), unknown_filter],
            Some(1),
            None,
        );
        assert_eq!(selected.len(), files.len());

        // Matching endpoints on distinct columns need not belong to the same row.
        let mut multi_column_files = files.clone();
        for file in &mut multi_column_files {
            let mut column = file.columns[0].clone();
            column.name = "event_time".to_owned();
            file.columns.push(column);
        }
        let event_filter = Expr::Column("event_time".into()).gt(Expr::Literal(
            ScalarValue::TimestampMillisecond(Some(0), None),
            None,
        ));
        let selected_lengths = [
            [filter.clone(), event_filter.clone()],
            [event_filter, filter],
        ]
        .map(|filters| {
            super::limit_manifest_files(
                multi_column_files.clone(),
                &filters,
                Some(2),
                Some("event_time"),
            )
            .len()
        });
        assert_eq!(selected_lengths, [files.len(); 2]);

        // Unfiltered scans can still stop once the file row counts cover the limit.
        let selected = super::limit_manifest_files(files, &[], Some(2), None);
        assert_eq!(selected.len(), 1);
    }

    #[test]
    fn time_partition_limit_keeps_only_needed_files() {
        let mut first = time_sorted_file("first.parquet", 10, 0, 1);
        first.num_rows = 2;
        first.columns[0].name = "event_time".to_owned();
        let mut second = first.clone();
        second.file_path = "second.parquet".to_owned();
        let files = vec![first, second];
        let column = Expr::Column("event_time".into());
        let bound =
            |value| Expr::Literal(ScalarValue::TimestampMillisecond(Some(value), None), None);
        let filters = vec![column.clone().gt_eq(bound(0)), column.lt(bound(60_000))];

        // The handler's whole-minute bounds cover every row in this partition.
        let selected =
            super::limit_manifest_files(files.clone(), &filters, Some(2), Some("event_time"));
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].file_path, "first.parquet");

        // An unrelated timestamp column cannot establish the partition's count.
        assert_eq!(
            super::limit_manifest_files(files.clone(), &filters, Some(2), None,).len(),
            2
        );

        // Nulls, including unknown legacy null counts, must not exhaust the limit.
        for null_count in [Some(1), None] {
            let mut files = files.clone();
            files[0].columns[0].null_count = null_count;
            assert_eq!(
                super::limit_manifest_files(files, &filters, Some(2), Some("event_time"),).len(),
                2
            );
        }
    }

    #[test]
    fn timestamp_file_bounds_count_only_proven_matches() {
        let mut file = time_sorted_file("bounded.parquet", 10, 10, 20);
        file.num_rows = 4;
        let filter = |op, value| {
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(Expr::Column("p_timestamp".into())),
                op,
                Box::new(Expr::Literal(
                    ScalarValue::TimestampMillisecond(Some(value), None),
                    None,
                )),
            ))
        };
        for (op, value, expected) in [
            (Operator::Gt, 9, 4),
            (Operator::Gt, 10, 1),
            (Operator::Gt, 20, 0),
            (Operator::GtEq, 10, 4),
            (Operator::GtEq, 11, 1),
            (Operator::Lt, 21, 4),
            (Operator::Lt, 20, 1),
            (Operator::Lt, 10, 0),
            (Operator::LtEq, 20, 4),
            (Operator::LtEq, 19, 1),
            (Operator::Eq, 15, 0),
            (Operator::NotEq, 15, 0),
        ] {
            assert_eq!(
                super::matching_rows_lower_bound(&file, &[filter(op, value)], None),
                expected,
                "{op:?} {value}"
            );
        }
        // The same endpoint must establish every conjunct, including unsupported ones.
        let conjunction_bounds = [
            [filter(Operator::Gt, 10), filter(Operator::Lt, 20)],
            [filter(Operator::GtEq, 10), filter(Operator::NotEq, 15)],
            [filter(Operator::NotEq, 15), filter(Operator::GtEq, 10)],
        ]
        .map(|filters| super::matching_rows_lower_bound(&file, &filters, None));
        assert_eq!(conjunction_bounds, [0; 3]);
        let filter = filter(Operator::GtEq, 10);
        file.columns[0].null_count = None;
        assert_eq!(
            super::matching_rows_lower_bound(&file, &[filter.clone()], None),
            4
        );
        file.columns[0].null_count = Some(2);
        assert_eq!(super::matching_rows_lower_bound(&file, &[filter], None), 2);
    }

    fn datetime_min(year: i32, month: u32, day: u32) -> DateTime<Utc> {
        NaiveDate::from_ymd_opt(year, month, day)
            .unwrap()
            .and_time(NaiveTime::MIN)
            .and_utc()
    }

    fn datetime_max(year: i32, month: u32, day: u32) -> DateTime<Utc> {
        NaiveDate::from_ymd_opt(year, month, day)
            .unwrap()
            .and_hms_milli_opt(23, 59, 59, 999)
            .unwrap()
            .and_utc()
    }

    fn manifest_items() -> Vec<ManifestItem> {
        vec![
            ManifestItem {
                manifest_path: "1".to_string(),
                time_lower_bound: datetime_min(2023, 12, 15),
                time_upper_bound: datetime_max(2023, 12, 15),
                events_ingested: 0,
                ingestion_size: 0,
                storage_size: 0,
            },
            ManifestItem {
                manifest_path: "2".to_string(),
                time_lower_bound: datetime_min(2023, 12, 16),
                time_upper_bound: datetime_max(2023, 12, 16),
                events_ingested: 0,
                ingestion_size: 0,
                storage_size: 0,
            },
            ManifestItem {
                manifest_path: "3".to_string(),
                time_lower_bound: datetime_min(2023, 12, 17),
                time_upper_bound: datetime_max(2023, 12, 17),
                events_ingested: 0,
                ingestion_size: 0,
                storage_size: 0,
            },
        ]
    }

    #[test]
    fn bound_min_is_overlapping() {
        let res = is_overlapping_query(
            &manifest_items(),
            &[PartialTimeFilter::Low(std::ops::Bound::Included(
                datetime_min(2023, 12, 14).naive_utc(),
            ))],
        );

        assert!(res)
    }

    #[test]
    fn bound_min_plus_hour_is_overlapping() {
        let res = is_overlapping_query(
            &manifest_items(),
            &[PartialTimeFilter::Low(std::ops::Bound::Included(
                datetime_min(2023, 12, 14)
                    .naive_utc()
                    .add(Duration::hours(3)),
            ))],
        );

        assert!(res)
    }

    #[test]
    fn bound_next_day_min_is_not_overlapping() {
        let res = is_overlapping_query(
            &manifest_items(),
            &[PartialTimeFilter::Low(std::ops::Bound::Included(
                datetime_min(2023, 12, 16).naive_utc(),
            ))],
        );

        assert!(!res)
    }

    #[test]
    fn timestamp_in_milliseconds() {
        let binexpr = BinaryExpr {
            left: Box::new(Expr::Column("timestamp_column".into())),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::TimestampMillisecond(Some(1672531200000), None),
                None,
            )),
        };

        let time_partition = Some("timestamp_column".to_string());
        let result = extract_timestamp_bound(&binexpr, &time_partition);

        let expected = Some((
            Operator::Eq,
            NaiveDateTime::parse_from_str("2023-01-01 00:00:00", "%Y-%m-%d %H:%M:%S").unwrap(),
        ));

        assert_eq!(result, expected);
    }

    #[test]
    fn timestamp_in_nanoseconds() {
        let binexpr = BinaryExpr {
            left: Box::new(Expr::Column("timestamp_column".into())),
            op: Operator::Gt,
            right: Box::new(Expr::Literal(
                ScalarValue::TimestampNanosecond(Some(1672531200000000000), None),
                None,
            )),
        };

        let time_partition = Some("timestamp_column".to_string());
        let result = extract_timestamp_bound(&binexpr, &time_partition);

        let expected = Some((
            Operator::Gt,
            NaiveDateTime::parse_from_str("2023-01-01 00:00:00", "%Y-%m-%d %H:%M:%S").unwrap(),
        ));

        assert_eq!(result, expected);
    }

    #[test]
    fn string_timestamp() {
        let timestamp = "2023-01-01T00:00:00";
        let binexpr = BinaryExpr {
            left: Box::new(Expr::Column("timestamp_column".into())),
            op: Operator::Lt,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some(timestamp.to_owned())),
                None,
            )),
        };

        let time_partition = Some("timestamp_column".to_string());
        let result = extract_timestamp_bound(&binexpr, &time_partition);

        let expected = Some((
            Operator::Lt,
            NaiveDateTime::parse_from_str(timestamp, "%Y-%m-%dT%H:%M:%S").unwrap(),
        ));

        assert_eq!(result, expected);
    }

    #[test]
    fn unexpected_utf8_column() {
        let timestamp = "2023-01-01T00:00:00";
        let binexpr = BinaryExpr {
            left: Box::new(Expr::Column("other_column".into())),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some(timestamp.to_owned())),
                None,
            )),
        };

        let time_partition = Some("timestamp_column".to_string());
        let result = extract_timestamp_bound(&binexpr, &time_partition);

        assert!(result.is_none());
    }

    #[test]
    fn unsupported_literal_type() {
        let binexpr = BinaryExpr {
            left: Box::new(Expr::Column("timestamp_column".into())),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(ScalarValue::Int32(Some(42)), None)),
        };

        let time_partition = Some("timestamp_column".to_string());
        let result = extract_timestamp_bound(&binexpr, &time_partition);

        assert!(result.is_none());
    }

    #[test]
    fn no_literal_on_right() {
        let binexpr = BinaryExpr {
            left: Box::new(Expr::Column("timestamp_column".into())),
            op: Operator::Eq,
            right: Box::new(Expr::Column("other_column".into())),
        };

        let time_partition = Some("timestamp_column".to_string());
        let result = extract_timestamp_bound(&binexpr, &time_partition);

        assert!(result.is_none());
    }

    #[test]
    fn non_time_partition_timestamps() {
        let binexpr = BinaryExpr {
            left: Box::new(Expr::Column("timestamp_column".into())),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::TimestampMillisecond(Some(1672531200000), None),
                None,
            )),
        };

        let time_partition = None;
        let result = extract_timestamp_bound(&binexpr, &time_partition);
        let expected = Some((
            Operator::Eq,
            NaiveDateTime::parse_from_str("2023-01-01T00:00:00", "%Y-%m-%dT%H:%M:%S").unwrap(),
        ));

        assert_eq!(result, expected);

        let binexpr = BinaryExpr {
            left: Box::new(Expr::Column("timestamp_column".into())),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::TimestampNanosecond(Some(1672531200000000000), None),
                None,
            )),
        };
        let result = extract_timestamp_bound(&binexpr, &time_partition);

        assert_eq!(result, expected);
    }

    #[test]
    fn staging_filters_round_only_near_now() {
        use super::staging_filters_at;
        use chrono::{TimeDelta, TimeZone};
        use datafusion::{logical_expr::col, prelude::lit};

        let now = Utc.with_ymd_and_hms(2026, 8, 26, 12, 0, 30).unwrap();
        let bound = |t: DateTime<Utc>| {
            col("p_timestamp").lt(lit(ScalarValue::TimestampMillisecond(
                Some(t.timestamp_millis()),
                None,
            )))
        };
        let minute = |m| Utc.with_ymd_and_hms(2026, 8, 26, 11, m, 0).unwrap();
        let noon = Utc.with_ymd_and_hms(2026, 8, 26, 12, 0, 0).unwrap();

        // Current and previous minute round up by one minute.
        assert_eq!(
            staging_filters_at(&[bound(noon)], now),
            vec![bound(noon + TimeDelta::minutes(1))]
        );
        assert_eq!(
            staging_filters_at(&[bound(minute(59))], now),
            vec![bound(noon)]
        );
        // Older cutoffs stay exact.
        assert_eq!(
            staging_filters_at(&[bound(minute(58))], now),
            vec![bound(minute(58))]
        );
    }
}

#[cfg(test)]
mod staging_arrow_tests {
    use std::{
        fs::{self, File, OpenOptions},
        path::Path,
        sync::Arc,
    };

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::{DataType, Field, Schema, SchemaRef};
    use datafusion::{
        logical_expr::Operator,
        physical_expr::expressions::{BinaryExpr, Column, Literal},
        physical_plan::collect,
        prelude::SessionContext,
        scalar::ScalarValue,
    };

    use super::{sorted_staging_arrow_exec, staging_arrow_exec};

    fn write_stream(path: &Path, batches: &[RecordBatch]) -> usize {
        let file = File::create(path).unwrap();
        let mut writer = StreamWriter::try_new(file, &batches[0].schema()).unwrap();
        for batch in batches {
            writer.write(batch).unwrap();
        }
        writer.finish().unwrap();
        fs::metadata(path).unwrap().len() as usize
    }

    fn table_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
        ]))
    }

    fn batch_a(values: Vec<i64>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values))]).unwrap()
    }

    #[tokio::test]
    async fn sorted_staging_is_newest_first_with_fetch() {
        let dir = std::env::temp_dir().join(format!("staging_arrow_{}", ulid::Ulid::new()));
        fs::create_dir_all(&dir).unwrap();
        let old = dir.join("x.data.arrows");
        write_stream(&old, &[batch_a(vec![1, 2])]);
        let new = dir.join("y.data.arrows");
        write_stream(&new, &[batch_a(vec![5, 3, 4])]);
        let files = vec![old, new];
        let ctx = SessionContext::new().task_ctx();

        let values = |batches: Vec<RecordBatch>, col: usize| -> Vec<Option<i64>> {
            batches
                .iter()
                .flat_map(|b| {
                    b.column(col)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .iter()
                        .collect::<Vec<_>>()
                })
                .collect()
        };

        // Full projection, limit keeps the newest rows.
        let plan =
            sorted_staging_arrow_exec(files.clone(), table_schema(), None, None, Some(3), "a")
                .unwrap();
        let batches = collect(plan, ctx.clone()).await.unwrap();
        assert_eq!(values(batches, 0), vec![Some(5), Some(4), Some(3)]);

        // Unlimited projections do not pay for staging sort.
        let plan =
            sorted_staging_arrow_exec(files.clone(), table_schema(), None, Some(&[1]), None, "a")
                .unwrap();
        let display = datafusion::physical_plan::displayable(plan.as_ref())
            .indent(true)
            .to_string();
        assert!(!display.contains("SortExec"), "{display}");
        let batches = collect(plan, ctx.clone()).await.unwrap();
        assert!(batches.iter().all(|b| b.num_columns() == 1));
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 5);

        // Empty projection (count(*)): unsorted, rows kept.
        let plan =
            sorted_staging_arrow_exec(files, table_schema(), None, Some(&[]), None, "a").unwrap();
        let batches = collect(plan, ctx).await.unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 5);

        fs::remove_dir_all(&dir).unwrap();
    }

    /// Staging (sorted) unioned with an unordered source, as `scan()` builds it.
    #[derive(Debug)]
    struct StagingUnion {
        files: Vec<std::path::PathBuf>,
    }

    #[async_trait::async_trait]
    impl datafusion::catalog::TableProvider for StagingUnion {
        fn schema(&self) -> SchemaRef {
            table_schema()
        }
        fn table_type(&self) -> datafusion::datasource::TableType {
            datafusion::datasource::TableType::Base
        }
        async fn scan(
            &self,
            _state: &dyn datafusion::catalog::Session,
            projection: Option<&[usize]>,
            _filters: &[datafusion::prelude::Expr],
            limit: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
            let staging = sorted_staging_arrow_exec(
                self.files.clone(),
                table_schema(),
                None,
                projection,
                limit,
                "a",
            )?;
            let batch = RecordBatch::try_new(
                table_schema(),
                vec![
                    Arc::new(Int64Array::from(vec![0])),
                    Arc::new(StringArray::from(vec!["x"])),
                ],
            )
            .unwrap();
            let other = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
                &[vec![batch]],
                table_schema(),
                projection.map(<[usize]>::to_vec),
            )?;
            Ok(super::staging_first_or_union(vec![staging], vec![other], limit)?.unwrap())
        }
    }

    #[tokio::test]
    async fn optimizer_sorts_staging_only_for_pushed_limit() {
        let dir = std::env::temp_dir().join(format!("staging_arrow_{}", ulid::Ulid::new()));
        fs::create_dir_all(&dir).unwrap();
        let old = dir.join("x.data.arrows");
        write_stream(&old, &[batch_a(vec![1, 2])]);
        let new = dir.join("y.data.arrows");
        write_stream(&new, &[batch_a(vec![5, 3, 4])]);
        let ctx = SessionContext::new();
        ctx.register_table(
            "t",
            Arc::new(StagingUnion {
                files: vec![old, new],
            }),
        )
        .unwrap();

        let rows = |batches: &[RecordBatch]| -> Vec<i64> {
            batches
                .iter()
                .flat_map(|b| {
                    b.column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values()
                        .to_vec()
                })
                .collect()
        };
        let plan_of = |sql: &'static str| {
            let ctx = ctx.clone();
            async move {
                let plan = ctx
                    .sql(sql)
                    .await
                    .unwrap()
                    .create_physical_plan()
                    .await
                    .unwrap();
                datafusion::physical_plan::displayable(plan.as_ref())
                    .indent(true)
                    .to_string()
            }
        };

        // No limit: parallel union with no unnecessary staging sort.
        let plan = plan_of("SELECT a FROM t").await;
        assert!(plan.contains("UnionExec"), "{plan}");
        assert!(!plan.contains("StagingOrderExec"), "{plan}");

        // Limit: staging fills it before the other source is read.
        for _ in 0..20 {
            let batches = ctx
                .sql("SELECT a FROM t LIMIT 3")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(rows(&batches), vec![5, 4, 3]);
        }
        let batches = ctx
            .sql("SELECT a FROM t LIMIT 6")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(rows(&batches), vec![5, 4, 3, 2, 1, 0]);
        assert!(
            plan_of("SELECT a FROM t LIMIT 3")
                .await
                .contains("StagingFirstExec")
        );

        // Aggregates never get the limit, so they keep the union.
        let plan = plan_of("SELECT b, count(*) FROM t GROUP BY b LIMIT 1").await;
        assert!(
            plan.contains("UnionExec")
                && !plan.contains("StagingFirstExec")
                && !plan.contains("StagingOrderExec"),
            "{plan}"
        );

        fs::remove_dir_all(&dir).unwrap();
    }

    fn pin_test_stream(root: &std::path::Path) -> Arc<crate::parseable::Stream> {
        let stream = crate::parseable::Stream::new(
            Arc::new(crate::cli::Options {
                local_staging_path: root.to_owned(),
                ..Default::default()
            }),
            "pin_test",
            crate::metadata::LogStreamMetadata::default(),
            None,
            &None,
        );
        fs::create_dir_all(&stream.data_path).unwrap();
        stream
    }

    #[tokio::test]
    async fn staging_pins_survive_arrow_cleanup_and_release_on_cancel() {
        let root = tempfile::tempdir().unwrap();
        let stream = pin_test_stream(root.path());
        let path = stream.data_path.join("sample.data.arrows.part");
        write_stream(&path, &[batch_a(vec![1, 2])]);
        let (arrows, _) = super::StagingSnapshot::new(stream.clone())
            .await
            .pin(None)
            .unwrap();
        let pinned = arrows.files[0].clone();
        let plan = staging_arrow_exec(arrows, table_schema(), None, None, None).unwrap();
        let (cancelled, _) = super::StagingSnapshot::new(stream).await.pin(None).unwrap();
        let other = cancelled.files[0].clone();
        drop(staging_arrow_exec(cancelled, table_schema(), None, None, None).unwrap());
        assert!(!other.exists());
        fs::remove_file(path).unwrap();
        assert!(pinned.exists());
        let rows = collect(plan, SessionContext::new().task_ctx())
            .await
            .unwrap();
        assert_eq!(rows[0].num_rows(), 2);
        assert!(!pinned.exists());
    }

    #[tokio::test]
    async fn flight_excludes_committed_parquet_before_rename() {
        let root = tempfile::tempdir().unwrap();
        let stream = pin_test_stream(root.path());
        for name in [
            "committed.parquet",
            "pending.parquet",
            "hidden.parquet.uploaded",
        ] {
            let batch = batch_a(vec![1, 2]);
            let file = fs::File::create(stream.data_path.join(name)).unwrap();
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let committed = std::collections::HashSet::from(["tenant/pin_test/committed.parquet"]);
        let (_, files) = super::StagingSnapshot::new(stream)
            .await
            .pin_with(
                Some((&Some("tenant".to_owned()), &committed)),
                false,
                |stream, path, _, tenant| {
                    Some(format!(
                        "{}/{stream}/{}",
                        tenant.as_ref()?,
                        path.file_name()?.to_str()?
                    ))
                },
            )
            .unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(
            files[0].object_meta.location.filename(),
            Some("pending.parquet")
        );
    }

    #[tokio::test]
    async fn staging_pins_follow_snapshot_across_upload() {
        let root = tempfile::tempdir().unwrap();
        let stream = pin_test_stream(root.path());
        let snapshot = super::StagingSnapshot::new(stream.clone()).await;
        assert!(stream.upload_cleanup.try_write().is_err());
        let path = stream
            .data_path
            .join("date=2026-01-01.hour=01.minute=02.x.parquet.uploaded");
        fs::write(&path, b"uploaded").unwrap();
        // Avoid initializing the server CLI and object store in this unit test.
        let manifest_path =
            |_: &str, file: &std::path::Path, _: &Option<String>, _: &Option<String>| {
                Some(file.file_stem()?.to_str()?.to_owned())
            };
        let (_, files) = snapshot
            .pin_with(
                Some((&None, &std::collections::HashSet::new())),
                true,
                manifest_path,
            )
            .unwrap();
        assert_eq!(files.len(), 1);
        let current = super::StagingSnapshot::new(stream.clone()).await;
        let committed =
            std::collections::HashSet::from(["date=2026-01-01.hour=01.minute=02.x.parquet"]);
        let (_, duplicate) = current
            .pin_with(Some((&None, &committed)), true, manifest_path)
            .unwrap();
        assert!(duplicate.is_empty());
        let _cleanup = stream.upload_cleanup.try_write().unwrap();
        fs::remove_file(&path).unwrap();
        let pinned = std::path::Path::new("/").join(files[0].object_meta.location.as_ref());
        assert_eq!(fs::read(&pinned).unwrap(), b"uploaded");
        drop(files);
        assert!(!pinned.exists());
    }

    #[tokio::test]
    async fn reads_torn_tail_missing_file_and_skips_bad_batch() {
        let dir = std::env::temp_dir().join(format!("staging_arrow_{}", ulid::Ulid::new()));
        fs::create_dir_all(&dir).unwrap();

        // Finished file with only column `a`: adapted, `b` filled with nulls.
        let done = dir.join("x.data.arrows");
        write_stream(&done, &[batch_a(vec![1, 2])]);

        // In-progress file: two batches, then cut mid-way through the second.
        let part = dir.join("y.data.arrows.part");
        let full = write_stream(&part, &[batch_a(vec![3]), batch_a(vec![4, 5, 6])]);
        let first_only = dir.join("first");
        let first_len = write_stream(&first_only, &[batch_a(vec![3])]) - 8; // drop EOS marker
        OpenOptions::new()
            .write(true)
            .open(&part)
            .unwrap()
            .set_len(((first_len + full) / 2) as u64)
            .unwrap();
        fs::remove_file(&first_only).unwrap();

        // File whose `a` is Utf8: batch can't be adapted, skipped.
        let bad = dir.join("z.data.arrows");
        let bad_schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8, true)]));
        let bad_batch =
            RecordBatch::try_new(bad_schema, vec![Arc::new(StringArray::from(vec!["nope"]))])
                .unwrap();
        write_stream(&bad, &[bad_batch]);

        let missing = dir.join("gone.data.arrows");

        let ctx = SessionContext::new().task_ctx();
        let files = vec![done, part, bad, missing];

        let plan = staging_arrow_exec(files.clone(), table_schema(), None, None, None).unwrap();
        let rows: usize = collect(plan, ctx.clone())
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(rows, 3); // 1, 2 from done; 3 from the intact part of part

        // a > 1, projected to `b` only: predicate column is outside the projection.
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
        ));
        let plan = staging_arrow_exec(files, table_schema(), Some(predicate), Some(&vec![1]), None)
            .unwrap();
        let batches = collect(plan, ctx).await.unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
        assert!(batches.iter().all(|b| b.num_columns() == 1));

        fs::remove_dir_all(&dir).unwrap();
    }
}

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
    any::Any, cmp::Reverse, collections::HashMap, io::BufReader, ops::Bound, path::PathBuf,
    sync::Arc,
};

use arrow_ipc::reader::StreamReader;
use arrow_schema::{SchemaRef, SortOptions};
use chrono::{DateTime, NaiveDateTime, TimeDelta, Timelike, Utc};
use datafusion::{
    catalog::{SchemaProvider, Session},
    common::{
        Constraints, ToDFSchema,
        stats::Precision,
        tree_node::{TreeNode, TreeNodeRecursion},
    },
    config::ConfigOptions,
    datasource::{
        DefaultTableSource, TableProvider,
        file_format::{FileFormat, parquet::ParquetFormat},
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
        PhysicalSortExpr, create_physical_expr, expressions::col,
    },
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
        PlanProperties, SendableRecordBatchStream, Statistics,
        coalesce_partitions::CoalescePartitionsExec,
        empty::EmptyExec,
        execution_plan::{Boundedness, EmissionType},
        filter::FilterExecBuilder,
        filter_pushdown::{FilterDescription, FilterPushdownPhase},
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
    storage::{ObjectStorage, ObjectStoreFormat},
    utils::arrow::batch_adapter::adapt_batch_fallible,
};

use super::listing_table_builder::ListingTableBuilder;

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
            Ok(Some(Arc::new(StandardTableProvider {
                schema: PARSEABLE
                    .get_stream(name, &self.tenant_id)
                    .expect(STREAM_EXISTS)
                    .get_schema(),
                stream: name.to_owned(),
                tenant_id: self.tenant_id.clone(),
                hot_tier_guarded: false,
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
    let parquet_options = state.default_table_options().parquet;
    let file_format = ParquetFormat::default().with_options(parquet_options.clone());
    let mut file_source =
        ParquetSource::new(schema.clone()).with_table_parquet_options(parquet_options);

    if let Some(expr) = conjunction(source_filters) {
        let table_df_schema = schema.as_ref().clone().to_dfschema()?;
        let predicate = create_physical_expr(
            &expr,
            &table_df_schema,
            state.execution_props(),
            &PhysicalPlanningContext::default(),
        )?;
        file_source = file_source.with_predicate(predicate);
    }

    Ok((file_format, file_source))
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
    if plan.output_ordering().is_none() {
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
        properties: Arc::new(properties),
    })
}

#[derive(Debug)]
struct UnorderedExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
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
        Ok(without_output_ordering(children.remove(0)))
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
            .map(without_output_ordering))
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> DataFusionResult<FilterDescription> {
        FilterDescription::from_children(parent_filters, &self.children())
    }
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
        let (file_format, file_source) =
            build_parquet_scan_components(self.schema.clone(), filters, state)?;

        // create file groups from vec file partitions
        let file_groups = partitions.into_iter().map(FileGroup::new).collect_vec();

        // Unit scans must not initialize the global server or parse its CLI.
        #[cfg(test)]
        let batch_size: usize = state.config_options().execution.batch_size.into();
        #[cfg(not(test))]
        let batch_size = PARSEABLE.options.execution_batch_size;

        let mut conf_builder = FileScanConfigBuilder::new(object_store_url, file_source.into())
            .with_statistics(statistics)
            .with_batch_size(Some(batch_size))
            .with_constraints(Constraints::default())
            .with_file_groups(file_groups);

        if output_ordered_by_time {
            let time_column = time_partition.as_deref().unwrap_or(DEFAULT_TIMESTAMP_KEY);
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

        execution_plans.push(without_output_ordering(plan));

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

    /// Create an execution plan over the records in arrows and parquet that are still in staging, awaiting push to object storage
    async fn get_staging_execution_plan(
        &self,
        execution_plans: &mut Vec<Arc<dyn ExecutionPlan>>,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
        state: &dyn Session,
        time_partition: Option<&String>,
    ) -> Result<(), DataFusionError> {
        let Ok(staging) = PARSEABLE.get_stream(&self.stream, &self.tenant_id) else {
            return Ok(());
        };

        // Staging arrow files (finished and in-progress).
        let arrow_files = staging.all_arrow_files();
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

            let time_column = time_partition.map_or(DEFAULT_TIMESTAMP_KEY, String::as_str);
            execution_plans.push(sorted_staging_arrow_exec(
                arrow_files,
                self.schema.clone(),
                predicate,
                projection,
                limit,
                time_column,
            )?);
        }

        // Get a list of parquet files still in staging, order by filename
        let mut parquet_files = staging.parquet_files();
        parquet_files.sort_by(|a, b| a.cmp(b).reverse());

        // NOTE: We don't partition among CPUs to ensure consistent results.
        // i.e. We were seeing in-consistent ordering when querying over parquets in staging.
        let mut partitioned_files = Vec::with_capacity(parquet_files.len());
        for file_path in parquet_files {
            let Ok(file_meta) = file_path.metadata() else {
                continue;
            };
            let file = PartitionedFile::new(file_path.display().to_string(), file_meta.len());
            partitioned_files.push(file)
        }

        // // NOTE: There is the possibility of a parquet file being pushed to object store
        // // and deleted from staging in the time it takes for datafusion to get to it.
        // // Staging parquet execution plan
        // let object_store_url = if let Some(tenant_id) = self.tenant_id.as_ref() {
        //     &format!("file://{tenant_id}/")
        // } else {
        //     "file:///"
        // };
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
    // Writer metadata does not prove intra-file order, even for a single file.
    let output_ordered_by_time = false;
    let mut partitioned_files = Vec::with_capacity(file_groups.len());
    let mut column_statistics = HashMap::<String, Option<TypedStatistics>>::new();
    let mut count = 0;
    let mut file_count = 0u64;
    for group in file_groups {
        let mut partition = Vec::with_capacity(group.len());
        for file in group {
            #[allow(unused_mut)]
            let File {
                mut file_path,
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
            {
                if !_is_hot_tier && PARSEABLE.storage.name() == "drive" {
                    file_path = object_store::path::Path::from_absolute_path(file_path)
                        .unwrap()
                        .to_string();
                }
            }
            let pf = PartitionedFile::new(file_path, file_size);
            partition.push(pf);

            columns.into_iter().for_each(|col| {
                column_statistics
                    .entry(col.name)
                    .and_modify(|x| {
                        if let Some((stats, col_stats)) = x.as_ref().cloned().zip(col.stats.clone())
                        {
                            // update() returns None on type mismatch (e.g. column
                            // historically written as both Utf8 and Timestamp(ms)).
                            // Dropping to None here makes the planner skip min/max
                            // pushdown for this column instead of crashing the worker.
                            *x = stats.update(col_stats);
                        }
                    })
                    .or_insert_with(|| col.stats.as_ref().cloned());
            });
            count += num_rows;
        }
        partitioned_files.push(partition);
    }
    let statistics = schema
        .fields()
        .iter()
        .map(|field| {
            column_statistics
                .get(field.name())
                .and_then(|stats| stats.as_ref())
                .and_then(|stats| stats.clone().min_max_as_scalar(field.data_type()))
                .map(|(min, max)| datafusion::common::ColumnStatistics {
                    null_count: Precision::Absent,
                    max_value: Precision::Exact(max),
                    min_value: Precision::Exact(min),
                    distinct_count: Precision::Absent,
                    sum_value: Precision::Absent,
                    byte_size: Precision::Absent,
                })
                .unwrap_or_default()
        })
        .collect();

    let statistics = datafusion::common::Statistics {
        num_rows: Precision::Exact(count as usize),
        total_byte_size: Precision::Absent,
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

pub async fn collect_from_snapshot(
    snapshot: &Snapshot,
    time_filters: &[PartialTimeFilter],
    filters: &[Expr],
    limit: Option<usize>,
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

    let manifest_files: Vec<_> = manifest_files
        .into_iter()
        .flatten()
        .flat_map(|file| file.files)
        .rev()
        .collect();

    // One parallel pass rather than a `retain` per filter. Every
    // `can_be_pruned` call linearly scans the file's column list (hundreds of
    // entries on wide streams), so a sequential pass per filter over tens of
    // thousands of files is hundreds of milliseconds of single threaded work.
    // `position` matches the sequential chain: a file is dropped by the first
    // filter that rejects it.
    let prune_reason: Vec<Option<usize>> = manifest_files
        .par_iter()
        .map(|file| filters.iter().position(|filter| file.can_be_pruned(filter)))
        .collect();

    // Parallel because of the drops, not the filtering. Pruning discards the
    // overwhelming majority of files, and every discarded `File` owns a `Vec`
    // of hundreds of `Column`s, each with its own heap allocated name and
    // stats. Tens of millions of frees on one thread is hundreds of
    // milliseconds; `into_par_iter` spreads them. Order is preserved — the
    // `rev()` above establishes the ordering the limit below depends on.
    let mut manifest_files: Vec<_> = manifest_files
        .into_par_iter()
        .zip(prune_reason)
        .filter_map(|(file, reason)| reason.is_none().then_some(file))
        .collect();

    if let Some(limit) = limit {
        let limit = limit as u64;
        let mut curr_limit = 0;
        let mut pos = None;

        for (index, file) in manifest_files.iter().enumerate() {
            curr_limit += file.num_rows();
            if curr_limit >= limit {
                pos = Some(index);
                break;
            }
        }

        if let Some(pos) = pos {
            manifest_files.truncate(pos + 1);
        }
    }

    Ok(manifest_files)
}

#[async_trait::async_trait]
impl TableProvider for StandardTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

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
        // Only standalone reads local staging; distributed nodes don't.
        if PARSEABLE.options.mode == Mode::All && is_within_staging_window(&time_filters) {
            self.get_staging_execution_plan(
                &mut staging_plans,
                projection,
                filters,
                limit,
                state,
                time_partition.as_ref(),
            )
            .await?;
        };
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

        let mut manifest_files = collect_from_snapshot(
            &merged_snapshot,
            &time_filters,
            filters,
            limit,
            &self.stream,
            &self.tenant_id,
        )
        .await?;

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

/// Streams one staging arrow file, adapted to the table schema. Stops at a torn
/// tail (file still being written), skips batches that don't fit the schema, and
/// yields nothing if the file was renamed or converted since listing.
#[derive(Debug)]
struct StagingArrowPartition {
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
fn staging_arrow_exec(
    files: Vec<PathBuf>,
    schema: SchemaRef,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    projection: Option<&[usize]>,
    limit: Option<usize>,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let partitions = files
        .into_iter()
        .map(|path| {
            Arc::new(StagingArrowPartition {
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

/// Staging arrow scan sorted newest first on `time_column`, since arrow files hold
/// rows in append order. `limit` becomes the sort's fetch, so it keeps the newest
/// rows. Unsorted when nothing is projected (e.g. `count(*)`) or the column is missing.
pub fn sorted_staging_arrow_exec(
    files: Vec<PathBuf>,
    schema: SchemaRef,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    projection: Option<&[usize]>,
    limit: Option<usize>,
    time_column: &str,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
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

/// Passthrough that requires its input sorted newest first. Without it the
/// optimizer drops the staging sort whenever the query has no ORDER BY.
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
        UnionExec::try_new(plans)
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

    use arrow_schema::{DataType, Field, Schema};
    use chrono::{DateTime, Duration, NaiveDate, NaiveDateTime, NaiveTime, Utc};
    use datafusion::{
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

    use crate::catalog::{
        column::{Column, Int64Type, TypedStatistics},
        manifest::{File, SortOrder},
        snapshot::ManifestItem,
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
                    row_group_size: 1048576,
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
                .convert_disk_files_to_parquet(None, None, false, true, &None)
                .unwrap();
            let paths = staging.parquet_files();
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
            let stats = StatisticsContext::new();
            let raw_stats = stats.compute(raw.as_ref(), &StatisticsArgs::new()).unwrap();
            let stripped = super::without_output_ordering(raw);
            assert_eq!(
                stripped.limit_behavior(),
                datafusion::physical_plan::execution_plan::LimitBehavior::Stops
            );
            assert!(stripped.output_ordering().is_none());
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
                        },
                        file,
                        listing: Some(listing),
                    }),
                )
                .unwrap();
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
                    assert_eq!(actual, expected);
                }
            }
        }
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

        // Time column outside the projection: sorted, then dropped.
        let plan =
            sorted_staging_arrow_exec(files.clone(), table_schema(), None, Some(&[1]), None, "a")
                .unwrap();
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
    async fn optimizer_keeps_staging_order_without_order_by() {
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

        // No limit: parallel union, staging still newest first.
        let batches = ctx
            .sql("SELECT a FROM t")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let staging: Vec<i64> = rows(&batches).into_iter().filter(|v| *v != 0).collect();
        assert_eq!(staging, vec![5, 4, 3, 2, 1]);
        assert!(plan_of("SELECT a FROM t").await.contains("UnionExec"));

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
            plan.contains("UnionExec") && !plan.contains("StagingFirstExec"),
            "{plan}"
        );

        fs::remove_dir_all(&dir).unwrap();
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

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

use std::{any::Any, cmp::Reverse, collections::HashMap, ops::Bound, sync::Arc};

pub(crate) mod staging_parquet;
use staging_parquet::{lease_staging_parquet, validate_staging_parquet_with_schema};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Schema, SchemaRef};
use chrono::{DateTime, NaiveDateTime, TimeDelta, Timelike, Utc};
use datafusion::{
    catalog::{SchemaProvider, Session, streaming::StreamingTable},
    common::{
        Constraints, ToDFSchema,
        stats::Precision,
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
    },
    datasource::{
        DefaultTableSource, MemTable, TableProvider,
        file_format::{FileFormat, parquet::ParquetFormat},
        listing::PartitionedFile,
        physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource},
        provider_as_source,
    },
    error::{DataFusionError, Result as DataFusionResult},
    execution::object_store::ObjectStoreUrl,
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{
        BinaryExpr, Operator, TableProviderFilterPushDown, TableSource, TableType,
        physical_planning_context::PhysicalPlanningContext, utils::conjunction,
    },
    physical_expr::{EquivalenceProperties, create_physical_expr},
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties, Statistics,
        empty::EmptyExec,
        execution_plan::{Boundedness, EmissionType},
        filter::FilterExecBuilder,
        stream::RecordBatchReceiverStream,
        streaming::PartitionStream,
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
pub(super) const MANIFEST_FETCH_CONCURRENCY: usize = 64;

fn cached_num_cpus() -> usize {
    static CPUS: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *CPUS.get_or_init(num_cpus::get)
}

use crate::{
    catalog::{
        ManifestFile, Snapshot as CatalogSnapshot,
        column::{Column, TypedStatistics},
        manifest::File,
        snapshot::{ManifestItem, Snapshot},
    },
    event::DEFAULT_TIMESTAMP_KEY,
    hottier::{GLOBAL_HOTTIER, HotTierManager},
    metastore::metadata_cache::METADATA_CACHE,
    metrics::{
        QUERY_CACHE_HIT, increment_files_scanned_in_hottier_by_date,
        increment_files_scanned_in_query_by_date,
    },
    option::Mode,
    parseable::{DEFAULT_TENANT, PARSEABLE, STREAM_EXISTS, StagingCapture, StagingDiskSource},
    storage::{ObjectStorage, ObjectStoreFormat},
    utils::arrow::batch_adapter::BatchAdapter,
};

use super::listing_table_builder::ListingTableBuilder;

// schema provider for stream based on global data
#[derive(Debug)]
pub struct GlobalSchemaProvider {
    pub storage: Arc<dyn ObjectStorage>,
    pub tenant_id: Option<String>,
    pub schema_force_view_types: bool,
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
            let storage_schema = stream.get_schema();
            Ok(Some(Arc::new(StandardTableProvider {
                schema: parquet_query_schema(&storage_schema, self.schema_force_view_types),
                storage_schema,
                stream: name.to_owned(),
                tenant_id: self.tenant_id.clone(),
                time_partition: stream.get_time_partition(),
                hot_tier_guarded: false,
                planning_cache: None,
            })))
        } else {
            Ok(None)
        }
    }

    fn table_exist(&self, name: &str) -> bool {
        PARSEABLE.get_stream(name, &self.tenant_id).is_ok()
    }
}

#[derive(Clone, Debug)]
struct StandardTableProvider {
    schema: SchemaRef,
    storage_schema: SchemaRef,
    // prefix under which to find snapshot
    stream: String,
    tenant_id: Option<String>,
    // Column the stream's data files are partitioned by; `p_timestamp` when `None`.
    time_partition: Option<String>,
    hot_tier_guarded: bool,
    planning_cache: Option<Arc<PlanningCache>>,
}

// Installed on a cloned table source for one opted-in request only. Historical
// scans can share a metadata view; staging scans retain the publication capture
// and refresh sequence below and deliberately bypass this cache.
#[derive(Debug, Default)]
struct PlanningCache {
    format: tokio::sync::OnceCell<ObjectStoreFormat>,
    manifests: tokio::sync::Mutex<HashMap<String, Option<Arc<crate::catalog::manifest::Manifest>>>>,
}

pub(super) fn with_planning_cache(
    plan: datafusion::logical_expr::LogicalPlan,
) -> DataFusionResult<datafusion::logical_expr::LogicalPlan> {
    plan.transform_up(|node| {
        if let datafusion::logical_expr::LogicalPlan::TableScan(mut scan) = node {
            if let Some(provider) = standard_table_provider(&scan.source) {
                let mut provider = provider.clone();
                provider.planning_cache = Some(Arc::new(PlanningCache::default()));
                scan.source = provider_as_source(Arc::new(provider));
            }
            Ok(Transformed::yes(
                datafusion::logical_expr::LogicalPlan::TableScan(scan),
            ))
        } else {
            Ok(Transformed::no(node))
        }
    })
    .map(|t| t.data)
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
        hot_tier_guarded: true,
        ..provider.clone()
    })))
}

pub fn exact_source_filters(filters: &[Expr]) -> Vec<Expr> {
    filters
        .iter()
        .filter(|filter| expr_in_boundary(filter))
        .cloned()
        .collect()
}

/// Scans `table`, whose scan ignores pushed filters, and enforces the filters
/// `StandardTableProvider` reports as `Exact` (`exact_source_filters` is a
/// superset of them: see `filter_pushdown`).
///
/// DataFusion removes the `FilterExec` above the scan for `Exact` filters. Parquet
/// scans enforce them through the source predicate (see `exact_source_filters`),
/// but `MemTable` and `ListingTable` do not, so their rows are filtered here. The
/// limit is applied after the filter, and the filter's columns are scanned even
/// when they are not projected.
async fn scan_enforcing_exact_filters(
    table: &dyn TableProvider,
    state: &dyn Session,
    projection: Option<&Vec<usize>>,
    filters: &[Expr],
    limit: Option<usize>,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let Some(predicate) = conjunction(exact_source_filters(filters)) else {
        return table.scan(state, projection, filters, limit).await;
    };

    let schema = table.schema();
    let scan_projection = projection
        .map(|projection| {
            let mut columns = projection.clone();
            for column in predicate.column_refs() {
                columns.push(schema.index_of(&column.name)?);
            }
            columns.sort_unstable();
            columns.dedup();
            Ok::<_, DataFusionError>(columns)
        })
        .transpose()?;
    // Positions of the requested columns in the scan's output.
    let output_projection =
        projection
            .zip(scan_projection.as_ref())
            .map(|(projection, scanned)| {
                projection
                    .iter()
                    .map(|index| {
                        scanned
                            .binary_search(index)
                            .expect("projected column is scanned")
                    })
                    .collect_vec()
            });

    let input = table
        .scan(state, scan_projection.as_ref(), filters, None)
        .await?;
    let predicate = create_physical_expr(
        &predicate,
        &input.schema().to_dfschema()?,
        state.execution_props(),
        &PhysicalPlanningContext::default(),
    )?;
    let filter = FilterExecBuilder::new(predicate, input)
        .apply_projection(output_projection)?
        .with_fetch(limit)
        .build()?;
    Ok(Arc::new(filter))
}

/// DataFusion's Parquet reader can decode a top-level string directly into
/// views when its explicit file schema requests them. Use the same fields for
/// SQL planning, file statistics, and all branches of the table scan.
pub fn parquet_query_schema(schema: &SchemaRef, force_views: bool) -> SchemaRef {
    if !force_views
        || !schema
            .fields()
            .iter()
            .any(|f| f.data_type() == &DataType::Utf8)
    {
        return Arc::clone(schema);
    }
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            if field.data_type() == &DataType::Utf8 {
                Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8View))
            } else {
                Arc::clone(field)
            }
        })
        .collect_vec();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata.clone()))
}

/// Pass the schema advertised by the table provider. Call `parquet_query_schema`
/// at registration to opt both SQL planning and file decoding into string views.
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
        let predicate = state.create_physical_expr(expr, &schema.to_dfschema()?)?;
        file_source = file_source.with_predicate(predicate);
    }

    Ok((file_format, file_source))
}

/// Downgrades file-level statistics from `Exact` to `Inexact` whenever a scan
/// enforces row-level predicates that may discard rows inside a file.
///
/// Leaving `Precision::Exact` on a predicate-filtered scan allows DataFusion's
/// `AggregateStatistics` rule to shortcut `COUNT(*)`, `MIN`, or `MAX` to
/// pre-filter manifest totals/bounds.
fn to_inexact_statistics(statistics: Statistics) -> Statistics {
    Statistics {
        num_rows: statistics.num_rows.to_inexact(),
        total_byte_size: statistics.total_byte_size.to_inexact(),
        column_statistics: statistics
            .column_statistics
            .into_iter()
            .map(|col| datafusion::common::ColumnStatistics {
                null_count: col.null_count.to_inexact(),
                max_value: col.max_value.to_inexact(),
                min_value: col.min_value.to_inexact(),
                distinct_count: col.distinct_count.to_inexact(),
                sum_value: col.sum_value.to_inexact(),
                byte_size: col.byte_size.to_inexact(),
            })
            .collect(),
    }
}

pub fn balanced_file_groups(manifest_files: Vec<File>, target_partitions: usize) -> Vec<Vec<File>> {
    balanced_scan_file_groups(manifest_files, target_partitions)
}

/// [`balanced_file_groups`] over owned or borrowed manifest entries.
fn balanced_scan_file_groups<T: ScanFile>(
    manifest_files: Vec<T>,
    target_partitions: usize,
) -> Vec<Vec<T>> {
    let group_count = target_partitions.min(manifest_files.len());
    if group_count == 0 {
        return Vec::new();
    }

    // Longest-processing-time scheduling avoids a large file being assigned near the end and
    // leaving one scan partition as the tail. Keep each group's original (newest-first manifest)
    // file order after the assignment.
    let mut files = manifest_files.into_iter().enumerate().collect_vec();
    files.sort_by_key(|(original_index, file)| (Reverse(file.file().file_size), *original_index));

    let mut groups = Vec::from_iter((0..group_count).map(|_| Vec::new()));
    let mut group_bytes = vec![0_u64; group_count];
    for (original_index, file) in files {
        let group = group_bytes
            .iter()
            .enumerate()
            .min_by_key(|(index, bytes)| (**bytes, *index))
            .map(|(index, _)| index)
            .expect("at least one file group");
        group_bytes[group] = group_bytes[group].saturating_add(file.file().file_size);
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

/// Which planner path produced a Parquet scan. Three of them read `file:///`
/// URLs with very different lifetimes, so the URL alone cannot decide whether
/// file bytes may be cached across queries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ParquetScanSource {
    /// Per-query staging leases (`.query-parquet-*/N.lease`): unique paths
    /// that are unlinked when the query drops them, so nothing is ever reused.
    Staging,
    /// Hot-tier disk copies of manifest files, renamed into place once fully
    /// downloaded and pinned by `HotTierQueryGuard` while the query runs.
    HotTier,
    /// Published manifest files read through the primary storage backend:
    /// `LocalFS` (`file:///`) or a remote object store.
    Published,
}

/// Where an immutable local Parquet file comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LocalParquetOrigin {
    /// Published by the `LocalFS` storage backend (write-once, hard link or
    /// temp file + rename).
    LocalStore,
    /// Hot-tier disk copy of a remote manifest file.
    HotTier,
}

/// Cross-query byte-cache policy for one Parquet scan, decided from where its
/// files come from rather than from the store URL alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ParquetCachePolicy {
    /// Never cache: ephemeral staging leases.
    Bypass,
    /// Remote object store files, eligible for the small-file cache.
    Remote,
    /// Published, immutable local Parquet. Kept apart from [`Self::Bypass`]
    /// so a local cache can be enabled for these files without ever admitting
    /// staging leases; see [`local_immutable_cache_enabled`].
    LocalImmutable(LocalParquetOrigin),
}

/// Server small-file cache settings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SmallFileCacheSettings {
    /// Cache scope of the primary storage backend.
    pub storage_scope: usize,
    pub budget: usize,
    pub enabled: bool,
    pub local_validation: super::small_file_cache::LocalValidationMode,
}

impl SmallFileCacheSettings {
    fn from_server() -> Self {
        let mode = PARSEABLE.options.mode;
        let force_stat = std::env::var("P_LOCAL_PARQUET_CACHE_VALIDATE")
            .is_ok_and(|value| value.eq_ignore_ascii_case("stat"));
        let local_validation = if mode == crate::option::Mode::All && !force_stat {
            super::small_file_cache::LocalValidationMode::InProcessInvalidation
        } else {
            super::small_file_cache::LocalValidationMode::Stat
        };
        let budget = super::small_file_cache::effective_small_file_cache_budget(
            PARSEABLE.options.small_file_cache_size,
            PARSEABLE.options.query_memory_pool_size,
            mode,
        );
        Self {
            storage_scope: Arc::as_ptr(&PARSEABLE.storage) as *const () as usize,
            budget,
            enabled: PARSEABLE.options.small_file_cache_enabled,
            local_validation,
        }
    }
}

/// Whether immutable local Parquet from `origin` goes through the small-file
/// cache. Both local published stores and HotTier local copies are now backed
/// by `small_file_cache`'s sharded `LocalImmutable` cache.
const fn local_immutable_cache_enabled(origin: LocalParquetOrigin) -> bool {
    match origin {
        LocalParquetOrigin::LocalStore | LocalParquetOrigin::HotTier => true,
    }
}

/// Small-file cache scope for hot-tier files. Storage scopes are addresses of
/// the aligned storage provider, so an odd value never collides with them.
const HOT_TIER_CACHE_SCOPE: usize = 1;

impl ParquetCachePolicy {
    /// Classifies a scan from its planner path and store URL.
    pub(super) fn classify(source: ParquetScanSource, object_store_url: &ObjectStoreUrl) -> Self {
        match source {
            ParquetScanSource::Staging => Self::Bypass,
            ParquetScanSource::HotTier => Self::LocalImmutable(LocalParquetOrigin::HotTier),
            ParquetScanSource::Published if is_local_file_url(object_store_url) => {
                Self::LocalImmutable(LocalParquetOrigin::LocalStore)
            }
            ParquetScanSource::Published => Self::Remote,
        }
    }

    /// Converts this planner-level classification into `small_file_cache`'s
    /// concrete install policy. `settings` is only read for scans that may be
    /// cached (staging scans never read server settings).
    pub(super) fn into_small_file_cache_policy(
        self,
        settings: impl FnOnce() -> SmallFileCacheSettings,
    ) -> super::small_file_cache::ParquetCachePolicy {
        match self {
            Self::Bypass => super::small_file_cache::ParquetCachePolicy::Bypass,
            Self::Remote => {
                let settings = settings();
                if settings.enabled && settings.budget > 0 {
                    super::small_file_cache::ParquetCachePolicy::Remote {
                        scope: settings.storage_scope,
                        budget: settings.budget,
                    }
                } else {
                    super::small_file_cache::ParquetCachePolicy::Bypass
                }
            }
            Self::LocalImmutable(origin) => {
                if !local_immutable_cache_enabled(origin) {
                    return super::small_file_cache::ParquetCachePolicy::Bypass;
                }
                let settings = settings();
                if !settings.enabled || settings.budget == 0 {
                    return super::small_file_cache::ParquetCachePolicy::Bypass;
                }
                match origin {
                    LocalParquetOrigin::LocalStore => {
                        super::small_file_cache::ParquetCachePolicy::local_immutable(
                            settings.storage_scope,
                            settings.budget,
                            settings.local_validation,
                        )
                    }
                    // HotTier evicts and re-downloads cached files independently
                    // of `LocalFS`, so always validate via `stat` (no `ctime`).
                    LocalParquetOrigin::HotTier => {
                        super::small_file_cache::ParquetCachePolicy::local_immutable(
                            HOT_TIER_CACHE_SCOPE,
                            settings.budget,
                            super::small_file_cache::LocalValidationMode::Stat,
                        )
                    }
                }
            }
        }
    }
}

fn is_local_file_url(object_store_url: &ObjectStoreUrl) -> bool {
    object_store_url.as_str().starts_with("file:")
}

/// Builds the Parquet scan over manifest or staging files.
///
/// No output ordering is declared. A manifest's `sort_order_id` only copies the Parquet footer's
/// `sorting_columns`, and the writer declares time-descending order without sorting: concurrent
/// requests append in writer-lock order rather than `p_timestamp` order, and time-partitioned rows
/// keep the client's order. Declaring that unverified order lets DataFusion drop a sort or stop a
/// TopK scan early (for example `ORDER BY p_timestamp DESC NULLS LAST LIMIT n`) and return the
/// wrong rows.
#[allow(clippy::too_many_arguments)]
async fn parquet_scan_plan(
    schema: SchemaRef,
    object_store_url: ObjectStoreUrl,
    partitions: Vec<Vec<PartitionedFile>>,
    statistics: Statistics,
    projection: Option<&Vec<usize>>,
    filters: &[Expr],
    limit: Option<usize>,
    state: &dyn Session,
    batch_size: usize,
    source: ParquetScanSource,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let small_file_cache = ParquetCachePolicy::classify(source, &object_store_url)
        .into_small_file_cache_policy(SmallFileCacheSettings::from_server);
    parquet_scan_plan_with_small_file_cache(
        schema,
        object_store_url,
        partitions,
        statistics,
        projection,
        filters,
        limit,
        state,
        batch_size,
        small_file_cache,
    )
    .await
}

/// Compatibility entry point taking raw `(scope, budget, enabled)` small-file
/// cache options. The files are treated as published manifest files, so
/// `file:///` URLs classify as [`ParquetCachePolicy::LocalImmutable`].
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) async fn parquet_scan_plan_with_cache_options(
    schema: SchemaRef,
    object_store_url: ObjectStoreUrl,
    partitions: Vec<Vec<PartitionedFile>>,
    statistics: Statistics,
    projection: Option<&Vec<usize>>,
    filters: &[Expr],
    limit: Option<usize>,
    state: &dyn Session,
    batch_size: usize,
    cache_options: (usize, usize, bool),
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let (storage_scope, budget, enabled) = cache_options;
    let small_file_cache =
        ParquetCachePolicy::classify(ParquetScanSource::Published, &object_store_url)
            .into_small_file_cache_policy(|| SmallFileCacheSettings {
                storage_scope,
                budget,
                enabled,
                local_validation: super::small_file_cache::LocalValidationMode::Stat,
            });
    parquet_scan_plan_with_small_file_cache(
        schema,
        object_store_url,
        partitions,
        statistics,
        projection,
        filters,
        limit,
        state,
        batch_size,
        small_file_cache,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn parquet_scan_plan_with_small_file_cache(
    schema: SchemaRef,
    object_store_url: ObjectStoreUrl,
    partitions: Vec<Vec<PartitionedFile>>,
    statistics: Statistics,
    projection: Option<&Vec<usize>>,
    filters: &[Expr],
    limit: Option<usize>,
    state: &dyn Session,
    batch_size: usize,
    small_file_cache: super::small_file_cache::ParquetCachePolicy,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let exact_filters = exact_source_filters(filters);
    let statistics = if exact_filters.is_empty() {
        statistics
    } else {
        to_inexact_statistics(statistics)
    };
    let needs_post_scan_filter = !exact_filters.is_empty()
        && !state
            .default_table_options()
            .parquet
            .global
            .pushdown_filters;
    let post_scan_predicate = if needs_post_scan_filter {
        conjunction(exact_filters.clone())
    } else {
        None
    };

    let (scan_projection, output_projection) = if let Some(predicate) = post_scan_predicate.as_ref()
    {
        let scan_proj = projection
            .map(|projection| {
                let mut columns = projection.clone();
                for column in predicate.column_refs() {
                    columns.push(schema.index_of(&column.name)?);
                }
                columns.sort_unstable();
                columns.dedup();
                Ok::<_, DataFusionError>(columns)
            })
            .transpose()?;
        let out_proj = projection.zip(scan_proj.as_ref()).map(|(proj, scanned)| {
            proj.iter()
                .map(|index| {
                    scanned
                        .binary_search(index)
                        .expect("projected column is scanned")
                })
                .collect_vec()
        });
        (scan_proj, out_proj)
    } else {
        (projection.cloned(), None)
    };

    let (file_format, file_source) =
        build_parquet_scan_components_with_filters(schema, exact_filters, state)?;
    let cache_install = if matches!(
        small_file_cache,
        super::small_file_cache::ParquetCachePolicy::Bypass
    ) {
        None
    } else {
        Some((
            state.runtime_env().object_store(&object_store_url)?,
            small_file_cache,
        ))
    };

    // create file groups from vec file partitions
    let file_groups = partitions.into_iter().map(FileGroup::new).collect_vec();

    let mut conf_builder = FileScanConfigBuilder::new(object_store_url, file_source.into())
        .with_statistics(statistics)
        .with_batch_size(Some(batch_size))
        .with_constraints(Constraints::default())
        .with_file_groups(file_groups);

    // Set projection if provided
    if let Some(proj_indices) = scan_projection {
        conf_builder = conf_builder.with_projection_indices(Some(proj_indices))?;
    }

    // Only push limit into Parquet when rows are not further filtered above it.
    if post_scan_predicate.is_none()
        && let Some(lim) = limit
    {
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
    let plan = if let Some((store, cache_policy)) = cache_install {
        super::small_file_cache::install_with_policy(
            plan,
            store,
            cache_policy,
            state
                .config()
                .get_extension::<super::small_file_cache::RequestView>()
                .unwrap_or_default(),
        )?
    } else {
        plan
    };

    if let Some(predicate) = post_scan_predicate {
        let physical_predicate = create_physical_expr(
            &predicate,
            &plan.schema().to_dfschema()?,
            state.execution_props(),
            &PhysicalPlanningContext::default(),
        )?;
        let filter = FilterExecBuilder::new(physical_predicate, plan)
            .apply_projection(output_projection)?
            .with_fetch(limit)
            .build()?;
        Ok(Arc::new(filter))
    } else {
        Ok(plan)
    }
}

// A snapshot used with staging must be fetched after staging is leased. If
// remote settings newly require staging, discard the first snapshot and retry.
async fn capture_before_snapshot<T, M, C, L, F, I>(
    predicted: bool,
    mut capture: C,
    mut load: L,
    includes_staging: I,
) -> DataFusionResult<(M, Option<T>)>
where
    C: FnMut() -> DataFusionResult<T>,
    L: FnMut(bool) -> F,
    F: std::future::Future<Output = DataFusionResult<M>>,
    I: Fn(&M) -> bool,
{
    let pending = predicted.then(&mut capture);
    let mut captured = None;
    let mut metadata = load(false).await?;
    if predicted && includes_staging(&metadata) {
        captured = Some(pending.expect("predicted capture")?);
    }
    if !predicted && includes_staging(&metadata) {
        captured = Some(capture()?);
        metadata = load(true).await?;
    }
    Ok((metadata, captured))
}

impl StandardTableProvider {
    fn cache_for_filters(&self, filters: &[Expr]) -> Option<&PlanningCache> {
        self.planning_cache.as_deref().filter(|_| {
            !is_within_staging_window(&extract_primary_filter(filters, &self.time_partition))
        })
    }

    /// Historical scans may read process-wide cached metadata (bounded by a
    /// short TTL and invalidated by local writes). Scans that reach into the
    /// staging window keep reading fresh metadata.
    fn shares_metadata(&self, filters: &[Expr]) -> bool {
        METADATA_CACHE.enabled()
            && !is_within_staging_window(&extract_primary_filter(filters, &self.time_partition))
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_parquet_physical_plan(
        &self,
        execution_plans: &mut Vec<Arc<dyn ExecutionPlan>>,
        object_store_url: ObjectStoreUrl,
        partitions: Vec<Vec<PartitionedFile>>,
        statistics: Statistics,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
        state: &dyn Session,
        source: ParquetScanSource,
    ) -> Result<(), DataFusionError> {
        let plan = parquet_scan_plan(
            self.schema.clone(),
            object_store_url,
            partitions,
            statistics,
            projection,
            filters,
            limit,
            state,
            PARSEABLE.options.execution_batch_size,
            source,
        )
        .await?;

        execution_plans.push(plan);

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn push_manifest_parquet_plans<T: ScanFile + Send>(
        &self,
        execution_plans: &mut Vec<Arc<dyn ExecutionPlan>>,
        object_store_url: ObjectStoreUrl,
        files: Vec<T>,
        source: ParquetScanSource,
        time_column: &str,
        projection: Option<&Vec<usize>>,
        exact_filter_plan: &ExactTimeFilterPlan,
        limit: Option<usize>,
        state: &dyn Session,
    ) -> Result<(), DataFusionError> {
        let is_hot_tier = source == ParquetScanSource::HotTier;
        let (interior_files, boundary_files) = exact_filter_plan.split_files(files, &self.schema);
        if !interior_files.is_empty() {
            let (partitioned_files, statistics, _) = self.partitioned_files(
                interior_files,
                state.config_options().execution.target_partitions,
                is_hot_tier,
                time_column,
            );
            // Interior files provably satisfy every exact time bound without
            // nulls; omit the exact time predicates so DataFusion does not
            // decode the time column when unprojected.
            self.create_parquet_physical_plan(
                execution_plans,
                object_store_url.clone(),
                partitioned_files,
                statistics,
                projection,
                &[],
                limit,
                state,
                source,
            )
            .await?;
        }
        if !boundary_files.is_empty() {
            let (partitioned_files, statistics, _) = self.partitioned_files(
                boundary_files,
                state.config_options().execution.target_partitions,
                is_hot_tier,
                time_column,
            );
            self.create_parquet_physical_plan(
                execution_plans,
                object_store_url,
                partitioned_files,
                statistics,
                projection,
                &exact_filter_plan.exact_exprs,
                limit,
                state,
                source,
            )
            .await?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn get_hottier_exectuion_plan(
        &self,
        execution_plans: &mut Vec<Arc<dyn ExecutionPlan>>,
        hot_tier_manager: &HotTierManager,
        manifest_files: &mut Vec<File>,
        projection: Option<&Vec<usize>>,
        exact_filter_plan: &ExactTimeFilterPlan,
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

        if hot_tier_files.is_empty() {
            return Ok(());
        }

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

        self.push_manifest_parquet_plans(
            execution_plans,
            ObjectStoreUrl::parse("file:///").unwrap(),
            hot_tier_files,
            ParquetScanSource::HotTier,
            time_partition.as_deref().unwrap_or(DEFAULT_TIMESTAMP_KEY),
            projection,
            exact_filter_plan,
            limit,
            state,
        )
        .await
    }

    /// Create an execution plan over the records in arrows and parquet that are still in staging, awaiting push to object storage
    async fn get_staging_execution_plan(
        &self,
        execution_plans: &mut Vec<Arc<dyn ExecutionPlan>>,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
        state: &dyn Session,
        captured: (StagingCapture, Vec<PartitionedFile>),
    ) -> Result<(), DataFusionError> {
        staging_execution_plans(
            &self.schema,
            execution_plans,
            projection,
            filters,
            limit,
            state,
            captured,
            PARSEABLE.options.execution_batch_size,
            self.time_partition.as_deref(),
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
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<(), DataFusionError> {
        ListingTableBuilder::new(self.stream.to_owned())
            .with_parquet_options(state.default_table_options().parquet)
            .populate_via_listing_with_cache(
                glob_storage.clone(),
                time_filters,
                Some(&METADATA_CACHE),
            )
            .and_then(|builder| async {
                let table =
                    builder.build(self.schema.clone(), |x| glob_storage.query_prefixes(x))?;
                if let Some(table) = table {
                    let plan = scan_enforcing_exact_filters(
                        table.as_ref(),
                        state,
                        projection,
                        filters,
                        limit,
                    )
                    .await?;
                    execution_plans.push(plan);
                }

                Ok(())
            })
            .await?;

        Ok(())
    }

    fn final_plan(
        &self,
        mut execution_plans: Vec<Arc<dyn ExecutionPlan>>,
        projection: Option<&Vec<usize>>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        let exec: Arc<dyn ExecutionPlan> = if execution_plans.is_empty() {
            let schema = match projection {
                Some(projection) => Arc::new(self.schema.project(projection)?),
                None => self.schema.to_owned(),
            };
            Arc::new(EmptyExec::new(schema))
        } else if execution_plans.len() == 1 {
            execution_plans.pop().unwrap()
        } else {
            UnionExec::try_new(execution_plans)?
        };
        Ok(exec)
    }

    fn partitioned_files<T: ScanFile>(
        &self,
        manifest_files: Vec<T>,
        target_partitions: usize,
        _is_hot_tier: bool,
        time_column: &str,
    ) -> (
        Vec<Vec<PartitionedFile>>,
        datafusion::common::Statistics,
        bool,
    ) {
        partitioned_scan_files(
            &self.schema,
            &self.tenant_id,
            manifest_files,
            target_partitions,
            _is_hot_tier,
            time_column,
        )
    }
}

/// Upper bound on `file_count * schema.fields().len()` for attaching full
/// per-file `ColumnStatistics` to every `PartitionedFile` and merging dense
/// non-time table statistics. Above this budget (e.g. 10,000 files × 400
/// columns), `partitioned_files` skips per-file `Statistics` and only merges
/// certified bounds for `time_column` to bound planning memory and CPU.
const MAX_PER_FILE_COLUMN_STATS: usize = 250_000;

fn merge_certified_scalar_bounds(
    acc: (ScalarValue, ScalarValue),
    next: (ScalarValue, ScalarValue),
) -> Option<(ScalarValue, ScalarValue)> {
    let (acc_min, acc_max) = acc;
    let (next_min, next_max) = next;
    let min = match acc_min.partial_cmp(&next_min)? {
        std::cmp::Ordering::Greater => next_min,
        _ => acc_min,
    };
    let max = match acc_max.partial_cmp(&next_max)? {
        std::cmp::Ordering::Less => next_max,
        _ => acc_max,
    };
    Some((min, max))
}

/// Groups manifest files into scan partitions and merges their statistics.
///
/// The returned flag, whether the scan output is ordered by `time_column`, is always `false`: a
/// manifest's `sort_order_id` is copied from an unverified Parquet footer claim, so it cannot
/// prove that a file is sorted.
#[inline(always)]
pub fn partitioned_files(
    schema: &SchemaRef,
    tenant_id: &Option<String>,
    manifest_files: Vec<File>,
    target_partitions: usize,
    _is_hot_tier: bool,
    time_column: &str,
) -> (
    Vec<Vec<PartitionedFile>>,
    datafusion::common::Statistics,
    bool,
) {
    partitioned_scan_files(
        schema,
        tenant_id,
        manifest_files,
        target_partitions,
        _is_hot_tier,
        time_column,
    )
}

/// [`partitioned_files`] over owned or borrowed manifest entries. Borrowed
/// entries only copy their path; columns and statistics are read in place.
fn partitioned_scan_files<T: ScanFile>(
    schema: &SchemaRef,
    tenant_id: &Option<String>,
    manifest_files: Vec<T>,
    target_partitions: usize,
    _is_hot_tier: bool,
    time_column: &str,
) -> (
    Vec<Vec<PartitionedFile>>,
    datafusion::common::Statistics,
    bool,
) {
    let total_files = manifest_files.len();
    let num_fields = schema.fields().len();
    let within_stats_budget = total_files.saturating_mul(num_fields) <= MAX_PER_FILE_COLUMN_STATS;
    let attach_per_file_stats = within_stats_budget;
    let time_col_idx = schema.index_of(time_column).ok();

    let file_groups = balanced_scan_file_groups(manifest_files, target_partitions);
    let mut partitioned_files = Vec::with_capacity(file_groups.len());
    // Per-schema-field merged certified min/max across ALL files:
    //   None                  => no file processed yet
    //   Some(Some((lo, hi)))  => valid merged certified bounds across every file seen so far
    //   Some(None)            => poisoned (at least one file lacked valid certified stats)
    let mut merged_bounds: Vec<Option<Option<(ScalarValue, ScalarValue)>>> = vec![None; num_fields];
    let mut merged_null_counts: Vec<Option<u64>> = if within_stats_budget {
        vec![Some(0); num_fields]
    } else {
        let mut counts = vec![None; num_fields];
        if let Some(idx) = time_col_idx {
            counts[idx] = Some(0);
        }
        counts
    };
    let mut total_rows: Option<u64> = Some(0);
    let mut file_count = 0u64;
    for group in file_groups {
        let mut partition = Vec::with_capacity(group.len());
        for item in group {
            let File {
                num_rows,
                ref columns,
                file_size,
                ..
            } = *item.file();

            // Track billing metrics for files scanned in query
            file_count += 1;

            // object_store::path::Path doesn't automatically deal with Windows path separators
            // to do that, we are using from_absolute_path() which takes into consideration the underlying filesystem
            // before sending the file path to PartitionedFile
            // the github issue- https://github.com/parseablehq/parseable/issues/824
            // For some reason, the `from_absolute_path()` doesn't work for macos, hence the ugly solution
            // TODO: figure out an elegant solution to this
            let mut file_stats = None;
            if within_stats_budget {
                let mut file_cols: HashMap<&str, &Column> = HashMap::with_capacity(columns.len());
                for col in columns {
                    file_cols.entry(col.name.as_str()).or_insert(col);
                }

                let mut file_column_stats = if attach_per_file_stats {
                    Vec::with_capacity(num_fields)
                } else {
                    Vec::new()
                };
                for (field_idx, field) in schema.fields().iter().enumerate() {
                    let col = file_cols.get(field.name().as_str()).copied();
                    // Validate each file's column independently via provenance-checked
                    // `certified_min_max_as_scalar` before merging so invalid/uncertified/
                    // float bounds are never published or rehabilitated.
                    let certified_bounds =
                        col.and_then(|c| c.certified_min_max_as_scalar(field.data_type()));

                    if attach_per_file_stats {
                        let file_null_count = col
                            .and_then(|c| c.null_count)
                            .and_then(|n| usize::try_from(n).ok())
                            .map(Precision::Exact)
                            .unwrap_or(Precision::Absent);
                        let (file_min, file_max) = certified_bounds
                            .as_ref()
                            .map(|(min, max)| {
                                (Precision::Exact(min.clone()), Precision::Exact(max.clone()))
                            })
                            .unwrap_or((Precision::Absent, Precision::Absent));
                        file_column_stats.push(datafusion::common::ColumnStatistics {
                            null_count: file_null_count,
                            max_value: file_max,
                            min_value: file_min,
                            distinct_count: Precision::Absent,
                            sum_value: Precision::Absent,
                            byte_size: Precision::Absent,
                        });
                    }

                    // Sound table-level merge: every file must provide certified
                    // compatible bounds for a column to remain `Precision::Exact`.
                    merged_bounds[field_idx] =
                        match (merged_bounds[field_idx].take(), certified_bounds) {
                            (None, Some(bounds)) => Some(Some(bounds)),
                            (Some(Some(acc)), Some(bounds)) => {
                                Some(merge_certified_scalar_bounds(acc, bounds))
                            }
                            _ => Some(None),
                        };
                    merged_null_counts[field_idx] = match (
                        merged_null_counts[field_idx],
                        col.and_then(|c| c.null_count),
                    ) {
                        (Some(acc), Some(n)) => acc.checked_add(n),
                        _ => None,
                    };
                }

                if attach_per_file_stats {
                    // Leave `num_rows: Absent` on individual PartitionedFiles so
                    // DataFusion never mistakes pre-filter row counts on boundary
                    // scans, while exposing certified per-file min/max/null_count
                    // for ProgressiveTopKExec and pruning.
                    file_stats = Some(datafusion::common::Statistics {
                        num_rows: Precision::Absent,
                        total_byte_size: Precision::Absent,
                        column_statistics: file_column_stats,
                    });
                }
            } else if let Some(idx) = time_col_idx {
                let field = schema.field(idx);
                let col = columns.iter().find(|c| c.name == time_column);
                let certified_bounds =
                    col.and_then(|c| c.certified_min_max_as_scalar(field.data_type()));
                merged_bounds[idx] = match (merged_bounds[idx].take(), certified_bounds) {
                    (None, Some(bounds)) => Some(Some(bounds)),
                    (Some(Some(acc)), Some(bounds)) => {
                        Some(merge_certified_scalar_bounds(acc, bounds))
                    }
                    _ => Some(None),
                };
                merged_null_counts[idx] =
                    match (merged_null_counts[idx], col.and_then(|c| c.null_count)) {
                        (Some(acc), Some(n)) => acc.checked_add(n),
                        _ => None,
                    };
            }

            #[allow(unused_mut)]
            let mut file_path = item.into_file_path();
            #[cfg(windows)]
            {
                if !_is_hot_tier && PARSEABLE.storage.name() == "drive" {
                    file_path = object_store::path::Path::from_absolute_path(file_path)
                        .unwrap()
                        .to_string();
                }
            }

            let mut pf = PartitionedFile::new(file_path, file_size);
            if let Some(file_stats) = file_stats {
                pf = pf.with_statistics(Arc::new(file_stats));
            }
            partition.push(pf);
            total_rows = total_rows.and_then(|acc| acc.checked_add(num_rows));
        }
        partitioned_files.push(partition);
    }
    let statistics = (0..num_fields)
        .map(|field_idx| {
            let null_count = if file_count == 0 {
                Precision::Absent
            } else {
                merged_null_counts[field_idx]
                    .and_then(|n| usize::try_from(n).ok())
                    .map(Precision::Exact)
                    .unwrap_or(Precision::Absent)
            };
            let (min_value, max_value) = merged_bounds[field_idx]
                .as_ref()
                .and_then(|bounds| bounds.as_ref())
                .map(|(min, max)| (Precision::Exact(min.clone()), Precision::Exact(max.clone())))
                .unwrap_or((Precision::Absent, Precision::Absent));
            datafusion::common::ColumnStatistics {
                null_count,
                max_value,
                min_value,
                distinct_count: Precision::Absent,
                sum_value: Precision::Absent,
                byte_size: Precision::Absent,
            }
        })
        .collect();

    let num_rows = total_rows
        .and_then(|n| usize::try_from(n).ok())
        .map(Precision::Exact)
        .unwrap_or(Precision::Absent);
    let statistics = datafusion::common::Statistics {
        num_rows,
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

    (partitioned_files, statistics, false)
}

pub async fn collect_from_snapshot(
    snapshot: &Snapshot,
    time_filters: &[PartialTimeFilter],
    filters: &[Expr],
    limit: Option<usize>,
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<Vec<File>, DataFusionError> {
    Ok(collect_from_snapshot_cached(
        snapshot,
        time_filters,
        filters,
        limit,
        stream_name,
        tenant_id,
        None,
        SharedManifestPolicy::Bypass,
        None,
    )
    .await?
    .into_files())
}

/// A manifest file entry handed to scan planning: owned, or borrowed from a
/// manifest shared with the metadata or planning cache.
trait ScanFile {
    fn file(&self) -> &File;
    fn into_file_path(self) -> String;
}

impl ScanFile for File {
    fn file(&self) -> &File {
        self
    }

    fn into_file_path(self) -> String {
        self.file_path
    }
}

impl ScanFile for &File {
    fn file(&self) -> &File {
        self
    }

    fn into_file_path(self) -> String {
        self.file_path.clone()
    }
}

/// Position of one file inside [`SelectedManifestFiles::manifests`]:
/// `(manifest index, file index)`.
type ManifestFileIndex = (usize, usize);

/// Manifest files selected for a scan, newest first, after filter pruning and
/// `LIMIT` truncation.
///
/// Holds the loaded manifests (usually shared with `METADATA_CACHE` and the
/// request's `PlanningCache`) and indexes into them, so selecting files never
/// clones a `File` or its columns. Planning borrows the entries through
/// [`Self::files`] and drops the selection before the plan executes.
struct SelectedManifestFiles {
    /// Loaded manifests in snapshot order; missing manifests are skipped.
    manifests: Vec<Arc<crate::catalog::manifest::Manifest>>,
    /// Selected files, newest first.
    selected: Vec<ManifestFileIndex>,
}

impl SelectedManifestFiles {
    /// Minimum file count, or estimated column count, at which pruning runs on Rayon.
    const PARALLEL_PRUNE_MIN_FILES: usize = 2_048;
    const PARALLEL_PRUNE_MIN_COLUMNS: usize = 250_000;

    /// Selects files from `manifests` (snapshot order) newest first: the last
    /// file of the last manifest comes first. Files that any filter prunes are
    /// dropped, then the list is truncated for `limit`.
    fn select(
        manifests: Vec<Option<Arc<crate::catalog::manifest::Manifest>>>,
        filters: &[Expr],
        limit: Option<usize>,
        exact_filter_plan: Option<(&ExactTimeFilterPlan, &SchemaRef)>,
    ) -> Self {
        let manifests: Vec<Arc<crate::catalog::manifest::Manifest>> =
            manifests.into_iter().flatten().collect();
        let files_of = |index: usize| -> &[File] { manifests[index].files.as_slice() };
        let file_at = |(manifest, file): ManifestFileIndex| &files_of(manifest)[file];

        let total_files = (0..manifests.len()).map(|m| files_of(m).len()).sum();
        let mut selected = Vec::with_capacity(total_files);
        for manifest in (0..manifests.len()).rev() {
            selected.extend(
                (0..files_of(manifest).len())
                    .rev()
                    .map(|file| (manifest, file)),
            );
        }

        if !filters.is_empty() {
            let keep = |&index: &ManifestFileIndex| {
                let file = file_at(index);
                !filters.iter().any(|filter| file.can_be_pruned(filter))
            };
            let est_columns = selected
                .len()
                .saturating_mul(selected.first().map_or(0, |&i| file_at(i).columns.len()));
            if selected.len() < Self::PARALLEL_PRUNE_MIN_FILES
                && est_columns < Self::PARALLEL_PRUNE_MIN_COLUMNS
            {
                selected.retain(keep);
            } else {
                // Rayon's ordered collect keeps the newest-first order.
                selected = selected.into_par_iter().filter(keep).collect();
            }
        }

        if let Some(len) = limit_truncation_len(
            selected.iter().map(|&index| file_at(index)),
            limit,
            filters.is_empty(),
            exact_filter_plan,
        ) {
            selected.truncate(len);
        }

        Self {
            manifests,
            selected,
        }
    }

    fn file(&self, (manifest, file): ManifestFileIndex) -> &File {
        &self.manifests[manifest].files[file]
    }

    /// Borrows the selected files, newest first.
    fn files(&self) -> impl ExactSizeIterator<Item = &File> + '_ {
        self.selected.iter().map(|&index| self.file(index))
    }

    /// Takes the selected files, newest first. Files of manifests held only by
    /// this selection are moved out; files of shared manifests are cloned, and
    /// only those that survived pruning and truncation.
    fn into_files(self) -> Vec<File> {
        enum Source {
            Owned(Vec<Option<File>>),
            Shared(Arc<crate::catalog::manifest::Manifest>),
        }
        let Self {
            manifests,
            selected,
        } = self;
        let mut sources: Vec<Source> = manifests
            .into_iter()
            .map(|manifest| match Arc::try_unwrap(manifest) {
                Ok(manifest) => Source::Owned(manifest.files.into_iter().map(Some).collect()),
                Err(shared) => Source::Shared(shared),
            })
            .collect();
        selected
            .into_iter()
            .map(|(manifest, file)| match &mut sources[manifest] {
                Source::Owned(files) => files[file]
                    .take()
                    .expect("each selected file is taken once"),
                Source::Shared(shared) => shared.files[file].clone(),
            })
            .collect()
    }
}

/// Controls which manifests `collect_from_snapshot_cached` may share through
/// the process-wide [`METADATA_CACHE`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SharedManifestPolicy {
    /// Never read or populate `METADATA_CACHE`.
    Bypass,
    /// Historical scan: share every manifest through `METADATA_CACHE`.
    All,
    /// Standalone (`Mode::All`) live-window scan: keep `.stream.json` and
    /// manifests overlapping the staging window uncached, while sharing
    /// strictly closed historical manifests whose `time_upper_bound < cutoff`.
    ClosedBefore(NaiveDateTime),
}

/// Selects the shared manifest cache policy for a scan.
///
/// Standalone vs. distributed consistency boundary:
/// - When `METADATA_CACHE` is disabled, always returns `Bypass`.
/// - Pure historical scans (`shared && !include_staging`) share all manifests
///   via `All`, bounded by `P_METADATA_CACHE_TTL_MS`.
/// - Live-window scans (`include_staging == true` or `!shared`):
///   - In standalone `Mode::All`, this single server process owns every
///     metastore write and synchronously calls `METADATA_CACHE.invalidate_stream`
///     after `put_manifest`, `put_stream_json`, `delete_manifest`,
///     `delete_stream_partition`, and `delete_stream` (before staged files are
///     unlinked). Strictly closed historical manifests
///     (`item.time_upper_bound.naive_utc() < cutoff`) can therefore be shared
///     safely via `ClosedBefore(cutoff)`.
///   - In distributed modes (`Mode::Query`, `Mode::Prism`, `Mode::Ingest`,
///     `Mode::Index`), separate ingest/index nodes can append late-arriving data
///     to older manifests without invalidating this node's local
///     `METADATA_CACHE`, so live-window scans MUST `Bypass` the shared manifest
///     cache completely.
fn shared_manifest_policy(
    cache_enabled: bool,
    shared: bool,
    include_staging: bool,
    mode: Mode,
    cutoff: NaiveDateTime,
) -> SharedManifestPolicy {
    if !cache_enabled {
        SharedManifestPolicy::Bypass
    } else if shared && !include_staging {
        SharedManifestPolicy::All
    } else if mode == Mode::All {
        SharedManifestPolicy::ClosedBefore(cutoff)
    } else {
        SharedManifestPolicy::Bypass
    }
}

/// Whether `item` may be read from the process-wide metadata cache under
/// `policy`.
///
/// See [`shared_manifest_policy`] for the standalone (`Mode::All`) versus
/// distributed (`Mode::Query | Mode::Prism`) consistency invariants.
fn shares_manifest(policy: SharedManifestPolicy, item: &ManifestItem) -> bool {
    if !METADATA_CACHE.enabled() {
        return false;
    }
    match policy {
        SharedManifestPolicy::Bypass => false,
        SharedManifestPolicy::All => true,
        SharedManifestPolicy::ClosedBefore(cutoff) => item.time_upper_bound.naive_utc() < cutoff,
    }
}

/// Truncates `manifest_files` (ordered newest-first) once a prefix provably
/// contains at least `limit` rows that satisfy every filter in `filters`.
///
/// Never truncates when any inexact filter is present, and never counts a
/// boundary file's rows toward `limit` because a mid-minute bound or nullable /
/// missing column statistics could discard rows inside that file.
#[cfg(test)]
fn truncate_manifest_files_for_limit<T: ScanFile>(
    manifest_files: &mut Vec<T>,
    limit: Option<usize>,
    filters_empty: bool,
    exact_filter_plan: Option<(&ExactTimeFilterPlan, &SchemaRef)>,
) {
    if let Some(len) = limit_truncation_len(
        manifest_files.iter().map(ScanFile::file),
        limit,
        filters_empty,
        exact_filter_plan,
    ) {
        manifest_files.truncate(len);
    }
}

/// Length to which newest-first `manifest_files` may be truncated for `limit`,
/// or `None` to keep every file. See [`truncate_manifest_files_for_limit`].
fn limit_truncation_len<'a>(
    manifest_files: impl IntoIterator<Item = &'a File>,
    limit: Option<usize>,
    filters_empty: bool,
    exact_filter_plan: Option<(&ExactTimeFilterPlan, &SchemaRef)>,
) -> Option<usize> {
    let limit = limit?;
    if limit == 0 {
        return Some(0);
    }
    if !filters_empty && !exact_filter_plan.is_some_and(|(plan, _)| plan.all_filters_exact) {
        return None;
    }

    let limit = limit as u64;
    let mut guaranteed_rows = 0u64;
    for (index, file) in manifest_files.into_iter().enumerate() {
        let fully_matching = if filters_empty {
            true
        } else {
            exact_filter_plan.is_some_and(|(plan, schema)| plan.file_is_interior(file, schema))
        };
        if fully_matching {
            guaranteed_rows = guaranteed_rows.saturating_add(file.num_rows());
            if guaranteed_rows >= limit {
                return Some(index + 1);
            }
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
async fn collect_from_snapshot_cached(
    snapshot: &Snapshot,
    time_filters: &[PartialTimeFilter],
    filters: &[Expr],
    limit: Option<usize>,
    stream_name: &str,
    tenant_id: &Option<String>,
    cache: Option<&PlanningCache>,
    manifest_cache_policy: SharedManifestPolicy,
    exact_filter_plan: Option<(&ExactTimeFilterPlan, &SchemaRef)>,
) -> Result<SelectedManifestFiles, DataFusionError> {
    // Manifest fetches are one object store GET each and are pure round trip
    // latency, so run them concurrently instead of serially. `buffered` keeps
    // the snapshot ordering, which the `rev()` below depends on.
    let items = snapshot.manifests(time_filters);
    let mut uncached = Vec::new();
    let mut reserved_slots = HashMap::new();
    let mut batch_leases = HashMap::new();
    for item in &items {
        if let Some(cache) = cache
            && cache
                .manifests
                .lock()
                .await
                .contains_key(&item.manifest_path)
        {
            continue;
        }
        if shares_manifest(manifest_cache_policy, item)
            && let Some((slot, lease)) =
                METADATA_CACHE.reserve_manifest_slot(stream_name, tenant_id, &item.manifest_path)
        {
            reserved_slots.insert(item.manifest_path.clone(), slot);
            if let Some(lease) = lease {
                uncached.push(item.manifest_path.clone());
                batch_leases.insert(item.manifest_path.clone(), lease);
            }
            continue;
        }
        uncached.push(item.manifest_path.clone());
    }
    let batch = if uncached.is_empty() {
        None
    } else {
        PARSEABLE
            .metastore
            .manifest_batch_shared(&uncached, tenant_id)
            .await
            .map_err(|e| DataFusionError::Plan(e.to_string()))?
    };
    // Fulfill reserved batch slots immediately into their originally reserved
    // slots (so mid-batch invalidations cannot be repopulated with stale data)
    // and release leases so concurrent waiters unblock right away.
    if let Some(batch_map) = batch.as_ref() {
        for (path, lease) in batch_leases {
            if let Some(manifest) = batch_map.get(&path) {
                lease.fulfill_shared(manifest.clone());
            }
        }
    } else {
        // Object-store metastore does not implement manifest_batch: drop leases
        // so individual concurrent gets populate the slots via `get_or_load_shared`.
        drop(batch_leases);
    }
    let manifests = futures_util::stream::iter(items)
        .map(|manifest_item| {
            let ManifestItem {
                time_lower_bound,
                time_upper_bound,
                manifest_path,
                ..
            } = manifest_item;
            let batch = batch.as_ref();
            let reserved_slot = reserved_slots.get(&manifest_path).cloned();
            async move {
                if let Some(cache) = cache
                    && let Some(manifest) =
                        cache.manifests.lock().await.get(&manifest_path).cloned()
                {
                    return Ok(manifest);
                }
                let fetch = || async {
                    let manifest_opt =
                        if let Some(manifest) = batch.and_then(|batch| batch.get(&manifest_path)) {
                            manifest.clone()
                        } else {
                            PARSEABLE
                                .metastore
                                .get_manifest_shared(
                                    stream_name,
                                    time_lower_bound,
                                    time_upper_bound,
                                    Some(manifest_path.clone()),
                                    tenant_id,
                                )
                                .await
                                .map_err(|e| DataFusionError::Plan(e.to_string()))?
                        };
                    if manifest_opt.is_none() {
                        tracing::warn!(
                            "Manifest missing for stream={} [{:?} - {:?}]",
                            stream_name,
                            time_lower_bound,
                            time_upper_bound
                        );
                    }
                    Ok::<_, DataFusionError>(manifest_opt)
                };
                let manifest_opt = if let Some(slot) = reserved_slot {
                    slot.get_or_load_shared(fetch).await?
                } else {
                    fetch().await?
                };
                if let Some(cache) = cache {
                    cache
                        .manifests
                        .lock()
                        .await
                        .insert(manifest_path, manifest_opt.clone());
                }
                Ok::<_, DataFusionError>(manifest_opt)
            }
        })
        .buffered(MANIFEST_FETCH_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;

    // Cached manifests are shared with other queries: select their files by
    // index instead of cloning them.
    Ok(SelectedManifestFiles::select(
        manifests,
        filters,
        limit,
        exact_filter_plan,
    ))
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
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        let mut execution_plans = vec![];
        let glob_storage = PARSEABLE.storage.get_object_store();

        let cache = self.cache_for_filters(filters);
        let shared = self.shares_metadata(filters);
        let load_format = || async {
            serde_json::from_slice::<ObjectStoreFormat>(
                &PARSEABLE
                    .metastore
                    .get_stream_json(&self.stream, false, &self.tenant_id, false)
                    .await
                    .map_err(|e| DataFusionError::Plan(e.to_string()))?,
            )
            .map_err(|e| DataFusionError::Plan(e.to_string()))
        };

        // Capture before the first remote read. Resident settings normally match
        // remote settings; if they disagree about staging, capture and re-read.
        // Publication always precedes staging unlink, so this order cannot hide
        // a file uploaded while the query is being planned.
        let capture = || -> DataFusionResult<_> {
            match PARSEABLE.get_stream(&self.stream, &self.tenant_id) {
                Ok(staging) => {
                    let (records, files) = staging
                        .capture_staging_sources(&self.storage_schema, lease_staging_parquet)
                        .map_err(|error| {
                            DataFusionError::Execution(format!(
                                "Cannot capture staging record batches: {error}"
                            ))
                        })?;
                    // The hard links retain the captured inodes after the
                    // publication lock is released.
                    Ok((
                        records,
                        validate_staging_parquet_with_schema(files?, Some(&self.schema))?,
                    ))
                }
                Err(_) => Ok((StagingCapture::default(), Vec::new())),
            }
        };
        let captured_before_read =
            is_within_staging_window(&extract_primary_filter(filters, &self.time_partition));
        let load_shared = || async {
            if shared {
                METADATA_CACHE
                    .stream_format(&self.stream, &self.tenant_id, load_format)
                    .await
                    .map(Arc::unwrap_or_clone)
            } else {
                load_format().await
            }
        };
        let read_format = |refresh: bool| async move {
            if refresh {
                load_format().await
            } else if let Some(cache) = cache {
                cache.format.get_or_try_init(load_shared).await.cloned()
            } else {
                load_shared().await
            }
        };
        let (object_store_format, captured) =
            capture_before_snapshot(captured_before_read, capture, read_format, |format| {
                is_within_staging_window(&extract_primary_filter(filters, &format.time_partition))
            })
            .await?;
        let (mut staged_records, staged_files) = captured.unwrap_or_default();
        let mut has_request_temp_batches = false;
        if let Some(request_staging) = state
            .config()
            .get_extension::<crate::query::RequestScopedStaging>()
        {
            let temp_batches = request_staging.batches_for(&self.stream, &self.tenant_id);
            if !temp_batches.is_empty() {
                has_request_temp_batches = true;
                let mut adapter = BatchAdapter::new(Arc::clone(&self.storage_schema));
                for batch in temp_batches {
                    if batch.schema_ref() == &self.storage_schema {
                        staged_records.memory.push(batch.clone());
                    } else {
                        staged_records
                            .memory
                            .push(adapter.adapt(batch).map_err(|err| {
                                DataFusionError::Execution(format!(
                                    "Cannot align request-scoped staging batch: {err}"
                                ))
                            })?);
                    }
                }
            }
        }
        let time_partition = object_store_format.time_partition;
        let mut time_filters = extract_primary_filter(filters, &time_partition);
        let include_staging = is_within_staging_window(&time_filters);
        let mut merged_snapshot = Snapshot::default();
        if PARSEABLE.options.mode == Mode::Query || PARSEABLE.options.mode == Mode::Prism {
            let load_all = || async {
                PARSEABLE
                    .metastore
                    .get_all_stream_jsons(&self.stream, None, &self.tenant_id, false)
                    .await
                    .map_err(|e| DataFusionError::Plan(e.to_string()))
            };
            let objects = if shared && !include_staging {
                METADATA_CACHE
                    .all_stream_jsons(&self.stream, &self.tenant_id, load_all)
                    .await?
            } else {
                Arc::new(load_all().await?)
            };
            for object in objects.iter() {
                let format: ObjectStoreFormat = serde_json::from_slice(object)
                    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
                merged_snapshot
                    .manifest_list
                    .extend(format.snapshot.manifest_list);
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

        let exact_filter_plan = ExactTimeFilterPlan::new(filters, &self.time_partition);
        let manifest_cache_policy = shared_manifest_policy(
            METADATA_CACHE.enabled(),
            shared,
            include_staging,
            PARSEABLE.options.mode,
            staging_window_cutoff(),
        );

        let selected_files = collect_from_snapshot_cached(
            &merged_snapshot,
            &time_filters,
            filters,
            limit,
            &self.stream,
            &self.tenant_id,
            cache,
            manifest_cache_policy,
            Some((&exact_filter_plan, &self.schema)),
        )
        .await?;
        // Borrow the selected entries from the (usually shared) manifests.
        let mut manifest_files: Vec<&File> = selected_files.files().collect();

        // Compare only with files actually selected for the remote scan, before
        // hot-tier routing mutates that list. Pruned/limit-excluded files must not
        // hide a staging copy. Use exactly the uploader's path mapping.
        if include_staging || has_request_temp_batches {
            let selected_remote = manifest_files
                .iter()
                .map(|file| file.file_path.as_str())
                .collect::<std::collections::HashSet<_>>();
            let staged_files =
                staging_parquet::exclude_uploaded(staged_files, &selected_remote, |path| {
                    let filename =
                        path.file_name()
                            .and_then(|name| name.to_str())
                            .ok_or_else(|| {
                                DataFusionError::Execution(format!(
                                    "Invalid staging Parquet filename: {}",
                                    path.display()
                                ))
                            })?;
                    let relative = crate::storage::object_storage::stream_relative_path(
                        &self.stream,
                        filename,
                        &object_store_format.custom_partition,
                        &self.tenant_id,
                    );
                    Ok(glob_storage
                        .absolute_url(relative_path::RelativePath::new(&relative))
                        .to_string())
                })?;
            self.get_staging_execution_plan(
                &mut execution_plans,
                projection,
                filters,
                limit,
                state,
                (staged_records, staged_files),
            )
            .await?;
        }

        if manifest_files.is_empty() {
            return self.final_plan(execution_plans, projection);
        }

        // Zero-I/O interior COUNT(*): when no columns are projected and every
        // query filter is an exact time bound satisfied by interior files, emit
        // their checked manifest row count without opening any Parquet files.
        let can_use_interior_row_count =
            projection.is_some_and(Vec::is_empty) && exact_filter_plan.all_filters_exact;
        if can_use_interior_row_count {
            let (interior_files, boundary_files) =
                exact_filter_plan.split_files(manifest_files, &self.schema);
            if !interior_files.is_empty()
                && let Some(count_plan) =
                    manifest_row_count_plan(&self.schema, &interior_files, limit, state).await?
            {
                execution_plans.push(count_plan);
            }
            manifest_files = boundary_files;
            if manifest_files.is_empty() {
                return self.final_plan(execution_plans, projection);
            }
        }

        // Hot tier data fetch. The hot tier classifies owned files, so only
        // streams with a hot tier copy their selected (post-prune) entries.
        let hot_tier_remaining: Vec<File>;
        if self.hot_tier_guarded
            && let Some(hot_tier_manager) = GLOBAL_HOTTIER.get()
            && hot_tier_manager.check_stream_hot_tier_exists(&self.stream, &self.tenant_id)
        {
            let mut owned_files: Vec<File> = manifest_files.drain(..).cloned().collect();
            self.get_hottier_exectuion_plan(
                &mut execution_plans,
                hot_tier_manager,
                &mut owned_files,
                projection,
                &exact_filter_plan,
                limit,
                state,
                time_partition.clone(),
            )
            .await?;
            hot_tier_remaining = owned_files;
            manifest_files = hot_tier_remaining.iter().collect();
        }
        if manifest_files.is_empty() {
            QUERY_CACHE_HIT
                .with_label_values(&[
                    &self.stream,
                    self.tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
                ])
                .inc();
            return self.final_plan(execution_plans, projection);
        }

        let object_store_url = glob_storage.store_url();
        self.push_manifest_parquet_plans(
            &mut execution_plans,
            ObjectStoreUrl::parse(object_store_url).unwrap(),
            manifest_files,
            ParquetScanSource::Published,
            time_partition.as_deref().unwrap_or(DEFAULT_TIMESTAMP_KEY),
            projection,
            &exact_filter_plan,
            limit,
            state,
        )
        .await?;

        Ok(self.final_plan(execution_plans, projection)?)
    }

    /*
    Updated the function signature (and name)
    Now it handles multiple filters
    */
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>, DataFusionError> {
        Ok(filters
            .iter()
            .map(|filter| filter_pushdown(filter, &self.time_partition))
            .collect_vec())
    }
}

pub fn reversed_mem_table(
    records: Vec<RecordBatch>,
    schema: Arc<Schema>,
) -> Result<MemTable, DataFusionError> {
    partitioned_reversed_mem_table(records, schema, 1)
}

/// Per-partition `BufReader` capacity for `StagingDiskPartition`. Bounded to
/// 64 KiB so concurrent parallel partitions stay compact (~512 KiB at 8 cores).
const STAGING_DISK_PARTITION_READ_BUFFER_BYTES: usize = 64 * 1024;

/// Minimum byte size of a single staging file before splitting its IPC record
/// batches across multiple DataFusion partitions.
const STAGING_DISK_MIN_SPLIT_BYTES: usize = 1024 * 1024;

/// Minimal projection covering both requested output columns and filter columns.
struct NeededProjection {
    schema: SchemaRef,
    needed_indices: Option<Vec<usize>>,
    remapped_projection: Option<Vec<usize>>,
}

/// Computes the minimal schema covering both `projection` and any column
/// referenced by `filters`, along with the retained column indices (when fewer
/// than all columns are needed) and the remapped `projection` indices.
fn needed_column_projection(
    schema: &SchemaRef,
    projection: Option<&Vec<usize>>,
    filters: &[Expr],
) -> DataFusionResult<NeededProjection> {
    let Some(projection) = projection else {
        return Ok(NeededProjection {
            schema: schema.clone(),
            needed_indices: None,
            remapped_projection: None,
        });
    };
    let mut needed = projection.clone();
    for column in filters.iter().flat_map(Expr::column_refs) {
        needed.push(schema.index_of(&column.name)?);
    }
    needed.sort_unstable();
    needed.dedup();

    if needed.iter().copied().eq(0..schema.fields().len()) {
        return Ok(NeededProjection {
            schema: schema.clone(),
            needed_indices: None,
            remapped_projection: Some(projection.clone()),
        });
    }
    let projected_schema = Arc::new(schema.project(&needed)?);
    let remapped = projection
        .iter()
        .map(|index| {
            needed
                .binary_search(index)
                .expect("projected column is retained")
        })
        .collect();
    Ok(NeededProjection {
        schema: projected_schema,
        needed_indices: Some(needed),
        remapped_projection: Some(remapped),
    })
}

/// Column projection to push into Arrow IPC `StreamReader` for a single file.
#[derive(Debug, Clone)]
enum IpcProjection {
    /// Decode every column without passing a projection to `StreamReader`
    /// (avoids Arrow's per-batch projected-field scan on `SELECT *` and
    /// preserves duplicate-name fallback semantics).
    Full,
    /// Decode only the specified sorted column indices from the file.
    Columns(Vec<usize>),
    /// No columns from this file are needed; only validated row counts are
    /// required (empty `COUNT(*)` projection or all-missing nullable columns).
    Empty,
}

/// Maps `projected_schema` field names to sorted column indices in `file_schema`
/// in O(N + M) time using a single name-to-index map.
fn ipc_projection_for_file(file_schema: &Schema, projected_schema: &Schema) -> IpcProjection {
    if projected_schema.fields().is_empty() {
        return IpcProjection::Empty;
    }
    let mut file_indices = HashMap::with_capacity(file_schema.fields().len());
    for (idx, field) in file_schema.fields().iter().enumerate() {
        if file_indices.insert(field.name().as_str(), idx).is_some() {
            return IpcProjection::Full;
        }
    }
    let mut indices = Vec::with_capacity(projected_schema.fields().len());
    for field in projected_schema.fields() {
        if let Some(&idx) = file_indices.get(field.name().as_str()) {
            indices.push(idx);
        }
    }
    if indices.is_empty() {
        return IpcProjection::Empty;
    }
    indices.sort_unstable();
    indices.dedup();
    if indices.len() == file_schema.fields().len() {
        return IpcProjection::Full;
    }
    IpcProjection::Columns(indices)
}

/// Validates that a staged file's full schema adapts cleanly into the stream's
/// full `table_schema`, ensuring full, narrow, and empty (`COUNT(*)`)
/// projections fail closed identically on incompatible types or missing
/// non-nullable fields.
fn validate_file_schema_for_table(
    table_schema: &SchemaRef,
    file_schema: &SchemaRef,
    has_rows: bool,
    path: &std::path::Path,
) -> Result<(), String> {
    let mut full_adapter = BatchAdapter::new(table_schema.clone());
    let empty = RecordBatch::new_empty(file_schema.clone());
    full_adapter.adapt(&empty).map(|_| ()).map_err(|err| {
        format!(
            "staged rows in {:?} do not fit the stream schema: {err}",
            path
        )
    })?;
    if has_rows {
        let file_fields: std::collections::HashSet<&str> = file_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        for field in table_schema.fields() {
            if !field.is_nullable() && !file_fields.contains(field.name().as_str()) {
                return Err(format!(
                    "staged rows in {:?} do not fit the stream schema: missing non-nullable column \"{}\"",
                    path,
                    field.name()
                ));
            }
        }
    }
    Ok(())
}

/// Sums validated per-batch row counts with checked arithmetic so a corrupt
/// IPC header never overflows or allocates upfront.
fn checked_total_rows(
    messages: &[crate::parseable::staging::reader::ValidatedIpcMessage],
    path: &std::path::Path,
) -> Result<u64, String> {
    let mut total = 0u64;
    for rows in messages.iter().filter_map(|m| m.rows) {
        let rows = u64::try_from(rows).map_err(|_| {
            format!(
                "Cannot read staging rows: staging file {:?} has invalid batch row count {rows}",
                path
            )
        })?;
        total = total.checked_add(rows).ok_or_else(|| {
            format!(
                "Cannot read staging rows: staging file {:?} row count overflowed",
                path
            )
        })?;
    }
    Ok(total)
}

/// Sets a cancellation flag if an async planning future is dropped before its
/// blocking indexing task finishes.
struct CancelOnDrop(Arc<std::sync::atomic::AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Compiled deterministic predicate evaluated against a narrow column subset
/// during two-phase filter-first Arrow IPC decoding on disk-backed staging files.
#[derive(Debug, Clone)]
struct StagingTwoPhaseFilter {
    filter_schema: SchemaRef,
    predicate: Arc<dyn datafusion::physical_plan::PhysicalExpr>,
}

/// Minimum projected column count before two-phase filter-first IPC decoding is
/// used (avoids extra setup when only 1–3 columns are projected anyway).
const STAGING_TWO_PHASE_MIN_OUTPUT_COLUMNS: usize = 4;

fn is_non_throwing_comparison_type(data_type: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType;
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
            | DataType::Float32
            | DataType::Float64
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
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    )
}

/// Returns `true` ONLY for provably non-throwing predicates safe to evaluate
/// before other short-circuiting query filters during two-phase staging decode:
/// - `And`, `Or`, `Not`
/// - `IsNull(Column)`, `IsNotNull(Column)`
/// - `InList` over a `Column` where every list item is a `Literal` with the
///   exact same `DataType` as the column in `projected_schema`
/// - `BinaryExpr` (`Eq`, `NotEq`, `Lt`, `LtEq`, `Gt`, `GtEq`,
///   `IsDistinctFrom`, `IsNotDistinctFrom`) between a `Column` and a `Literal`
///   of the exact same `DataType` as the column in `projected_schema`.
///
/// Rejects `Cast`, `TryCast`, arithmetic, `Like`/regex, and all
/// `ScalarFunction`s so Phase 1 can never throw an error on a row that another
/// predicate would have excluded.
fn is_provably_non_throwing_staging_filter(expr: &Expr, projected_schema: &Schema) -> bool {
    match expr {
        Expr::BinaryExpr(bin) => match bin.op {
            Operator::And | Operator::Or => {
                is_provably_non_throwing_staging_filter(&bin.left, projected_schema)
                    && is_provably_non_throwing_staging_filter(&bin.right, projected_schema)
            }
            Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom => {
                let Some((column, literal)) = (match (bin.left.as_ref(), bin.right.as_ref()) {
                    (Expr::Column(c), Expr::Literal(lit, _))
                    | (Expr::Literal(lit, _), Expr::Column(c)) => Some((c, lit)),
                    _ => None,
                }) else {
                    return false;
                };
                let Ok(field) = projected_schema.field_with_name(&column.name) else {
                    return false;
                };
                is_non_throwing_comparison_type(field.data_type())
                    && literal.data_type() == *field.data_type()
            }
            _ => false,
        },
        Expr::Not(inner) => is_provably_non_throwing_staging_filter(inner, projected_schema),
        Expr::IsNull(inner) | Expr::IsNotNull(inner) => {
            matches!(inner.as_ref(), Expr::Column(c) if projected_schema.field_with_name(&c.name).is_ok())
        }
        Expr::InList(in_list) => {
            let Expr::Column(column) = in_list.expr.as_ref() else {
                return false;
            };
            let Ok(field) = projected_schema.field_with_name(&column.name) else {
                return false;
            };
            if !is_non_throwing_comparison_type(field.data_type()) {
                return false;
            }
            in_list.list.iter().all(|item| {
                matches!(item, Expr::Literal(lit, _) if lit.data_type() == *field.data_type())
            })
        }
        _ => false,
    }
}

fn collect_top_level_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Expr::BinaryExpr(bin) = expr
        && bin.op == Operator::And
    {
        collect_top_level_conjuncts(&bin.left, out);
        collect_top_level_conjuncts(&bin.right, out);
    } else {
        out.push(expr);
    }
}

fn build_staging_two_phase_filter(
    projected_schema: &SchemaRef,
    filters: &[Expr],
    state: &dyn Session,
) -> Option<StagingTwoPhaseFilter> {
    if filters.is_empty() || projected_schema.fields().len() < STAGING_TWO_PHASE_MIN_OUTPUT_COLUMNS
    {
        return None;
    }
    let mut conjuncts = Vec::new();
    for filter in filters {
        collect_top_level_conjuncts(filter, &mut conjuncts);
    }
    let safe_filters: Vec<Expr> = conjuncts
        .into_iter()
        .filter(|expr| is_provably_non_throwing_staging_filter(expr, projected_schema))
        .cloned()
        .collect();
    if safe_filters.is_empty() {
        return None;
    }
    let mut pred_indices = Vec::new();
    for column in safe_filters.iter().flat_map(Expr::column_refs) {
        let idx = projected_schema.index_of(&column.name).ok()?;
        pred_indices.push(idx);
    }
    pred_indices.sort_unstable();
    pred_indices.dedup();
    if pred_indices.is_empty() || pred_indices.len() >= projected_schema.fields().len() {
        return None;
    }
    let filter_schema = Arc::new(projected_schema.project(&pred_indices).ok()?);
    let expr = conjunction(safe_filters)?;
    let df_schema = filter_schema.as_ref().clone().to_dfschema().ok()?;
    let predicate = create_physical_expr(
        &expr,
        &df_schema,
        state.execution_props(),
        &PhysicalPlanningContext::default(),
    )
    .ok()?;
    Some(StagingTwoPhaseFilter {
        filter_schema,
        predicate,
    })
}

/// Resolves sorted unique `(filter_indices, output_indices)` in `file_schema`
/// for two-phase filter-first IPC decoding. Returns `None` if `file_schema`
/// contains duplicate column names, if any projected column narrows
/// nullability (`file_field.is_nullable() && !table_field.is_nullable()`), or
/// if two-phase decoding would not skip any payload columns for this file.
fn two_phase_file_indices(
    file_schema: &Schema,
    filter_schema: &Schema,
    projected_schema: &Schema,
) -> Option<(Vec<usize>, Vec<usize>)> {
    let mut file_indices = HashMap::with_capacity(file_schema.fields().len());
    for (idx, field) in file_schema.fields().iter().enumerate() {
        if file_indices.insert(field.name().as_str(), idx).is_some() {
            return None;
        }
    }
    let mut filter_cols = Vec::with_capacity(filter_schema.fields().len());
    for field in filter_schema.fields() {
        if let Some(&idx) = file_indices.get(field.name().as_str()) {
            filter_cols.push(idx);
        }
    }
    filter_cols.sort_unstable();
    filter_cols.dedup();
    if filter_cols.is_empty() {
        return None;
    }
    let mut output_cols = Vec::with_capacity(projected_schema.fields().len());
    for field in projected_schema.fields() {
        if let Some(&idx) = file_indices.get(field.name().as_str()) {
            // Skipping Phase 2 on zero-match batches would hide NULL values in
            // a nullable file column that narrows into a non-nullable table
            // column; disable two-phase decoding so BatchAdapter fails closed.
            if file_schema.field(idx).is_nullable() && !field.is_nullable() {
                return None;
            }
            output_cols.push(idx);
        }
    }
    output_cols.sort_unstable();
    output_cols.dedup();
    if output_cols.len() < STAGING_TWO_PHASE_MIN_OUTPUT_COLUMNS
        || filter_cols.len() >= output_cols.len()
    {
        return None;
    }
    Some((filter_cols, output_cols))
}

#[derive(Debug, Clone)]
enum StagingDiskWork {
    Failed(String),
    /// Planned lazily during execution (used for limited queries so `LIMIT 1`
    /// never scans cold trailing files upfront).
    LazySource(StagingDiskSource),
    RowCounts {
        source: StagingDiskSource,
        total_rows: u64,
    },
    Ranges {
        source: StagingDiskSource,
        ranges: Arc<[(u64, usize)]>,
        ipc_projection: Option<Vec<usize>>,
        byte_weight: usize,
    },
    TwoPhaseRanges {
        source: StagingDiskSource,
        ranges: Arc<[(u64, usize)]>,
        filter_indices: Vec<usize>,
        output_indices: Vec<usize>,
        byte_weight: usize,
    },
}

impl StagingDiskWork {
    fn byte_weight(&self) -> usize {
        match self {
            Self::Failed(_) => 0,
            Self::LazySource(source) => {
                usize::try_from(source.len().saturating_sub(source.start())).unwrap_or(usize::MAX)
            }
            Self::RowCounts { total_rows, .. } => {
                usize::try_from(*total_rows).unwrap_or(usize::MAX)
            }
            Self::Ranges { byte_weight, .. } | Self::TwoPhaseRanges { byte_weight, .. } => {
                *byte_weight
            }
        }
    }
}

/// Splits `messages` into up to `splits` contiguous byte-balanced slices.
fn split_ipc_messages_by_bytes(
    messages: &[crate::parseable::staging::reader::ValidatedIpcMessage],
    splits: usize,
) -> Vec<Vec<(u64, usize)>> {
    let splits = splits.max(1).min(messages.len());
    if splits <= 1 {
        return vec![messages.iter().map(|m| (m.offset, m.size)).collect()];
    }
    let total_bytes: usize = messages.iter().map(|m| m.size).sum();
    let target_per_chunk = total_bytes.div_ceil(splits).max(1);
    let mut chunks = Vec::with_capacity(splits);
    let mut current = Vec::new();
    let mut current_bytes = 0usize;
    for (idx, msg) in messages.iter().enumerate() {
        let remaining_msgs = messages.len() - idx;
        let remaining_slots = splits - chunks.len();
        // Close the current chunk once it reached the byte target, while
        // leaving at least one message for each remaining slot.
        if !current.is_empty()
            && remaining_slots > 1
            && (current_bytes >= target_per_chunk || remaining_msgs < remaining_slots)
        {
            chunks.push(std::mem::take(&mut current));
            current_bytes = 0;
        }
        current.push((msg.offset, msg.size));
        current_bytes = current_bytes.saturating_add(msg.size);
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

pub(crate) type CertifiedTimeBounds = Option<(i64, i64)>;
pub(crate) type StagingTopKUnit = (CertifiedTimeBounds, Arc<dyn ExecutionPlan>);
type StagingTopKMessageSlice = (CertifiedTimeBounds, Vec<(u64, usize)>);

/// Leaf wrapper over a parallel `StreamingTable` staging-disk scan that also
/// exposes chronologically sliced, `p_timestamp`-bounded single-partition plans
/// to `ProgressiveTopKRule`. Non-TopK queries execute `inner` directly with zero
/// overhead; `ORDER BY p_timestamp DESC/ASC LIMIT N` splits into bounded slices
/// so the newest slice fills the TopK threshold and prunes older slices unopened.
#[derive(Debug)]
pub(crate) struct StagingDiskScanExec {
    inner: Arc<dyn ExecutionPlan>,
    topk_units: Vec<StagingTopKUnit>,
}

impl StagingDiskScanExec {
    pub(crate) fn topk_units(&self) -> &[StagingTopKUnit] {
        &self.topk_units
    }
}

impl DisplayAs for StagingDiskScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "StagingDiskScanExec: topk_units={}",
            self.topk_units.len()
        )
    }
}

impl ExecutionPlan for StagingDiskScanExec {
    fn name(&self) -> &str {
        "StagingDiskScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.inner.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "StagingDiskScanExec does not accept children".to_string(),
            ));
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        self.inner.execute(partition, context)
    }
}

/// Groups newest-first indexed IPC messages into contiguous chronological slices
/// (starting with small newest slices so `ORDER BY p_timestamp DESC LIMIT N`
/// satisfies the limit in milliseconds) and computes certified `(min_ms, max_ms)`
/// bounds for each slice whose batches are all `TimestampBounds::NonNull`.
fn slice_indexed_messages_for_topk(
    messages: &[crate::parseable::staging::reader::ValidatedIpcMessage],
    bounds: &[crate::parseable::staging::disk_source::TimestampBounds],
) -> Vec<StagingTopKMessageSlice> {
    use crate::parseable::staging::disk_source::TimestampBounds;

    let n = messages.len();
    if n == 0 {
        return Vec::new();
    }
    if n != bounds.len() {
        // Fail closed: keep all messages in one unbounded slice rather than dropping rows.
        return vec![(None, messages.iter().map(|m| (m.offset, m.size)).collect())];
    }
    let mut slices = Vec::new();
    let mut cursor = 0usize;
    let initial_sizes = [2usize, 4, 8, 16, 32, 64, 128];
    for &step in &initial_sizes {
        if cursor >= n {
            break;
        }
        let end = (cursor + step).min(n);
        slices.push(cursor..end);
        cursor = end;
    }
    if cursor < n {
        let remaining = n - cursor;
        let tail_chunks = 12usize.min(remaining);
        let base = remaining / tail_chunks;
        let extra = remaining % tail_chunks;
        for i in 0..tail_chunks {
            let len = base + usize::from(i < extra);
            if len > 0 {
                slices.push(cursor..cursor + len);
                cursor += len;
            }
        }
    }

    let mut out = Vec::with_capacity(slices.len());
    for range in slices {
        let mut min_ms = i64::MAX;
        let mut max_ms = i64::MIN;
        let mut all_non_null = true;
        let mut chunk = Vec::with_capacity(range.len());
        for idx in range {
            let msg = &messages[idx];
            chunk.push((msg.offset, msg.size));
            match bounds[idx] {
                TimestampBounds::NonNull { min, max } => {
                    min_ms = min_ms.min(min);
                    max_ms = max_ms.max(max);
                }
                TimestampBounds::HasNulls | TimestampBounds::Unknown => {
                    all_non_null = false;
                }
            }
        }
        let certified = (all_non_null && min_ms <= max_ms).then_some((min_ms, max_ms));
        out.push((certified, chunk));
    }
    out
}

/// Extracted `p_timestamp` millisecond range `[start_ms, end_ms)` (`None` means
/// unbounded on that side) plus residual filters not absorbed by the range.
struct StagingTimeRange {
    start_ms: Option<i64>,
    end_ms: Option<i64>,
    all_exact_time_only: bool,
    has_exact_time_filter: bool,
    residual_filters: Vec<Expr>,
}

/// The index or cached Arrow column must certify both extrema and zero NULLs.
fn staging_range_contains(
    range: Option<(Option<i64>, Option<i64>)>,
    bounds: CertifiedTimeBounds,
) -> bool {
    matches!((range, bounds), (Some((start, end)), Some((min, max)))
        if min <= max && start.is_none_or(|s| min >= s) && end.is_none_or(|e| max < e))
}

impl StagingTimeRange {
    fn contains_batch(&self, batch: &RecordBatch) -> bool {
        use arrow_array::{Array, TimestampMillisecondArray};

        let Some(times) = batch
            .column_by_name(DEFAULT_TIMESTAMP_KEY)
            .and_then(|column| column.as_any().downcast_ref::<TimestampMillisecondArray>())
        else {
            return false;
        };
        // Cached batches have no IPC index. Certify the window directly from
        // the timestamp values, stopping at the first out-of-range row.
        !times.is_empty()
            && times.null_count() == 0
            && times.values().iter().all(|&ms| {
                self.start_ms.is_none_or(|start| ms >= start)
                    && self.end_ms.is_none_or(|end| ms < end)
            })
    }
}

/// Extracts an inclusive-start, exclusive-end millisecond range `[start_ms, end_ms)`
/// on `p_timestamp` from DataFusion filter expressions for indexed staging-batch
/// pruning, interior time-filter stripping, and zero-decode `COUNT(*)` folding.
fn extract_staging_timestamp_ms_range(
    schema: &Schema,
    filters: &[Expr],
    time_partition: Option<&str>,
) -> Option<StagingTimeRange> {
    let field = schema.field_with_name(DEFAULT_TIMESTAMP_KEY).ok()?;
    if !matches!(
        field.data_type(),
        arrow_schema::DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, _)
    ) {
        return None;
    }

    let mut stack: Vec<&Expr> = filters.iter().collect();
    let mut start_ms: Option<i64> = None;
    let mut end_ms: Option<i64> = None;
    let mut impossible = false;
    let mut saw_bound = false;
    let mut has_exact_time_filter = false;
    let mut all_exact_time_only = !filters.is_empty();
    let mut residual_filters = Vec::new();

    let tighten_start = |slot: &mut Option<i64>, v: i64| {
        *slot = Some(slot.map_or(v, |cur| cur.max(v)));
    };
    let tighten_end = |slot: &mut Option<i64>, v: i64| {
        *slot = Some(slot.map_or(v, |cur| cur.min(v)));
    };

    while let Some(expr) = stack.pop() {
        if let Expr::BinaryExpr(bin) = expr
            && bin.op == Operator::And
        {
            stack.push(bin.right.as_ref());
            stack.push(bin.left.as_ref());
            continue;
        }
        let Some(bound) = PartialTimeFilter::try_from_expr(expr, &None) else {
            all_exact_time_only = false;
            residual_filters.push(expr.clone());
            continue;
        };
        saw_bound = true;
        match bound {
            PartialTimeFilter::Low(Bound::Included(t)) => {
                let utc = t.and_utc();
                let ms = utc.timestamp_millis();
                tighten_start(&mut start_ms, ms);
                if utc.timestamp_subsec_nanos().is_multiple_of(1_000_000) {
                    has_exact_time_filter = true;
                } else {
                    all_exact_time_only = false;
                    residual_filters.push(expr.clone());
                }
            }
            PartialTimeFilter::Low(Bound::Excluded(t)) => {
                let utc = t.and_utc();
                let ms = utc.timestamp_millis();
                if utc.timestamp_subsec_nanos().is_multiple_of(1_000_000) {
                    has_exact_time_filter = true;
                    if let Some(next) = ms.checked_add(1) {
                        tighten_start(&mut start_ms, next);
                    } else {
                        // `p_timestamp > i64::MAX` matches nothing.
                        impossible = true;
                        residual_filters.push(expr.clone());
                    }
                } else {
                    all_exact_time_only = false;
                    tighten_start(&mut start_ms, ms);
                    residual_filters.push(expr.clone());
                }
            }
            PartialTimeFilter::High(Bound::Excluded(t)) => {
                let utc = t.and_utc();
                let ms = utc.timestamp_millis();
                if utc.timestamp_subsec_nanos().is_multiple_of(1_000_000) {
                    tighten_end(&mut end_ms, ms);
                    has_exact_time_filter = true;
                } else {
                    all_exact_time_only = false;
                    if let Some(next) = ms.checked_add(1) {
                        tighten_end(&mut end_ms, next);
                    }
                    residual_filters.push(expr.clone());
                }
            }
            PartialTimeFilter::High(Bound::Included(t)) => {
                let utc = t.and_utc();
                let ms = utc.timestamp_millis();
                if utc.timestamp_subsec_nanos().is_multiple_of(1_000_000) {
                    if let Some(next) = ms.checked_add(1) {
                        tighten_end(&mut end_ms, next);
                        has_exact_time_filter = true;
                    } else {
                        all_exact_time_only = false;
                        residual_filters.push(expr.clone());
                    }
                } else {
                    all_exact_time_only = false;
                    if let Some(next) = ms.checked_add(1) {
                        tighten_end(&mut end_ms, next);
                    }
                    residual_filters.push(expr.clone());
                }
            }
            PartialTimeFilter::Eq(t) => {
                let utc = t.and_utc();
                let ms = utc.timestamp_millis();
                tighten_start(&mut start_ms, ms);
                if utc.timestamp_subsec_nanos().is_multiple_of(1_000_000) {
                    if let Some(next) = ms.checked_add(1) {
                        tighten_end(&mut end_ms, next);
                        has_exact_time_filter = true;
                    } else {
                        all_exact_time_only = false;
                        residual_filters.push(expr.clone());
                    }
                } else {
                    all_exact_time_only = false;
                    if let Some(next) = ms.checked_add(1) {
                        tighten_end(&mut end_ms, next);
                    }
                    residual_filters.push(expr.clone());
                }
            }
            PartialTimeFilter::Low(Bound::Unbounded)
            | PartialTimeFilter::High(Bound::Unbounded) => {
                all_exact_time_only = false;
                residual_filters.push(expr.clone());
            }
        }
    }

    let (start_ms, end_ms) = if impossible {
        (Some(1), Some(0))
    } else {
        (start_ms, end_ms)
    };
    // The IPC index always describes p_timestamp. Its extrema can still
    // exclude disjoint batches on a custom-partition stream, but only elide
    // time filters on the stream's actual partition column.
    let default_partition = time_partition.is_none_or(|column| column == DEFAULT_TIMESTAMP_KEY);
    saw_bound.then_some(StagingTimeRange {
        start_ms,
        end_ms,
        all_exact_time_only: all_exact_time_only && default_partition,
        has_exact_time_filter: has_exact_time_filter && default_partition,
        residual_filters,
    })
}

fn build_parallel_staging_table(
    work_units: Vec<StagingDiskWork>,
    table_schema: SchemaRef,
    projected_schema: SchemaRef,
    two_phase_filter: Option<StagingTwoPhaseFilter>,
    max_partitions: usize,
    batch_size: usize,
) -> DataFusionResult<StreamingTable> {
    let num_buckets = work_units.len().min(max_partitions).max(1);
    let mut buckets: Vec<Vec<StagingDiskWork>> = (0..num_buckets).map(|_| Vec::new()).collect();
    if num_buckets == 1 {
        buckets[0] = work_units;
    } else {
        let mut indexed: Vec<(usize, StagingDiskWork)> =
            work_units.into_iter().enumerate().collect();
        // Balance total bytes across partitions using largest-first bin packing.
        indexed.sort_by(|a, b| {
            b.1.byte_weight()
                .cmp(&a.1.byte_weight())
                .then_with(|| a.0.cmp(&b.0))
        });
        let mut loads = vec![0usize; num_buckets];
        for (_, unit) in indexed {
            let target = loads
                .iter()
                .enumerate()
                .min_by_key(|(_, load)| **load)
                .map(|(idx, _)| idx)
                .unwrap_or(0);
            loads[target] = loads[target].saturating_add(unit.byte_weight());
            buckets[target].push(unit);
        }
    }
    let partitions = buckets
        .into_iter()
        .filter(|b| !b.is_empty())
        .map(|work| {
            Arc::new(StagingDiskPartition {
                table_schema: table_schema.clone(),
                schema: projected_schema.clone(),
                work,
                reverse_rows: false,
                batch_size,
                two_phase_filter: two_phase_filter.clone(),
                time_range: None,
            }) as Arc<dyn PartitionStream>
        })
        .collect();
    StreamingTable::try_new(projected_schema, partitions)
}

/// A scan over staging files whose rows the memory cache does not hold,
/// pushing column projections down into Arrow IPC decoding, counting rows from
/// validated IPC headers when no columns are needed, and splitting large files
/// across DataFusion partitions when unlimited.
async fn staging_disk_plan(
    schema: SchemaRef,
    sources: Vec<StagingDiskSource>,
    state: &dyn Session,
    projection: Option<&Vec<usize>>,
    filters: &[Expr],
    limit: Option<usize>,
    time_partition: Option<&str>,
) -> DataFusionResult<Option<Arc<dyn ExecutionPlan>>> {
    if sources.is_empty() {
        return Ok(None);
    }
    let time_range = extract_staging_timestamp_ms_range(&schema, filters, time_partition);
    let time_bounds = time_range.as_ref().map(|r| (r.start_ms, r.end_ms));
    let time_only = time_range.as_ref().is_some_and(|r| r.all_exact_time_only);
    let can_fold_counts = projection.is_some_and(|p| p.is_empty()) && time_only;
    let needed_proj = needed_column_projection(&schema, projection, filters)?;
    let projected_schema = needed_proj.schema;
    let disk_projection = needed_proj.remapped_projection;
    let reverse_rows = limit.is_some();
    let batch_size = usize::from(state.config_options().execution.batch_size).clamp(1, 65_536);
    let two_phase_filter = build_staging_two_phase_filter(&projected_schema, filters, state);

    // Limited queries stay single-partition and plan each file lazily during
    // execution so `LIMIT N` stops as soon as the newest files satisfy the
    // fetch without indexing trailing cold files upfront.
    if reverse_rows {
        let partition = Arc::new(StagingDiskPartition {
            table_schema: schema,
            schema: projected_schema.clone(),
            work: sources
                .into_iter()
                .map(StagingDiskWork::LazySource)
                .collect(),
            reverse_rows: true,
            batch_size,
            two_phase_filter,
            time_range: time_bounds,
        }) as Arc<dyn PartitionStream>;
        let table = StreamingTable::try_new(projected_schema, vec![partition])?;
        return scan_enforcing_exact_filters(
            &table,
            state,
            disk_projection.as_ref(),
            filters,
            limit,
        )
        .await
        .map(Some);
    }

    let output_has_timestamp = schema
        .index_of(DEFAULT_TIMESTAMP_KEY)
        .ok()
        .is_some_and(|ts_idx| projection.is_none_or(|p| p.contains(&ts_idx)));
    // For unlimited aggregates/scans that do not project `p_timestamp` (e.g.,
    // `GROUP BY app` or filtered `COUNT(*)`), batches certified completely
    // inside `[start_ms, end_ms)` skip decoding `p_timestamp` and evaluating
    // the absorbed time filters.
    let interior_plan = if !can_fold_counts
        && !output_has_timestamp
        && time_range.as_ref().is_some_and(|r| r.has_exact_time_filter)
    {
        let residual_filters = time_range
            .as_ref()
            .map(|r| r.residual_filters.clone())
            .unwrap_or_default();
        let interior_needed = needed_column_projection(&schema, projection, &residual_filters)?;
        if interior_needed.schema.fields().len() < projected_schema.fields().len() {
            let interior_two_phase =
                build_staging_two_phase_filter(&interior_needed.schema, &residual_filters, state);
            Some((interior_needed, residual_filters, interior_two_phase))
        } else {
            None
        }
    } else {
        None
    };

    let max_partitions = state
        .config_options()
        .execution
        .target_partitions
        .min(cached_num_cpus())
        .max(1);

    let cancel_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let _cancel_guard = CancelOnDrop(Arc::clone(&cancel_flag));
    let table_schema_for_plan = schema.clone();
    let projected_for_plan = projected_schema.clone();
    let filter_schema_for_plan = two_phase_filter.as_ref().map(|f| f.filter_schema.clone());
    let interior_schema_for_plan = interior_plan.as_ref().map(|(n, _, _)| n.schema.clone());
    let interior_filter_schema_for_plan = interior_plan
        .as_ref()
        .and_then(|(_, _, tp)| tp.as_ref().map(|f| f.filter_schema.clone()));
    let (work_units, interior_units, folded_units, topk_work_slices) =
        tokio::task::spawn_blocking(move || {
            use crate::parseable::staging::disk_source::TimestampBounds;

            let mut units = Vec::with_capacity(sources.len());
            let mut interior_units = Vec::new();
            let mut folded_units = Vec::new();
            let mut topk_slices: Vec<(Option<(i64, i64)>, StagingDiskWork)> = Vec::new();
            let push_split_work =
                |target: &mut Vec<StagingDiskWork>,
                 source: &StagingDiskSource,
                 plan_schema: &SchemaRef,
                 schema_range: (u64, usize),
                 has_dictionaries: bool,
                 messages: &[crate::parseable::staging::reader::ValidatedIpcMessage],
                 target_schema: &SchemaRef,
                 target_filter_schema: Option<&SchemaRef>| {
                    let ipc_projection = match ipc_projection_for_file(plan_schema, target_schema) {
                        IpcProjection::Empty => {
                            match checked_total_rows(messages, source.path()) {
                                Ok(total_rows) if total_rows > 0 => {
                                    target.push(StagingDiskWork::RowCounts {
                                        source: source.clone(),
                                        total_rows,
                                    });
                                }
                                Ok(_) => {}
                                Err(err) => {
                                    target.push(StagingDiskWork::Failed(err));
                                }
                            }
                            return;
                        }
                        IpcProjection::Full => None,
                        IpcProjection::Columns(cols) => Some(cols),
                    };
                    let two_phase_cols = if !has_dictionaries {
                        target_filter_schema.and_then(|filter_schema| {
                            two_phase_file_indices(plan_schema, filter_schema, target_schema)
                        })
                    } else {
                        None
                    };
                    let total_bytes: usize = messages.iter().map(|m| m.size).sum();
                    let splits = if max_partitions <= 1
                        || has_dictionaries
                        || messages.len() <= 1
                        || total_bytes < STAGING_DISK_MIN_SPLIT_BYTES
                    {
                        1
                    } else {
                        max_partitions.min(messages.len())
                    };
                    for chunk in split_ipc_messages_by_bytes(messages, splits) {
                        let byte_weight: usize = chunk.iter().map(|(_, size)| *size).sum();
                        let mut ranges = Vec::with_capacity(chunk.len() + 1);
                        ranges.push(schema_range);
                        ranges.extend(chunk);
                        if let Some((filter_indices, output_indices)) = two_phase_cols.as_ref() {
                            target.push(StagingDiskWork::TwoPhaseRanges {
                                source: source.clone(),
                                ranges: Arc::from(ranges),
                                filter_indices: filter_indices.clone(),
                                output_indices: output_indices.clone(),
                                byte_weight,
                            });
                        } else {
                            target.push(StagingDiskWork::Ranges {
                                source: source.clone(),
                                ranges: Arc::from(ranges),
                                ipc_projection: ipc_projection.clone(),
                                byte_weight,
                            });
                        }
                    }
                };

            for source in sources {
                if cancel_flag.load(std::sync::atomic::Ordering::Relaxed) {
                    break;
                }
                let (plan, folded_rows, batch_bounds) =
                    match source.plan_prefix_with_bounds(time_bounds, can_fold_counts) {
                        Ok(res) => res,
                        Err(err) => {
                            let failed =
                                StagingDiskWork::Failed(format!("Cannot read staging rows: {err}"));
                            units.push(failed.clone());
                            if output_has_timestamp {
                                topk_slices.push((None, failed));
                            }
                            continue;
                        }
                    };
                let has_messages = plan.messages.iter().any(|m| m.rows.is_some());
                if !has_messages && folded_rows == 0 {
                    continue;
                }
                let has_rows =
                    folded_rows > 0 || plan.messages.iter().any(|m| m.rows.is_some_and(|r| r > 0));
                if let Err(err) = validate_file_schema_for_table(
                    &table_schema_for_plan,
                    &plan.schema,
                    has_rows,
                    source.path(),
                ) {
                    let failed = StagingDiskWork::Failed(err);
                    units.push(failed.clone());
                    if output_has_timestamp {
                        topk_slices.push((None, failed));
                    }
                    continue;
                }
                if folded_rows > 0 {
                    folded_units.push(StagingDiskWork::RowCounts {
                        source: source.clone(),
                        total_rows: folded_rows,
                    });
                }
                if !has_messages {
                    continue;
                }

                let mut messages = plan.messages;
                let mut batch_bounds = batch_bounds;
                // Dictionary-encoded streams keep forward IPC order so dictionary
                // definitions precede the batches referencing them.
                if !plan.has_dictionaries {
                    messages.reverse();
                    if let Some(bounds) = batch_bounds.as_mut() {
                        bounds.reverse();
                    }
                }

                if let (Some(interior_schema), Some((start_ms, end_ms)), Some(bounds)) = (
                    interior_schema_for_plan.as_ref(),
                    time_bounds,
                    batch_bounds.as_deref(),
                ) && !plan.has_dictionaries
                    && bounds.len() == messages.len()
                {
                    let empty_range = matches!((start_ms, end_ms), (Some(s), Some(e)) if s >= e);
                    if !empty_range {
                        let mut interior_msgs = Vec::new();
                        let mut boundary_msgs = Vec::new();
                        for (msg, bound) in messages.into_iter().zip(bounds.iter().copied()) {
                            let inside = matches!(
                                bound,
                                TimestampBounds::NonNull { min, max }
                                    if start_ms.is_none_or(|s| min >= s)
                                        && end_ms.is_none_or(|e| max < e)
                            );
                            if inside {
                                interior_msgs.push(msg);
                            } else {
                                boundary_msgs.push(msg);
                            }
                        }
                        if !interior_msgs.is_empty() {
                            push_split_work(
                                &mut interior_units,
                                &source,
                                &plan.schema,
                                plan.schema_range,
                                false,
                                &interior_msgs,
                                interior_schema,
                                interior_filter_schema_for_plan.as_ref(),
                            );
                        }
                        if boundary_msgs.is_empty() {
                            continue;
                        }
                        messages = boundary_msgs;
                        batch_bounds = None;
                    }
                }

                let ipc_projection =
                    match ipc_projection_for_file(&plan.schema, &projected_for_plan) {
                        IpcProjection::Empty => {
                            match checked_total_rows(&messages, source.path()) {
                                Ok(total_rows) if total_rows > 0 => {
                                    let rc = StagingDiskWork::RowCounts { source, total_rows };
                                    units.push(rc.clone());
                                    if output_has_timestamp {
                                        topk_slices.push((None, rc));
                                    }
                                }
                                Ok(_) => {}
                                Err(err) => {
                                    let failed = StagingDiskWork::Failed(err);
                                    units.push(failed.clone());
                                    if output_has_timestamp {
                                        topk_slices.push((None, failed));
                                    }
                                }
                            }
                            continue;
                        }
                        IpcProjection::Full => None,
                        IpcProjection::Columns(cols) => Some(cols),
                    };

                let two_phase_cols = if !plan.has_dictionaries {
                    filter_schema_for_plan.as_ref().and_then(|filter_schema| {
                        two_phase_file_indices(&plan.schema, filter_schema, &projected_for_plan)
                    })
                } else {
                    None
                };

                let make_work = |chunk: Vec<(u64, usize)>, use_two_phase: bool| {
                    let byte_weight: usize = chunk.iter().map(|(_, size)| *size).sum();
                    let mut ranges = Vec::with_capacity(chunk.len() + 1);
                    ranges.push(plan.schema_range);
                    ranges.extend(chunk);
                    if let Some((filter_indices, output_indices)) =
                        two_phase_cols.as_ref().filter(|_| use_two_phase)
                    {
                        StagingDiskWork::TwoPhaseRanges {
                            source: source.clone(),
                            ranges: Arc::from(ranges),
                            filter_indices: filter_indices.clone(),
                            output_indices: output_indices.clone(),
                            byte_weight,
                        }
                    } else {
                        StagingDiskWork::Ranges {
                            source: source.clone(),
                            ranges: Arc::from(ranges),
                            ipc_projection: ipc_projection.clone(),
                            byte_weight,
                        }
                    }
                };

                if output_has_timestamp {
                    if let Some(bounds) = batch_bounds.as_deref()
                        && !plan.has_dictionaries
                    {
                        for (certified, chunk) in slice_indexed_messages_for_topk(&messages, bounds)
                        {
                            let time_filter_redundant =
                                time_only && staging_range_contains(time_bounds, certified);
                            topk_slices.push((certified, make_work(chunk, !time_filter_redundant)));
                        }
                    } else {
                        let all_ranges = messages.iter().map(|m| (m.offset, m.size)).collect();
                        topk_slices.push((None, make_work(all_ranges, true)));
                    }
                }

                let total_bytes: usize = messages.iter().map(|m| m.size).sum();
                let splits = if max_partitions <= 1
                    || plan.has_dictionaries
                    || messages.len() <= 1
                    || total_bytes < STAGING_DISK_MIN_SPLIT_BYTES
                {
                    1
                } else {
                    max_partitions.min(messages.len())
                };
                for chunk in split_ipc_messages_by_bytes(&messages, splits) {
                    units.push(make_work(chunk, true));
                }
            }
            (units, interior_units, folded_units, topk_slices)
        })
        .await
        .map_err(|err| {
            DataFusionError::Execution(format!("Staging disk planning failed: {err}"))
        })?;

    if work_units.is_empty() && interior_units.is_empty() && folded_units.is_empty() {
        return Ok(None);
    }

    let mut sub_plans: Vec<Arc<dyn ExecutionPlan>> = Vec::with_capacity(3);
    if !folded_units.is_empty() {
        // Folded batches are already certified to satisfy all time predicates
        // and carry zero projected columns, so emit them directly without FilterExec.
        let empty_schema = Arc::new(Schema::empty());
        let partition = Arc::new(StagingDiskPartition {
            table_schema: schema.clone(),
            schema: empty_schema.clone(),
            work: folded_units,
            reverse_rows: false,
            batch_size,
            two_phase_filter: None,
            time_range: None,
        }) as Arc<dyn PartitionStream>;
        let table = StreamingTable::try_new(empty_schema, vec![partition])?;
        sub_plans.push(table.scan(state, None, &[], limit).await?);
    }

    if !interior_units.is_empty()
        && let Some((interior_needed, residual_filters, interior_two_phase)) = interior_plan
    {
        let interior_table = build_parallel_staging_table(
            interior_units,
            schema.clone(),
            interior_needed.schema,
            interior_two_phase,
            max_partitions,
            batch_size,
        )?;
        sub_plans.push(
            scan_enforcing_exact_filters(
                &interior_table,
                state,
                interior_needed.remapped_projection.as_ref(),
                &residual_filters,
                limit,
            )
            .await?,
        );
    }

    if !work_units.is_empty() {
        let inner_table = build_parallel_staging_table(
            work_units,
            schema.clone(),
            projected_schema.clone(),
            two_phase_filter.clone(),
            max_partitions,
            batch_size,
        )?;
        let inner = scan_enforcing_exact_filters(
            &inner_table,
            state,
            disk_projection.as_ref(),
            filters,
            limit,
        )
        .await?;
        if topk_work_slices.iter().any(|(b, _)| b.is_some()) {
            let mut topk_units = Vec::with_capacity(topk_work_slices.len());
            for (bounds, work) in topk_work_slices {
                let part = Arc::new(StagingDiskPartition {
                    table_schema: schema.clone(),
                    schema: projected_schema.clone(),
                    work: vec![work],
                    reverse_rows: false,
                    batch_size,
                    two_phase_filter: two_phase_filter.clone(),
                    time_range: None,
                }) as Arc<dyn PartitionStream>;
                let slice_table = StreamingTable::try_new(projected_schema.clone(), vec![part])?;
                let slice_filters = time_range
                    .as_ref()
                    .filter(|r| {
                        r.has_exact_time_filter && staging_range_contains(time_bounds, bounds)
                    })
                    .map_or(filters, |r| r.residual_filters.as_slice());
                let plan = scan_enforcing_exact_filters(
                    &slice_table,
                    state,
                    disk_projection.as_ref(),
                    slice_filters,
                    None,
                )
                .await?;
                topk_units.push((bounds, plan));
            }
            sub_plans.push(Arc::new(StagingDiskScanExec { inner, topk_units }));
        } else {
            sub_plans.push(inner);
        }
    }

    if sub_plans.len() == 1 {
        Ok(sub_plans.pop())
    } else {
        Ok(Some(UnionExec::try_new(sub_plans)?))
    }
}

/// Emits lazy row-count-only batches (for `COUNT(*)` or all-missing nullable
/// projections) after re-verifying the file's length at execution time.
/// Returns `Ok(false)` if the receiver dropped (cancelled or `LIMIT` reached).
fn emit_row_count_batches(
    source: &StagingDiskSource,
    mut remaining_rows: u64,
    batch_size: usize,
    schema: &SchemaRef,
    empty_schema: &SchemaRef,
    adapter: &mut BatchAdapter,
    tx: &tokio::sync::mpsc::Sender<DataFusionResult<RecordBatch>>,
) -> DataFusionResult<bool> {
    source
        .validate_file_len()
        .map_err(|err| DataFusionError::Execution(format!("Cannot read staging rows: {err}")))?;
    let chunk_cap = u64::try_from(batch_size.max(1)).unwrap_or(u64::MAX);
    while remaining_rows > 0 {
        let rows = remaining_rows.min(chunk_cap) as usize;
        remaining_rows -= rows as u64;
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows));
        let batch = if schema.fields().is_empty() {
            RecordBatch::try_new_with_options(schema.clone(), vec![], &options)
                .map_err(DataFusionError::from)?
        } else {
            let empty = RecordBatch::try_new_with_options(empty_schema.clone(), vec![], &options)
                .map_err(DataFusionError::from)?;
            adapter.adapt(&empty).map_err(|err| {
                DataFusionError::Execution(format!(
                    "staged rows in {:?} do not fit the stream schema: {err}",
                    source.path()
                ))
            })?
        };
        if tx.blocking_send(Ok(batch)).is_err() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Decodes and emits pre-validated IPC message ranges for a single file slice.
/// Returns `Ok(false)` if the receiver dropped (cancelled or `LIMIT` reached).
fn emit_range_batches(
    source: &StagingDiskSource,
    ranges: Arc<[(u64, usize)]>,
    ipc_projection: Option<Vec<usize>>,
    reverse_rows: bool,
    adapter: &mut BatchAdapter,
    tx: &tokio::sync::mpsc::Sender<DataFusionResult<RecordBatch>>,
) -> DataFusionResult<bool> {
    let reader = source
        .reader_for_ranges(
            ranges,
            ipc_projection,
            STAGING_DISK_PARTITION_READ_BUFFER_BYTES,
        )
        .map_err(|err| DataFusionError::Execution(format!("Cannot read staging rows: {err}")))?;
    for batch in reader {
        if tx.is_closed() {
            return Ok(false);
        }
        let batch = batch.map_err(|err| {
            DataFusionError::Execution(format!(
                "Cannot read staging rows: {}",
                source.decode_error(err)
            ))
        })?;
        let batch = adapter.adapt(&batch).map_err(|err| {
            DataFusionError::Execution(format!(
                "staged rows in {:?} do not fit the stream schema: {err}",
                source.path()
            ))
        })?;
        // Preserve newest-row-first order for limited scans without an explicit
        // ORDER BY; unlimited scans run across parallel partitions where
        // DataFusion owns any requested SQL ordering.
        let batch = if reverse_rows && batch.num_rows() > 1 && batch.num_columns() > 0 {
            crate::utils::arrow::reverse(&batch)
        } else {
            batch
        };
        if tx.blocking_send(Ok(batch)).is_err() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Decodes pre-validated non-dictionary IPC ranges in two phases: filter
/// columns first, skipping payload column decompression when a batch has zero
/// matching rows. Returns `Ok(false)` if the receiver dropped.
#[allow(clippy::too_many_arguments)]
fn emit_two_phase_range_batches(
    source: &StagingDiskSource,
    ranges: Arc<[(u64, usize)]>,
    filter_indices: Vec<usize>,
    output_indices: Vec<usize>,
    two_phase: &StagingTwoPhaseFilter,
    reverse_rows: bool,
    adapter: &mut BatchAdapter,
    tx: &tokio::sync::mpsc::Sender<DataFusionResult<RecordBatch>>,
) -> DataFusionResult<bool> {
    let mut filter_adapter = BatchAdapter::new(two_phase.filter_schema.clone());
    let predicate = Arc::clone(&two_phase.predicate);
    let path_for_err = source.path().to_path_buf();
    let reader = source
        .two_phase_filtered_reader(
            ranges,
            filter_indices,
            output_indices,
            move |filter_batch| {
                let adapted = filter_adapter.adapt(filter_batch).map_err(|err| {
                    DataFusionError::Execution(format!(
                        "staged rows in {:?} do not fit the stream schema: {err}",
                        path_for_err
                    ))
                })?;
                let eval = predicate.evaluate(&adapted)?;
                let array = eval.into_array(adapted.num_rows())?;
                let mask = array
                    .as_any()
                    .downcast_ref::<arrow_array::BooleanArray>()
                    .ok_or_else(|| {
                        DataFusionError::Execution(format!(
                            "staging two-phase filter evaluated to non-boolean type {}",
                            array.data_type()
                        ))
                    })?;
                Ok::<_, DataFusionError>(mask.clone())
            },
        )
        .map_err(|err| DataFusionError::Execution(format!("Cannot read staging rows: {err}")))?
        .with_cancel_check({
            let tx_cancel = tx.clone();
            move || tx_cancel.is_closed()
        });
    for batch in reader {
        let batch = batch.map_err(|err| match err {
            crate::parseable::staging::reader::TwoPhaseReadError::Io(io_err) => {
                DataFusionError::Execution(format!(
                    "Cannot read staging rows: staging file {:?}: {io_err}",
                    source.path()
                ))
            }
            crate::parseable::staging::reader::TwoPhaseReadError::Arrow(arrow_err) => {
                DataFusionError::Execution(format!(
                    "Cannot read staging rows: {}",
                    source.decode_error(arrow_err)
                ))
            }
            crate::parseable::staging::reader::TwoPhaseReadError::Filter(df_err) => df_err,
        })?;
        let batch = adapter.adapt(&batch).map_err(|err| {
            DataFusionError::Execution(format!(
                "staged rows in {:?} do not fit the stream schema: {err}",
                source.path()
            ))
        })?;
        let batch = if reverse_rows && batch.num_rows() > 1 && batch.num_columns() > 0 {
            crate::utils::arrow::reverse(&batch)
        } else {
            batch
        };
        if tx.blocking_send(Ok(batch)).is_err() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The acknowledged rows of one or more staging file slices, projected and
/// adapted to the scan's reduced schema. Any I/O or decode error fails closed.
#[derive(Debug)]
struct StagingDiskPartition {
    table_schema: SchemaRef,
    schema: SchemaRef,
    work: Vec<StagingDiskWork>,
    reverse_rows: bool,
    batch_size: usize,
    two_phase_filter: Option<StagingTwoPhaseFilter>,
    time_range: Option<(Option<i64>, Option<i64>)>,
}

impl PartitionStream for StagingDiskPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let mut builder = RecordBatchReceiverStream::builder(self.schema.clone(), 2);
        let tx = builder.tx();
        let work = self.work.clone();
        let table_schema = self.table_schema.clone();
        let schema = self.schema.clone();
        let reverse_rows = self.reverse_rows;
        let batch_size = self.batch_size;
        let two_phase_filter = self.two_phase_filter.clone();
        let time_range = self.time_range;
        builder.spawn_blocking(move || {
            let empty_schema = Arc::new(Schema::empty());
            let mut adapter = BatchAdapter::new(schema.clone());
            for unit in work {
                if tx.is_closed() {
                    break;
                }
                let keep_going = match unit {
                    StagingDiskWork::Failed(err) => {
                        return Err(DataFusionError::Execution(err));
                    }
                    StagingDiskWork::LazySource(source) => {
                        let plan = match time_range {
                            Some(bounds) => source
                                .plan_prefix_with_bounds(Some(bounds), false)
                                .map(|(plan, _, _)| plan),
                            None => source.plan_prefix(),
                        }
                        .map_err(|err| {
                            DataFusionError::Execution(format!("Cannot read staging rows: {err}"))
                        })?;
                        if !plan.messages.iter().any(|m| m.rows.is_some()) {
                            continue;
                        }
                        let has_rows = plan.messages.iter().any(|m| m.rows.is_some_and(|r| r > 0));
                        validate_file_schema_for_table(
                            &table_schema,
                            &plan.schema,
                            has_rows,
                            source.path(),
                        )
                        .map_err(DataFusionError::Execution)?;
                        match ipc_projection_for_file(&plan.schema, &schema) {
                            IpcProjection::Empty => {
                                let total_rows = checked_total_rows(&plan.messages, source.path())
                                    .map_err(DataFusionError::Execution)?;
                                emit_row_count_batches(
                                    &source,
                                    total_rows,
                                    batch_size,
                                    &schema,
                                    &empty_schema,
                                    &mut adapter,
                                    &tx,
                                )?
                            }
                            proj @ (IpcProjection::Full | IpcProjection::Columns(_)) => {
                                let ipc_projection = match proj {
                                    IpcProjection::Full => None,
                                    IpcProjection::Columns(cols) => Some(cols),
                                    IpcProjection::Empty => unreachable!(),
                                };
                                let two_phase_cols = if !plan.has_dictionaries {
                                    two_phase_filter.as_ref().and_then(|tp| {
                                        two_phase_file_indices(
                                            &plan.schema,
                                            &tp.filter_schema,
                                            &schema,
                                        )
                                    })
                                } else {
                                    None
                                };
                                let mut messages = plan.messages;
                                // Dictionary-encoded streams keep forward IPC order so
                                // dictionary definitions precede referencing batches.
                                if !plan.has_dictionaries {
                                    messages.reverse();
                                }
                                let mut ranges = Vec::with_capacity(messages.len() + 1);
                                ranges.push(plan.schema_range);
                                ranges.extend(messages.into_iter().map(|m| (m.offset, m.size)));
                                if let (Some(tp), Some((filter_indices, output_indices))) =
                                    (two_phase_filter.as_ref(), two_phase_cols)
                                {
                                    emit_two_phase_range_batches(
                                        &source,
                                        Arc::from(ranges),
                                        filter_indices,
                                        output_indices,
                                        tp,
                                        reverse_rows,
                                        &mut adapter,
                                        &tx,
                                    )?
                                } else {
                                    emit_range_batches(
                                        &source,
                                        Arc::from(ranges),
                                        ipc_projection,
                                        reverse_rows,
                                        &mut adapter,
                                        &tx,
                                    )?
                                }
                            }
                        }
                    }
                    StagingDiskWork::RowCounts { source, total_rows } => emit_row_count_batches(
                        &source,
                        total_rows,
                        batch_size,
                        &schema,
                        &empty_schema,
                        &mut adapter,
                        &tx,
                    )?,
                    StagingDiskWork::Ranges {
                        source,
                        ranges,
                        ipc_projection,
                        ..
                    } => emit_range_batches(
                        &source,
                        ranges,
                        ipc_projection,
                        reverse_rows,
                        &mut adapter,
                        &tx,
                    )?,
                    StagingDiskWork::TwoPhaseRanges {
                        source,
                        ranges,
                        filter_indices,
                        output_indices,
                        ..
                    } => {
                        let tp = two_phase_filter.as_ref().ok_or_else(|| {
                            DataFusionError::Internal(
                                "StagingDiskWork::TwoPhaseRanges requires two_phase_filter"
                                    .to_string(),
                            )
                        })?;
                        emit_two_phase_range_batches(
                            &source,
                            ranges,
                            filter_indices,
                            output_indices,
                            tp,
                            reverse_rows,
                            &mut adapter,
                            &tx,
                        )?
                    }
                };
                if !keep_going {
                    // The query was cancelled or finished early.
                    break;
                }
            }
            Ok(())
        });
        builder.build()
    }
}

/// Builds execution plans for captured staging sources (memory, disk IPC, and
/// staged Parquet files), omitting empty branches so `UnionExec` is never
/// inflated with empty scans or unknown statistics.
#[allow(clippy::too_many_arguments)]
pub(super) async fn staging_execution_plans(
    schema: &SchemaRef,
    execution_plans: &mut Vec<Arc<dyn ExecutionPlan>>,
    projection: Option<&Vec<usize>>,
    filters: &[Expr],
    limit: Option<usize>,
    state: &dyn Session,
    captured: (StagingCapture, Vec<PartitionedFile>),
    batch_size: usize,
    time_partition: Option<&str>,
) -> Result<(), DataFusionError> {
    // Both sources were captured before the remote snapshot was read.
    let (staged, partitioned_files) = captured;
    let StagingCapture {
        memory: records,
        disk: disk_sources,
    } = staged;

    if let Some(first) = records.first() {
        // Capture validated these batches against the persisted schema. Build
        // views only for the rows and columns this scan actually emits; a
        // LIMIT or COUNT(*) must not convert the entire resident cache.
        let memory_schema = first.schema();
        let arrow_exec = if limit.is_some() {
            // A scan asked to stop early reads the newest rows first, from one
            // partition, and copies only the rows it emits.
            reversed_staging_memory_plan(
                records,
                memory_schema.clone(),
                projection,
                filters,
                limit,
                state,
            )?
        } else {
            // Without a limit, keep batches in zero-copy order across parallel
            // partitions; any SQL ordering is enforced by DataFusion.
            let target_partitions = state
                .config_options()
                .execution
                .target_partitions
                .min(cached_num_cpus());
            let range = extract_staging_timestamp_ms_range(schema, filters, time_partition);
            let filters = range
                .as_ref()
                .filter(|r| r.has_exact_time_filter && records.iter().all(|b| r.contains_batch(b)))
                .map_or(filters, |r| r.residual_filters.as_slice());
            let (mem_table, mem_projection) = projected_staging_mem_table(
                records,
                memory_schema.clone(),
                projection,
                filters,
                target_partitions,
                false,
            )?;
            scan_enforcing_exact_filters(&mem_table, state, mem_projection.as_ref(), filters, limit)
                .await?
        };
        let arrow_exec = if &memory_schema == schema {
            arrow_exec
        } else {
            let target = datafusion::common::utils::project_schema(schema, projection)?;
            project_string_views(arrow_exec, &target)?
        };
        execution_plans.push(arrow_exec);
    }

    // Rows the staging memory cache does not hold are streamed from the
    // staging files captured with it, one partition per file.
    if let Some(disk_exec) = staging_disk_plan(
        schema.clone(),
        disk_sources,
        state,
        projection,
        filters,
        limit,
        time_partition,
    )
    .await?
    {
        execution_plans.push(disk_exec);
    }

    if !partitioned_files.is_empty() {
        // Keep the native scan and its file extensions: each extension owns the
        // hard-link lease through optimizer rewrites and execution streams.
        let plan = parquet_scan_plan(
            schema.clone(),
            ObjectStoreUrl::parse("file:///").unwrap(),
            vec![partitioned_files],
            Statistics::new_unknown(schema),
            projection,
            filters,
            limit,
            state,
            batch_size,
            ParquetScanSource::Staging,
        )
        .await?;
        execution_plans.push(plan);
    }

    Ok(())
}

fn project_string_views(
    plan: Arc<dyn ExecutionPlan>,
    target: &SchemaRef,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    use datafusion::{
        physical_expr::{
            PhysicalExpr,
            expressions::{CastExpr, Column},
        },
        physical_plan::projection::ProjectionExec,
    };
    let source = plan.schema();
    if source == *target {
        return Ok(plan);
    }
    if source.fields().len() != target.fields().len() {
        return Err(DataFusionError::Plan(
            "Staging projection has a different number of fields than the table projection".into(),
        ));
    }
    let mut exprs = Vec::with_capacity(target.fields().len());
    for (index, (input, field)) in source.fields().iter().zip(target.fields()).enumerate() {
        if input.name() != field.name() {
            return Err(DataFusionError::Plan(format!(
                "Expected staging column {} at index {index}, got {}",
                field.name(),
                input.name()
            )));
        }
        let mut expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(input.name(), index));
        if input.data_type() != field.data_type() {
            if (input.data_type(), field.data_type()) != (&DataType::Utf8, &DataType::Utf8View) {
                return Err(DataFusionError::Plan(format!(
                    "Unexpected staging type for {}: {} (expected {})",
                    field.name(),
                    input.data_type(),
                    field.data_type()
                )));
            }
            expr = Arc::new(CastExpr::new_with_target_field(
                expr,
                Arc::clone(field),
                None,
            ));
        }
        exprs.push((expr, field.name().clone()));
    }
    Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
        exprs, plan, target,
    )?))
}

/// Sums manifest `num_rows` with checked `u64` arithmetic so corrupt metadata
/// can never wrap or trigger oversized allocations.
fn checked_manifest_total_rows<T: ScanFile>(files: &[T]) -> DataFusionResult<u64> {
    files.iter().try_fold(0u64, |acc, file| {
        acc.checked_add(file.file().num_rows).ok_or_else(|| {
            DataFusionError::Execution("manifest interior row count overflowed u64".to_string())
        })
    })
}

/// Lazy zero-I/O `ExecutionPlan` that exposes `Precision::Exact(total_rows)`
/// in `partition_statistics` (so DataFusion's `AggregateStatistics` folds pure
/// all-interior `SELECT COUNT(*)` in O(1)) while still emitting lazy
/// `batch_size` empty batches in `execute()` for any consumer (such as a
/// `UnionExec` with boundary/staging branches) that pulls rows.
#[derive(Debug)]
struct ManifestRowCountExec {
    schema: SchemaRef,
    total_rows: u64,
    batch_size: usize,
    properties: Arc<PlanProperties>,
}

impl ManifestRowCountExec {
    fn new(schema: SchemaRef, total_rows: u64, batch_size: usize) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            schema,
            total_rows,
            batch_size,
            properties,
        }
    }
}

impl DisplayAs for ManifestRowCountExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ManifestRowCountExec: rows={}", self.total_rows)
    }
}

impl ExecutionPlan for ManifestRowCountExec {
    fn name(&self) -> &str {
        "ManifestRowCountExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "ManifestRowCountExec does not accept children".to_string(),
            ));
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "ManifestRowCountExec invalid partition {partition}, expected 0"
            )));
        }
        Ok(Box::pin(ManifestRowCountStream {
            schema: self.schema.clone(),
            remaining: self.total_rows,
            batch_size: u64::try_from(self.batch_size.max(1)).unwrap_or(u64::MAX),
        }))
    }

    fn partition_statistics(&self, partition: Option<usize>) -> DataFusionResult<Arc<Statistics>> {
        self.compute_statistics(partition)
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &datafusion::physical_plan::statistics::StatisticsArgs,
    ) -> DataFusionResult<Arc<Statistics>> {
        self.compute_statistics(args.partition())
    }
}

impl ManifestRowCountExec {
    fn compute_statistics(&self, partition: Option<usize>) -> DataFusionResult<Arc<Statistics>> {
        if let Some(idx) = partition
            && idx != 0
        {
            return Err(DataFusionError::Internal(format!(
                "Invalid partition index: {idx}, the partition count is 1"
            )));
        }
        let num_rows = usize::try_from(self.total_rows)
            .map(Precision::Exact)
            .unwrap_or(Precision::Absent);
        Ok(Arc::new(Statistics {
            num_rows,
            total_byte_size: Precision::Absent,
            column_statistics: Statistics::new_unknown(&self.schema).column_statistics,
        }))
    }
}

struct ManifestRowCountStream {
    schema: SchemaRef,
    remaining: u64,
    batch_size: u64,
}

impl futures_util::Stream for ManifestRowCountStream {
    type Item = DataFusionResult<RecordBatch>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.remaining == 0 {
            return std::task::Poll::Ready(None);
        }
        let rows = self.remaining.min(self.batch_size) as usize;
        self.remaining -= rows as u64;
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows));
        let batch = RecordBatch::try_new_with_options(self.schema.clone(), vec![], &options)
            .map_err(DataFusionError::from);
        std::task::Poll::Ready(Some(batch))
    }
}

impl datafusion::execution::RecordBatchStream for ManifestRowCountStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// Builds a lightweight zero-I/O scan over `interior_files`' manifest row
/// counts for empty-projection queries whose filters are all satisfied by
/// `interior_files`.
async fn manifest_row_count_plan<T: ScanFile>(
    table_schema: &SchemaRef,
    interior_files: &[T],
    limit: Option<usize>,
    state: &dyn Session,
) -> DataFusionResult<Option<Arc<dyn ExecutionPlan>>> {
    let total_rows = checked_manifest_total_rows(interior_files)?;
    let total_rows = limit.map_or(total_rows, |lim| total_rows.min(lim as u64));
    if total_rows == 0 {
        return Ok(None);
    }
    let empty_schema = Arc::new(table_schema.project(&[])?);
    let batch_size = usize::from(state.config_options().execution.batch_size).clamp(1, 65_536);
    Ok(Some(Arc::new(ManifestRowCountExec::new(
        empty_schema,
        total_rows,
        batch_size,
    ))))
}

fn projected_staging_mem_table(
    mut records: Vec<RecordBatch>,
    mut schema: SchemaRef,
    projection: Option<&Vec<usize>>,
    filters: &[Expr],
    target_partitions: usize,
    reverse_rows: bool,
) -> DataFusionResult<(MemTable, Option<Vec<usize>>)> {
    let needed_proj = needed_column_projection(&schema, projection, filters)?;
    if let Some(needed) = needed_proj.needed_indices {
        schema = needed_proj.schema;
        // Arrow projects by cloning column references. Only columns that
        // survive this step are retained (or reversed when `reverse_rows`).
        for batch in &mut records {
            *batch = batch.project(&needed)?;
        }
    }

    let table = partitioned_mem_table(records, schema, target_partitions, reverse_rows)?;
    Ok((table, needed_proj.remapped_projection))
}

#[cfg(test)]
fn projected_reversed_mem_table(
    records: Vec<RecordBatch>,
    schema: SchemaRef,
    projection: Option<&Vec<usize>>,
    filters: &[Expr],
    target_partitions: usize,
) -> DataFusionResult<(MemTable, Option<Vec<usize>>)> {
    projected_staging_mem_table(
        records,
        schema,
        projection,
        filters,
        target_partitions,
        true,
    )
}

fn partitioned_reversed_mem_table(
    records: Vec<RecordBatch>,
    schema: SchemaRef,
    target_partitions: usize,
) -> DataFusionResult<MemTable> {
    partitioned_mem_table(records, schema, target_partitions, true)
}

fn partitioned_mem_table(
    mut records: Vec<RecordBatch>,
    schema: SchemaRef,
    target_partitions: usize,
    reverse_rows: bool,
) -> DataFusionResult<MemTable> {
    let partition_count = target_partitions.clamp(1, records.len().max(1));
    let batches_per_partition = records.len() / partition_count;
    let extra_batches = records.len() % partition_count;
    if reverse_rows {
        records.reverse();
        for batch in &mut records {
            // A zero-column projection still represents all of its original rows.
            if batch.num_columns() > 0 && batch.num_rows() > 1 {
                *batch = crate::utils::arrow::reverse(batch);
            }
        }
    }
    let mut batches = records.into_iter();
    let partitions = (0..partition_count)
        .map(|index| {
            batches
                .by_ref()
                .take(batches_per_partition + usize::from(index < extra_batches))
                .collect()
        })
        .collect();
    MemTable::try_new(schema, partitions)
}

/// The scan of staging memory for a query with a `LIMIT`: the rows in the
/// order `partitioned_reversed_mem_table` gives them, newest first, but
/// without reversing anything to plan it (see `ReversedStagingMemoryExec`).
///
/// Enforces the filters `StandardTableProvider` reports as `Exact`, as
/// `scan_enforcing_exact_filters` does for the other staging scans, and applies
/// `limit` to the rows that pass them.
fn reversed_staging_memory_plan(
    mut records: Vec<RecordBatch>,
    schema: SchemaRef,
    projection: Option<&Vec<usize>>,
    filters: &[Expr],
    limit: Option<usize>,
    state: &dyn Session,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    let needed_proj = needed_column_projection(&schema, projection, filters)?;
    if let Some(needed) = &needed_proj.needed_indices {
        // Arrow projects by cloning column references.
        for batch in &mut records {
            *batch = batch.project(needed)?;
        }
    }
    let scan_schema = needed_proj.schema;
    let predicate = conjunction(exact_source_filters(filters))
        .map(|predicate| {
            create_physical_expr(
                &predicate,
                &scan_schema.clone().to_dfschema()?,
                state.execution_props(),
                &PhysicalPlanningContext::default(),
            )
        })
        .transpose()?;
    Ok(Arc::new(ReversedStagingMemoryExec::try_new(
        records,
        &scan_schema,
        predicate,
        needed_proj.remapped_projection,
        limit,
    )?))
}

/// Batches a `ReversedStagingMemoryStream` scans in one poll without emitting
/// a row, before it lets other tasks run.
const REVERSED_STAGING_BATCHES_PER_POLL: usize = 128;

/// Scans the batches of staging memory newest row first.
///
/// The batches stay as they were captured, so planning the scan copies
/// nothing. Each poll of the stream takes the newest batch it has not scanned
/// yet, finds the rows that pass `predicate`, and copies only the rows it
/// emits, in reverse order. It ends once `fetch` rows were emitted: a
/// `LIMIT 10` copies ten rows, whatever the cache holds. Reversing every
/// cached batch when the scan is planned instead copied all of them for each
/// such query, outside any memory budget.
struct ReversedStagingMemoryExec {
    /// Oldest first, as captured; scanned from the back.
    batches: Arc<[RecordBatch]>,
    /// The exact filters the scan enforces, over the schema of `batches`.
    predicate: Option<Arc<dyn datafusion::physical_plan::PhysicalExpr>>,
    /// The columns of `batches` to output, in output order; all when `None`.
    projection: Option<Vec<usize>>,
    /// The most rows to emit.
    fetch: Option<usize>,
    properties: Arc<PlanProperties>,
}

impl ReversedStagingMemoryExec {
    /// `schema` is that of every batch in `batches`.
    fn try_new(
        batches: Vec<RecordBatch>,
        schema: &SchemaRef,
        predicate: Option<Arc<dyn datafusion::physical_plan::PhysicalExpr>>,
        projection: Option<Vec<usize>>,
        fetch: Option<usize>,
    ) -> DataFusionResult<Self> {
        // As a `MemTable` checks the batches it is given.
        if batches
            .iter()
            .any(|batch| !schema.contains(batch.schema_ref()))
        {
            return Err(DataFusionError::Plan(
                "Mismatch between schema and batches".to_string(),
            ));
        }
        let output_schema = match &projection {
            Some(projection) => Arc::new(schema.project(projection)?),
            None => Arc::clone(schema),
        };
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(output_schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            batches: batches.into(),
            predicate,
            projection,
            fetch,
            properties,
        })
    }

    fn compute_statistics(&self, partition: Option<usize>) -> DataFusionResult<Arc<Statistics>> {
        if let Some(idx) = partition
            && idx != 0
        {
            return Err(DataFusionError::Internal(format!(
                "Invalid partition index: {idx}, the partition count is 1"
            )));
        }
        let staged = self
            .batches
            .iter()
            .fold(0usize, |rows, batch| rows.saturating_add(batch.num_rows()));
        let rows = self.fetch.map_or(staged, |fetch| fetch.min(staged));
        Ok(Arc::new(Statistics {
            // Every staged row is emitted up to `fetch`, unless a filter
            // drops some.
            num_rows: if self.predicate.is_none() {
                Precision::Exact(rows)
            } else {
                Precision::Inexact(rows)
            },
            total_byte_size: Precision::Absent,
            column_statistics: Statistics::new_unknown(&self.schema()).column_statistics,
        }))
    }
}

// The batches are the staging cache: name how many, not what they hold.
impl std::fmt::Debug for ReversedStagingMemoryExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReversedStagingMemoryExec")
            .field("batches", &self.batches.len())
            .field("predicate", &self.predicate)
            .field("projection", &self.projection)
            .field("fetch", &self.fetch)
            .field("schema", &self.schema())
            .finish()
    }
}

impl DisplayAs for ReversedStagingMemoryExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ReversedStagingMemoryExec: batches={}",
            self.batches.len()
        )?;
        if let Some(fetch) = self.fetch {
            write!(f, ", fetch={fetch}")?;
        }
        if let Some(predicate) = &self.predicate {
            write!(f, ", predicate={predicate}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for ReversedStagingMemoryExec {
    fn name(&self) -> &str {
        "ReversedStagingMemoryExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        match &self.predicate {
            Some(predicate) => f(predicate),
            None => Ok(TreeNodeRecursion::Continue),
        }
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "ReversedStagingMemoryExec does not accept children".to_string(),
            ));
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "ReversedStagingMemoryExec invalid partition {partition}, expected 0"
            )));
        }
        Ok(Box::pin(ReversedStagingMemoryStream {
            schema: self.schema(),
            batches: Arc::clone(&self.batches),
            pending: self.batches.len(),
            predicate: self.predicate.clone(),
            projection: self.projection.clone(),
            remaining: self.fetch,
        }))
    }

    fn partition_statistics(&self, partition: Option<usize>) -> DataFusionResult<Arc<Statistics>> {
        self.compute_statistics(partition)
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &datafusion::physical_plan::statistics::StatisticsArgs,
    ) -> DataFusionResult<Arc<Statistics>> {
        self.compute_statistics(args.partition())
    }
}

/// The rows of one batch a newest-first scan emits.
enum NewestRows {
    /// `len` consecutive rows from `start`: all of them, the last one first.
    Range { start: usize, len: usize },
    /// The rows at these positions, already newest first.
    Rows(Vec<usize>),
}

/// The newest `wanted` rows of `batch` that pass `predicate`, or `None` when
/// no row does. A row the predicate is null for does not pass, as in a
/// `FilterExec`.
fn newest_matching_rows(
    predicate: &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
    batch: &RecordBatch,
    wanted: usize,
) -> DataFusionResult<Option<NewestRows>> {
    use arrow_array::Array as _;

    let rows = batch.num_rows();
    let mask = predicate.evaluate(batch)?.into_array(rows)?;
    let mask = mask
        .as_any()
        .downcast_ref::<arrow_array::BooleanArray>()
        .ok_or_else(|| {
            DataFusionError::Internal(
                "Cannot create filter_array from non-boolean predicates".to_string(),
            )
        })?;
    let matching = mask.true_count();
    if matching == 0 {
        return Ok(None);
    }
    // The usual case: staged rows are recent, and all within the query's range.
    if matching == rows {
        return Ok(Some(NewestRows::Range {
            start: rows - wanted,
            len: wanted,
        }));
    }
    let wanted = wanted.min(matching);
    let mut positions = Vec::with_capacity(wanted);
    for row in (0..rows).rev() {
        if mask.value(row) && mask.is_valid(row) {
            positions.push(row);
            if positions.len() == wanted {
                break;
            }
        }
    }
    // Consecutive rows are a slice, which is reversed without an index for
    // each of its rows.
    let (newest, oldest) = (positions[0], positions[positions.len() - 1]);
    Ok(Some(if newest - oldest + 1 == positions.len() {
        NewestRows::Range {
            start: oldest,
            len: positions.len(),
        }
    } else {
        NewestRows::Rows(positions)
    }))
}

struct ReversedStagingMemoryStream {
    schema: SchemaRef,
    batches: Arc<[RecordBatch]>,
    /// `batches[..pending]` are still to be scanned, the last of them first.
    pending: usize,
    predicate: Option<Arc<dyn datafusion::physical_plan::PhysicalExpr>>,
    projection: Option<Vec<usize>>,
    /// Rows still to emit; `None` when there is no limit.
    remaining: Option<usize>,
}

impl ReversedStagingMemoryStream {
    /// The rows of `batches[index]` to emit, newest first and at most
    /// `remaining`; `None` when it has none. Only those rows are copied.
    fn newest_rows_of(&self, index: usize) -> DataFusionResult<Option<RecordBatch>> {
        let batch = &self.batches[index];
        let rows = batch.num_rows();
        let wanted = self.remaining.map_or(rows, |remaining| remaining.min(rows));
        if wanted == 0 {
            return Ok(None);
        }
        let newest = match &self.predicate {
            None => NewestRows::Range {
                start: rows - wanted,
                len: wanted,
            },
            Some(predicate) => match newest_matching_rows(predicate, batch, wanted)? {
                Some(newest) => newest,
                None => return Ok(None),
            },
        };
        let columns: Vec<arrow_array::ArrayRef> = match &self.projection {
            Some(projection) => projection
                .iter()
                .map(|column| Arc::clone(batch.column(*column)))
                .collect(),
            None => batch.columns().to_vec(),
        };
        // A projection without columns still stands for every row.
        let output = RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows)),
        )?;
        Ok(Some(match newest {
            NewestRows::Range { start, len } => {
                crate::utils::arrow::reverse(&output.slice(start, len))
            }
            NewestRows::Rows(positions) => crate::utils::arrow::take_rows(&output, &positions)?,
        }))
    }
}

impl futures_util::Stream for ReversedStagingMemoryStream {
    type Item = DataFusionResult<RecordBatch>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        for _ in 0..REVERSED_STAGING_BATCHES_PER_POLL {
            if self.pending == 0 || self.remaining == Some(0) {
                return std::task::Poll::Ready(None);
            }
            self.pending -= 1;
            match self.newest_rows_of(self.pending) {
                Ok(Some(batch)) => {
                    if let Some(remaining) = self.remaining.as_mut() {
                        *remaining = remaining.saturating_sub(batch.num_rows());
                    }
                    return std::task::Poll::Ready(Some(Ok(batch)));
                }
                Ok(None) => {}
                Err(error) => {
                    // Nothing follows an error.
                    self.pending = 0;
                    return std::task::Poll::Ready(Some(Err(error)));
                }
            }
        }
        // A long run of batches without a matching row: let other tasks run.
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    }
}

impl datafusion::execution::RecordBatchStream for ReversedStagingMemoryStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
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

        // Manifests (and staging/listing prefixes) are bucketed by the stream's
        // time partition column, or `p_timestamp` when none is configured. A
        // bound on any other column, including `p_timestamp` on a stream with a
        // custom time partition, says nothing about which manifests hold
        // matching rows and must not be used to prune them.
        let partition_column = time_partition.as_deref().unwrap_or(DEFAULT_TIMESTAMP_KEY);
        let Expr::Column(column) = binexpr.left.as_ref() else {
            return None;
        };
        if column.name != partition_column {
            return None;
        }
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
        Some(value)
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

/// Start of the 5-minute staging window (floored to the minute).
fn staging_window_cutoff() -> NaiveDateTime {
    (Utc::now() - TimeDelta::minutes(5))
        .with_second(0)
        .and_then(|x| x.with_nanosecond(0))
        .expect("zeroed value is valid")
        .naive_utc()
}

/// We should consider data in staging for queries concerning a time period,
/// ending within 5 minutes from now. e.g. If current time is 5
pub fn is_within_staging_window(time_filters: &[PartialTimeFilter]) -> bool {
    let five_minutes_back = staging_window_cutoff();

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

fn timestamp_to_nanos_i128(value: i64, unit: arrow_schema::TimeUnit) -> i128 {
    let value = i128::from(value);
    match unit {
        arrow_schema::TimeUnit::Second => value * 1_000_000_000,
        arrow_schema::TimeUnit::Millisecond => value * 1_000_000,
        arrow_schema::TimeUnit::Microsecond => value * 1_000,
        arrow_schema::TimeUnit::Nanosecond => value,
    }
}

/// Extracts `(column_name, operator, bound_nanos)` for any simple valid bound
/// (`Gt`, `GtEq`, `Lt`, `LtEq`, `Eq`) comparing a column on the left against a
/// valid non-null timestamp literal on the right.
fn extract_exact_timestamp_bound(filter: &Expr) -> Option<(&str, Operator, i128)> {
    let Expr::BinaryExpr(binexpr) = filter else {
        return None;
    };
    if !matches!(
        binexpr.op,
        Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq | Operator::Eq
    ) {
        return None;
    }
    let Expr::Column(column) = binexpr.left.as_ref() else {
        return None;
    };
    let Expr::Literal(value, None) = binexpr.right.as_ref() else {
        return None;
    };
    let bound_nanos = match value {
        // Out-of-range literals (reachable from SQL, e.g.
        // `to_timestamp_millis(9223372036854775807)`) yield no bound.
        ScalarValue::TimestampSecond(Some(value), _) => {
            DateTime::from_timestamp(*value, 0)?;
            timestamp_to_nanos_i128(*value, arrow_schema::TimeUnit::Second)
        }
        ScalarValue::TimestampMillisecond(Some(value), _) => {
            DateTime::from_timestamp_millis(*value)?;
            timestamp_to_nanos_i128(*value, arrow_schema::TimeUnit::Millisecond)
        }
        ScalarValue::TimestampMicrosecond(Some(value), _) => {
            DateTime::from_timestamp_micros(*value)?;
            timestamp_to_nanos_i128(*value, arrow_schema::TimeUnit::Microsecond)
        }
        ScalarValue::TimestampNanosecond(Some(value), _) => {
            timestamp_to_nanos_i128(*value, arrow_schema::TimeUnit::Nanosecond)
        }
        _ => return None,
    };
    Some((column.name.as_str(), binexpr.op, bound_nanos))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ExactTimeBound {
    op: Operator,
    bound_nanos: i128,
}

/// Classification of query filters against the stream's time partition column.
///
/// Tracks the exact time predicates reported to DataFusion via
/// [`filter_pushdown`], whether any inexact filters remain, and proves whether
/// individual manifest files satisfy all exact time bounds without nulls.
#[derive(Debug, Clone)]
struct ExactTimeFilterPlan {
    partition_column: String,
    exact_exprs: Vec<Expr>,
    exact_bounds: Vec<ExactTimeBound>,
    all_filters_exact: bool,
}

impl ExactTimeFilterPlan {
    fn new(filters: &[Expr], time_partition: &Option<String>) -> Self {
        let partition_column = time_partition
            .as_deref()
            .unwrap_or(DEFAULT_TIMESTAMP_KEY)
            .to_owned();
        let mut exact_exprs = Vec::new();
        let mut exact_bounds = Vec::new();
        for filter in filters {
            if let Some((column, op, bound_nanos)) = extract_exact_timestamp_bound(filter)
                && column == partition_column
            {
                exact_exprs.push(filter.clone());
                exact_bounds.push(ExactTimeBound { op, bound_nanos });
            }
        }
        let all_filters_exact = exact_exprs.len() == filters.len();
        Self {
            partition_column,
            exact_exprs,
            exact_bounds,
            all_filters_exact,
        }
    }

    fn file_is_interior(&self, file: &File, schema: &SchemaRef) -> bool {
        if self.exact_bounds.is_empty() {
            return true;
        }
        file_satisfies_exact_time_bounds(file, schema, &self.partition_column, &self.exact_bounds)
    }

    fn split_files<T: ScanFile>(&self, files: Vec<T>, schema: &SchemaRef) -> (Vec<T>, Vec<T>) {
        if self.exact_bounds.is_empty() {
            return (files, Vec::new());
        }
        let mut interior = Vec::with_capacity(files.len());
        let mut boundary = Vec::new();
        for file in files {
            if self.file_is_interior(file.file(), schema) {
                interior.push(file);
            } else {
                boundary.push(file);
            }
        }
        (interior, boundary)
    }
}

/// Returns `true` only when `file`'s certified manifest statistics for
/// `time_column` prove that every row in the file is non-null and satisfies
/// every bound in `exact_bounds`. Missing provenance (legacy manifests),
/// incomplete row groups, non-exact bounds (e.g. `INT96`), missing/mismatched
/// timestamp units, nullable-with-unknown-null-count, non-timestamp, or
/// inverted statistics all fail closed (`false`).
fn file_satisfies_exact_time_bounds(
    file: &File,
    schema: &SchemaRef,
    time_column: &str,
    exact_bounds: &[ExactTimeBound],
) -> bool {
    let Ok(field) = schema.field_with_name(time_column) else {
        return false;
    };
    let arrow_schema::DataType::Timestamp(field_unit, _) = field.data_type() else {
        return false;
    };
    let Some(col) = file.columns.iter().find(|col| col.name == time_column) else {
        return false;
    };
    let provably_no_nulls = match col.null_count {
        Some(0) => true,
        Some(_) => false,
        None => !field.is_nullable(),
    };
    if !provably_no_nulls {
        return false;
    }
    let Some((min_val, max_val)) = col.certified_timestamp_bounds(*field_unit) else {
        return false;
    };
    let file_min = timestamp_to_nanos_i128(min_val, *field_unit);
    let file_max = timestamp_to_nanos_i128(max_val, *field_unit);
    exact_bounds.iter().all(|bound| match bound.op {
        Operator::Gt => file_min > bound.bound_nanos,
        Operator::GtEq => file_min >= bound.bound_nanos,
        Operator::Lt => file_max < bound.bound_nanos,
        Operator::LtEq => file_max <= bound.bound_nanos,
        Operator::Eq => file_min == bound.bound_nanos && file_max == bound.bound_nanos,
        _ => false,
    })
}

/// How `StandardTableProvider` can handle `filter`.
///
/// Any simple valid timestamp bound (`Gt`, `GtEq`, `Lt`, `LtEq`, `Eq`) on the
/// stream's time partition column is reported `Exact`: DataFusion drops the
/// `FilterExec` above the scan, while `StandardTableProvider` enforces all
/// exact bounds on every staging branch, legacy listing table, and boundary
/// Parquet file, and omits them only on interior Parquet files whose non-null
/// manifest statistics prove 100% of rows satisfy every exact bound. A bound on
/// any other column (including `p_timestamp` on a stream with a custom time
/// partition) stays `Inexact`.
fn filter_pushdown(filter: &Expr, time_partition: &Option<String>) -> TableProviderFilterPushDown {
    let partition_column = time_partition.as_deref().unwrap_or(DEFAULT_TIMESTAMP_KEY);
    if extract_exact_timestamp_bound(filter)
        .is_some_and(|(column, _, _)| column == partition_column)
    {
        TableProviderFilterPushDown::Exact
    } else {
        // File level mechanisms such as Parquet row group pruning may still apply.
        TableProviderFilterPushDown::Inexact
    }
}

pub fn expr_in_boundary(filter: &Expr) -> bool {
    extract_exact_timestamp_bound(filter).is_some()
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
        // Out-of-range literals (reachable from SQL, e.g.
        // `to_timestamp_millis(9223372036854775807)`) yield no bound.
        ScalarValue::TimestampSecond(Some(value), _) => {
            DateTime::from_timestamp(*value, 0).map(|time| (binexpr.op, time.naive_utc()))
        }
        ScalarValue::TimestampMillisecond(Some(value), _) => {
            DateTime::from_timestamp_millis(*value).map(|time| (binexpr.op, time.naive_utc()))
        }
        ScalarValue::TimestampMicrosecond(Some(value), _) => {
            DateTime::from_timestamp_micros(*value).map(|time| (binexpr.op, time.naive_utc()))
        }
        ScalarValue::TimestampNanosecond(Some(value), _) => Some((
            binexpr.op,
            DateTime::from_timestamp_nanos(*value).naive_utc(),
        )),
        ScalarValue::Utf8(Some(str_value))
        | ScalarValue::LargeUtf8(Some(str_value))
        | ScalarValue::Utf8View(Some(str_value))
            if is_time_partition =>
        {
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

        if col
            .stats_provenance
            .is_some_and(|prov| !prov.complete_row_groups)
        {
            return false;
        }

        let Some((op, value)) = extract_op_scalar(partial_filter) else {
            return false;
        };

        // Timestamp pruning requires verified provenance (`complete_row_groups`,
        // `exact_min_max`, and lossless `timestamp_unit` conversion) so legacy
        // manifests, `INT96` columns, or different-unit timestamps are never
        // falsely pruned against a mismatched unit.
        if let Some((unit, ts_val)) = extract_timestamp_scalar(value) {
            let Some((min, max)) = col.certified_timestamp_bounds(unit) else {
                return false;
            };
            return !satisfy_constraints(
                CastRes::Int(ts_val),
                op,
                &TypedStatistics::Int(crate::catalog::column::Int64Type { min, max }),
            )
            .unwrap_or(true);
        }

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

fn extract_timestamp_scalar(scalar: &ScalarValue) -> Option<(arrow_schema::TimeUnit, i64)> {
    match scalar {
        ScalarValue::TimestampSecond(Some(v), _) => Some((arrow_schema::TimeUnit::Second, *v)),
        ScalarValue::TimestampMillisecond(Some(v), _) => {
            Some((arrow_schema::TimeUnit::Millisecond, *v))
        }
        ScalarValue::TimestampMicrosecond(Some(v), _) => {
            Some((arrow_schema::TimeUnit::Microsecond, *v))
        }
        ScalarValue::TimestampNanosecond(Some(v), _) => {
            Some((arrow_schema::TimeUnit::Nanosecond, *v))
        }
        _ => None,
    }
}

enum CastRes<'a> {
    Bool(bool),
    Float(f64),
    Int(i64),
    String(&'a str),
}

fn cast_or_none(scalar: &ScalarValue) -> Option<CastRes<'_>> {
    match scalar {
        ScalarValue::Null => None,
        ScalarValue::Boolean(val) => val.map(CastRes::Bool),
        // Non-NaN floats are eligible ONLY for exact equality pruning in
        // `satisfy_constraints`; range predicates stay unpruned because Parquet
        // omits NaN from min/max while DataFusion orders `-NaN < -inf` and
        // `+NaN > +inf`.
        ScalarValue::Float32(val) => val.map(|v| CastRes::Float(v as f64)),
        ScalarValue::Float64(val) => val.map(CastRes::Float),
        ScalarValue::Int8(val) => val.map(|val| CastRes::Int(val as i64)),
        ScalarValue::Int16(val) => val.map(|val| CastRes::Int(val as i64)),
        ScalarValue::Int32(val) => val.map(|val| CastRes::Int(val as i64)),
        ScalarValue::Int64(val) => val.map(CastRes::Int),
        ScalarValue::UInt8(val) => val.map(|val| CastRes::Int(val as i64)),
        ScalarValue::UInt16(val) => val.map(|val| CastRes::Int(val as i64)),
        ScalarValue::UInt32(val) => val.map(|val| CastRes::Int(val as i64)),
        ScalarValue::UInt64(val) => val
            .and_then(|val| i64::try_from(val).ok())
            .map(CastRes::Int),
        ScalarValue::Utf8(val) | ScalarValue::LargeUtf8(val) | ScalarValue::Utf8View(val) => {
            val.as_deref().map(CastRes::String)
        }
        ScalarValue::Date32(val) => val.map(|val| CastRes::Int(val as i64)),
        _ => None,
    }
}

fn satisfy_constraints(value: CastRes, op: Operator, stats: &TypedStatistics) -> Option<bool> {
    fn matches<T: std::cmp::PartialOrd>(value: T, min: T, max: T, op: Operator) -> Option<bool> {
        if min > max {
            return None;
        }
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
        (CastRes::Float(val), TypedStatistics::Float(stats)) => {
            if val.is_nan() || stats.min.is_nan() || stats.max.is_nan() || stats.min > stats.max {
                return None;
            }
            // Only equality pruning is sound against Parquet float min/max:
            // neither +NaN nor -NaN equals any non-NaN literal (and -0.0 == +0.0),
            // whereas DataFusion evaluates `+NaN > +inf` and `-NaN < -inf` as true.
            match op {
                Operator::Eq | Operator::IsNotDistinctFrom => {
                    Some(val >= stats.min && val <= stats.max)
                }
                _ => None,
            }
        }
        (CastRes::Int(val), TypedStatistics::Int(stats)) => matches(val, stats.min, stats.max, op),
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
        physical_plan::{ExecutionPlan, displayable},
        prelude::Expr,
        scalar::ScalarValue,
    };

    use crate::catalog::{
        Snapshot as _,
        column::{Column, Int64Type, TypedStatistics},
        manifest::{File, SortOrder},
        snapshot::{ManifestItem, Snapshot},
    };
    use crate::event::DEFAULT_TIMESTAMP_KEY;

    use super::{
        HotTierStreamKey, PartialTimeFilter, StandardTableProvider, balanced_file_groups,
        build_parquet_scan_components, build_parquet_scan_components_with_full_filters,
        exact_source_filters, extract_primary_filter, extract_timestamp_bound,
        guarded_hot_tier_table_source, hot_tier_stream_key, is_overlapping_query,
        projected_reversed_mem_table, scan_enforcing_exact_filters, standard_table_provider,
    };

    #[tokio::test]
    async fn staging_reverses_projected_and_filter_columns_in_contiguous_partitions() {
        use arrow_array::{Int64Array, RecordBatch, StringArray, TimestampMillisecondArray};
        use datafusion::{physical_plan::collect_partitioned, prelude::col};

        let schema = Arc::new(Schema::new(vec![
            Field::new("payload", DataType::Utf8, false),
            Field::new("label", DataType::Utf8, false),
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("id", DataType::Int64, false),
        ]));
        let large_value = "a".repeat(64 * 1024);
        let payload = Arc::new(StringArray::from(vec![large_value.as_str(); 3]));
        let records = (0..3)
            .map(|offset| {
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        payload.clone(),
                        Arc::new(StringArray::from(vec!["first", "second", "third"])),
                        Arc::new(TimestampMillisecondArray::from(vec![60_000, 0, 60_000])),
                        Arc::new(Int64Array::from(vec![
                            offset * 3,
                            offset * 3 + 1,
                            offset * 3 + 2,
                        ])),
                    ],
                )
                .unwrap()
            })
            .collect();
        let projection = vec![3, 1];
        let filters = [col(DEFAULT_TIMESTAMP_KEY).gt_eq(Expr::Literal(
            ScalarValue::TimestampMillisecond(Some(60_000), None),
            None,
        ))];
        let (table, mapped_projection) =
            projected_reversed_mem_table(records, schema.clone(), Some(&projection), &filters, 2)
                .unwrap();

        assert_eq!(
            table.schema().as_ref(),
            &schema.project(&[1, 2, 3]).unwrap()
        );
        assert_eq!(Arc::strong_count(&payload), 1);
        assert_eq!(mapped_projection, Some(vec![2, 0]));
        assert_eq!(table.batches.len(), 2);

        let context = SessionContext::new();
        let plan = scan_enforcing_exact_filters(
            &table,
            &context.state(),
            mapped_projection.as_ref(),
            &filters,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            plan.schema().as_ref(),
            &schema.project(&projection).unwrap()
        );
        let partitions = collect_partitioned(plan, context.task_ctx()).await.unwrap();
        let ids: Vec<Vec<_>> = partitions
            .iter()
            .map(|batches| {
                batches
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .values()
                            .iter()
                            .copied()
                    })
                    .collect()
            })
            .collect();
        assert_eq!(ids, vec![vec![8, 6, 5, 3], vec![2, 0]]);
    }

    #[tokio::test]
    async fn staging_empty_projection_keeps_row_count() {
        use arrow_array::{ArrayRef, Int64Array, RecordBatch};

        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
        )])
        .unwrap();
        let schema = batch.schema();
        let (table, projection) =
            projected_reversed_mem_table(vec![batch], schema, Some(&vec![]), &[], 2).unwrap();
        assert_eq!(projection, Some(vec![]));
        let partition = table.batches[0].read().await;
        assert_eq!(partition[0].num_columns(), 0);
        assert_eq!(partition[0].num_rows(), 3);
    }

    #[test]
    fn prefilter_cache_is_request_scoped_and_bypasses_staging() {
        use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder};
        use datafusion::prelude::{col, lit};
        let source = provider_as_source(Arc::new(StandardTableProvider {
            storage_schema: Arc::new(Schema::empty()),
            schema: Arc::new(Schema::new(vec![Field::new(
                "p_timestamp",
                DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                false,
            )])),
            stream: "logs".to_owned(),
            tenant_id: Some("tenant".to_owned()),
            time_partition: None,
            hot_tier_guarded: true,
            planning_cache: None,
        }));
        let original = LogicalPlanBuilder::scan("logs", source.clone(), None)
            .unwrap()
            .build()
            .unwrap();
        let first = super::with_planning_cache(original.clone()).unwrap();
        let second = super::with_planning_cache(original).unwrap();
        let provider = |plan: LogicalPlan| {
            let LogicalPlan::TableScan(scan) = plan else {
                panic!("expected scan")
            };
            standard_table_provider(&scan.source).unwrap().clone()
        };
        let a = provider(first.clone());
        let clone = provider(first);
        let b = provider(second);
        assert!(
            standard_table_provider(&source)
                .unwrap()
                .planning_cache
                .is_none()
        );
        assert!(Arc::ptr_eq(
            a.planning_cache.as_ref().unwrap(),
            clone.planning_cache.as_ref().unwrap()
        ));
        assert!(!Arc::ptr_eq(
            a.planning_cache.as_ref().unwrap(),
            b.planning_cache.as_ref().unwrap()
        ));
        assert_eq!(a.tenant_id.as_deref(), Some("tenant"));
        assert!(a.hot_tier_guarded);
        let bounds = |end| {
            vec![
                col("p_timestamp").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(0), None))),
                col("p_timestamp").lt_eq(lit(ScalarValue::TimestampMillisecond(Some(end), None))),
            ]
        };
        assert!(a.cache_for_filters(&bounds(60_000)).is_some());
        assert!(
            a.cache_for_filters(&bounds(Utc::now().timestamp_millis()))
                .is_none()
        );
    }

    #[test]
    fn live_window_scans_share_only_strictly_closed_manifests() {
        use crate::metastore::metadata_cache::METADATA_CACHE;
        use chrono::TimeDelta;

        let cutoff = super::staging_window_cutoff();
        let item = |upper: DateTime<Utc>| ManifestItem {
            manifest_path: String::new(),
            time_lower_bound: upper - TimeDelta::hours(1),
            time_upper_bound: upper,
            events_ingested: 0,
            ingestion_size: 0,
            storage_size: 0,
        };
        let closed = item((cutoff - TimeDelta::seconds(1)).and_utc());
        let exact_boundary = item(cutoff.and_utc());
        let open = item((cutoff + TimeDelta::minutes(1)).and_utc());

        if !METADATA_CACHE.enabled() {
            assert!(!super::shares_manifest(
                super::SharedManifestPolicy::All,
                &closed
            ));
            assert!(!super::shares_manifest(
                super::SharedManifestPolicy::ClosedBefore(cutoff),
                &closed
            ));
            return;
        }
        assert!(!super::shares_manifest(
            super::SharedManifestPolicy::Bypass,
            &closed
        ));
        assert!(super::shares_manifest(
            super::SharedManifestPolicy::All,
            &closed
        ));
        assert!(super::shares_manifest(
            super::SharedManifestPolicy::All,
            &open
        ));
        assert!(super::shares_manifest(
            super::SharedManifestPolicy::ClosedBefore(cutoff),
            &closed
        ));
        assert!(!super::shares_manifest(
            super::SharedManifestPolicy::ClosedBefore(cutoff),
            &exact_boundary
        ));
        assert!(!super::shares_manifest(
            super::SharedManifestPolicy::ClosedBefore(cutoff),
            &open
        ));
    }

    #[test]
    fn guarded_hot_tier_source_preserves_provider_identity() {
        let source = provider_as_source(Arc::new(StandardTableProvider {
            storage_schema: Arc::new(Schema::empty()),
            schema: Arc::new(Schema::empty()),
            stream: "logs".to_owned(),
            tenant_id: Some("other-tenant".to_owned()),
            time_partition: Some("event_time".to_owned()),
            hot_tier_guarded: false,
            planning_cache: None,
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
        assert_eq!(
            guarded_provider.time_partition.as_deref(),
            Some("event_time")
        );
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
        use crate::catalog::column::{ManifestTimeUnit, StatsProvenance};
        File {
            file_path: path.to_owned(),
            file_size: size,
            columns: vec![Column {
                name: "p_timestamp".to_owned(),
                stats: Some(TypedStatistics::Int(Int64Type { min, max })),
                null_count: Some(0),
                uncompressed_size: 0,
                compressed_size: 0,
                stats_provenance: Some(StatsProvenance {
                    complete_row_groups: true,
                    exact_min_max: true,
                    timestamp_unit: Some(ManifestTimeUnit::Millisecond),
                }),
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
            projection: Option<&Vec<usize>>,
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
                builder = builder.with_projection_indices(Some(projection.clone()))?;
            }
            Ok(DataSourceExec::from_data_source(builder.build()))
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
            Ok(filters
                .iter()
                .map(|filter| super::filter_pushdown(filter, &None))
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
    fn explicit_parquet_schema_preserves_nested_fields_and_metadata() {
        let meta = std::collections::HashMap::from([("key".into(), "value".into())]);
        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("label", DataType::Utf8, true).with_metadata(meta.clone()),
                Field::new("items", DataType::new_list(DataType::Utf8, true), false),
            ],
            meta,
        ));
        let ctx = SessionContext::new();
        for views in [false, true] {
            let declared = super::parquet_query_schema(&schema, views);
            assert_eq!(declared.metadata(), schema.metadata());
            assert_eq!(declared.field(0).metadata(), schema.field(0).metadata());
            assert!(Arc::ptr_eq(&declared.fields()[1], &schema.fields()[1]));
            let (_, source) =
                build_parquet_scan_components(declared.clone(), &[], &ctx.state()).unwrap();
            assert_eq!(source.table_schema().file_schema(), &declared);
            assert_eq!(
                declared.field(0).data_type(),
                if views {
                    &DataType::Utf8View
                } else {
                    &DataType::Utf8
                }
            );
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

    #[test]
    fn partition_column_timestamp_bounds_are_exact() {
        let minute = ScalarValue::TimestampMillisecond(Some(1_672_531_200_000), None);
        let mid_minute = ScalarValue::TimestampMillisecond(Some(1_672_531_230_000), None);
        let null_ts = ScalarValue::TimestampMillisecond(None, None);
        let utf8_ts = ScalarValue::Utf8(Some("2023-01-01T00:00:00".to_owned()));
        let bound = |column: &str, op: Operator, value: &ScalarValue| {
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(Expr::Column(column.into())),
                op,
                Box::new(Expr::Literal(value.clone(), None)),
            ))
        };
        let event_time = Some("event_time".to_owned());

        let cases = [
            (bound("p_timestamp", Operator::GtEq, &minute), &None, true),
            (
                bound("p_timestamp", Operator::GtEq, &mid_minute),
                &None,
                true,
            ),
            (bound("p_timestamp", Operator::Gt, &mid_minute), &None, true),
            (bound("p_timestamp", Operator::Lt, &mid_minute), &None, true),
            (
                bound("p_timestamp", Operator::LtEq, &mid_minute),
                &None,
                true,
            ),
            (bound("p_timestamp", Operator::Eq, &mid_minute), &None, true),
            (
                bound("p_timestamp", Operator::NotEq, &mid_minute),
                &None,
                false,
            ),
            (bound("p_timestamp", Operator::Eq, &null_ts), &None, false),
            (bound("created_at", Operator::GtEq, &minute), &None, false),
            (
                bound("event_time", Operator::GtEq, &minute),
                &event_time,
                true,
            ),
            (
                bound("event_time", Operator::Lt, &mid_minute),
                &event_time,
                true,
            ),
            (
                bound("event_time", Operator::GtEq, &utf8_ts),
                &event_time,
                false,
            ),
            // Ingestion time on a stream partitioned by event time must stay Inexact.
            (
                bound("p_timestamp", Operator::GtEq, &minute),
                &event_time,
                false,
            ),
            (
                bound("p_timestamp", Operator::GtEq, &mid_minute),
                &event_time,
                false,
            ),
            (
                Expr::Literal(minute.clone(), None).lt(Expr::Column("p_timestamp".into())),
                &None,
                false,
            ),
        ];
        for (filter, time_partition, exact) in cases {
            assert_eq!(
                matches!(
                    super::filter_pushdown(&filter, time_partition),
                    TableProviderFilterPushDown::Exact
                ),
                exact,
                "{filter} with time partition {time_partition:?}"
            );
        }
    }

    #[tokio::test]
    async fn limit_is_pushed_into_scan_only_for_exact_partition_bounds() {
        // `collect_from_snapshot` truncates the file list by row counts when a
        // limit reaches the scan, so it must not see one when a filter only
        // partially matches the surviving files.
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "p_timestamp",
                DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                "created_at",
                DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                false,
            ),
        ]));
        let context = SessionContext::new();
        context
            .register_table("logs", Arc::new(TestParquetProvider { schema }))
            .unwrap();

        for (column, limit_pushed) in [("p_timestamp", true), ("created_at", false)] {
            let plan = context
                .sql(&format!(
                    "SELECT * FROM logs WHERE {column} >= '2023-01-01T00:00:00' LIMIT 5"
                ))
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let plan = displayable(plan.as_ref()).indent(true).to_string();
            let source_line = plan
                .lines()
                .find(|line| line.contains("DataSourceExec"))
                .expect("parquet source line");

            assert_eq!(source_line.contains("limit=5"), limit_pushed, "{plan}");
            assert_eq!(
                plan.lines()
                    .any(|line| line.contains("FilterExec") && line.contains(column)),
                !limit_pushed,
                "{plan}"
            );
        }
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
    fn scan_order_is_never_advertised_from_footer_sort_order() {
        // Footer-derived `sort_order_id` plus non-overlapping statistics: a single file can still
        // be unsorted inside, so neither one file nor a statistics-chained group is advertised.
        let schema = Arc::new(Schema::new(vec![Field::new(
            "p_timestamp",
            DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
            true,
        )]));
        for files in [
            vec![time_sorted_file("only.parquet", 10, 100, 199)],
            vec![
                time_sorted_file("new.parquet", 10, 200, 299),
                time_sorted_file("old.parquet", 10, 100, 199),
            ],
        ] {
            for target_partitions in [1, 4] {
                let (_, _, ordered) = super::partitioned_files(
                    &schema,
                    &None,
                    files.clone(),
                    target_partitions,
                    false,
                    "p_timestamp",
                );
                assert!(!ordered);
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
    fn out_of_range_millisecond_literal_yields_no_bound() {
        let binexpr = BinaryExpr {
            left: Box::new(Expr::Column("p_timestamp".into())),
            op: Operator::GtEq,
            right: Box::new(Expr::Literal(
                ScalarValue::TimestampMillisecond(Some(i64::MAX), None),
                None,
            )),
        };

        assert_eq!(extract_timestamp_bound(&binexpr, &None), None);
        assert!(!super::expr_in_boundary(&Expr::BinaryExpr(binexpr)));
    }

    #[tokio::test]
    async fn out_of_range_millisecond_literal_in_sql_does_not_panic() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "p_timestamp",
            DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
            false,
        )]));
        let context = SessionContext::new();
        context
            .register_table("logs", Arc::new(TestParquetProvider { schema }))
            .unwrap();

        context
            .sql("SELECT * FROM logs WHERE p_timestamp >= to_timestamp_millis(9223372036854775807)")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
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
        let time_partition = Some("timestamp_column".to_owned());
        let expected = Some((Operator::Lt, timestamp.parse::<NaiveDateTime>().unwrap()));
        for string in [
            ScalarValue::Utf8,
            ScalarValue::LargeUtf8,
            ScalarValue::Utf8View,
        ] {
            let binexpr = BinaryExpr {
                left: Box::new(Expr::Column("timestamp_column".into())),
                op: Operator::Lt,
                right: Box::new(Expr::Literal(string(Some(timestamp.to_owned())), None)),
            };
            assert_eq!(extract_timestamp_bound(&binexpr, &time_partition), expected);
        }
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

    fn ts_millis(time: DateTime<Utc>) -> Expr {
        Expr::Literal(
            ScalarValue::TimestampMillisecond(Some(time.timestamp_millis()), None),
            None,
        )
    }

    fn column(name: &str) -> Expr {
        Expr::Column(name.into())
    }

    fn pruned_manifest_paths(filters: &[Expr], time_partition: &Option<String>) -> Vec<String> {
        let time_filters = extract_primary_filter(filters, time_partition);
        manifest_snapshot()
            .manifests(&time_filters)
            .into_iter()
            .map(|item| item.manifest_path)
            .collect()
    }

    fn manifest_snapshot() -> Snapshot {
        Snapshot {
            manifest_list: manifest_items(),
            ..Snapshot::default()
        }
    }

    #[test]
    fn non_timestamp_column_filter_does_not_prune_manifests() {
        // `created_at` is unrelated to how manifests are bucketed: rows with a
        // late `created_at` can live in any day's manifest.
        let filters = [
            column("created_at").gt_eq(ts_millis(datetime_min(2023, 12, 17))),
            column("created_at").lt(ts_millis(datetime_max(2023, 12, 17))),
        ];

        assert!(extract_primary_filter(&filters, &None).is_empty());
        assert_eq!(pruned_manifest_paths(&filters, &None), ["1", "2", "3"]);
    }

    #[test]
    fn non_timestamp_string_literal_filter_does_not_prune_manifests() {
        let filters = [column("created_at").gt(Expr::Literal(
            ScalarValue::Utf8(Some("2023-12-17T00:00:00".to_owned())),
            None,
        ))];

        assert!(extract_primary_filter(&filters, &None).is_empty());
        assert_eq!(pruned_manifest_paths(&filters, &None), ["1", "2", "3"]);
    }

    #[test]
    fn p_timestamp_filter_prunes_manifests() {
        let filters = [
            column(DEFAULT_TIMESTAMP_KEY).gt_eq(ts_millis(datetime_min(2023, 12, 16))),
            column(DEFAULT_TIMESTAMP_KEY).lt(ts_millis(datetime_max(2023, 12, 16))),
        ];

        assert_eq!(extract_primary_filter(&filters, &None).len(), 2);
        assert_eq!(pruned_manifest_paths(&filters, &None), ["2"]);
    }

    #[test]
    fn qualified_p_timestamp_filter_prunes_manifests() {
        // The query handler injects table-qualified time filters.
        let filters = [Expr::Column(datafusion::common::Column::new(
            Some("app_logs"),
            DEFAULT_TIMESTAMP_KEY,
        ))
        .gt_eq(ts_millis(datetime_min(2023, 12, 17)))];

        assert_eq!(pruned_manifest_paths(&filters, &None), ["3"]);
    }

    #[test]
    fn literal_on_left_or_non_comparison_does_not_prune_manifests() {
        let filters = [
            ts_millis(datetime_min(2023, 12, 17)).lt(column(DEFAULT_TIMESTAMP_KEY)),
            column(DEFAULT_TIMESTAMP_KEY).not_eq(ts_millis(datetime_min(2023, 12, 17))),
        ];

        assert!(extract_primary_filter(&filters, &None).is_empty());
    }

    #[test]
    fn custom_time_partition_filter_prunes_manifests() {
        // Manifests of time-partitioned streams are bucketed by the partition
        // column, so bounds on it (timestamp or parseable string) prune.
        let time_partition = Some("event_time".to_owned());
        let filters = [
            column("event_time").gt_eq(ts_millis(datetime_min(2023, 12, 16))),
            column("event_time").lt(Expr::Literal(
                ScalarValue::Utf8(Some("2023-12-16T12:00:00".to_owned())),
                None,
            )),
        ];

        assert_eq!(extract_primary_filter(&filters, &time_partition).len(), 2);
        assert_eq!(pruned_manifest_paths(&filters, &time_partition), ["2"]);
    }

    #[test]
    fn p_timestamp_filter_does_not_prune_custom_time_partition_manifests() {
        // On a time-partitioned stream `p_timestamp` is ingestion time, while
        // manifests are bucketed by event time: back-filled events ingested on
        // the 17th sit in the 15th's manifest and must not be pruned away.
        let time_partition = Some("event_time".to_owned());
        let filters = [column(DEFAULT_TIMESTAMP_KEY).gt_eq(ts_millis(datetime_min(2023, 12, 17)))];

        assert!(extract_primary_filter(&filters, &time_partition).is_empty());
        assert_eq!(
            pruned_manifest_paths(&filters, &time_partition),
            ["1", "2", "3"]
        );
    }

    #[test]
    fn unrelated_column_does_not_prune_custom_time_partition_manifests() {
        let time_partition = Some("event_time".to_owned());
        let filters = [column("created_at").gt_eq(ts_millis(datetime_min(2023, 12, 17)))];

        assert!(extract_primary_filter(&filters, &time_partition).is_empty());
    }
}

#[cfg(test)]
mod ordering_tests;

#[cfg(test)]
mod exact_filter_tests;

#[cfg(test)]
mod snapshot_capture_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn publication_between_capture_and_read_cannot_hide_a_file() {
        for predicted in [true, false] {
            let published = AtomicUsize::new(0);
            let reads = AtomicUsize::new(0);
            let (snapshot, staging) = capture_before_snapshot(
                predicted,
                || {
                    // Capture a lease, then simulate publication and unlink.
                    let lease = "just-uploaded.parquet";
                    published.store(1, Ordering::SeqCst);
                    Ok(lease)
                },
                |_| async {
                    reads.fetch_add(1, Ordering::SeqCst);
                    Ok(published.load(Ordering::SeqCst))
                },
                |_| true,
            )
            .await
            .unwrap();
            assert_eq!(snapshot, 1);
            assert_eq!(staging, Some("just-uploaded.parquet"));
            assert_eq!(reads.load(Ordering::SeqCst), if predicted { 1 } else { 2 });
        }
    }

    #[tokio::test]
    async fn historical_queries_do_not_capture_staging() {
        let (snapshot, staging) = capture_before_snapshot(
            false,
            || -> DataFusionResult<()> { panic!("historical scan must not lease staging") },
            |_| async { Ok(42) },
            |_| false,
        )
        .await
        .unwrap();
        assert_eq!(snapshot, 42);
        assert_eq!(staging, None);
    }
    #[tokio::test]
    async fn speculative_capture_error_only_fails_when_staging_is_needed() {
        for needed in [false, true] {
            let result = capture_before_snapshot(
                true,
                || -> DataFusionResult<()> {
                    Err(DataFusionError::Execution("capture failed".into()))
                },
                |_| async { Ok(needed) },
                |needed| *needed,
            )
            .await;
            assert_eq!(result.is_err(), needed);
        }
    }
}

#[cfg(test)]
mod staging_disk_tests {
    use std::sync::Arc;

    use arrow_array::{Int32Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use chrono::Utc;
    use datafusion::{
        execution::context::SessionContext,
        physical_plan::collect,
        prelude::{col, lit},
    };
    use temp_dir::TempDir;

    use super::staging_disk_plan;
    use crate::{
        OBJECT_STORE_DATA_GRANULARITY,
        parseable::{
            StagingCapture, StagingMemoryBudget,
            staging::writer::{MemWriter, Writer},
        },
        utils::time::TimeRange,
    };

    fn file_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]))
    }

    fn table_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("extra", DataType::Int32, true),
            Field::new("id", DataType::Int32, true),
        ]))
    }

    /// Ingests `0..rows` in batches of 7 with a disk-only budget and captures.
    fn disk_only_capture(dir: &TempDir, rows: i32) -> (Writer, StagingCapture) {
        let budget = StagingMemoryBudget::new(0);
        let mut writer = Writer {
            mem: Some(MemWriter::with_budget(Arc::clone(&budget))),
            disk: Default::default(),
        };
        let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
        for start in (0..rows).step_by(7) {
            let ids = start..(start + 7).min(rows);
            let batch = RecordBatch::try_new(
                file_schema(),
                vec![
                    Arc::new(Int32Array::from_iter_values(ids.clone())),
                    Arc::new(StringArray::from_iter_values(
                        ids.map(|id| format!("n{id}")),
                    )),
                ],
            )
            .unwrap();
            for name in [
                "a.date=2020-01-02.data.arrows",
                "b.date=2020-01-02.data.arrows",
            ] {
                writer
                    .push_disk_and_memory(name, "k", &batch, dir.path().join(name), range.clone())
                    .unwrap();
            }
        }
        assert_eq!(budget.used(), 0);
        let capture = writer.capture(&table_schema()).unwrap();
        assert!(capture.memory.is_empty());
        assert_eq!(capture.disk.len(), 2);
        (writer, capture)
    }

    fn ids(batches: &[RecordBatch]) -> Vec<i32> {
        let mut ids = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .iter()
                    .map(Option::unwrap)
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        ids.sort_unstable();
        ids
    }

    #[tokio::test]
    async fn staging_disk_plan_streams_every_row_with_projection_and_filters() {
        let dir = TempDir::new().unwrap();
        let (_writer, capture) = disk_only_capture(&dir, 100);
        let ctx = SessionContext::new();
        let state = ctx.state();

        let plan = staging_disk_plan(
            table_schema(),
            capture.disk.clone(),
            &state,
            None,
            &[],
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();
        let all = collect(plan, ctx.task_ctx()).await.unwrap();
        assert!(all.iter().all(|batch| batch.schema() == table_schema()));
        let mut expected = (0..100).chain(0..100).collect::<Vec<_>>();
        expected.sort_unstable();
        assert_eq!(ids(&all), expected);

        // Project `id` only. Filters this scan does not report as exact are
        // applied by DataFusion above it; the scan must still read their
        // columns and return every row.
        let filter = col("name").eq(lit("n42"));
        let plan = staging_disk_plan(
            table_schema(),
            capture.disk.clone(),
            &state,
            Some(&vec![2]),
            &[filter],
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();
        let filtered = collect(plan, ctx.task_ctx()).await.unwrap();
        assert!(filtered.iter().all(|batch| batch.num_columns() == 1));
        assert_eq!(ids(&filtered), expected);

        assert!(
            staging_disk_plan(table_schema(), vec![], &state, None, &[], None, None)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn staging_disk_plan_reads_unlinked_files_and_fails_closed_when_short() {
        let dir = TempDir::new().unwrap();
        let (writer, capture) = disk_only_capture(&dir, 50);
        let ctx = SessionContext::new();
        let state = ctx.state();
        // Detach, seal and delete the files: the captured descriptors still read.
        let mut writer = writer;
        for detached in writer.detach_flushable_disk_at(true, Utc::now()) {
            let sealed = detached.seal().unwrap_or_else(|(_, err)| panic!("{err}"));
            std::fs::remove_file(sealed.part).unwrap();
        }
        let plan = staging_disk_plan(
            table_schema(),
            capture.disk.clone(),
            &state,
            None,
            &[],
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            ids(&collect(plan, ctx.task_ctx()).await.unwrap()).len(),
            100
        );

        // A file shorter than its acknowledged length is an error, not fewer rows.
        let dir = TempDir::new().unwrap();
        let (writer, capture) = disk_only_capture(&dir, 50);
        let path = writer.disk.values().next().unwrap().path().to_path_buf();
        let len = std::fs::metadata(&path).unwrap().len();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(len - 3)
            .unwrap();
        let plan = staging_disk_plan(table_schema(), capture.disk, &state, None, &[], None, None)
            .await
            .unwrap()
            .unwrap();
        assert!(collect(plan, ctx.task_ctx()).await.is_err());
        drop(writer);
    }

    #[tokio::test]
    async fn staging_disk_plan_empty_projection_counts_rows_without_decoding_bodies() {
        let dir = TempDir::new().unwrap();
        let (_writer, capture) = disk_only_capture(&dir, 75);
        let ctx = SessionContext::new();
        let state = ctx.state();

        let plan = staging_disk_plan(
            table_schema(),
            capture.disk.clone(),
            &state,
            Some(&vec![]),
            &[],
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        assert!(batches.iter().all(|b| b.num_columns() == 0));
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 150);

        // Projecting only a column absent from all staged files synthesizes nulls cleanly.
        let wide_schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("extra", DataType::Int32, true),
            Field::new("id", DataType::Int32, true),
            Field::new("absent_col", DataType::Int64, true),
        ]));
        let plan = staging_disk_plan(
            wide_schema,
            capture.disk,
            &state,
            Some(&vec![3]),
            &[],
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 150);
        assert!(
            batches
                .iter()
                .all(|b| { b.num_columns() == 1 && b.column(0).null_count() == b.num_rows() })
        );
    }

    #[tokio::test]
    async fn staging_disk_plan_splits_single_large_file_across_partitions_and_preserves_limit_order()
     {
        use arrow_array::TimestampMillisecondArray;
        use arrow_schema::TimeUnit;
        use datafusion::physical_plan::ExecutionPlanProperties;
        use datafusion::prelude::SessionConfig;

        let dir = TempDir::new().unwrap();
        let budget = StagingMemoryBudget::new(0);
        let mut writer = Writer {
            mem: Some(MemWriter::with_budget(Arc::clone(&budget))),
            disk: Default::default(),
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "p_timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("id", DataType::Int32, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        let file = "big.data.arrows";
        let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
        // Write 12 batches of 500 rows with high-entropy payloads (> 1 MiB after
        // LZ4 compression) into a single `.arrows.part` file so `sources.len() == 1`.
        let mut next_id = 0i32;
        let mut rng = 0x1234_5678_9ABC_DEF0u64;
        for _batch_idx in 0..12 {
            let rows = 500usize;
            let ts: Vec<i64> = (0..rows)
                .map(|i| 1_700_000_000_000 + next_id as i64 + i as i64)
                .collect();
            let ids_col: Vec<i32> = (0..rows).map(|i| next_id + i as i32).collect();
            let payloads: Vec<String> = (0..rows)
                .map(|_| {
                    let mut s = String::with_capacity(256);
                    for _ in 0..16 {
                        rng ^= rng << 13;
                        rng ^= rng >> 7;
                        rng ^= rng << 17;
                        use std::fmt::Write;
                        let _ = write!(&mut s, "{rng:016x}");
                    }
                    s
                })
                .collect();
            next_id += rows as i32;
            let rb = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(ts)),
                    Arc::new(Int32Array::from(ids_col)),
                    Arc::new(StringArray::from(payloads)),
                ],
            )
            .unwrap();
            writer
                .push_disk_and_memory(file, "k", &rb, dir.path().join(file), range.clone())
                .unwrap();
        }
        let capture = writer.capture(&schema).unwrap();
        assert_eq!(capture.disk.len(), 1);
        assert!(
            capture.disk[0].len() as usize > super::STAGING_DISK_MIN_SPLIT_BYTES,
            "single staging file should exceed split threshold, got {} bytes",
            capture.disk[0].len()
        );

        let config = SessionConfig::new().with_target_partitions(4);
        let ctx = SessionContext::new_with_config(config);
        let state = ctx.state();

        // Unlimited projected scan splits the single file across multiple partitions.
        let plan = staging_disk_plan(
            schema.clone(),
            capture.disk.clone(),
            &state,
            Some(&vec![1]),
            &[],
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            plan.output_partitioning().partition_count() > 1,
            "expected multi-partition split for single large staging file"
        );
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        assert_eq!(ids(&batches), (0..next_id).collect::<Vec<_>>());

        // Limited scan keeps a single partition and returns the newest rows first.
        let limited_plan = staging_disk_plan(
            schema,
            capture.disk,
            &state,
            Some(&vec![1]),
            &[],
            Some(5),
            None,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(limited_plan.output_partitioning().partition_count(), 1);
        let limited_batches = collect(limited_plan, ctx.task_ctx()).await.unwrap();
        let limited_ids: Vec<i32> = limited_batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(limited_ids, vec![5999, 5998, 5997, 5996, 5995]);
        drop(writer);
    }

    #[tokio::test]
    async fn staging_disk_plan_handles_dictionary_batches_with_projection() {
        use arrow_array::{DictionaryArray, TimestampMillisecondArray, types::Int32Type};
        use arrow_schema::TimeUnit;
        use datafusion::physical_plan::ExecutionPlanProperties;
        use datafusion::prelude::SessionConfig;

        let dir = TempDir::new().unwrap();
        let budget = StagingMemoryBudget::new(0);
        let mut writer = Writer {
            mem: Some(MemWriter::with_budget(Arc::clone(&budget))),
            disk: Default::default(),
        };
        let dict_type = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "p_timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("id", DataType::Int32, false),
            Field::new("level", dict_type, false),
        ]));
        let file = "dict.data.arrows";
        let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
        for b in 0..4i32 {
            let dict: DictionaryArray<Int32Type> =
                ["INFO", "ERROR", "WARN", "ERROR"].into_iter().collect();
            let rb = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(vec![
                        1_700_000_000_000 + b as i64 * 4,
                        1_700_000_000_001 + b as i64 * 4,
                        1_700_000_000_002 + b as i64 * 4,
                        1_700_000_000_003 + b as i64 * 4,
                    ])),
                    Arc::new(Int32Array::from(vec![
                        b * 4,
                        b * 4 + 1,
                        b * 4 + 2,
                        b * 4 + 3,
                    ])),
                    Arc::new(dict),
                ],
            )
            .unwrap();
            writer
                .push_disk_and_memory(file, "dictk", &rb, dir.path().join(file), range.clone())
                .unwrap();
        }
        let capture = writer.capture(&schema).unwrap();
        let config = SessionConfig::new().with_target_partitions(4);
        let ctx = SessionContext::new_with_config(config);
        let state = ctx.state();

        let plan = staging_disk_plan(
            schema,
            capture.disk,
            &state,
            Some(&vec![2]),
            &[],
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();
        // Dictionary streams must stay in a single partition in forward IPC order.
        assert_eq!(plan.output_partitioning().partition_count(), 1);
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 16);
        let mut errors = 0usize;
        for batch in &batches {
            assert_eq!(batch.num_columns(), 1);
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<DictionaryArray<Int32Type>>()
                .unwrap();
            let values = col.values().as_any().downcast_ref::<StringArray>().unwrap();
            for i in 0..col.len() {
                if values.value(col.keys().value(i) as usize) == "ERROR" {
                    errors += 1;
                }
            }
        }
        assert_eq!(errors, 8);
        drop(writer);
    }

    #[tokio::test]
    async fn staging_disk_plan_fails_closed_uniformly_across_full_narrow_and_empty_projections() {
        let dir = TempDir::new().unwrap();
        let (_writer, capture) = disk_only_capture(&dir, 30);
        let ctx = SessionContext::new();
        let state = ctx.state();

        // Incompatible column type (`name` is Utf8 in staged file, Int64 in table schema)
        // AND missing non-nullable column: full, narrow (unrelated valid `id`), and empty
        // (`COUNT(*)`) projections must ALL fail closed identically.
        let incompatible_type_schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Int64, true),
            Field::new("id", DataType::Int32, true),
        ]));
        let missing_non_null_schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("id", DataType::Int32, true),
            Field::new("required_col", DataType::Int64, false),
        ]));

        for bad_schema in [incompatible_type_schema, missing_non_null_schema] {
            for proj in [None, Some(vec![1]), Some(vec![])] {
                let plan = staging_disk_plan(
                    bad_schema.clone(),
                    capture.disk.clone(),
                    &state,
                    proj.as_ref(),
                    &[],
                    None,
                    None,
                )
                .await
                .unwrap()
                .unwrap();
                assert!(
                    collect(plan, ctx.task_ctx()).await.is_err(),
                    "projection {proj:?} should fail closed against incompatible schema {bad_schema:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn staging_disk_plan_rejects_post_plan_truncation_for_ranges_and_row_counts() {
        let dir = TempDir::new().unwrap();
        let (writer, capture) = disk_only_capture(&dir, 30);
        let ctx = SessionContext::new();
        let state = ctx.state();

        // Plan BOTH a normal range scan AND an empty-projection (`COUNT(*)`) scan
        // while the file is still intact.
        let range_plan = staging_disk_plan(
            table_schema(),
            capture.disk.clone(),
            &state,
            Some(&vec![2]),
            &[],
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();
        let count_plan = staging_disk_plan(
            table_schema(),
            capture.disk,
            &state,
            Some(&vec![]),
            &[],
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();

        // Truncate one captured file AFTER planning and BEFORE execution.
        let path = writer.disk.values().next().unwrap().path().to_path_buf();
        let len = std::fs::metadata(&path).unwrap().len();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(len / 2)
            .unwrap();

        assert!(
            collect(range_plan, ctx.task_ctx()).await.is_err(),
            "post-plan truncation must fail closed on range scan"
        );
        assert!(
            collect(count_plan, ctx.task_ctx()).await.is_err(),
            "post-plan truncation must fail closed on empty-projection count scan"
        );
        drop(writer);
    }
}

#[cfg(test)]
mod track_q1_tests {
    use std::{fs, path::Path, sync::Arc, time::Duration};

    use arrow_array::{Array, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray};
    use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
    use chrono::NaiveDate;
    use datafusion::{
        catalog::Session,
        datasource::{TableProvider, listing::PartitionedFile},
        execution::{
            context::{SessionConfig, SessionContext},
            object_store::ObjectStoreUrl,
        },
        logical_expr::{TableProviderFilterPushDown, TableType},
        physical_plan::{
            ExecutionPlan, collect, collect_partitioned, displayable, empty::EmptyExec,
            union::UnionExec,
        },
        prelude::{Expr, col, lit},
        scalar::ScalarValue,
    };
    use parquet::arrow::ArrowWriter;
    use temp_dir::TempDir;

    use super::{
        ExactTimeFilterPlan, ManifestExt, checked_manifest_total_rows, filter_pushdown,
        manifest_row_count_plan, parquet_scan_plan_with_cache_options, partitioned_files,
        projected_staging_mem_table, scan_enforcing_exact_filters, staging_execution_plans,
        truncate_manifest_files_for_limit,
    };
    use crate::{
        catalog::{
            column::{Column, Int64Type, TypedStatistics, Utf8Type},
            manifest::{File, Manifest, create_from_parquet_file},
        },
        event::DEFAULT_TIMESTAMP_KEY,
        metastore::metadata_cache::MetadataCache,
        parseable::StagingCapture,
    };

    fn ts_ms(hour: u32, minute: u32, second: u32) -> i64 {
        NaiveDate::from_ymd_opt(2026, 11, 30)
            .unwrap()
            .and_hms_opt(hour, minute, second)
            .unwrap()
            .and_utc()
            .timestamp_millis()
    }

    fn ts_lit(ms: i64) -> Expr {
        lit(ScalarValue::TimestampMillisecond(Some(ms), None))
    }

    #[test]
    fn fractional_timestamp_predicate_remains_a_staging_residual() {
        let schema = Schema::new(vec![Field::new(
            DEFAULT_TIMESTAMP_KEY,
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        )]);
        let fractional = col(DEFAULT_TIMESTAMP_KEY)
            .lt(lit(ScalarValue::TimestampNanosecond(Some(-500_000), None)));
        let filters = [
            col(DEFAULT_TIMESTAMP_KEY).gt_eq(ts_lit(-2)),
            fractional.clone(),
        ];
        let range = super::extract_staging_timestamp_ms_range(&schema, &filters, None).unwrap();
        assert!(range.has_exact_time_filter);
        assert!(!range.all_exact_time_only);
        assert_eq!(range.residual_filters, [fractional]);
    }

    fn write_parquet(path: &Path, batch: &RecordBatch) -> File {
        let file = fs::File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        create_from_parquet_file(path.to_string_lossy().into_owned(), path).unwrap()
    }

    /// Test `TableProvider` mirroring `StandardTableProvider`'s exact-pushdown,
    /// limit truncation, staging, zero-I/O interior `COUNT(*)`, and interior vs.
    /// boundary Parquet split without touching global `PARSEABLE` state.
    #[derive(Debug)]
    struct InteriorSplitTestTable {
        schema: SchemaRef,
        time_partition: Option<String>,
        manifest_files: Vec<File>,
        published_store: ObjectStoreUrl,
        staging: StagingCapture,
        staged_parquet: Vec<PartitionedFile>,
    }

    #[async_trait::async_trait]
    impl TableProvider for InteriorSplitTestTable {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
            Ok(filters
                .iter()
                .map(|filter| filter_pushdown(filter, &self.time_partition))
                .collect())
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            let exact_filter_plan = ExactTimeFilterPlan::new(filters, &self.time_partition);
            let mut execution_plans: Vec<Arc<dyn ExecutionPlan>> = Vec::new();

            // Prune manifest files by column stats in newest-first order and
            // apply the guarded limit truncation.
            let mut surviving: Vec<File> = self
                .manifest_files
                .iter()
                .filter(|file| !filters.iter().any(|filter| file.can_be_pruned(filter)))
                .cloned()
                .collect();
            truncate_manifest_files_for_limit(
                &mut surviving,
                limit,
                filters.is_empty(),
                Some((&exact_filter_plan, &self.schema)),
            );

            staging_execution_plans(
                &self.schema,
                &mut execution_plans,
                projection,
                filters,
                limit,
                state,
                (
                    StagingCapture {
                        memory: self.staging.memory.clone(),
                        disk: self.staging.disk.clone(),
                    },
                    self.staged_parquet.clone(),
                ),
                1024,
                self.time_partition.as_deref(),
            )
            .await?;

            if !surviving.is_empty() {
                let can_use_interior_row_count =
                    projection.is_some_and(Vec::is_empty) && exact_filter_plan.all_filters_exact;
                let time_col = self
                    .time_partition
                    .as_deref()
                    .unwrap_or(DEFAULT_TIMESTAMP_KEY);

                let (interior_files, boundary_files) =
                    exact_filter_plan.split_files(surviving, &self.schema);
                if can_use_interior_row_count {
                    if !interior_files.is_empty()
                        && let Some(count_plan) =
                            manifest_row_count_plan(&self.schema, &interior_files, limit, state)
                                .await?
                    {
                        execution_plans.push(count_plan);
                    }
                } else if !interior_files.is_empty() {
                    let (partitions, statistics, _) = partitioned_files(
                        &self.schema,
                        &None,
                        interior_files,
                        state.config_options().execution.target_partitions,
                        false,
                        time_col,
                    );
                    let plan = parquet_scan_plan_with_cache_options(
                        self.schema.clone(),
                        self.published_store.clone(),
                        partitions,
                        statistics,
                        projection,
                        &[],
                        limit,
                        state,
                        1024,
                        (0, 0, false),
                    )
                    .await?;
                    execution_plans.push(plan);
                }

                if !boundary_files.is_empty() {
                    let (partitions, statistics, _) = partitioned_files(
                        &self.schema,
                        &None,
                        boundary_files,
                        state.config_options().execution.target_partitions,
                        false,
                        time_col,
                    );
                    let plan = parquet_scan_plan_with_cache_options(
                        self.schema.clone(),
                        self.published_store.clone(),
                        partitions,
                        statistics,
                        projection,
                        &exact_filter_plan.exact_exprs,
                        limit,
                        state,
                        1024,
                        (0, 0, false),
                    )
                    .await?;
                    execution_plans.push(plan);
                }
            }

            if execution_plans.is_empty() {
                let schema = match projection {
                    Some(proj) => Arc::new(self.schema.project(proj)?),
                    None => self.schema.clone(),
                };
                Ok(Arc::new(EmptyExec::new(schema)))
            } else if execution_plans.len() == 1 {
                Ok(execution_plans.pop().unwrap())
            } else {
                UnionExec::try_new(execution_plans)
            }
        }
    }

    #[tokio::test]
    async fn string_views_match_offset_results_across_staging_and_published_parquet() {
        use crate::{
            OBJECT_STORE_DATA_GRANULARITY,
            parseable::{
                StagingMemoryBudget,
                staging::writer::{MemWriter, Writer},
            },
            utils::time::TimeRange,
        };
        use arrow_array::StringViewArray;
        use datafusion::{
            datasource::physical_plan::FileSource, execution::session_state::SessionStateBuilder,
        };
        use object_store::{ObjectStoreExt, memory::InMemory};

        let dir = TempDir::new().unwrap();
        let stored = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("app", DataType::Utf8, true),
        ]));
        let batch = |source: i64| {
            RecordBatch::try_new(
                stored.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from_iter_values(
                        (0..48).map(|i| 4 * i + source),
                    )),
                    Arc::new(StringArray::from_iter((0..48).map(|i| match i % 4 {
                        0 => None,
                        1 => Some("api"),
                        2 => Some("Api-very-long-label"),
                        _ => Some("worker"),
                    }))),
                ],
            )
            .unwrap()
        };
        let memory = batch(0);
        let ipc = batch(1);
        let staged = write_parquet(&dir.path().join("staging.parquet"), &batch(2));
        let published_path = dir.path().join("published.parquet");
        let mut published = write_parquet(&published_path, &batch(3));
        let store = Arc::new(InMemory::new());
        published.file_path = "published.parquet".to_owned();
        store
            .put(
                &object_store::path::Path::from(published.file_path.as_str()),
                fs::read(published_path).unwrap().into(),
            )
            .await
            .unwrap();
        let published_store = ObjectStoreUrl::parse("memory://archive").unwrap();
        let mut writer = Writer {
            mem: Some(MemWriter::with_budget(StagingMemoryBudget::new(0))),
            disk: Default::default(),
        };
        let range = TimeRange::granularity_range(chrono::Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
        writer
            .push_disk_and_memory("rows", "key", &ipc, dir.path().join("rows.arrows"), range)
            .unwrap();
        let disk = writer.capture(&stored).unwrap().disk;
        assert_eq!(disk.len(), 1);
        let mut baseline = Vec::new();
        for views in [false, true] {
            let mut config = SessionConfig::new().with_target_partitions(2);
            let options = config.options_mut();
            options.execution.parquet.schema_force_view_types = views;
            options.execution.parquet.pushdown_filters = true;
            options.optimizer.enable_dynamic_filter_pushdown = true;
            let schema = super::parquet_query_schema(
                &stored,
                options.execution.parquet.schema_force_view_types,
            );
            let ctx = SessionContext::new_with_state(
                SessionStateBuilder::new()
                    .with_default_features()
                    .with_config(config)
                    .with_physical_optimizer_rule(Arc::new(
                        crate::query::ordered_topk::ProgressiveTopKRule,
                    ))
                    .build(),
            );
            ctx.runtime_env()
                .register_object_store(published_store.as_ref(), store.clone());
            let state = ctx.state();
            let (_, source) =
                super::build_parquet_scan_components(schema.clone(), &[], &state).unwrap();
            let expected = if views {
                &DataType::Utf8View
            } else {
                &DataType::Utf8
            };
            assert_eq!(
                source.table_schema().file_schema().field(1).data_type(),
                expected
            );
            let parquet_file = PartitionedFile::new(staged.file_path.clone(), staged.file_size);
            let plan = super::parquet_scan_plan(
                schema.clone(),
                ObjectStoreUrl::local_filesystem(),
                vec![vec![parquet_file.clone()]],
                datafusion::common::Statistics::new_unknown(&schema),
                Some(&vec![1]),
                &[],
                None,
                &state,
                1024,
                super::ParquetScanSource::Staging,
            )
            .await
            .unwrap();
            let decoded = collect(plan, ctx.task_ctx()).await.unwrap();
            assert_eq!(decoded[0].column(0).data_type(), expected);
            assert_eq!(decoded[0].column(0).as_any().is::<StringViewArray>(), views);

            ctx.register_table(
                "t",
                Arc::new(InteriorSplitTestTable {
                    published_store: published_store.clone(),
                    schema: schema.clone(),
                    staging: StagingCapture {
                        memory: vec![memory.clone()],
                        disk: disk.clone(),
                    },
                    staged_parquet: vec![parquet_file],
                    manifest_files: vec![published.clone()],
                    time_partition: None,
                }),
            )
            .unwrap();
            ctx.register_table(
                "empty_t",
                Arc::new(InteriorSplitTestTable {
                    published_store: ObjectStoreUrl::local_filesystem(),
                    schema,
                    time_partition: None,
                    staging: StagingCapture::default(),
                    staged_parquet: Vec::new(),
                    manifest_files: Vec::new(),
                }),
            )
            .unwrap();
            let topk = "SELECT p_timestamp, app FROM t ORDER BY p_timestamp DESC LIMIT 100";
            let queries = [
                (
                    "SELECT app, p_timestamp FROM t WHERE app = 'api' ORDER BY p_timestamp",
                    48,
                ),
                ("SELECT app, count(*) FROM t GROUP BY app ORDER BY app", 4),
                (
                    "SELECT app, p_timestamp FROM t WHERE app ILIKE 'api%' ORDER BY p_timestamp",
                    96,
                ),
                (topk, 100),
                (
                    "SELECT app, p_timestamp FROM t ORDER BY app DESC NULLS LAST, p_timestamp LIMIT 100",
                    100,
                ),
                ("SELECT app FROM t WHERE app = 'worker' LIMIT 2", 2),
                (
                    "SELECT * FROM (SELECT app, p_timestamp FROM t UNION ALL SELECT app, p_timestamp FROM empty_t) ORDER BY p_timestamp",
                    192,
                ),
                (
                    "SELECT app, p_timestamp FROM (SELECT app, p_timestamp FROM t LIMIT 500) ORDER BY p_timestamp",
                    192,
                ),
                ("SELECT app FROM empty_t", 0),
                ("SELECT min(app) AS app, max(app) AS last FROM t", 1),
            ];
            for (i, (sql, count)) in queries.into_iter().enumerate() {
                let plan = ctx
                    .sql(sql)
                    .await
                    .unwrap()
                    .create_physical_plan()
                    .await
                    .unwrap();
                assert_eq!(
                    plan.schema().field_with_name("app").unwrap().data_type(),
                    expected,
                    "{sql}"
                );
                if sql == topk {
                    let display = displayable(plan.as_ref()).indent(true).to_string();
                    assert!(display.contains("ProgressiveTopKExec"), "{display}");
                    assert!(
                        display
                            .lines()
                            .any(|line| line.contains("file_type=parquet")
                                && line.contains("DynamicFilter")),
                        "{display}"
                    );
                }
                let batches = collect(plan, ctx.task_ctx()).await.unwrap();
                // PromQL and Traces use this row converter. Check the HTTP SQL
                // response writer independently against the same rows.
                let rows = crate::utils::arrow::record_batches_to_json(&batches).unwrap();
                let response = crate::response::QueryResponse {
                    records: batches,
                    fields: Vec::new(),
                    fill_null: false,
                    with_fields: false,
                };
                let json: Vec<serde_json::Map<String, serde_json::Value>> =
                    serde_json::from_slice(&response.to_json_bytes().unwrap()).unwrap();
                assert_eq!(json, rows, "{sql}");
                assert_eq!(rows.len(), count, "{sql}");
                if views {
                    assert_eq!(rows, baseline[i], "{sql}");
                } else {
                    baseline.push(rows);
                }
            }
        }
    }

    #[tokio::test]
    async fn staging_unlimited_mem_table_skips_row_reversal_and_is_zero_copy() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("payload", DataType::Utf8, false),
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("id", DataType::Int64, false),
        ]));
        let payload = Arc::new(StringArray::from(vec!["p0", "p1", "p2"]));
        let id_col_0 = Arc::new(Int64Array::from(vec![0, 1, 2]));
        let id_col_1 = Arc::new(Int64Array::from(vec![3, 4, 5]));
        let id0_ptr = id_col_0.to_data().buffers()[0].as_ptr();
        let id1_ptr = id_col_1.to_data().buffers()[0].as_ptr();

        let records = vec![
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    payload.clone(),
                    Arc::new(TimestampMillisecondArray::from(vec![
                        ts_ms(12, 0, 10),
                        ts_ms(12, 0, 30),
                        ts_ms(12, 0, 50),
                    ])),
                    id_col_0,
                ],
            )
            .unwrap(),
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    payload.clone(),
                    Arc::new(TimestampMillisecondArray::from(vec![
                        ts_ms(12, 1, 10),
                        ts_ms(12, 1, 30),
                        ts_ms(12, 1, 50),
                    ])),
                    id_col_1,
                ],
            )
            .unwrap(),
        ];

        let projection = vec![2];
        let filters = [col(DEFAULT_TIMESTAMP_KEY).gt_eq(ts_lit(ts_ms(12, 0, 30)))];
        let (table, remapped) = projected_staging_mem_table(
            records,
            schema.clone(),
            Some(&projection),
            &filters,
            2,
            false,
        )
        .unwrap();

        // Unprojected `payload` was dropped; retained `id` column buffers are zero-copy.
        assert_eq!(Arc::strong_count(&payload), 1);
        assert_eq!(table.batches.len(), 2);
        {
            let p0 = table.batches[0].read().await;
            let p1 = table.batches[1].read().await;
            assert_eq!(p0[0].column(1).to_data().buffers()[0].as_ptr(), id0_ptr);
            assert_eq!(p1[0].column(1).to_data().buffers()[0].as_ptr(), id1_ptr);
        }

        let ctx = SessionContext::new();
        let plan =
            scan_enforcing_exact_filters(&table, &ctx.state(), remapped.as_ref(), &filters, None)
                .await
                .unwrap();
        let partitions = collect_partitioned(plan, ctx.task_ctx()).await.unwrap();
        let ids: Vec<Vec<i64>> = partitions
            .iter()
            .map(|batches| {
                batches
                    .iter()
                    .flat_map(|b| {
                        b.column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .values()
                            .iter()
                            .copied()
                    })
                    .collect()
            })
            .collect();
        // Forward order preserved (no row reversal), mid-minute filter enforced.
        assert_eq!(ids, vec![vec![1, 2], vec![3, 4, 5]]);
    }

    #[tokio::test]
    async fn staging_execution_plans_omits_empty_branches_and_reverses_only_when_limited() {
        let dir = TempDir::new().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![
                    ts_ms(12, 0, 10),
                    ts_ms(12, 0, 20),
                    ts_ms(12, 0, 30),
                ])),
                Arc::new(Int64Array::from(vec![10, 20, 30])),
            ],
        )
        .unwrap();
        let pq_path = dir.path().join("staged.parquet");
        let pq_file = write_parquet(&pq_path, &batch);
        let ctx = SessionContext::new();
        let state = ctx.state();

        // 1. All staging sources empty -> 0 execution plans pushed.
        let mut plans = Vec::new();
        staging_execution_plans(
            &schema,
            &mut plans,
            Some(&vec![1]),
            &[],
            None,
            &state,
            (StagingCapture::default(), Vec::new()),
            1024,
            None,
        )
        .await
        .unwrap();
        assert!(plans.is_empty());

        // 2. Only memory present -> 1 plan pushed (no empty ParquetExec).
        let mut plans = Vec::new();
        staging_execution_plans(
            &schema,
            &mut plans,
            Some(&vec![1]),
            &[],
            None,
            &state,
            (
                StagingCapture {
                    memory: vec![batch.clone()],
                    disk: Vec::new(),
                },
                Vec::new(),
            ),
            1024,
            None,
        )
        .await
        .unwrap();
        assert_eq!(plans.len(), 1);
        let unlimited_batches = collect(plans.pop().unwrap(), ctx.task_ctx()).await.unwrap();
        let unlimited_ids: Vec<i64> = unlimited_batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(unlimited_ids, vec![10, 20, 30]);

        // 3. A limited memory scan reads the newest rows first, from 1 partition,
        //    and stops at its fetch limit, with and without exact filters.
        let mut plans = Vec::new();
        staging_execution_plans(
            &schema,
            &mut plans,
            Some(&vec![1]),
            &[],
            Some(2),
            &state,
            (
                StagingCapture {
                    memory: vec![batch.clone()],
                    disk: Vec::new(),
                },
                Vec::new(),
            ),
            1024,
            None,
        )
        .await
        .unwrap();
        assert_eq!(plans.len(), 1);
        let limited_plan = plans.pop().unwrap();
        assert_eq!(limited_plan.properties().partitioning.partition_count(), 1);
        let limited_batches = collect(limited_plan, ctx.task_ctx()).await.unwrap();
        let limited_ids: Vec<i64> = limited_batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(limited_ids, vec![30, 20]);

        let mut plans = Vec::new();
        let filters = [col(DEFAULT_TIMESTAMP_KEY).gt_eq(ts_lit(ts_ms(12, 0, 10)))];
        staging_execution_plans(
            &schema,
            &mut plans,
            Some(&vec![1]),
            &filters,
            Some(2),
            &state,
            (
                StagingCapture {
                    memory: vec![batch],
                    disk: Vec::new(),
                },
                Vec::new(),
            ),
            1024,
            None,
        )
        .await
        .unwrap();
        assert_eq!(plans.len(), 1);
        let filtered_limited_batches = collect(plans.pop().unwrap(), ctx.task_ctx()).await.unwrap();
        let filtered_limited_ids: Vec<i64> = filtered_limited_batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(filtered_limited_ids, vec![30, 20]);

        // 4. Only staged Parquet present -> 1 plan pushed (no empty MemTable).
        let mut plans = Vec::new();
        staging_execution_plans(
            &schema,
            &mut plans,
            Some(&vec![1]),
            &[],
            None,
            &state,
            (
                StagingCapture::default(),
                vec![PartitionedFile::new(pq_file.file_path, pq_file.file_size)],
            ),
            1024,
            None,
        )
        .await
        .unwrap();
        assert_eq!(plans.len(), 1);
    }

    #[tokio::test]
    async fn late_upload_into_closed_manifest_invalidates_shared_slot() {
        let cache = MetadataCache::new(Duration::from_secs(60));
        let closed_path = "logs/date=2026-11-29/manifest.json";

        let mut old_manifest = Manifest::default();
        old_manifest.files.push(File {
            file_path: "old.parquet".to_owned(),
            num_rows: 10,
            ..File::default()
        });
        let (slot1, lease1) = cache
            .reserve_manifest_slot("logs", &None, closed_path)
            .expect("cache enabled");
        lease1
            .expect("first caller owns lease")
            .fulfill(Some(old_manifest));
        let got1 = slot1
            .get_or_load(|| async { Ok::<_, String>(None) })
            .await
            .unwrap();
        assert_eq!(got1.as_ref().as_ref().unwrap().files.len(), 1);

        // Concurrent live-window query hits the cached closed manifest.
        let (slot2, lease2) = cache
            .reserve_manifest_slot("logs", &None, closed_path)
            .expect("cache enabled");
        assert!(lease2.is_none());
        let got2 = slot2
            .get_or_load(|| async { Ok::<_, String>(None) })
            .await
            .unwrap();
        assert_eq!(got2.as_ref().as_ref().unwrap().files.len(), 1);

        // Local late upload publishes to the older manifest and invalidates the stream.
        cache.invalidate_stream("logs", &None);

        let mut updated_manifest = Manifest::default();
        updated_manifest.files.push(File {
            file_path: "old.parquet".to_owned(),
            num_rows: 10,
            ..File::default()
        });
        updated_manifest.files.push(File {
            file_path: "late.parquet".to_owned(),
            num_rows: 5,
            ..File::default()
        });
        let (slot3, lease3) = cache
            .reserve_manifest_slot("logs", &None, closed_path)
            .expect("cache enabled");
        lease3
            .expect("invalidated closed manifest must reload")
            .fulfill(Some(updated_manifest));
        let got3 = slot3
            .get_or_load(|| async { Ok::<_, String>(None) })
            .await
            .unwrap();
        assert_eq!(got3.as_ref().as_ref().unwrap().files.len(), 2);
    }

    #[tokio::test]
    async fn mid_minute_bounds_exact_row_parity_across_interior_boundary_and_staging() {
        let dir = TempDir::new().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("app", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
        ]));

        // 4 Parquet files (minutes 00:00 .. 00:03), 6 rows each at seconds 0,10,20,30,40,50.
        // Plus in-memory staging batch spanning minute 00:03 (seconds 5, 14, 15, 45).
        let mut all_rows: Vec<(i64, &'static str, i64)> = Vec::new();
        let mut manifest_files_oldest_first = Vec::new();
        let mut next_id = 0i64;
        for minute in 0..4u32 {
            let mut ts = Vec::new();
            let mut apps = Vec::new();
            let mut ids = Vec::new();
            for (idx, sec) in [0u32, 10, 20, 30, 40, 50].into_iter().enumerate() {
                let t = ts_ms(12, minute, sec);
                let app = if idx % 2 == 0 { "api" } else { "worker" };
                let id = next_id;
                next_id += 1;
                ts.push(t);
                apps.push(app);
                ids.push(id);
                all_rows.push((t, app, id));
            }
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(ts)),
                    Arc::new(StringArray::from(apps)),
                    Arc::new(Int64Array::from(ids)),
                ],
            )
            .unwrap();
            manifest_files_oldest_first.push(write_parquet(
                &dir.path().join(format!("m{minute}.parquet")),
                &batch,
            ));
        }
        // Newest-first manifest order.
        manifest_files_oldest_first.reverse();

        let staged_rows = [
            (ts_ms(12, 3, 5), "api", 1000i64),
            (ts_ms(12, 3, 14), "worker", 1001i64),
            (ts_ms(12, 3, 15), "api", 1002i64),
            (ts_ms(12, 3, 45), "worker", 1003i64),
        ];
        for &row in &staged_rows {
            all_rows.push(row);
        }
        let staged_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(
                    staged_rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    staged_rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    staged_rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();

        let start = ts_ms(12, 0, 30);
        let end = ts_ms(12, 3, 15);
        let expected_in_window: Vec<(i64, &str, i64)> = all_rows
            .iter()
            .copied()
            .filter(|(t, _, _)| *t >= start && *t < end)
            .collect();

        // Test BOTH default SessionConfig (`pushdown_filters = false`) and
        // production SessionConfig (`pushdown_filters = true`).
        for pushdown_filters in [false, true] {
            let mut config = SessionConfig::new();
            config.options_mut().execution.parquet.pushdown_filters = pushdown_filters;
            let ctx = SessionContext::new_with_config(config);
            ctx.register_table(
                "t",
                Arc::new(InteriorSplitTestTable {
                    published_store: ObjectStoreUrl::local_filesystem(),
                    schema: schema.clone(),
                    time_partition: None,
                    manifest_files: manifest_files_oldest_first.clone(),
                    staging: StagingCapture {
                        memory: vec![staged_batch.clone()],
                        disk: vec![],
                    },
                    staged_parquet: Vec::new(),
                }),
            )
            .unwrap();

            // 1. SELECT * with mid-minute start and end.
            let select_all_sql = "SELECT id, p_timestamp, app FROM t \
                WHERE p_timestamp >= '2026-11-30T12:00:30' AND p_timestamp < '2026-11-30T12:03:15' \
                ORDER BY id";
            let batches = ctx
                .sql(select_all_sql)
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let mut got_ids = Vec::new();
            for b in &batches {
                let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                got_ids.extend(ids.values().iter().copied());
            }
            let mut expected_ids: Vec<i64> = expected_in_window.iter().map(|r| r.2).collect();
            expected_ids.sort_unstable();
            assert_eq!(got_ids, expected_ids, "pushdown_filters={pushdown_filters}");

            // 2. SELECT app, count(*) GROUP BY app — interior ParquetExec must NOT have predicate,
            //    boundary ParquetExec MUST have predicate.
            let group_sql = "SELECT app, count(*) AS c FROM t \
                WHERE p_timestamp >= '2026-11-30T12:00:30' AND p_timestamp < '2026-11-30T12:03:15' \
                GROUP BY app ORDER BY app";
            let group_plan = ctx
                .sql(group_sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let plan_text = displayable(group_plan.as_ref()).indent(true).to_string();
            let parquet_lines: Vec<&str> = plan_text
                .lines()
                .filter(|line| line.contains("DataSourceExec") && line.contains("m"))
                .collect();
            assert!(
                parquet_lines
                    .iter()
                    .any(|line| line.contains("m1.parquet") && !line.contains("predicate=")),
                "interior files must omit exact time predicate:\n{plan_text}"
            );
            assert!(
                parquet_lines
                    .iter()
                    .any(|line| line.contains("m0.parquet") && line.contains("predicate=")),
                "boundary files must enforce exact time predicate:\n{plan_text}"
            );

            let group_batches = collect(group_plan, ctx.task_ctx()).await.unwrap();
            let mut got_groups = Vec::new();
            for b in &group_batches {
                let apps = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                let counts = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..b.num_rows() {
                    got_groups.push((apps.value(i).to_owned(), counts.value(i)));
                }
            }
            let expected_api = expected_in_window.iter().filter(|r| r.1 == "api").count() as i64;
            let expected_worker = expected_in_window
                .iter()
                .filter(|r| r.1 == "worker")
                .count() as i64;
            assert_eq!(
                got_groups,
                vec![
                    ("api".to_owned(), expected_api),
                    ("worker".to_owned(), expected_worker),
                ],
                "pushdown_filters={pushdown_filters}"
            );

            // 3. SELECT count(*) with mid-minute bounds.
            let count_sql = "SELECT count(*) AS c FROM t \
                WHERE p_timestamp >= '2026-11-30T12:00:30' AND p_timestamp < '2026-11-30T12:03:15'";
            let count_batches = ctx.sql(count_sql).await.unwrap().collect().await.unwrap();
            let got_count = count_batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0);
            assert_eq!(
                got_count,
                expected_in_window.len() as i64,
                "pushdown_filters={pushdown_filters}"
            );

            // 4. Boundary-only sub-minute COUNT(*), MIN, MAX must never use stale pre-filter stats.
            let sub_minute_sql = "SELECT count(*) AS c, min(p_timestamp) AS lo, max(p_timestamp) AS hi \
                FROM t WHERE p_timestamp >= '2026-11-30T12:00:20' AND p_timestamp <= '2026-11-30T12:00:40'";
            let sub_batches = ctx
                .sql(sub_minute_sql)
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let sub_count = sub_batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0);
            let sub_min = sub_batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap()
                .value(0);
            let sub_max = sub_batches[0]
                .column(2)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap()
                .value(0);
            assert_eq!(sub_count, 3, "pushdown_filters={pushdown_filters}");
            assert_eq!(sub_min, ts_ms(12, 0, 20));
            assert_eq!(sub_max, ts_ms(12, 0, 40));

            // 5. Exact equality predicate (`Eq`) on mid-minute timestamp.
            let eq_sql = "SELECT id FROM t WHERE p_timestamp = '2026-11-30T12:01:30' ORDER BY id";
            let eq_batches = ctx.sql(eq_sql).await.unwrap().collect().await.unwrap();
            let eq_ids: Vec<i64> = eq_batches
                .iter()
                .flat_map(|b| {
                    b.column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect();
            let expected_eq_ids: Vec<i64> = all_rows
                .iter()
                .filter(|(t, _, _)| *t == ts_ms(12, 1, 30))
                .map(|r| r.2)
                .collect();
            assert_eq!(eq_ids, expected_eq_ids);
        }
    }

    #[tokio::test]
    async fn zero_io_interior_count_never_opens_interior_parquet_files() {
        let dir = TempDir::new().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("app", DataType::Utf8, false),
        ]));

        // Real boundary files at 12:00 and 12:03.
        let boundary_start_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![
                    ts_ms(12, 0, 10),
                    ts_ms(12, 0, 35),
                    ts_ms(12, 0, 50),
                ])),
                Arc::new(StringArray::from(vec!["api", "api", "worker"])),
            ],
        )
        .unwrap();
        let boundary_end_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![
                    ts_ms(12, 3, 5),
                    ts_ms(12, 3, 25),
                ])),
                Arc::new(StringArray::from(vec!["api", "worker"])),
            ],
        )
        .unwrap();
        let f_start = write_parquet(&dir.path().join("m0.parquet"), &boundary_start_batch);
        let f_end = write_parquet(&dir.path().join("m3.parquet"), &boundary_end_batch);

        // Interior manifest entries point to NON-EXISTENT paths: if execution
        // ever attempted to open them, the query would fail with NotFound.
        let verified_ts = Some(crate::catalog::column::StatsProvenance {
            complete_row_groups: true,
            exact_min_max: true,
            timestamp_unit: Some(crate::catalog::column::ManifestTimeUnit::Millisecond),
        });
        let fake_interior = |name: &str, min_ms: i64, max_ms: i64, num_rows: u64| File {
            file_path: dir.path().join(name).to_string_lossy().into_owned(),
            num_rows,
            file_size: 4096,
            columns: vec![Column {
                name: DEFAULT_TIMESTAMP_KEY.to_owned(),
                stats: Some(TypedStatistics::Int(Int64Type {
                    min: min_ms,
                    max: max_ms,
                })),
                null_count: Some(0),
                uncompressed_size: 0,
                compressed_size: 0,
                stats_provenance: verified_ts,
            }],
            ..File::default()
        };
        let f_mid1 = fake_interior(
            "does_not_exist_m1.parquet",
            ts_ms(12, 1, 0),
            ts_ms(12, 1, 59),
            15_000,
        );
        let f_mid2 = fake_interior(
            "does_not_exist_m2.parquet",
            ts_ms(12, 2, 0),
            ts_ms(12, 2, 59),
            25_000,
        );

        let ctx = SessionContext::new();
        ctx.register_table(
            "t",
            Arc::new(InteriorSplitTestTable {
                published_store: ObjectStoreUrl::local_filesystem(),
                schema: schema.clone(),
                time_partition: None,
                manifest_files: vec![f_end, f_mid2, f_mid1, f_start],
                staging: StagingCapture::default(),
                staged_parquet: Vec::new(),
            }),
        )
        .unwrap();

        // 2 matching rows in m0 (00:35, 00:50) + 15_000 + 25_000 interior + 1 matching row in m3 (03:05) = 40_003.
        let batches = ctx
            .sql(
                "SELECT count(*) AS c FROM t \
                 WHERE p_timestamp >= '2026-11-30T12:00:30' AND p_timestamp < '2026-11-30T12:03:15'",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, 40_003);

        // Checked u64 overflow guard rejects corrupt row counts cleanly.
        let overflow_files = vec![
            File {
                num_rows: u64::MAX,
                ..File::default()
            },
            File {
                num_rows: 1,
                ..File::default()
            },
        ];
        assert!(checked_manifest_total_rows(&overflow_files).is_err());
    }

    #[tokio::test]
    async fn empty_projection_count_with_inexact_filter_does_not_take_row_count_shortcut() {
        let dir = TempDir::new().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("app", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![
                    ts_ms(12, 1, 10),
                    ts_ms(12, 1, 20),
                    ts_ms(12, 1, 30),
                    ts_ms(12, 1, 40),
                ])),
                Arc::new(StringArray::from(vec!["api", "worker", "api", "worker"])),
            ],
        )
        .unwrap();
        let f_mid = write_parquet(&dir.path().join("m1.parquet"), &batch);

        let filters = [
            col(DEFAULT_TIMESTAMP_KEY).gt_eq(ts_lit(ts_ms(12, 0, 30))),
            col(DEFAULT_TIMESTAMP_KEY).lt(ts_lit(ts_ms(12, 2, 15))),
            col("app").eq(lit("api")),
        ];
        let plan = ExactTimeFilterPlan::new(&filters, &None);
        assert!(!plan.all_filters_exact);

        let ctx = SessionContext::new();
        ctx.register_table(
            "t",
            Arc::new(InteriorSplitTestTable {
                published_store: ObjectStoreUrl::local_filesystem(),
                schema,
                time_partition: None,
                manifest_files: vec![f_mid],
                staging: StagingCapture::default(),
                staged_parquet: Vec::new(),
            }),
        )
        .unwrap();

        let batches = ctx
            .sql(
                "SELECT count(*) AS c FROM t \
                 WHERE p_timestamp >= '2026-11-30T12:00:30' \
                   AND p_timestamp < '2026-11-30T12:02:15' \
                   AND app = 'api'",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, 2);
    }

    #[tokio::test]
    async fn missing_or_nullable_timestamp_stats_stay_in_boundary_files() {
        let nullable_schema = Arc::new(Schema::new(vec![Field::new(
            DEFAULT_TIMESTAMP_KEY,
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        )]));
        let non_null_schema = Arc::new(Schema::new(vec![Field::new(
            DEFAULT_TIMESTAMP_KEY,
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )]));

        let filters = [
            col(DEFAULT_TIMESTAMP_KEY).gt_eq(ts_lit(ts_ms(12, 0, 30))),
            col(DEFAULT_TIMESTAMP_KEY).lt(ts_lit(ts_ms(12, 3, 15))),
        ];
        let filter_plan = ExactTimeFilterPlan::new(&filters, &None);

        let valid_stats = Some(TypedStatistics::Int(Int64Type {
            min: ts_ms(12, 1, 0),
            max: ts_ms(12, 1, 59),
        }));
        let make_file = |path: &str, col: Option<Column>| File {
            file_path: path.to_owned(),
            num_rows: 10,
            columns: col.into_iter().collect(),
            ..File::default()
        };

        let verified_ts = Some(crate::catalog::column::StatsProvenance {
            complete_row_groups: true,
            exact_min_max: true,
            timestamp_unit: Some(crate::catalog::column::ManifestTimeUnit::Millisecond),
        });
        let missing_col = make_file("missing_col.parquet", None);
        let missing_stats = make_file(
            "missing_stats.parquet",
            Some(Column {
                name: DEFAULT_TIMESTAMP_KEY.to_owned(),
                stats: None,
                null_count: Some(0),
                uncompressed_size: 0,
                compressed_size: 0,
                stats_provenance: verified_ts,
            }),
        );
        let has_nulls = make_file(
            "has_nulls.parquet",
            Some(Column {
                name: DEFAULT_TIMESTAMP_KEY.to_owned(),
                stats: valid_stats.clone(),
                null_count: Some(1),
                uncompressed_size: 0,
                compressed_size: 0,
                stats_provenance: verified_ts,
            }),
        );
        let unknown_nulls = make_file(
            "unknown_nulls.parquet",
            Some(Column {
                name: DEFAULT_TIMESTAMP_KEY.to_owned(),
                stats: valid_stats.clone(),
                null_count: None,
                uncompressed_size: 0,
                compressed_size: 0,
                stats_provenance: verified_ts,
            }),
        );
        let legacy_no_provenance = make_file(
            "legacy_no_provenance.parquet",
            Some(Column {
                name: DEFAULT_TIMESTAMP_KEY.to_owned(),
                stats: valid_stats.clone(),
                null_count: Some(0),
                uncompressed_size: 0,
                compressed_size: 0,
                stats_provenance: None,
            }),
        );
        let inverted_stats = make_file(
            "inverted.parquet",
            Some(Column {
                name: DEFAULT_TIMESTAMP_KEY.to_owned(),
                stats: Some(TypedStatistics::Int(Int64Type {
                    min: ts_ms(12, 1, 59),
                    max: ts_ms(12, 1, 0),
                })),
                null_count: Some(0),
                uncompressed_size: 0,
                compressed_size: 0,
                stats_provenance: verified_ts,
            }),
        );
        let string_stats = make_file(
            "string_stats.parquet",
            Some(Column {
                name: DEFAULT_TIMESTAMP_KEY.to_owned(),
                stats: Some(TypedStatistics::String(Utf8Type {
                    min: "a".to_owned(),
                    max: "z".to_owned(),
                })),
                null_count: Some(0),
                uncompressed_size: 0,
                compressed_size: 0,
                stats_provenance: verified_ts,
            }),
        );
        let verified_zero_nulls = make_file(
            "verified_zero_nulls.parquet",
            Some(Column {
                name: DEFAULT_TIMESTAMP_KEY.to_owned(),
                stats: valid_stats,
                null_count: Some(0),
                uncompressed_size: 0,
                compressed_size: 0,
                stats_provenance: verified_ts,
            }),
        );

        let all = vec![
            missing_col,
            missing_stats,
            has_nulls,
            unknown_nulls,
            legacy_no_provenance,
            inverted_stats,
            string_stats,
            verified_zero_nulls,
        ];

        // On nullable schema: ONLY `verified_zero_nulls` is interior.
        let (interior, boundary) = filter_plan.split_files(all.clone(), &nullable_schema);
        assert_eq!(
            interior
                .iter()
                .map(|f| f.file_path.as_str())
                .collect::<Vec<_>>(),
            vec!["verified_zero_nulls.parquet"]
        );
        assert_eq!(boundary.len(), 7);

        // On non-nullable schema: certified `unknown_nulls` AND `verified_zero_nulls`
        // are interior; `legacy_no_provenance` and `has_nulls` STAY boundary!
        let (interior, boundary) = filter_plan.split_files(all, &non_null_schema);
        assert_eq!(
            interior
                .iter()
                .map(|f| f.file_path.as_str())
                .collect::<Vec<_>>(),
            vec!["unknown_nulls.parquet", "verified_zero_nulls.parquet"]
        );
        assert_eq!(boundary.len(), 6);

        // Real Parquet file with a NULL timestamp row inside an otherwise in-range minute:
        // must stay in boundary_files and exclude the NULL row in COUNT(*).
        let dir = TempDir::new().unwrap();
        let batch_with_null = RecordBatch::try_new(
            nullable_schema.clone(),
            vec![Arc::new(TimestampMillisecondArray::from(vec![
                Some(ts_ms(12, 1, 10)),
                None,
                Some(ts_ms(12, 1, 40)),
            ]))],
        )
        .unwrap();
        let f_null = write_parquet(&dir.path().join("with_null.parquet"), &batch_with_null);
        assert!(!filter_plan.file_is_interior(&f_null, &nullable_schema));

        let ctx = SessionContext::new();
        ctx.register_table(
            "t",
            Arc::new(InteriorSplitTestTable {
                published_store: ObjectStoreUrl::local_filesystem(),
                schema: nullable_schema,
                time_partition: None,
                manifest_files: vec![f_null],
                staging: StagingCapture::default(),
                staged_parquet: Vec::new(),
            }),
        )
        .unwrap();
        let batches = ctx
            .sql(
                "SELECT count(*) AS c FROM t \
                 WHERE p_timestamp >= '2026-11-30T12:00:30' AND p_timestamp < '2026-11-30T12:03:15'",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, 2);
    }

    #[tokio::test]
    async fn custom_time_partition_uses_partition_column_and_keeps_p_timestamp_inexact() {
        let dir = TempDir::new().unwrap();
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
            Field::new("id", DataType::Int64, false),
        ]));
        // Ingestion `p_timestamp` is at 12:05 (outside the event_time range),
        // while `event_time` is in 12:01 (interior for [12:00:30, 12:02:15)).
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![
                    ts_ms(12, 5, 10),
                    ts_ms(12, 5, 20),
                    ts_ms(12, 5, 40),
                ])),
                Arc::new(TimestampMillisecondArray::from(vec![
                    ts_ms(12, 1, 10),
                    ts_ms(12, 1, 20),
                    ts_ms(12, 1, 40),
                ])),
                Arc::new(Int64Array::from(vec![1, 2, 3])),
            ],
        )
        .unwrap();
        let f = write_parquet(&dir.path().join("custom_tp.parquet"), &batch);

        let custom_tp = Some("event_time".to_owned());
        let ctx = SessionContext::new();
        ctx.register_table(
            "t",
            Arc::new(InteriorSplitTestTable {
                published_store: ObjectStoreUrl::local_filesystem(),
                schema: schema.clone(),
                time_partition: custom_tp.clone(),
                manifest_files: vec![f],
                staging: StagingCapture::default(),
                staged_parquet: Vec::new(),
            }),
        )
        .unwrap();

        // Bound on `p_timestamp` stays Inexact -> DataFusion retains FilterExec.
        let p_ts_plan = ctx
            .sql("SELECT count(*) AS c FROM t WHERE p_timestamp >= '2026-11-30T12:05:20'")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let plan_text = displayable(p_ts_plan.as_ref()).indent(true).to_string();
        assert!(
            plan_text.contains("FilterExec") && plan_text.contains("p_timestamp"),
            "p_timestamp filter must remain Inexact on custom time_partition:\n{plan_text}"
        );
        let p_ts_batches = collect(p_ts_plan, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            p_ts_batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            2
        );

        // Bound on `event_time` is Exact -> DataFusion drops FilterExec and classifies interior.
        let ev_plan = ctx
            .sql(
                "SELECT count(*) AS c FROM t \
                 WHERE event_time >= '2026-11-30T12:00:30' AND event_time < '2026-11-30T12:02:15'",
            )
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let ev_plan_text = displayable(ev_plan.as_ref()).indent(true).to_string();
        assert!(
            !ev_plan_text.contains("FilterExec"),
            "event_time exact filter should be pushed down:\n{ev_plan_text}"
        );
        let ev_batches = collect(ev_plan, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            ev_batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            3
        );
    }

    #[tokio::test]
    async fn limit_with_mid_minute_bounds_does_not_truncate_files_prematurely() {
        let dir = TempDir::new().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("app", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
        ]));

        // Newest file (m3): 50 rows, ONLY 2 rows have p_timestamp <= 12:03:05!
        let m3_ts: Vec<i64> = (0..50)
            .map(|i| {
                if i < 2 {
                    ts_ms(12, 3, 2)
                } else {
                    ts_ms(12, 3, 45)
                }
            })
            .collect();
        let m3_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(m3_ts)),
                Arc::new(StringArray::from(vec!["api"; 50])),
                Arc::new(Int64Array::from_iter_values(300..350)),
            ],
        )
        .unwrap();
        // Second file (m2): 50 rows, ALL interior (p_timestamp = 12:02:30 <= 12:03:05).
        let m2_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![ts_ms(12, 2, 30); 50])),
                Arc::new(StringArray::from(vec!["api"; 50])),
                Arc::new(Int64Array::from_iter_values(200..250)),
            ],
        )
        .unwrap();
        // Oldest file (m1): 50 rows, ALL interior (p_timestamp = 12:01:30 <= 12:03:05).
        let m1_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![ts_ms(12, 1, 30); 50])),
                Arc::new(StringArray::from(vec!["api"; 50])),
                Arc::new(Int64Array::from_iter_values(100..150)),
            ],
        )
        .unwrap();

        let f3 = write_parquet(&dir.path().join("m3.parquet"), &m3_batch);
        let f2 = write_parquet(&dir.path().join("m2.parquet"), &m2_batch);
        let f1 = write_parquet(&dir.path().join("m1.parquet"), &m1_batch);

        // Unit check on `truncate_manifest_files_for_limit`:
        // 1. Mid-minute exact filter with LIMIT 10 must keep [m3, m2] (NOT truncate to [m3]!),
        //    and safely drops m1 because m2 alone guarantees 50 >= 10 matching rows.
        let mid_filter = [col(DEFAULT_TIMESTAMP_KEY).lt_eq(ts_lit(ts_ms(12, 3, 5)))];
        let mid_plan = ExactTimeFilterPlan::new(&mid_filter, &None);
        let mut files = vec![f3.clone(), f2.clone(), f1.clone()];
        truncate_manifest_files_for_limit(&mut files, Some(10), false, Some((&mid_plan, &schema)));
        assert_eq!(files.len(), 2);
        assert!(files[0].file_path.ends_with("m3.parquet"));
        assert!(files[1].file_path.ends_with("m2.parquet"));

        // 2. With an inexact filter present, ZERO files may be truncated.
        let inexact_filters = [
            col(DEFAULT_TIMESTAMP_KEY).lt_eq(ts_lit(ts_ms(12, 3, 5))),
            col("app").eq(lit("api")),
        ];
        let inexact_plan = ExactTimeFilterPlan::new(&inexact_filters, &None);
        let mut files = vec![f3.clone(), f2.clone(), f1.clone()];
        truncate_manifest_files_for_limit(
            &mut files,
            Some(10),
            false,
            Some((&inexact_plan, &schema)),
        );
        assert_eq!(files.len(), 3);

        // 3. End-to-end SQL with mid-minute bound + LIMIT 10 returns 10 valid rows (not 2!).
        let ctx = SessionContext::new();
        ctx.register_table(
            "t",
            Arc::new(InteriorSplitTestTable {
                published_store: ObjectStoreUrl::local_filesystem(),
                schema,
                time_partition: None,
                manifest_files: vec![f3, f2, f1],
                staging: StagingCapture::default(),
                staged_parquet: Vec::new(),
            }),
        )
        .unwrap();
        let batches = ctx
            .sql(
                "SELECT id, p_timestamp FROM t WHERE p_timestamp <= '2026-11-30T12:03:05' LIMIT 10",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut total_rows = 0usize;
        for b in &batches {
            let ts = b
                .column(1)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            for i in 0..b.num_rows() {
                assert!(ts.value(i) <= ts_ms(12, 3, 5));
            }
            total_rows += b.num_rows();
        }
        assert_eq!(total_rows, 10);
    }

    #[test]
    fn partitioned_files_attaches_per_file_timestamp_stats_and_merges_soundly() {
        use crate::catalog::column::{
            Column, Int64Type, ManifestTimeUnit, StatsProvenance, TypedStatistics,
        };
        use crate::catalog::manifest::File;
        use datafusion::common::stats::Precision;

        let schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("app", DataType::Utf8, true),
        ]));
        let verified_ts = Some(StatsProvenance {
            complete_row_groups: true,
            exact_min_max: true,
            timestamp_unit: Some(ManifestTimeUnit::Millisecond),
        });
        let verified_plain = Some(StatsProvenance {
            complete_row_groups: true,
            exact_min_max: true,
            timestamp_unit: None,
        });

        let f1 = File {
            file_path: "m1.parquet".to_string(),
            file_size: 1024,
            num_rows: 100,
            columns: vec![
                Column {
                    name: DEFAULT_TIMESTAMP_KEY.to_string(),
                    stats: Some(TypedStatistics::Int(Int64Type {
                        min: 1000,
                        max: 2000,
                    })),
                    null_count: Some(0),
                    uncompressed_size: 800,
                    compressed_size: 400,
                    stats_provenance: verified_ts,
                },
                Column {
                    name: "app".to_string(),
                    stats: Some(TypedStatistics::String(crate::catalog::column::Utf8Type {
                        min: "a".to_string(),
                        max: "b".to_string(),
                    })),
                    null_count: Some(0),
                    uncompressed_size: 800,
                    compressed_size: 400,
                    stats_provenance: verified_plain,
                },
            ],
            ..Default::default()
        };
        let f2 = File {
            file_path: "m2.parquet".to_string(),
            file_size: 1024,
            num_rows: 200,
            columns: vec![
                Column {
                    name: DEFAULT_TIMESTAMP_KEY.to_string(),
                    stats: Some(TypedStatistics::Int(Int64Type {
                        min: 3000,
                        max: 4000,
                    })),
                    null_count: Some(0),
                    uncompressed_size: 800,
                    compressed_size: 400,
                    stats_provenance: verified_ts,
                },
                // Deliberately omit `app` stats on f2 to verify sound merging.
                Column {
                    name: "app".to_string(),
                    stats: None,
                    null_count: None,
                    uncompressed_size: 800,
                    compressed_size: 400,
                    stats_provenance: verified_plain,
                },
            ],
            ..Default::default()
        };

        let (groups, table_stats, ordered) = partitioned_files(
            &schema,
            &None,
            vec![f1, f2],
            2,
            false,
            DEFAULT_TIMESTAMP_KEY,
        );
        assert!(!ordered);
        assert_eq!(table_stats.num_rows, Precision::Exact(300));
        // Both files have valid p_timestamp stats -> table min/max/null_count Exact.
        assert_eq!(
            table_stats.column_statistics[0].min_value,
            Precision::Exact(ScalarValue::TimestampMillisecond(Some(1000), None))
        );
        assert_eq!(
            table_stats.column_statistics[0].max_value,
            Precision::Exact(ScalarValue::TimestampMillisecond(Some(4000), None))
        );
        assert_eq!(
            table_stats.column_statistics[0].null_count,
            Precision::Exact(0)
        );
        // f2 lacked `app` stats -> merged table bounds MUST be Absent (never partial Exact).
        assert_eq!(
            table_stats.column_statistics[1].min_value,
            Precision::Absent
        );
        assert_eq!(
            table_stats.column_statistics[1].max_value,
            Precision::Absent
        );
        assert_eq!(
            table_stats.column_statistics[1].null_count,
            Precision::Absent
        );

        // Each PartitionedFile carries its own certified per-file timestamp bounds.
        let all_files: Vec<_> = groups.into_iter().flatten().collect();
        assert_eq!(all_files.len(), 2);
        for pf in all_files {
            let stats = pf.statistics.expect("per-file stats attached");
            assert_eq!(stats.num_rows, Precision::Absent);
            assert!(matches!(
                stats.column_statistics[0].max_value,
                Precision::Exact(ScalarValue::TimestampMillisecond(Some(2000 | 4000), None))
            ));
            assert_eq!(stats.column_statistics[0].null_count, Precision::Exact(0));
        }
    }

    #[tokio::test]
    async fn staging_disk_plan_two_phase_filter_matches_wide_scan_across_selectivities() {
        use super::staging_disk_plan;
        use crate::OBJECT_STORE_DATA_GRANULARITY;
        use crate::parseable::staging::{
            StagingMemoryBudget,
            writer::{MemWriter, Writer},
        };
        use crate::utils::time::TimeRange;
        use arrow_array::{Int32Array, StringArray};
        use chrono::Utc;
        use datafusion::physical_plan::collect;
        use datafusion::prelude::{SessionContext, col, lit};
        use tempfile::TempDir;

        let dir = TempDir::new().unwrap();
        let budget = StagingMemoryBudget::new(0);
        let mut writer = Writer {
            mem: Some(MemWriter::with_budget(Arc::clone(&budget))),
            disk: Default::default(),
        };
        let wide_schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("id", DataType::Int32, false),
            Field::new("level", DataType::Utf8, true),
            Field::new("app", DataType::Utf8, true),
            Field::new("payload_a", DataType::Utf8, true),
            Field::new("payload_b", DataType::Utf8, true),
        ]));
        let file = "wide.data.arrows";
        let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
        // Batch 0: 0 errors; Batch 1: sparse errors; Batch 2: all errors.
        let batch_levels = [
            vec!["info", "info", "warn", "info"],
            vec!["info", "error", "warn", "error"],
            vec!["error", "error", "error", "error"],
        ];
        for (b_idx, levels) in batch_levels.iter().enumerate() {
            let base = (b_idx as i32) * 4;
            let rb = RecordBatch::try_new(
                wide_schema.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(vec![
                        1_700_000_000_000 + i64::from(base),
                        1_700_000_000_001 + i64::from(base),
                        1_700_000_000_002 + i64::from(base),
                        1_700_000_000_003 + i64::from(base),
                    ])),
                    Arc::new(Int32Array::from(vec![base, base + 1, base + 2, base + 3])),
                    Arc::new(StringArray::from(levels.clone())),
                    Arc::new(StringArray::from(vec!["svc-a", "svc-b", "svc-a", "svc-c"])),
                    Arc::new(StringArray::from(vec!["pa0", "pa1", "pa2", "pa3"])),
                    Arc::new(StringArray::from(vec!["pb0", "pb1", "pb2", "pb3"])),
                ],
            )
            .unwrap();
            writer
                .push_disk_and_memory(file, "widek", &rb, dir.path().join(file), range.clone())
                .unwrap();
        }
        let capture = writer.capture(&wide_schema).unwrap();
        let ctx = SessionContext::new();
        let state = ctx.state();

        // 1. Selective filter over wide projection (SELECT * WHERE level = 'error')
        let err_filter = vec![col("level").eq(lit("error"))];
        let plan = staging_disk_plan(
            wide_schema.clone(),
            capture.disk.clone(),
            &state,
            None,
            &err_filter,
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let mut ids: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                assert_eq!(b.num_columns(), 6);
                b.column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![5, 7, 8, 9, 10, 11]);

        // 2. Zero-match filter (all batches skipped before Phase 2 decode)
        let none_filter = vec![col("level").eq(lit("fatal"))];
        let none_plan = staging_disk_plan(
            wide_schema.clone(),
            capture.disk.clone(),
            &state,
            None,
            &none_filter,
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();
        let none_rows: usize = collect(none_plan, ctx.task_ctx())
            .await
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(none_rows, 0);

        // 3. Limited wide scan (lazy source + two-phase + newest-first order)
        let lim_plan = staging_disk_plan(
            wide_schema,
            capture.disk,
            &state,
            None,
            &err_filter,
            Some(3),
            None,
        )
        .await
        .unwrap()
        .unwrap();
        let lim_ids: Vec<i32> = collect(lim_plan, ctx.task_ctx())
            .await
            .unwrap()
            .iter()
            .flat_map(|b| {
                b.column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(lim_ids, vec![11, 10, 9]);
        drop(writer);
    }

    #[tokio::test]
    async fn float_nan_stats_never_published_as_exact_and_select_preserves_nan() {
        use arrow_array::{Float32Array, Float64Array};
        use datafusion::common::stats::Precision;

        let dir = TempDir::new().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("f64_col", DataType::Float64, false),
            Field::new("f32_col", DataType::Float32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from(vec![7.0_f64, f64::NAN])),
                Arc::new(Float32Array::from(vec![7.0_f32, f32::NAN])),
            ],
        )
        .unwrap();
        let f1 = write_parquet(&dir.path().join("nan1.parquet"), &batch);
        let f2 = write_parquet(&dir.path().join("nan2.parquet"), &batch);

        // Verify Parquet footer really did record min == max == 7.0, null_count == 0
        // (the exact trigger for DataFusion 55's literal substitution bug).
        let f64_col = f1.columns.iter().find(|c| c.name == "f64_col").unwrap();
        assert_eq!(f64_col.null_count, Some(0));
        match f64_col.stats.as_ref().unwrap() {
            TypedStatistics::Float(s) => {
                assert_eq!(s.min, 7.0);
                assert_eq!(s.max, 7.0);
            }
            other => panic!("expected Float stats, got {other:?}"),
        }

        // Check both 1-file and 2-file scans: neither per-file nor table stats
        // may publish Exact min/max for Float32 or Float64.
        for files in [vec![f1.clone()], vec![f1.clone(), f2]] {
            let (groups, table_stats, _) = partitioned_files(
                &schema,
                &None,
                files.clone(),
                2,
                false,
                DEFAULT_TIMESTAMP_KEY,
            );
            for col_stats in &table_stats.column_statistics {
                assert_eq!(col_stats.min_value, Precision::Absent);
                assert_eq!(col_stats.max_value, Precision::Absent);
            }
            for pf in groups.iter().flatten() {
                if let Some(pf_stats) = pf.statistics.as_ref() {
                    for col_stats in &pf_stats.column_statistics {
                        assert_eq!(col_stats.min_value, Precision::Absent);
                        assert_eq!(col_stats.max_value, Precision::Absent);
                    }
                }
            }

            // End-to-end DataFusion scan must return [7.0, NaN], NEVER [7.0, 7.0]!
            let ctx = SessionContext::new();
            let plan = parquet_scan_plan_with_cache_options(
                schema.clone(),
                ObjectStoreUrl::local_filesystem(),
                groups,
                table_stats,
                None,
                &[],
                None,
                &ctx.state(),
                1024,
                (0, 0, false),
            )
            .await
            .unwrap();
            let batches = collect(plan, ctx.task_ctx()).await.unwrap();
            let mut f64_vals = Vec::new();
            let mut f32_vals = Vec::new();
            for b in &batches {
                let c64 = b.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
                let c32 = b.column(1).as_any().downcast_ref::<Float32Array>().unwrap();
                f64_vals.extend(c64.values().iter().copied());
                f32_vals.extend(c32.values().iter().copied());
            }
            assert_eq!(f64_vals.len(), files.len() * 2);
            assert_eq!(f64_vals.iter().filter(|v| v.is_nan()).count(), files.len());
            assert_eq!(f64_vals.iter().filter(|v| **v == 7.0).count(), files.len());
            assert_eq!(f32_vals.iter().filter(|v| v.is_nan()).count(), files.len());
            assert_eq!(f32_vals.iter().filter(|v| **v == 7.0).count(), files.len());
        }
    }

    #[test]
    fn legacy_uncertified_and_mismatched_timestamp_manifests_never_interior_certified_or_falsely_pruned()
     {
        use crate::catalog::column::{ManifestTimeUnit, StatsProvenance};
        use datafusion::common::stats::Precision;

        let schema = Arc::new(Schema::new(vec![Field::new(
            DEFAULT_TIMESTAMP_KEY,
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )]));
        let filters = [
            col(DEFAULT_TIMESTAMP_KEY).gt_eq(ts_lit(ts_ms(12, 0, 30))),
            col(DEFAULT_TIMESTAMP_KEY).lt(ts_lit(ts_ms(12, 3, 15))),
        ];
        let filter_plan = ExactTimeFilterPlan::new(&filters, &None);

        let make_file = |path: &str, min: i64, max: i64, prov: Option<StatsProvenance>| File {
            file_path: path.to_owned(),
            num_rows: 10,
            file_size: 512,
            columns: vec![Column {
                name: DEFAULT_TIMESTAMP_KEY.to_owned(),
                stats: Some(TypedStatistics::Int(Int64Type { min, max })),
                null_count: Some(0),
                uncompressed_size: 100,
                compressed_size: 50,
                stats_provenance: prov,
            }],
            ..File::default()
        };

        // 1. Legacy uncertified manifest (`stats_provenance == None`)
        let legacy = make_file("legacy.parquet", ts_ms(12, 1, 0), ts_ms(12, 1, 59), None);
        // 2. INT96 timestamp (`exact_min_max == false`, Nanosecond values)
        let int96 = make_file(
            "int96.parquet",
            ts_ms(12, 1, 0) * 1_000_000,
            ts_ms(12, 1, 59) * 1_000_000,
            Some(StatsProvenance {
                complete_row_groups: true,
                exact_min_max: false,
                timestamp_unit: Some(ManifestTimeUnit::Nanosecond),
            }),
        );
        // 3. Mismatched Nanosecond unit with sub-millisecond remainder (lossy truncation)
        let lossy_ns = make_file(
            "lossy_ns.parquet",
            ts_ms(12, 1, 0) * 1_000_000 + 123,
            ts_ms(12, 1, 59) * 1_000_000 + 456,
            Some(StatsProvenance {
                complete_row_groups: true,
                exact_min_max: true,
                timestamp_unit: Some(ManifestTimeUnit::Nanosecond),
            }),
        );
        // 4. Missing timestamp_unit (`timestamp_unit == None`)
        let no_unit = make_file(
            "no_unit.parquet",
            ts_ms(12, 1, 0),
            ts_ms(12, 1, 59),
            Some(StatsProvenance {
                complete_row_groups: true,
                exact_min_max: true,
                timestamp_unit: None,
            }),
        );

        let files = vec![legacy, int96, lossy_ns, no_unit];

        // NONE may be treated as interior.
        let (interior, boundary) = filter_plan.split_files(files.clone(), &schema);
        assert!(interior.is_empty());
        assert_eq!(boundary.len(), 4);

        // NONE may be falsely pruned by a millisecond timestamp filter (even if raw
        // nanosecond integer values exceed the millisecond upper bound!).
        let upper_filter = col(DEFAULT_TIMESTAMP_KEY).lt(ts_lit(ts_ms(12, 3, 15)));
        for f in &files {
            assert!(
                !f.can_be_pruned(&upper_filter),
                "{} must not be pruned without certified timestamp bounds",
                f.file_path
            );
        }

        // NONE may receive Exact per-file or table-level bounds in `partitioned_files`
        // (so `ProgressiveTopKExec` will never treat them as certified bounded units).
        let (groups, table_stats, _) =
            partitioned_files(&schema, &None, files, 2, false, DEFAULT_TIMESTAMP_KEY);
        assert_eq!(
            table_stats.column_statistics[0].min_value,
            Precision::Absent
        );
        assert_eq!(
            table_stats.column_statistics[0].max_value,
            Precision::Absent
        );
        for pf in groups.into_iter().flatten() {
            let stats = pf.statistics.expect("per-file stats attached");
            assert_eq!(stats.column_statistics[0].min_value, Precision::Absent);
            assert_eq!(stats.column_statistics[0].max_value, Precision::Absent);
        }
    }

    #[test]
    fn truncated_parquet_string_stats_never_published_as_exact() {
        use datafusion::common::stats::Precision;
        use parquet::file::properties::WriterProperties;

        let dir = TempDir::new().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("msg", DataType::Utf8, false)]));
        let long_a = format!("{}_a", "p".repeat(80));
        let long_z = format!("{}_z", "p".repeat(80));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![
                long_a.as_str(),
                long_z.as_str(),
            ]))],
        )
        .unwrap();

        let write_trunc = |name: &str| {
            let path = dir.path().join(name);
            let file = fs::File::create(&path).unwrap();
            let props = WriterProperties::builder()
                .set_statistics_truncate_length(Some(16))
                .build();
            let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            create_from_parquet_file(path.to_string_lossy().into_owned(), &path).unwrap()
        };
        let f1 = write_trunc("t1.parquet");
        let f2 = write_trunc("t2.parquet");

        let (groups, table_stats, _) = partitioned_files(
            &schema,
            &None,
            vec![f1, f2],
            2,
            false,
            DEFAULT_TIMESTAMP_KEY,
        );
        assert_eq!(
            table_stats.column_statistics[0].min_value,
            Precision::Absent
        );
        assert_eq!(
            table_stats.column_statistics[0].max_value,
            Precision::Absent
        );
        for pf in groups.into_iter().flatten() {
            let stats = pf.statistics.expect("per-file stats attached");
            assert_eq!(stats.column_statistics[0].min_value, Precision::Absent);
            assert_eq!(stats.column_statistics[0].max_value, Precision::Absent);
        }
    }

    #[test]
    fn distributed_modes_live_window_bypass_metadata_cache_while_standalone_shares_closed() {
        use crate::catalog::snapshot::ManifestItem;
        use crate::option::Mode;
        use chrono::TimeDelta;

        let cutoff = super::staging_window_cutoff();
        let closed = ManifestItem {
            manifest_path: "old/manifest.json".to_owned(),
            time_lower_bound: (cutoff - TimeDelta::hours(2)).and_utc(),
            time_upper_bound: (cutoff - TimeDelta::hours(1)).and_utc(),
            events_ingested: 0,
            ingestion_size: 0,
            storage_size: 0,
        };

        // Distributed modes (Query, Prism, Ingest, Index) MUST bypass METADATA_CACHE
        // completely for live-window scans (`include_staging == true`).
        for mode in [Mode::Query, Mode::Prism, Mode::Ingest, Mode::Index] {
            let policy = super::shared_manifest_policy(true, false, true, mode, cutoff);
            assert_eq!(policy, super::SharedManifestPolicy::Bypass, "mode={mode:?}");
            assert!(!super::shares_manifest(policy, &closed));

            // Pure historical scan (`shared == true && !include_staging`) still shares All.
            let hist_policy = super::shared_manifest_policy(true, true, false, mode, cutoff);
            assert_eq!(hist_policy, super::SharedManifestPolicy::All);
        }

        // Standalone `Mode::All` may share strictly closed historical manifests during
        // live-window scans because every local metastore write invalidates METADATA_CACHE.
        let standalone_live = super::shared_manifest_policy(true, false, true, Mode::All, cutoff);
        assert_eq!(
            standalone_live,
            super::SharedManifestPolicy::ClosedBefore(cutoff)
        );

        // Cache disabled always bypasses.
        assert_eq!(
            super::shared_manifest_policy(false, true, false, Mode::All, cutoff),
            super::SharedManifestPolicy::Bypass
        );
    }

    #[test]
    fn partitioned_files_bounds_per_file_stats_budget_and_never_rehabilitates_invalid_bounds() {
        use crate::catalog::column::{ManifestTimeUnit, StatsProvenance};
        use datafusion::common::stats::Precision;

        // 1. Invalid inverted integer bounds on File 1 + valid bracketing bounds on File 2
        //    must NEVER be rehabilitated into valid merged table bounds, and u64 num_rows
        //    overflow must yield Precision::Absent.
        let small_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let verified_int = Some(StatsProvenance {
            complete_row_groups: true,
            exact_min_max: true,
            timestamp_unit: None,
        });
        let bad_file = File {
            file_path: "bad.parquet".to_owned(),
            num_rows: u64::MAX,
            file_size: 100,
            columns: vec![Column {
                name: "id".to_owned(),
                stats: Some(TypedStatistics::Int(Int64Type { min: 20, max: 10 })),
                null_count: Some(0),
                uncompressed_size: 0,
                compressed_size: 0,
                stats_provenance: verified_int,
            }],
            ..File::default()
        };
        let good_file = File {
            file_path: "good.parquet".to_owned(),
            num_rows: 1,
            file_size: 100,
            columns: vec![Column {
                name: "id".to_owned(),
                stats: Some(TypedStatistics::Int(Int64Type { min: 1, max: 100 })),
                null_count: Some(0),
                uncompressed_size: 0,
                compressed_size: 0,
                stats_provenance: verified_int,
            }],
            ..File::default()
        };
        let (_, stats, _) = partitioned_files(
            &small_schema,
            &None,
            vec![bad_file, good_file],
            2,
            false,
            DEFAULT_TIMESTAMP_KEY,
        );
        assert_eq!(stats.num_rows, Precision::Absent);
        assert_eq!(stats.column_statistics[0].min_value, Precision::Absent);
        assert_eq!(stats.column_statistics[0].max_value, Precision::Absent);

        // 2. Above budget (`file_count * num_fields > 250_000`): skip dense per-file
        //    PartitionedFile::statistics and non-time column stats while keeping
        //    `time_column` table-level certified bounds.
        let mut fields = vec![Field::new(
            DEFAULT_TIMESTAMP_KEY,
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )];
        for i in 0..499 {
            fields.push(Field::new(format!("c{i}"), DataType::Int64, true));
        }
        let wide_schema = Arc::new(Schema::new(fields)); // 500 fields
        let verified_ts = Some(StatsProvenance {
            complete_row_groups: true,
            exact_min_max: true,
            timestamp_unit: Some(ManifestTimeUnit::Millisecond),
        });
        // 501 files × 500 fields = 250,500 > 250,000.
        let many_files: Vec<File> = (0..501_i64)
            .map(|i| File {
                file_path: format!("f{i}.parquet"),
                num_rows: 10,
                file_size: 128,
                columns: vec![
                    Column {
                        name: DEFAULT_TIMESTAMP_KEY.to_owned(),
                        stats: Some(TypedStatistics::Int(Int64Type {
                            min: 1_000 + i,
                            max: 2_000 + i,
                        })),
                        null_count: Some(0),
                        uncompressed_size: 0,
                        compressed_size: 0,
                        stats_provenance: verified_ts,
                    },
                    Column {
                        name: "c0".to_owned(),
                        stats: Some(TypedStatistics::Int(Int64Type { min: 1, max: 2 })),
                        null_count: Some(0),
                        uncompressed_size: 0,
                        compressed_size: 0,
                        stats_provenance: verified_int,
                    },
                ],
                ..File::default()
            })
            .collect();
        let (groups, wide_stats, _) = partitioned_files(
            &wide_schema,
            &None,
            many_files,
            4,
            false,
            DEFAULT_TIMESTAMP_KEY,
        );
        assert_eq!(wide_stats.num_rows, Precision::Exact(5_010));
        // Per-file stats omitted above budget.
        assert!(groups.iter().flatten().all(|pf| pf.statistics.is_none()));
        // Time column table-level bounds are still Exact.
        assert_eq!(
            wide_stats.column_statistics[0].min_value,
            Precision::Exact(ScalarValue::TimestampMillisecond(Some(1_000), None))
        );
        assert_eq!(
            wide_stats.column_statistics[0].max_value,
            Precision::Exact(ScalarValue::TimestampMillisecond(Some(2_500), None))
        );
        assert_eq!(
            wide_stats.column_statistics[0].null_count,
            Precision::Exact(0)
        );
        // Non-time columns stay Absent (never fabricated as Exact(0)).
        assert_eq!(wide_stats.column_statistics[1].min_value, Precision::Absent);
        assert_eq!(
            wide_stats.column_statistics[1].null_count,
            Precision::Absent
        );
    }

    #[tokio::test]
    async fn manifest_row_count_exec_reports_exact_statistics_so_aggregate_statistics_folds_count()
    {
        use crate::catalog::column::{ManifestTimeUnit, StatsProvenance};
        use datafusion::common::stats::Precision;

        let schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("app", DataType::Utf8, false),
        ]));
        let verified_ts = Some(StatsProvenance {
            complete_row_groups: true,
            exact_min_max: true,
            timestamp_unit: Some(ManifestTimeUnit::Millisecond),
        });
        let interior = vec![
            File {
                file_path: "/does/not/exist/a.parquet".to_owned(),
                num_rows: 123_456,
                file_size: 1024,
                columns: vec![Column {
                    name: DEFAULT_TIMESTAMP_KEY.to_owned(),
                    stats: Some(TypedStatistics::Int(Int64Type {
                        min: ts_ms(12, 1, 0),
                        max: ts_ms(12, 1, 59),
                    })),
                    null_count: Some(0),
                    uncompressed_size: 0,
                    compressed_size: 0,
                    stats_provenance: verified_ts,
                }],
                ..File::default()
            },
            File {
                file_path: "/does/not/exist/b.parquet".to_owned(),
                num_rows: 876_544,
                file_size: 1024,
                columns: vec![Column {
                    name: DEFAULT_TIMESTAMP_KEY.to_owned(),
                    stats: Some(TypedStatistics::Int(Int64Type {
                        min: ts_ms(12, 2, 0),
                        max: ts_ms(12, 2, 59),
                    })),
                    null_count: Some(0),
                    uncompressed_size: 0,
                    compressed_size: 0,
                    stats_provenance: verified_ts,
                }],
                ..File::default()
            },
        ];

        let ctx = SessionContext::new();
        let count_exec = manifest_row_count_plan(&schema, &interior, None, &ctx.state())
            .await
            .unwrap()
            .unwrap();
        let exec_stats = datafusion::physical_plan::statistics::StatisticsContext::new()
            .compute(
                count_exec.as_ref(),
                &datafusion::physical_plan::StatisticsArgs::default(),
            )
            .unwrap();
        assert_eq!(exec_stats.num_rows, Precision::Exact(1_000_000));

        // End-to-end all-interior SELECT COUNT(*): DataFusion's AggregateStatistics
        // must fold the plan in O(1) via PlaceholderRowExec without ManifestRowCountExec.
        ctx.register_table(
            "t",
            Arc::new(InteriorSplitTestTable {
                published_store: ObjectStoreUrl::local_filesystem(),
                schema,
                time_partition: None,
                manifest_files: interior,
                staging: StagingCapture::default(),
                staged_parquet: Vec::new(),
            }),
        )
        .unwrap();
        let plan = ctx
            .sql(
                "SELECT count(*) AS c FROM t \
                 WHERE p_timestamp >= '2026-11-30T12:00:30' AND p_timestamp < '2026-11-30T12:03:15'",
            )
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let plan_text = displayable(plan.as_ref()).indent(true).to_string();
        assert!(
            plan_text.contains("PlaceholderRowExec"),
            "expected AggregateStatistics to fold COUNT(*) in O(1):\n{plan_text}"
        );
        assert!(
            !plan_text.contains("ManifestRowCountExec"),
            "folded COUNT(*) should not retain ManifestRowCountExec:\n{plan_text}"
        );
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, 1_000_000);
    }

    #[tokio::test]
    async fn fallible_predicates_excluded_from_staging_two_phase_filter() {
        use super::{build_staging_two_phase_filter, staging_disk_plan};
        use crate::OBJECT_STORE_DATA_GRANULARITY;
        use crate::parseable::staging::{
            StagingMemoryBudget,
            writer::{MemWriter, Writer},
        };
        use crate::utils::time::TimeRange;
        use chrono::Utc;
        use datafusion::logical_expr::Expr as LogicalExpr;
        use datafusion::prelude::{cast, try_cast};

        let wide_schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("id", DataType::Int64, false),
            Field::new("x", DataType::Utf8, true),
            Field::new("payload_a", DataType::Utf8, true),
            Field::new("payload_b", DataType::Utf8, true),
        ]));
        let ctx = SessionContext::new();
        let state = ctx.state();

        let exact_time = col(DEFAULT_TIMESTAMP_KEY).gt_eq(ts_lit(ts_ms(12, 1, 0)));
        let cast_pred = cast(col("x"), DataType::Int32).eq(lit(5_i32));
        let try_cast_pred = try_cast(col("x"), DataType::Int32).eq(lit(5_i32));
        let arith_pred = (col("id") + lit(1_i64)).eq(lit(5_i64));
        let mismatched_lit = col("id").eq(lit(5_i32)); // Int32 literal vs Int64 column
        let or_with_cast = exact_time.clone().or(cast_pred.clone());

        // 1. Fallible predicates alone or inside OR must NOT produce a two-phase filter.
        for bad in [
            cast_pred.clone(),
            try_cast_pred,
            arith_pred,
            mismatched_lit,
            or_with_cast,
        ] {
            assert!(
                build_staging_two_phase_filter(&wide_schema, std::slice::from_ref(&bad), &state)
                    .is_none(),
                "fallible predicate must not enter StagingTwoPhaseFilter: {bad}"
            );
        }

        // 2. Fallible `CAST(x AS INT) = 5` alongside an exact time bound: ONLY the
        //    safe exact time bound may enter `StagingTwoPhaseFilter`; `x` / `CAST` must NOT!
        let tp = build_staging_two_phase_filter(
            &wide_schema,
            &[exact_time.clone(), cast_pred.clone()],
            &state,
        )
        .expect("safe exact time bound still eligible");
        assert_eq!(tp.filter_schema.fields().len(), 1);
        assert_eq!(tp.filter_schema.field(0).name(), DEFAULT_TIMESTAMP_KEY);
        let pred_str = tp.predicate.to_string();
        assert!(pred_str.contains(DEFAULT_TIMESTAMP_KEY), "{pred_str}");
        assert!(
            !pred_str.contains("CAST") && !pred_str.contains('x'),
            "{pred_str}"
        );

        // 3. Provably non-throwing InList and IsNotNull are accepted.
        let in_list = LogicalExpr::InList(datafusion::logical_expr::expr::InList::new(
            Box::new(col("x")),
            vec![lit("5"), lit("6")],
            false,
        ));
        assert!(build_staging_two_phase_filter(&wide_schema, &[in_list], &state).is_some());
        assert!(
            build_staging_two_phase_filter(&wide_schema, &[col("x").is_not_null()], &state)
                .is_some()
        );

        // 4. End-to-end staging disk scan with `x = "not_an_int"` outside the time window
        //    and `x = "5"` inside: Phase 1 filters out the old batch by time without
        //    evaluating `CAST("not_an_int" AS INT)`!
        let dir = TempDir::new().unwrap();
        let budget = StagingMemoryBudget::new(0);
        let mut writer = Writer {
            mem: Some(MemWriter::with_budget(Arc::clone(&budget))),
            disk: Default::default(),
        };
        let file = "fallible.data.arrows";
        let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
        let old_batch = RecordBatch::try_new(
            wide_schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![ts_ms(12, 0, 10)])),
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["not_an_int"])),
                Arc::new(StringArray::from(vec!["pa"])),
                Arc::new(StringArray::from(vec!["pb"])),
            ],
        )
        .unwrap();
        let new_batch = RecordBatch::try_new(
            wide_schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![ts_ms(12, 1, 10)])),
                Arc::new(Int64Array::from(vec![2])),
                Arc::new(StringArray::from(vec!["5"])),
                Arc::new(StringArray::from(vec!["pa2"])),
                Arc::new(StringArray::from(vec!["pb2"])),
            ],
        )
        .unwrap();
        writer
            .push_disk_and_memory(file, "fk", &old_batch, dir.path().join(file), range.clone())
            .unwrap();
        writer
            .push_disk_and_memory(file, "fk", &new_batch, dir.path().join(file), range)
            .unwrap();
        let capture = writer.capture(&wide_schema).unwrap();
        let plan = staging_disk_plan(
            wide_schema,
            capture.disk,
            &state,
            None,
            &[exact_time, cast_pred],
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let got_ids: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(got_ids, vec![2]);
        drop(writer);
    }

    #[tokio::test]
    async fn narrowed_nullability_disables_two_phase_staging_decode_and_fails_closed() {
        use super::{staging_disk_plan, two_phase_file_indices};
        use crate::OBJECT_STORE_DATA_GRANULARITY;
        use crate::parseable::staging::{
            StagingMemoryBudget,
            writer::{MemWriter, Writer},
        };
        use crate::utils::time::TimeRange;
        use chrono::Utc;

        let file_schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("id", DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
            Field::new("payload_a", DataType::Utf8, true), // nullable in file
            Field::new("payload_b", DataType::Utf8, true),
        ]));
        let narrowed_table_schema = Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("id", DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
            Field::new("payload_a", DataType::Utf8, false), // narrowed to non-nullable!
            Field::new("payload_b", DataType::Utf8, true),
        ]));
        let filter_schema = Arc::new(narrowed_table_schema.project(&[2]).unwrap());

        // Unit check: narrowed nullability disables two-phase decoding.
        assert!(
            two_phase_file_indices(&file_schema, &filter_schema, &narrowed_table_schema).is_none()
        );
        // Same nullability keeps two-phase decoding enabled.
        assert!(two_phase_file_indices(&file_schema, &filter_schema, &file_schema).is_some());

        // End-to-end check: a batch with 0 matching filter rows (`level = 'info'` vs
        // filter `level = 'error'`) contains a NULL in `payload_a`. Because two-phase
        // decoding is disabled, single-phase decode runs `BatchAdapter::adapt` and
        // fails closed instead of silently skipping the invalid NULL!
        let dir = TempDir::new().unwrap();
        let budget = StagingMemoryBudget::new(0);
        let mut writer = Writer {
            mem: Some(MemWriter::with_budget(Arc::clone(&budget))),
            disk: Default::default(),
        };
        let file = "narrow.data.arrows";
        let range = TimeRange::granularity_range(Utc::now(), OBJECT_STORE_DATA_GRANULARITY);
        let batch_with_null_payload = RecordBatch::try_new(
            file_schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![ts_ms(12, 1, 10)])),
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["info"])),
                Arc::new(StringArray::from(vec![Option::<&str>::None])),
                Arc::new(StringArray::from(vec!["pb"])),
            ],
        )
        .unwrap();
        writer
            .push_disk_and_memory(
                file,
                "nk",
                &batch_with_null_payload,
                dir.path().join(file),
                range,
            )
            .unwrap();
        let capture = writer.capture(&file_schema).unwrap();

        let ctx = SessionContext::new();
        let plan = staging_disk_plan(
            narrowed_table_schema,
            capture.disk,
            &ctx.state(),
            None,
            &[col("level").eq(lit("error"))],
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            collect(plan, ctx.task_ctx()).await.is_err(),
            "narrowed non-nullable column with NULL must fail closed even on zero-match batch"
        );
        drop(writer);
    }

    #[test]
    fn float_manifest_pruning_allows_exact_equality_only_and_guards_nan() {
        use crate::catalog::column::{Column, Float64Type, StatsProvenance, TypedStatistics};
        use crate::catalog::manifest::File;
        use datafusion::logical_expr::{BinaryExpr, Operator};

        let make_float_file = |min: f64, max: f64, complete: bool| File {
            file_path: "f.parquet".to_string(),
            file_size: 1024,
            ingestion_size: 1024,
            num_rows: 100,
            sort_order_id: vec![],
            columns: vec![Column {
                name: "score".to_string(),
                uncompressed_size: 800,
                compressed_size: 400,
                null_count: Some(0),
                stats: Some(TypedStatistics::Float(Float64Type { min, max })),
                stats_provenance: Some(StatsProvenance {
                    complete_row_groups: complete,
                    exact_min_max: true,
                    timestamp_unit: None,
                }),
            }],
        };

        let is_not_distinct = |val: f64| {
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(col("score")),
                Operator::IsNotDistinctFrom,
                Box::new(lit(val)),
            ))
        };

        let file = make_float_file(0.0, 100.0, true);
        // Equality outside [min, max] prunes soundly even if NaN/-NaN is present.
        assert!(file.can_be_pruned(&col("score").eq(lit(999.0_f64))));
        assert!(file.can_be_pruned(&col("score").eq(lit(-1.0_f64))));
        assert!(file.can_be_pruned(&is_not_distinct(999.0_f64)));
        assert!(file.can_be_pruned(&col("score").eq(lit(f64::INFINITY))));
        // Equality inside [min, max] (including -0.0 against min=0.0) must NOT prune.
        assert!(!file.can_be_pruned(&col("score").eq(lit(50.0_f64))));
        assert!(!file.can_be_pruned(&col("score").eq(lit(-0.0_f64))));
        // NaN literal must NEVER prune.
        assert!(!file.can_be_pruned(&col("score").eq(lit(f64::NAN))));
        assert!(!file.can_be_pruned(&is_not_distinct(f64::NAN)));
        // Range operators must NEVER prune from Parquet float min/max because
        // DataFusion evaluates `+NaN > +inf` and `-NaN < -inf` as true.
        assert!(!file.can_be_pruned(&col("score").lt(lit(-1.0_f64))));
        assert!(!file.can_be_pruned(&col("score").lt_eq(lit(-1.0_f64))));
        assert!(!file.can_be_pruned(&col("score").gt(lit(999.0_f64))));
        assert!(!file.can_be_pruned(&col("score").gt_eq(lit(999.0_f64))));
        // Incomplete row-group stats or NaN/inverted manifest bounds never prune.
        assert!(
            !make_float_file(0.0, 100.0, false).can_be_pruned(&col("score").eq(lit(999.0_f64)))
        );
        assert!(!make_float_file(100.0, 0.0, true).can_be_pruned(&col("score").eq(lit(999.0_f64))));
        assert!(
            !make_float_file(f64::NAN, 100.0, true).can_be_pruned(&col("score").eq(lit(999.0_f64)))
        );
    }
}

#[cfg(test)]
mod reversed_staging_memory_tests {
    use std::{sync::Arc, task::Poll};

    use arrow_array::{Int64Array, RecordBatch, StringArray, TimestampMillisecondArray};
    use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
    use chrono::NaiveDate;
    use datafusion::{
        arrow::compute::concat_batches,
        catalog::Session,
        common::stats::Precision,
        datasource::TableProvider,
        execution::context::SessionContext,
        logical_expr::{TableProviderFilterPushDown, TableType},
        physical_plan::{ExecutionPlan, collect, displayable},
        prelude::{Expr, col, lit},
        scalar::ScalarValue,
    };
    use futures_util::StreamExt;

    use super::{
        REVERSED_STAGING_BATCHES_PER_POLL, ReversedStagingMemoryExec, ReversedStagingMemoryStream,
        filter_pushdown, projected_reversed_mem_table, reversed_staging_memory_plan,
        scan_enforcing_exact_filters, staging_execution_plans,
    };
    use crate::{event::DEFAULT_TIMESTAMP_KEY, parseable::StagingCapture};

    /// 2026-11-30T12:00:00Z; row `id` is staged `time(id)` milliseconds later.
    fn base() -> i64 {
        NaiveDate::from_ymd_opt(2026, 11, 30)
            .unwrap()
            .and_hms_opt(12, 0, 0)
            .unwrap()
            .and_utc()
            .timestamp_millis()
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("payload", DataType::Utf8, true),
        ]))
    }

    /// Batches of `sizes` rows in staging order. `id` counts up through all of
    /// them, the timestamp is `time(id)` milliseconds after `base()` (null for
    /// `None`), and every third payload is null.
    fn batches(
        schema: &SchemaRef,
        sizes: &[usize],
        time: impl Fn(i64) -> Option<i64>,
    ) -> Vec<RecordBatch> {
        let mut next = 0i64;
        sizes
            .iter()
            .map(|size| {
                let ids = next..next + *size as i64;
                next = ids.end;
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(Int64Array::from_iter_values(ids.clone())),
                        Arc::new(TimestampMillisecondArray::from_iter(
                            ids.clone().map(|id| time(id).map(|offset| base() + offset)),
                        )),
                        Arc::new(StringArray::from_iter(
                            ids.map(|id| (id % 3 != 0).then(|| format!("payload-{id}"))),
                        )),
                    ],
                )
                .unwrap()
            })
            .collect()
    }

    fn time_literal(offset: i64) -> Expr {
        lit(ScalarValue::TimestampMillisecond(
            Some(base() + offset),
            None,
        ))
    }

    /// Exact filters: bounds on the time partition column.
    fn at_least(offset: i64) -> Expr {
        col(DEFAULT_TIMESTAMP_KEY).gt_eq(time_literal(offset))
    }

    fn before(offset: i64) -> Expr {
        col(DEFAULT_TIMESTAMP_KEY).lt(time_literal(offset))
    }

    fn ids(batch: &RecordBatch) -> Vec<i64> {
        batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    fn staged(
        records: &[RecordBatch],
    ) -> (
        StagingCapture,
        Vec<datafusion::datasource::listing::PartitionedFile>,
    ) {
        (
            StagingCapture {
                memory: records.to_vec(),
                disk: Vec::new(),
            },
            Vec::new(),
        )
    }

    /// Every row `plan` yields, as one batch.
    async fn rows(plan: Arc<dyn ExecutionPlan>, ctx: &SessionContext) -> RecordBatch {
        let schema = plan.schema();
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        concat_batches(&schema, &batches).unwrap()
    }

    /// The rows of the limited scan the provider plans over staging memory.
    async fn limited(
        records: &[RecordBatch],
        schema: &SchemaRef,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: usize,
        ctx: &SessionContext,
    ) -> RecordBatch {
        let mut plans = Vec::new();
        staging_execution_plans(
            schema,
            &mut plans,
            projection,
            filters,
            Some(limit),
            &ctx.state(),
            staged(records),
            1024,
            None,
        )
        .await
        .unwrap();
        assert_eq!(plans.len(), 1);
        let plan = plans.pop().unwrap();
        assert!(plan.is::<ReversedStagingMemoryExec>());
        assert_eq!(plan.properties().partitioning.partition_count(), 1);
        rows(plan, ctx).await
    }

    /// The rows the scan yielded when every batch was reversed to plan it: the
    /// staged rows newest first, with the exact filters applied above them.
    async fn eagerly_reversed(
        records: &[RecordBatch],
        schema: &SchemaRef,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        ctx: &SessionContext,
    ) -> RecordBatch {
        let (table, mapped) =
            projected_reversed_mem_table(records.to_vec(), schema.clone(), projection, filters, 1)
                .unwrap();
        let plan =
            scan_enforcing_exact_filters(&table, &ctx.state(), mapped.as_ref(), filters, None)
                .await
                .unwrap();
        rows(plan, ctx).await
    }

    /// For every limit, the lazy scan yields exactly the first rows of the
    /// eagerly reversed table, in its order and under its schema: with and
    /// without exact filters, whether the matching rows are all of a batch,
    /// consecutive, scattered or none, and for any projection.
    #[tokio::test]
    async fn limited_scan_yields_the_first_rows_of_the_eager_reversal_in_order() {
        let ctx = SessionContext::new();
        let schema = schema();
        let sizes = [5, 1, 0, 8, 3, 6];
        let total: usize = sizes.iter().sum();
        let datasets = [
            // Timestamps in no order, null in every fifth row: the rows a
            // bound matches are scattered over a batch.
            batches(&schema, &sizes, |id| {
                (id % 5 != 4).then_some((id * 7 % 10) * 1000)
            }),
            // Ascending, never null: the rows a bound matches are consecutive.
            batches(&schema, &sizes, |id| Some(id * 1000)),
        ];
        let filter_sets = [
            vec![],
            vec![at_least(0)],
            vec![at_least(5000)],
            vec![before(4000)],
            vec![at_least(2000), before(7000)],
            vec![at_least(20_500)],
            vec![before(0)],
        ];
        let projections = [None, Some(vec![2, 0]), Some(vec![1]), Some(vec![])];

        for records in &datasets {
            for filters in &filter_sets {
                for projection in &projections {
                    let expected =
                        eagerly_reversed(records, &schema, projection.as_ref(), filters, &ctx)
                            .await;
                    if filters.is_empty() {
                        assert_eq!(expected.num_rows(), total);
                    }
                    for limit in [
                        0,
                        1,
                        2,
                        3,
                        4,
                        5,
                        6,
                        7,
                        11,
                        total - 1,
                        total,
                        total + 1,
                        1000,
                    ] {
                        let actual =
                            limited(records, &schema, projection.as_ref(), filters, limit, &ctx)
                                .await;
                        let case = format!(
                            "limit {limit}, projection {projection:?}, filters {filters:?}"
                        );
                        assert_eq!(actual.schema(), expected.schema(), "{case}");
                        assert_eq!(
                            actual,
                            expected.slice(0, limit.min(expected.num_rows())),
                            "{case}"
                        );
                    }
                }
            }
        }

        // The cases above cover each way a batch is cut: the newest rows of a
        // batch in which all rows match, consecutive rows inside one, and
        // scattered rows.
        let newest_first = limited(&datasets[1], &schema, None, &[], 8, &ctx).await;
        assert_eq!(ids(&newest_first), [22, 21, 20, 19, 18, 17, 16, 15]);
        let consecutive = limited(&datasets[1], &schema, None, &[before(4000)], 3, &ctx).await;
        assert_eq!(ids(&consecutive), [3, 2, 1]);
        let scattered = limited(&datasets[0], &schema, None, &[at_least(5000)], 4, &ctx).await;
        assert_eq!(ids(&scattered), [21, 18, 17, 15]);
    }

    /// The stream reverses a batch when it is polled for it, and reads no
    /// batch older than those that fill the limit.
    #[test]
    fn stream_reads_one_batch_per_poll_and_none_past_the_limit() {
        let schema = schema();
        let records = batches(&schema, &[4, 4, 4, 4, 4], |id| Some(id * 1000));
        let mut stream = ReversedStagingMemoryStream {
            schema: schema.clone(),
            batches: records.clone().into(),
            pending: records.len(),
            predicate: None,
            projection: None,
            remaining: Some(6),
        };
        let first = futures::executor::block_on(stream.next()).unwrap().unwrap();
        assert_eq!(ids(&first), [19, 18, 17, 16]);
        assert_eq!((stream.pending, stream.remaining), (4, Some(2)));

        // Only the two newest rows of the next batch are taken.
        let second = futures::executor::block_on(stream.next()).unwrap().unwrap();
        assert_eq!(ids(&second), [15, 14]);
        assert_eq!(second.schema(), schema);
        assert_eq!((stream.pending, stream.remaining), (3, Some(0)));

        // The three oldest batches are never read.
        assert!(futures::executor::block_on(stream.next()).is_none());
        assert!(futures::executor::block_on(stream.next()).is_none());
        assert_eq!(stream.pending, 3);
    }

    /// A `LIMIT` copies the rows it returns, not the cache. Planning the scan
    /// reverses nothing, and running it takes what the limit asks for from
    /// the newest batch, where reversing every batch to plan it copied all.
    #[test]
    fn limited_scan_copies_only_the_rows_it_emits() {
        const BATCHES: usize = 64;
        const ROWS: usize = 4096;
        let schema = schema();
        let records = batches(&schema, &[ROWS; BATCHES], Some);
        let cached: usize = records.iter().map(RecordBatch::get_array_memory_size).sum();
        assert!(cached > 4 * 1024 * 1024, "{cached}");
        let ctx = SessionContext::new();
        let (state, task_ctx) = (ctx.state(), ctx.task_ctx());
        let newest = (BATCHES * ROWS) as i64 - 1;

        // Every staged row is in range, as for a query of the recent past.
        let in_range = [at_least(0)];
        let unfiltered: [Expr; 0] = [];
        for filters in [&in_range[..], &unfiltered[..]] {
            let scan = || {
                futures::executor::block_on(async {
                    let mut plans = Vec::new();
                    staging_execution_plans(
                        &schema,
                        &mut plans,
                        None,
                        filters,
                        Some(10),
                        &state,
                        staged(&records),
                        1024,
                        None,
                    )
                    .await
                    .unwrap();
                    collect(plans.pop().unwrap(), task_ctx.clone())
                        .await
                        .unwrap()
                })
            };
            // Once unmeasured, for whatever the first scan of a process sets up.
            scan();
            let (emitted, allocated) = crate::test_alloc::measure(scan);
            assert_eq!(emitted.len(), 1);
            assert_eq!(
                ids(&emitted[0]),
                (0..10).map(|row| newest - row).collect::<Vec<_>>()
            );
            assert!(
                allocated.peak < cached / 100,
                "{allocated:?} for a cache of {cached} bytes"
            );
        }

        let ((table, _), eager) = crate::test_alloc::measure(|| {
            projected_reversed_mem_table(records.clone(), schema.clone(), None, &in_range, 1)
                .unwrap()
        });
        assert_eq!(table.batches.len(), 1);
        assert!(
            eager.peak > cached / 2,
            "{eager:?} for a cache of {cached} bytes"
        );
    }

    /// A long run of batches without a matching row does not hold the thread:
    /// the stream gives way after a bounded number of them, and goes on from
    /// where it stopped.
    #[tokio::test]
    async fn stream_gives_way_between_runs_of_batches_without_a_match() {
        let ctx = SessionContext::new();
        let schema = schema();
        let sizes = [1; 2 * REVERSED_STAGING_BATCHES_PER_POLL + 10];
        let records = batches(&schema, &sizes, |id| Some(id * 1000));
        // Only the oldest row is in range.
        let plan = reversed_staging_memory_plan(
            records,
            schema.clone(),
            None,
            &[before(1000)],
            Some(5),
            &ctx.state(),
        )
        .unwrap();
        let mut stream = plan.execute(0, ctx.task_ctx()).unwrap();
        assert!(futures::poll!(stream.next()).is_pending());
        assert!(futures::poll!(stream.next()).is_pending());
        match futures::poll!(stream.next()) {
            Poll::Ready(Some(Ok(batch))) => assert_eq!(ids(&batch), [0]),
            other => panic!("expected the oldest row, got {other:?}"),
        }
        assert!(matches!(futures::poll!(stream.next()), Poll::Ready(None)));
    }

    #[test]
    fn plan_names_its_limit_and_filter_and_counts_what_it_emits() {
        let ctx = SessionContext::new();
        let schema = schema();
        let records = batches(&schema, &[5, 3], |id| Some(id * 1000));
        let plan = |filters: &[Expr], limit: Option<usize>| {
            reversed_staging_memory_plan(
                records.clone(),
                schema.clone(),
                Some(&vec![0]),
                filters,
                limit,
                &ctx.state(),
            )
            .unwrap()
        };
        let num_rows = |plan: &Arc<dyn ExecutionPlan>| {
            plan.downcast_ref::<ReversedStagingMemoryExec>()
                .unwrap()
                .compute_statistics(None)
                .unwrap()
                .num_rows
        };

        let unfiltered = plan(&[], Some(6));
        assert_eq!(unfiltered.schema().fields().len(), 1);
        assert_eq!(
            displayable(unfiltered.as_ref())
                .indent(false)
                .to_string()
                .trim(),
            "ReversedStagingMemoryExec: batches=2, fetch=6"
        );
        // Every staged row up to the limit, exactly.
        assert_eq!(num_rows(&unfiltered), Precision::Exact(6));
        assert_eq!(num_rows(&plan(&[], Some(100))), Precision::Exact(8));
        assert_eq!(num_rows(&plan(&[], None)), Precision::Exact(8));

        // A filter may drop any of them.
        let filtered = plan(&[at_least(3000)], Some(6));
        let display = displayable(filtered.as_ref()).indent(false).to_string();
        assert!(display.contains("fetch=6, predicate="), "{display}");
        assert!(display.contains(DEFAULT_TIMESTAMP_KEY), "{display}");
        assert_eq!(num_rows(&filtered), Precision::Inexact(6));
        assert!(
            filtered
                .downcast_ref::<ReversedStagingMemoryExec>()
                .unwrap()
                .compute_statistics(Some(1))
                .is_err()
        );
        assert!(filtered.execute(1, ctx.task_ctx()).is_err());
    }

    #[test]
    fn batches_of_another_schema_are_refused_when_the_scan_is_planned() {
        let other = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let batch =
            RecordBatch::try_new(other, vec![Arc::new(StringArray::from(vec!["a"]))]).unwrap();
        let error = ReversedStagingMemoryExec::try_new(vec![batch], &schema(), None, None, Some(1))
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Mismatch between schema and batches"),
            "{error}"
        );
    }

    /// A table whose rows are all in staging memory, with the filter
    /// pushdown of `StandardTableProvider`.
    #[derive(Debug)]
    struct StagedTable {
        schema: SchemaRef,
        records: Vec<RecordBatch>,
    }

    #[async_trait::async_trait]
    impl TableProvider for StagedTable {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
            Ok(filters
                .iter()
                .map(|filter| filter_pushdown(filter, &None))
                .collect())
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            let mut plans = Vec::new();
            staging_execution_plans(
                &self.schema,
                &mut plans,
                projection,
                filters,
                limit,
                state,
                staged(&self.records),
                1024,
                None,
            )
            .await?;
            Ok(plans.pop().expect("the staged rows"))
        }
    }

    /// Through SQL and the whole optimizer: a `LIMIT` without an order reads
    /// the newest staged rows, after exact time bounds and before an offset.
    #[tokio::test]
    async fn sql_limit_reads_the_newest_staged_rows() {
        let schema = schema();
        let ctx = SessionContext::new();
        ctx.register_table(
            "t",
            Arc::new(StagedTable {
                schema: schema.clone(),
                records: batches(&schema, &[5, 1, 0, 8, 3, 6], |id| Some(id * 1000)),
            }),
        )
        .unwrap();
        let first_column = |sql: &'static str| {
            let ctx = &ctx;
            async move {
                let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
                batches
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .values()
                            .to_vec()
                    })
                    .collect::<Vec<_>>()
            }
        };

        for (sql, expected) in [
            ("SELECT id FROM t LIMIT 3", vec![22, 21, 20]),
            (
                "SELECT id FROM t WHERE p_timestamp >= '2026-11-30T12:00:10' LIMIT 4",
                vec![22, 21, 20, 19],
            ),
            (
                "SELECT id FROM t WHERE p_timestamp < '2026-11-30T12:00:03' LIMIT 10",
                vec![2, 1, 0],
            ),
            ("SELECT id FROM t LIMIT 2 OFFSET 3", vec![19, 18]),
            ("SELECT count(*) FROM (SELECT id FROM t LIMIT 5)", vec![5]),
            (
                "SELECT count(*) FROM (SELECT id FROM t \
                 WHERE p_timestamp >= '2026-11-30T12:00:20' LIMIT 5)",
                vec![3],
            ),
            // No limit reaches the scan below a sort or an aggregate.
            ("SELECT id FROM t ORDER BY id LIMIT 3", vec![0, 1, 2]),
            ("SELECT count(*) FROM t", vec![23]),
        ] {
            assert_eq!(first_column(sql).await, expected, "{sql}");
        }

        for (sql, limited) in [
            ("SELECT id FROM t LIMIT 3", true),
            (
                "SELECT id FROM t WHERE p_timestamp >= '2026-11-30T12:00:10' LIMIT 4",
                true,
            ),
            ("SELECT id FROM t ORDER BY id LIMIT 3", false),
        ] {
            let plan = ctx
                .sql(sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let display = displayable(plan.as_ref()).indent(true).to_string();
            assert_eq!(
                display.contains("ReversedStagingMemoryExec"),
                limited,
                "{sql}:\n{display}"
            );
            // The exact bound is enforced by the scan itself.
            if limited {
                assert!(!display.contains("FilterExec"), "{sql}:\n{display}");
            }
        }
    }
}

#[cfg(test)]
mod zero_clone_selection_tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
    use datafusion::{
        execution::object_store::ObjectStoreUrl,
        prelude::{Expr, col, lit},
        scalar::ScalarValue,
    };

    use datafusion::{
        common::Statistics,
        datasource::{
            listing::PartitionedFile, physical_plan::ParquetSource, source::DataSourceExec,
        },
        physical_plan::ExecutionPlan,
        prelude::SessionContext,
    };
    use object_store::memory::InMemory;

    use super::{
        ExactTimeFilterPlan, HOT_TIER_CACHE_SCOPE, LocalParquetOrigin, ManifestExt,
        ParquetCachePolicy, ParquetScanSource, SelectedManifestFiles, SmallFileCacheSettings,
        local_immutable_cache_enabled, parquet_scan_plan, parquet_scan_plan_with_cache_options,
        partitioned_files, partitioned_scan_files, truncate_manifest_files_for_limit,
    };
    use crate::catalog::{
        column::{Column, Int64Type, ManifestTimeUnit, StatsProvenance, TypedStatistics},
        manifest::{File, Manifest},
    };
    use crate::event::DEFAULT_TIMESTAMP_KEY;

    type SharedManifest = Option<Arc<Manifest>>;

    fn int_column(name: &str, min: i64, max: i64, provenance: Option<StatsProvenance>) -> Column {
        Column {
            name: name.to_owned(),
            stats: Some(TypedStatistics::Int(Int64Type { min, max })),
            null_count: Some(0),
            uncompressed_size: 0,
            compressed_size: 0,
            stats_provenance: provenance,
        }
    }

    /// A file with an `id` column spanning `[id_min, id_max]` and a certified
    /// millisecond `p_timestamp` column spanning `[ts_min, ts_max]`.
    fn file(
        path: &str,
        rows: u64,
        (id_min, id_max): (i64, i64),
        (ts_min, ts_max): (i64, i64),
    ) -> File {
        File {
            file_path: path.to_owned(),
            num_rows: rows,
            file_size: rows * 10,
            columns: vec![
                int_column(
                    DEFAULT_TIMESTAMP_KEY,
                    ts_min,
                    ts_max,
                    Some(StatsProvenance {
                        complete_row_groups: true,
                        exact_min_max: true,
                        timestamp_unit: Some(ManifestTimeUnit::Millisecond),
                    }),
                ),
                int_column("id", id_min, id_max, None),
            ],
            ..File::default()
        }
    }

    fn manifest(files: Vec<File>) -> SharedManifest {
        Some(Arc::new(Manifest {
            files,
            ..Manifest::default()
        }))
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new(
                DEFAULT_TIMESTAMP_KEY,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("id", DataType::Int64, false),
        ]))
    }

    fn ts_lit(ms: i64) -> Expr {
        lit(ScalarValue::TimestampMillisecond(Some(ms), None))
    }

    /// Snapshot of three manifests (plus a missing one) whose `id` and time
    /// ranges grow with age order: manifest `m`, file `f` covers ids
    /// `[100m + 10f, 100m + 10f + 9]` and the minute `10m + f`.
    fn snapshot_manifests() -> Vec<SharedManifest> {
        let mut manifests = Vec::new();
        for m in 0..3_i64 {
            let files = (0..4_i64)
                .map(|f| {
                    let id = 100 * m + 10 * f;
                    let minute = 60_000 * (10 * m + f);
                    file(
                        &format!("m{m}/f{f}.parquet"),
                        5 + f as u64,
                        (id, id + 9),
                        (minute, minute + 59_999),
                    )
                })
                .collect();
            manifests.push(manifest(files));
            if m == 1 {
                manifests.push(None);
            }
        }
        manifests
    }

    /// The pre-zero-clone selection: deep-clone every file, reverse, prune,
    /// truncate.
    fn cloned_selection(
        manifests: &[SharedManifest],
        filters: &[Expr],
        limit: Option<usize>,
        exact_filter_plan: Option<(&ExactTimeFilterPlan, &SchemaRef)>,
    ) -> Vec<String> {
        let mut files: Vec<File> = manifests
            .iter()
            .flat_map(|manifest| {
                manifest
                    .as_ref()
                    .map(|m| m.files.clone())
                    .unwrap_or_default()
            })
            .rev()
            .collect();
        files.retain(|file| !filters.iter().any(|filter| file.can_be_pruned(filter)));
        truncate_manifest_files_for_limit(&mut files, limit, filters.is_empty(), exact_filter_plan);
        files.into_iter().map(|file| file.file_path).collect()
    }

    fn selected_paths(selected: &SelectedManifestFiles) -> Vec<String> {
        selected
            .files()
            .map(|file| file.file_path.clone())
            .collect()
    }

    /// Whether `file` is the very entry stored in one of `manifests`.
    fn borrowed_from(manifests: &[SharedManifest], file: &File) -> bool {
        manifests.iter().any(|manifest| {
            manifest
                .as_ref()
                .is_some_and(|m| m.files.iter().any(|entry| std::ptr::eq(entry, file)))
        })
    }

    #[test]
    fn selection_borrows_shared_manifests_newest_first_and_releases_them() {
        let cache = snapshot_manifests();
        let selected = SelectedManifestFiles::select(cache.clone(), &[], None, None);

        let expected: Vec<String> = (0..3)
            .rev()
            .flat_map(|m| (0..4).rev().map(move |f| format!("m{m}/f{f}.parquet")))
            .collect();
        assert_eq!(selected_paths(&selected), expected);
        assert_eq!(
            selected_paths(&selected),
            cloned_selection(&cache, &[], None, None)
        );
        assert!(selected.files().all(|file| borrowed_from(&cache, file)));
        // The missing manifest is not retained; present ones are shared, not copied.
        assert_eq!(selected.manifests.len(), 3);
        for manifest in cache.iter().flatten() {
            assert_eq!(Arc::strong_count(manifest), 2);
        }

        drop(selected);
        for manifest in cache.iter().flatten() {
            assert_eq!(Arc::strong_count(manifest), 1);
        }
    }

    #[test]
    fn selection_prunes_across_manifests_like_cloned_selection() {
        let cache = snapshot_manifests();
        let filter_sets = [
            vec![col("id").gt(lit(115_i64))],
            vec![col("id").lt(lit(25_i64))],
            vec![col("id").gt_eq(lit(105_i64)), col("id").lt_eq(lit(219_i64))],
            vec![col("id").gt(lit(10_000_i64))],
            vec![col("unknown").eq(lit(1_i64))],
        ];
        for filters in &filter_sets {
            let selected = SelectedManifestFiles::select(cache.clone(), filters, None, None);
            assert_eq!(
                selected_paths(&selected),
                cloned_selection(&cache, filters, None, None),
                "{filters:?}"
            );
            assert!(selected.files().all(|file| borrowed_from(&cache, file)));
        }
        let pruned = SelectedManifestFiles::select(cache.clone(), &filter_sets[0], None, None);
        assert_eq!(
            selected_paths(&pruned),
            [
                "m2/f3.parquet",
                "m2/f2.parquet",
                "m2/f1.parquet",
                "m2/f0.parquet",
                "m1/f3.parquet",
                "m1/f2.parquet",
                "m1/f1.parquet"
            ]
        );
    }

    #[test]
    fn parallel_prune_preserves_newest_first_order() {
        let per_manifest = SelectedManifestFiles::PARALLEL_PRUNE_MIN_FILES / 2 + 7;
        let cache: Vec<SharedManifest> = (0..3)
            .map(|m| {
                manifest(
                    (0..per_manifest)
                        .map(|f| {
                            let id = (m * per_manifest + f) as i64;
                            file(&format!("m{m}/f{f}.parquet"), 1, (id, id), (0, 0))
                        })
                        .collect(),
                )
            })
            .collect();
        // Keep every third file so the parallel path must keep gaps in order.
        let filters = [col("id").gt(lit(-1_i64))];
        let keep_all = SelectedManifestFiles::select(cache.clone(), &filters, None, None);
        assert!(keep_all.selected.len() >= SelectedManifestFiles::PARALLEL_PRUNE_MIN_FILES);
        assert_eq!(
            selected_paths(&keep_all),
            cloned_selection(&cache, &filters, None, None)
        );

        let upper = (per_manifest * 2) as i64;
        let filters = [col("id").lt(lit(upper))];
        let selected = SelectedManifestFiles::select(cache.clone(), &filters, Some(25), None);
        assert_eq!(
            selected_paths(&selected),
            cloned_selection(&cache, &filters, Some(25), None)
        );
        assert!(selected.files().all(|file| borrowed_from(&cache, file)));
    }

    #[test]
    fn limit_truncation_matches_cloned_selection() {
        let cache = snapshot_manifests();
        let total: usize = 12;
        for limit in [
            None,
            Some(0),
            Some(1),
            Some(8),
            Some(9),
            Some(30),
            Some(10_000),
        ] {
            let selected = SelectedManifestFiles::select(cache.clone(), &[], limit, None);
            assert_eq!(
                selected_paths(&selected),
                cloned_selection(&cache, &[], limit, None),
                "limit {limit:?}"
            );
        }
        // Newest file holds 8 rows, the next 7: LIMIT 9 needs exactly two files.
        assert_eq!(
            SelectedManifestFiles::select(cache.clone(), &[], Some(9), None)
                .files()
                .len(),
            2
        );
        assert_eq!(
            SelectedManifestFiles::select(cache.clone(), &[], None, None)
                .files()
                .len(),
            total
        );

        // Exact time bounds: interior files count toward the limit; with any
        // inexact filter nothing is truncated.
        let schema = schema();
        let exact = vec![col(DEFAULT_TIMESTAMP_KEY).gt_eq(ts_lit(60_000 * 5))];
        let exact_plan = ExactTimeFilterPlan::new(&exact, &None);
        let mixed = vec![exact[0].clone(), col("id").gt(lit(0_i64))];
        let mixed_plan = ExactTimeFilterPlan::new(&mixed, &None);
        for (filters, plan) in [(&exact, &exact_plan), (&mixed, &mixed_plan)] {
            for limit in [Some(1), Some(12), Some(20), None] {
                let selected = SelectedManifestFiles::select(
                    cache.clone(),
                    filters,
                    limit,
                    Some((plan, &schema)),
                );
                assert_eq!(
                    selected_paths(&selected),
                    cloned_selection(&cache, filters, limit, Some((plan, &schema))),
                    "{filters:?} limit {limit:?}"
                );
            }
        }
        let truncated = SelectedManifestFiles::select(
            cache.clone(),
            &exact,
            Some(12),
            Some((&exact_plan, &schema)),
        );
        assert_eq!(
            selected_paths(&truncated),
            ["m2/f3.parquet", "m2/f2.parquet"]
        );
        let untruncated = SelectedManifestFiles::select(
            cache.clone(),
            &mixed,
            Some(12),
            Some((&mixed_plan, &schema)),
        );
        assert!(untruncated.files().len() > 2);
    }

    #[test]
    fn into_files_moves_unshared_entries_and_clones_only_shared_survivors() {
        let cache = snapshot_manifests();
        let path_ptr = |manifests: &[SharedManifest], path: &str| {
            manifests
                .iter()
                .flatten()
                .flat_map(|m| &m.files)
                .find(|file| file.file_path == path)
                .map(|file| file.file_path.as_ptr())
                .unwrap()
        };
        let newest_ptr = path_ptr(&cache, "m2/f3.parquet");
        let shared_ptr = path_ptr(&cache, "m0/f0.parquet");

        // Shared with the cache: only the surviving entry is cloned and the
        // cached manifests are left intact.
        let filters = [col("id").lt(lit(10_i64))];
        let files = SelectedManifestFiles::select(cache.clone(), &filters, None, None).into_files();
        let paths: Vec<&str> = files.iter().map(|f| f.file_path.as_str()).collect();
        assert_eq!(paths, ["m0/f0.parquet"]);
        assert_ne!(files[0].file_path.as_ptr(), shared_ptr);
        assert_eq!(path_ptr(&cache, "m0/f0.parquet"), shared_ptr);
        for manifest in cache.iter().flatten() {
            assert_eq!(Arc::strong_count(manifest), 1);
        }

        // Held only by the selection: entries are moved out, not cloned.
        let filters = [col("id").gt_eq(lit(220_i64))];
        let files = SelectedManifestFiles::select(cache, &filters, None, None).into_files();
        let paths: Vec<&str> = files.iter().map(|f| f.file_path.as_str()).collect();
        assert_eq!(paths, ["m2/f3.parquet", "m2/f2.parquet"]);
        assert_eq!(files[0].file_path.as_ptr(), newest_ptr);
    }

    #[test]
    fn borrowed_partitioning_matches_owned_partitioning() {
        let cache = snapshot_manifests();
        let schema = schema();
        let selected = SelectedManifestFiles::select(cache.clone(), &[], None, None);
        let borrowed: Vec<&File> = selected.files().collect();
        let owned: Vec<File> = borrowed.iter().map(|file| (*file).clone()).collect();

        let (borrowed_groups, borrowed_stats, borrowed_ordered) =
            partitioned_scan_files(&schema, &None, borrowed, 3, false, DEFAULT_TIMESTAMP_KEY);
        let (owned_groups, owned_stats, owned_ordered) =
            partitioned_files(&schema, &None, owned, 3, false, DEFAULT_TIMESTAMP_KEY);

        let describe = |groups: &[Vec<datafusion::datasource::listing::PartitionedFile>]| {
            groups
                .iter()
                .map(|group| {
                    group
                        .iter()
                        .map(|pf| {
                            (
                                pf.object_meta.location.to_string(),
                                pf.object_meta.size,
                                pf.statistics.as_deref().cloned(),
                            )
                        })
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(describe(&borrowed_groups), describe(&owned_groups));
        assert_eq!(borrowed_stats, owned_stats);
        assert_eq!(borrowed_ordered, owned_ordered);
        assert_eq!(borrowed_stats.num_rows.get_value(), Some(&(12 * 5 + 3 * 6)));
    }

    fn settings(budget: usize, enabled: bool) -> SmallFileCacheSettings {
        SmallFileCacheSettings {
            storage_scope: 0x1000,
            budget,
            enabled,
            local_validation:
                super::super::small_file_cache::LocalValidationMode::InProcessInvalidation,
        }
    }

    #[test]
    fn parquet_cache_policy_separates_scan_sources() {
        use super::super::small_file_cache::{
            LocalValidationMode, ParquetCachePolicy as CachePolicy,
        };

        let local = ObjectStoreUrl::parse("file:///").unwrap();
        let s3 = ObjectStoreUrl::parse("s3://bucket").unwrap();
        let gcs = ObjectStoreUrl::parse("gs://bucket").unwrap();
        let azure = ObjectStoreUrl::parse("az://container").unwrap();
        let budget = 64 << 20;

        // Staging leases are never cached, whatever the store URL, and never
        // consult the server settings.
        for url in [&local, &s3, &gcs] {
            let policy = ParquetCachePolicy::classify(ParquetScanSource::Staging, url);
            assert_eq!(policy, ParquetCachePolicy::Bypass);
            assert_eq!(
                policy.into_small_file_cache_policy(|| panic!("staging read cache settings")),
                CachePolicy::Bypass
            );
        }

        // Hot-tier files are immutable local files regardless of the URL.
        for url in [&local, &s3] {
            assert_eq!(
                ParquetCachePolicy::classify(ParquetScanSource::HotTier, url),
                ParquetCachePolicy::LocalImmutable(LocalParquetOrigin::HotTier)
            );
        }
        assert_eq!(
            ParquetCachePolicy::classify(ParquetScanSource::Published, &local),
            ParquetCachePolicy::LocalImmutable(LocalParquetOrigin::LocalStore)
        );
        for url in [&s3, &gcs, &azure] {
            let policy = ParquetCachePolicy::classify(ParquetScanSource::Published, url);
            assert_eq!(policy, ParquetCachePolicy::Remote);
            assert_eq!(
                policy.into_small_file_cache_policy(|| settings(budget, true)),
                CachePolicy::Remote {
                    scope: 0x1000,
                    budget,
                }
            );
            assert_eq!(
                policy.into_small_file_cache_policy(|| settings(budget, false)),
                CachePolicy::Bypass
            );
            assert_eq!(
                policy.into_small_file_cache_policy(|| settings(0, true)),
                CachePolicy::Bypass
            );
        }

        // Local immutable files map to `small_file_cache::ParquetCachePolicy::LocalImmutable`
        // with their own scope and `Stat` validation for HotTier copies.
        for (origin, scope, validation) in [
            (
                LocalParquetOrigin::LocalStore,
                0x1000,
                LocalValidationMode::InProcessInvalidation,
            ),
            (
                LocalParquetOrigin::HotTier,
                HOT_TIER_CACHE_SCOPE,
                LocalValidationMode::Stat,
            ),
        ] {
            assert!(local_immutable_cache_enabled(origin));
            let policy = ParquetCachePolicy::LocalImmutable(origin);
            assert_eq!(
                policy.into_small_file_cache_policy(|| settings(budget, true)),
                CachePolicy::local_immutable(scope, budget, validation)
            );
            assert_eq!(
                policy.into_small_file_cache_policy(|| settings(0, true)),
                CachePolicy::Bypass
            );
            assert_eq!(
                policy.into_small_file_cache_policy(|| settings(budget, false)),
                CachePolicy::Bypass
            );
        }
        assert_ne!(HOT_TIER_CACHE_SCOPE % std::mem::align_of::<usize>(), 0);
    }

    #[test]
    fn cache_options_compat_routes_local_and_remote_policies() {
        use super::super::small_file_cache::{
            LocalValidationMode, ParquetCachePolicy as CachePolicy,
        };

        for url in ["file:///", "s3://bucket", "gs://bucket", "az://container"] {
            let object_store_url = ObjectStoreUrl::parse(url).unwrap();
            for (budget, enabled) in [(1 << 20, true), (0, true), (1 << 20, false)] {
                let policy =
                    ParquetCachePolicy::classify(ParquetScanSource::Published, &object_store_url)
                        .into_small_file_cache_policy(|| settings(budget, enabled));
                let expected = if !enabled || budget == 0 {
                    CachePolicy::Bypass
                } else if url == "file:///" {
                    CachePolicy::local_immutable(
                        0x1000,
                        budget,
                        LocalValidationMode::InProcessInvalidation,
                    )
                } else {
                    CachePolicy::Remote {
                        scope: 0x1000,
                        budget,
                    }
                };
                assert_eq!(policy, expected, "{url}");
            }
        }
    }

    fn installs_small_file_cache(plan: &Arc<dyn ExecutionPlan>) -> bool {
        let exec = plan
            .downcast_ref::<DataSourceExec>()
            .expect("parquet scans are DataSourceExec");
        let (_, source) = exec
            .downcast_to_file_source::<ParquetSource>()
            .expect("parquet source");
        source
            .parquet_file_reader_factory()
            .is_some_and(|factory| format!("{factory:?}").starts_with("SmallFileReaderFactory"))
    }

    #[tokio::test]
    async fn staging_scans_never_install_the_small_file_cache() {
        let schema = schema();
        let url = ObjectStoreUrl::parse("s3://staging-cache-check").unwrap();
        let ctx = SessionContext::new();
        ctx.register_object_store(url.as_ref(), Arc::new(InMemory::new()));
        let state = ctx.state();
        let files = || {
            vec![
                (0..3)
                    .map(|i| PartitionedFile::new(format!("s/{i}.parquet"), 128))
                    .collect::<Vec<_>>(),
            ]
        };

        // Control: a remote published scan with the cache enabled installs it.
        let remote = parquet_scan_plan_with_cache_options(
            schema.clone(),
            url.clone(),
            files(),
            Statistics::new_unknown(&schema),
            None,
            &[],
            None,
            &state,
            1024,
            (0x1000, 1 << 20, true),
        )
        .await
        .unwrap();
        assert!(installs_small_file_cache(&remote));

        // Staging leases on the same store never do.
        for url in [url, ObjectStoreUrl::local_filesystem()] {
            let staging = parquet_scan_plan(
                schema.clone(),
                url,
                files(),
                Statistics::new_unknown(&schema),
                None,
                &[],
                None,
                &state,
                1024,
                ParquetScanSource::Staging,
            )
            .await
            .unwrap();
            assert!(!installs_small_file_cache(&staging));
        }
    }
}

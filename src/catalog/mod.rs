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

use std::{collections::HashMap, sync::Arc};

use chrono::{DateTime, Local, NaiveDate, NaiveTime, Utc};
use column::Column;
use manifest::Manifest;
use rayon::prelude::*;
use relative_path::RelativePathBuf;
use snapshot::ManifestItem;
use std::io::Error as IOError;
use tracing::error;

use crate::{
    event::DEFAULT_TIMESTAMP_KEY,
    handlers::{
        self,
        http::{base_path_without_preceding_slash, cluster::for_each_live_node, modal::NodeType},
    },
    metrics::{EVENTS_INGESTED_DATE, EVENTS_INGESTED_SIZE_DATE, EVENTS_STORAGE_SIZE_DATE},
    option::Mode,
    parseable::{DEFAULT_TENANT, PARSEABLE},
    query::PartialTimeFilter,
    stats::{event_labels_date, get_current_stats, storage_size_labels_date, update_deleted_stats},
    storage::{
        ObjectStorage, ObjectStorageError, ObjectStoreFormat,
        object_storage::{manifest_segment_matches, own_manifest_file_name},
    },
};
pub use manifest::create_from_parquet_file;

pub mod column;
pub mod manifest;
pub mod snapshot;
pub trait Snapshot {
    fn manifests(&self, time_predicates: &[PartialTimeFilter]) -> Vec<ManifestItem>;
}

pub trait ManifestFile {
    #[allow(unused)]
    fn file_name(&self) -> &str;
    #[allow(unused)]
    fn ingestion_size(&self) -> u64;
    #[allow(unused)]
    fn file_size(&self) -> u64;
    fn num_rows(&self) -> u64;
    fn columns(&self) -> &[Column];
}

impl ManifestFile for manifest::File {
    fn file_name(&self) -> &str {
        &self.file_path
    }

    fn ingestion_size(&self) -> u64 {
        self.ingestion_size
    }

    fn file_size(&self) -> u64 {
        self.file_size
    }

    fn num_rows(&self) -> u64 {
        self.num_rows
    }

    fn columns(&self) -> &[Column] {
        self.columns.as_slice()
    }
}

fn get_file_bounds(
    file: &manifest::File,
    partition_column: String,
) -> (DateTime<Utc>, DateTime<Utc>) {
    match file
        .columns()
        .iter()
        .find(|col| col.name == partition_column)
        .unwrap()
        .stats
        .as_ref()
        .unwrap()
    {
        column::TypedStatistics::Int(stats) => (
            DateTime::from_timestamp_millis(stats.min).unwrap(),
            DateTime::from_timestamp_millis(stats.max).unwrap(),
        ),
        _ => unreachable!(),
    }
}

pub async fn update_snapshot(
    stream_name: &str,
    changes: Vec<manifest::File>,
    tenant_id: &Option<String>,
) -> Result<(), ObjectStorageError> {
    if changes.is_empty() {
        return Ok(());
    }

    let mut meta: ObjectStoreFormat = serde_json::from_slice(
        &PARSEABLE
            .metastore
            .get_stream_json(stream_name, false, tenant_id, false)
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?,
    )?;
    let partition_groups = group_changes_by_partition(changes, &meta.time_partition);

    let new_manifest_entries =
        process_partition_groups(partition_groups, &mut meta, stream_name, tenant_id).await?;

    finalize_snapshot_update(meta, new_manifest_entries, stream_name, tenant_id).await
}

/// Groups manifest file changes by time partitions using Rayon for parallel processing
fn group_changes_by_partition(
    changes: Vec<manifest::File>,
    time_partition: &Option<String>,
) -> HashMap<(DateTime<Utc>, DateTime<Utc>), Vec<manifest::File>> {
    if changes.len() < 128 {
        let mut acc = HashMap::<(DateTime<Utc>, DateTime<Utc>), Vec<manifest::File>>::new();
        for change in changes {
            let lower_bound = calculate_time_bound(&change, time_partition);
            let partition_bounds = create_partition_bounds(lower_bound);
            acc.entry(partition_bounds).or_default().push(change);
        }
        return acc;
    }
    changes
        .into_par_iter()
        .map(|change| {
            let lower_bound = calculate_time_bound(&change, time_partition);
            let partition_bounds = create_partition_bounds(lower_bound);
            (partition_bounds, change)
        })
        .fold(
            HashMap::<(DateTime<Utc>, DateTime<Utc>), Vec<manifest::File>>::new,
            |mut acc, (key, change)| {
                acc.entry(key).or_default().push(change);
                acc
            },
        )
        .reduce(
            HashMap::<(DateTime<Utc>, DateTime<Utc>), Vec<manifest::File>>::new,
            |mut acc, map| {
                for (key, mut changes) in map {
                    acc.entry(key).or_default().append(&mut changes);
                }
                acc
            },
        )
}

/// Calculates the time bound for a manifest file based on partition configuration
fn calculate_time_bound(change: &manifest::File, time_partition: &Option<String>) -> DateTime<Utc> {
    match time_partition {
        Some(time_partition) => {
            let (lower_bound, _) = get_file_bounds(change, time_partition.to_string());
            lower_bound
        }
        None => {
            let (lower_bound, _) = get_file_bounds(change, DEFAULT_TIMESTAMP_KEY.to_string());
            lower_bound
        }
    }
}

/// Creates daily partition bounds from a given datetime
fn create_partition_bounds(lower_bound: DateTime<Utc>) -> (DateTime<Utc>, DateTime<Utc>) {
    let partition_lower = lower_bound.date_naive().and_time(NaiveTime::MIN).and_utc();
    let partition_upper = partition_lower
        .date_naive()
        .and_time(
            NaiveTime::from_num_seconds_from_midnight_opt(23 * 3600 + 59 * 60 + 59, 999_999_999)
                .unwrap_or_else(|| NaiveTime::from_hms_opt(23, 59, 59).unwrap()),
        )
        .and_utc();
    (partition_lower, partition_upper)
}

/// Extracts statistics from live metrics for a given partition date
fn extract_partition_metrics(
    stream_name: &str,
    partition_lower: DateTime<Utc>,
    tenant_id: &str,
) -> (u64, u64, u64) {
    let date_str = partition_lower.date_naive().to_string();
    let event_labels = event_labels_date(stream_name, "json", &date_str, tenant_id);
    let storage_labels = storage_size_labels_date(stream_name, &date_str, tenant_id);

    let events_ingested = EVENTS_INGESTED_DATE
        .get_metric_with_label_values(&event_labels)
        .map(|metric| metric.get())
        .unwrap_or(0);

    let ingestion_size = EVENTS_INGESTED_SIZE_DATE
        .get_metric_with_label_values(&event_labels)
        .map(|metric| metric.get())
        .unwrap_or(0);

    let storage_size = EVENTS_STORAGE_SIZE_DATE
        .get_metric_with_label_values(&storage_labels)
        .map(|metric| metric.get())
        .unwrap_or(0);

    (events_ingested, ingestion_size, storage_size)
}

/// Processes all partition groups and returns new manifest entries
async fn process_partition_groups(
    partition_groups: HashMap<(DateTime<Utc>, DateTime<Utc>), Vec<manifest::File>>,
    meta: &mut ObjectStoreFormat,
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<Vec<snapshot::ManifestItem>, ObjectStorageError> {
    let mut new_manifest_entries = Vec::new();

    for ((partition_lower, _partition_upper), partition_changes) in partition_groups {
        let (events_ingested, ingestion_size, storage_size) = extract_partition_metrics(
            stream_name,
            partition_lower,
            tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
        );

        let manifest_entry = process_single_partition(
            partition_lower,
            partition_changes,
            meta,
            stream_name,
            events_ingested,
            ingestion_size,
            storage_size,
            tenant_id,
        )
        .await?;

        if let Some(entry) = manifest_entry {
            new_manifest_entries.push(entry);
        }
    }

    Ok(new_manifest_entries)
}

/// Processes a single partition and returns a new manifest entry if created
#[allow(clippy::too_many_arguments)]
async fn process_single_partition(
    partition_lower: DateTime<Utc>,
    partition_changes: Vec<manifest::File>,
    meta: &mut ObjectStoreFormat,
    stream_name: &str,
    events_ingested: u64,
    ingestion_size: u64,
    storage_size: u64,
    tenant_id: &Option<String>,
) -> Result<Option<snapshot::ManifestItem>, ObjectStorageError> {
    // Match on BOTH the time window and manifest ownership. Matching on time alone (and
    // checking ownership separately afterwards) meant that when another writer's entry
    // occupied the first overlapping slot, this writer failed the ownership check, fell
    // through to `create_manifest`, and appended a fresh entry every sync while overwriting
    // its own manifest with only that sync's files — inflating the snapshot and orphaning
    // every earlier parquet (issue #1739). Folding ownership into the lookup makes a writer
    // find its own entry and update it in place; a hostname change now costs one extra entry
    // once, not one per sync.
    let own_manifest = own_manifest_file_name();
    let pos = meta.snapshot.manifest_list.iter().position(|item| {
        item.time_lower_bound <= partition_lower
            && partition_lower < item.time_upper_bound
            && manifest_segment_matches(&item.manifest_path, &own_manifest)
    });

    if let Some(pos) = pos {
        handle_existing_partition(
            pos,
            partition_changes,
            stream_name,
            meta,
            events_ingested,
            ingestion_size,
            storage_size,
            partition_lower,
            tenant_id,
        )
        .await
    } else {
        // Create new manifest for new partition
        create_manifest(
            partition_lower,
            partition_changes,
            stream_name,
            false,
            meta.clone(),
            events_ingested,
            ingestion_size,
            storage_size,
            tenant_id,
        )
        .await
    }
}

/// Handles updating an existing partition in the manifest list
#[allow(clippy::too_many_arguments)]
async fn handle_existing_partition(
    pos: usize,
    partition_changes: Vec<manifest::File>,
    stream_name: &str,
    meta: &mut ObjectStoreFormat,
    events_ingested: u64,
    ingestion_size: u64,
    storage_size: u64,
    partition_lower: DateTime<Utc>,
    tenant_id: &Option<String>,
) -> Result<Option<snapshot::ManifestItem>, ObjectStorageError> {
    let manifests = &mut meta.snapshot.manifest_list;

    // `pos` already guarantees this entry is ours (see the lookup predicate), so the only
    // question left is whether the manifest object still exists on the store.
    if let Some(mut manifest) = PARSEABLE
        .metastore
        .get_manifest(
            stream_name,
            manifests[pos].time_lower_bound,
            manifests[pos].time_upper_bound,
            Some(manifests[pos].manifest_path.clone()),
            tenant_id,
        )
        .await
        .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?
    {
        // Update existing manifest
        manifest.apply_changes(partition_changes);
        PARSEABLE
            .metastore
            .put_manifest(
                &manifest,
                stream_name,
                manifests[pos].time_lower_bound,
                manifests[pos].time_upper_bound,
                tenant_id,
            )
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

        manifests[pos].events_ingested = events_ingested;
        manifests[pos].ingestion_size = ingestion_size;
        manifests[pos].storage_size = storage_size;
        Ok(None)
    } else {
        // Manifest not found on the store, create a new one
        create_manifest(
            partition_lower,
            partition_changes,
            stream_name,
            false,
            meta.clone(),
            events_ingested,
            ingestion_size,
            storage_size,
            tenant_id,
        )
        .await
    }
}

/// Finalizes the snapshot update by adding new entries and updating metadata
async fn finalize_snapshot_update(
    mut meta: ObjectStoreFormat,
    new_manifest_entries: Vec<snapshot::ManifestItem>,
    stream_name: &str,
    tenant_id: &Option<String>,
) -> Result<(), ObjectStorageError> {
    // Add all new manifest entries to the snapshot
    meta.snapshot.manifest_list.extend(new_manifest_entries);

    let stats = get_current_stats(stream_name, "json", tenant_id);
    if let Some(stats) = stats {
        meta.stats = stats;
    }
    PARSEABLE
        .metastore
        .put_stream_json(&meta, stream_name, tenant_id)
        .await
        .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn create_manifest(
    lower_bound: DateTime<Utc>,
    changes: Vec<manifest::File>,
    stream_name: &str,
    update_snapshot: bool,
    mut meta: ObjectStoreFormat,
    events_ingested: u64,
    ingestion_size: u64,
    storage_size: u64,
    tenant_id: &Option<String>,
) -> Result<Option<snapshot::ManifestItem>, ObjectStorageError> {
    let lower_bound = lower_bound.date_naive().and_time(NaiveTime::MIN).and_utc();
    let upper_bound = lower_bound
        .date_naive()
        .and_time(
            NaiveTime::from_num_seconds_from_midnight_opt(23 * 3600 + 59 * 60 + 59, 999_999_999)
                .ok_or(IOError::other("Failed to create upper bound for manifest"))?,
        )
        .and_utc();

    let manifest = Manifest {
        files: changes,
        ..Manifest::default()
    };
    let mut first_event_at = PARSEABLE
        .get_stream(stream_name, tenant_id)?
        .get_first_event();
    if first_event_at.is_none()
        && let Some(first_event) = manifest.files.first()
    {
        let time_partition = &meta.time_partition;
        let lower_bound = match time_partition {
            Some(time_partition) => {
                let (lower_bound, _) = get_file_bounds(first_event, time_partition.to_string());
                lower_bound
            }
            None => {
                let (lower_bound, _) =
                    get_file_bounds(first_event, DEFAULT_TIMESTAMP_KEY.to_string());
                lower_bound
            }
        };
        first_event_at = Some(lower_bound.with_timezone(&Local).to_rfc3339());
        match PARSEABLE.get_stream(stream_name, tenant_id) {
            Ok(stream) => stream.set_first_event_at(first_event_at.as_ref().unwrap()),
            Err(err) => error!(
                "Failed to update first_event_at in streaminfo for stream {stream_name:?}, error = {err:?}"
            ),
        }
    }

    PARSEABLE
        .metastore
        .put_manifest(&manifest, stream_name, lower_bound, upper_bound, tenant_id)
        .await
        .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

    let path_url = &PARSEABLE
        .metastore
        .get_manifest_path(stream_name, lower_bound, upper_bound, tenant_id)
        .await
        .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

    let new_snapshot_entry = snapshot::ManifestItem {
        manifest_path: path_url.to_owned(),
        time_lower_bound: lower_bound,
        time_upper_bound: upper_bound,
        events_ingested,
        ingestion_size,
        storage_size,
    };

    if update_snapshot {
        let mut manifests = meta.snapshot.manifest_list;
        manifests.push(new_snapshot_entry.clone());
        meta.snapshot.manifest_list = manifests;
        let stats = get_current_stats(stream_name, "json", tenant_id);
        if let Some(stats) = stats {
            meta.stats = stats;
        }
        meta.first_event_at = first_event_at;

        PARSEABLE
            .metastore
            .put_stream_json(&meta, stream_name, tenant_id)
            .await
            .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?;

        Ok(None)
    } else {
        Ok(Some(new_snapshot_entry))
    }
}

/// An ingestor resolves the retention cleanup request to the default tenant:
/// the request authenticates with the node token, whose user has no tenant.
/// Until a tenant can be sent with authority, only the default tenant's
/// cleanup can be forwarded.
pub(crate) fn ingestor_cleanup_reaches_tenant(tenant_id: &Option<String>) -> bool {
    tenant_id
        .as_deref()
        .is_none_or(|tenant| tenant.is_empty() || tenant == DEFAULT_TENANT)
}

/// Validates that `raw` is a strict `YYYY-MM-DD` calendar date string.
/// Rejects empty strings, prefixes like `date=`, extra path segments, non-ASCII,
/// and invalid calendar dates such as `2025-02-30`.
pub fn validate_retention_date(raw: &str) -> Result<NaiveDate, String> {
    let bytes = raw.as_bytes();
    if bytes.len() != 10
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !bytes[..4].iter().all(u8::is_ascii_digit)
        || !bytes[5..7].iter().all(u8::is_ascii_digit)
        || !bytes[8..10].iter().all(u8::is_ascii_digit)
    {
        return Err(format!(
            "invalid retention date '{raw}': expected strict YYYY-MM-DD format"
        ));
    }
    NaiveDate::parse_from_str(raw, "%Y-%m-%d").map_err(|_| {
        format!("invalid retention date '{raw}': expected a valid YYYY-MM-DD calendar date")
    })
}

/// Validates every entry in `dates` as a strict `YYYY-MM-DD` calendar date and
/// returns the canonical `date=YYYY-MM-DD` partition segment names.
pub fn retention_date_segments(dates: &[String]) -> Result<Vec<String>, String> {
    dates
        .iter()
        .map(|raw| {
            let parsed = validate_retention_date(raw)?;
            Ok(format!("date={}", parsed.format("%Y-%m-%d")))
        })
        .collect()
}

/// Matches a manifest's path against exact `date=YYYY-MM-DD` path segments rather
/// than arbitrary substring containment (which allowed `""` or partial dates to
/// wipe unrelated manifests).
pub fn manifest_matches_retention_segments(manifest_path: &str, date_segments: &[String]) -> bool {
    manifest_path
        .split('/')
        .any(|segment| date_segments.iter().any(|target| segment == target))
}

pub async fn remove_manifest_from_snapshot(
    storage: &Arc<dyn ObjectStorage>,
    stream_name: &str,
    dates: Vec<String>,
    tenant_id: &Option<String>,
) -> Result<(), ObjectStorageError> {
    if !dates.is_empty() {
        let date_segments = retention_date_segments(&dates).map_err(ObjectStorageError::Custom)?;
        // get current snapshot
        let mut meta: ObjectStoreFormat = serde_json::from_slice(
            &PARSEABLE
                .metastore
                .get_stream_json(stream_name, false, tenant_id, false)
                .await
                .map_err(|e| ObjectStorageError::MetastoreError(Box::new(e.to_detail())))?,
        )?;

        let meta_for_stats = meta.clone();
        update_deleted_stats(
            storage,
            stream_name,
            meta_for_stats,
            dates.clone(),
            tenant_id,
        )
        .await?;
        let manifests = &mut meta.snapshot.manifest_list;
        // Filter out items whose exact date partition segment matches any validated retention date
        manifests.retain(|item| {
            !manifest_matches_retention_segments(&item.manifest_path, &date_segments)
        });
        PARSEABLE
            .get_stream(stream_name, tenant_id)?
            .reset_first_event_at();
        meta.first_event_at = None;
        storage
            .put_snapshot(stream_name, meta.snapshot, tenant_id)
            .await?;
    }

    if !dates.is_empty() && matches!(PARSEABLE.options.mode, Mode::Query | Mode::Prism) {
        if !ingestor_cleanup_reaches_tenant(tenant_id) {
            error!(
                "Retention for stream {stream_name} of tenant {tenant_id:?} cannot clean up ingestor snapshots: \
                 the cleanup request can't carry a tenant, so ingestors would prune the default tenant's stream instead"
            );
            return Ok(());
        }
        let stream_name_clone = stream_name.to_string();
        let dates_clone = dates.clone();

        // only ingestors' snapshots contain the manifest paths, so we need to send the retention cleanup request to all ingestors
        // querier does not have /retention/cleanup endpoint, but it does not need to receive the request since it does not have the manifest paths in its snapshot
        let _ = for_each_live_node(tenant_id, move |ingestor| {
            let stream_name = stream_name_clone.clone();
            let dates = dates_clone.clone();
            async move {
                if ingestor.node_type != NodeType::Ingestor {
                    return Ok::<(), ObjectStorageError>(());
                }

                let url = format!(
                    "{}{}/logstream/{}/retention/cleanup",
                    ingestor.domain_name,
                    base_path_without_preceding_slash(),
                    stream_name
                );
                handlers::http::cluster::send_retention_cleanup_request(&url, ingestor, &dates)
                    .await?;
                Ok::<(), ObjectStorageError>(())
            }
        })
        .await
        .map_err(|e| tracing::error!("{e}"));
    }

    Ok(())
}

/// Partition the path to which this manifest belongs.
/// Useful when uploading the manifest file.
pub fn partition_path(
    stream: &str,
    lower_bound: DateTime<Utc>,
    upper_bound: DateTime<Utc>,
    tenant_id: &Option<String>,
) -> RelativePathBuf {
    let root = tenant_id
        .as_deref()
        .filter(|t| !t.is_empty() && *t != crate::parseable::DEFAULT_TENANT)
        .unwrap_or("");
    let lower = lower_bound.date_naive().format("%Y-%m-%d").to_string();
    let upper = upper_bound.date_naive().format("%Y-%m-%d").to_string();
    if lower == upper {
        RelativePathBuf::from_iter([root, stream, &format!("date={lower}")])
    } else {
        RelativePathBuf::from_iter([root, stream, &format!("date={lower}:{upper}")])
    }
}

#[cfg(test)]
mod ingestor_cleanup_tests {
    use super::{
        ingestor_cleanup_reaches_tenant, manifest_matches_retention_segments,
        retention_date_segments, validate_retention_date,
    };
    use crate::parseable::DEFAULT_TENANT;
    use chrono::NaiveDate;

    #[test]
    fn only_the_default_tenant_is_forwarded() {
        assert!(ingestor_cleanup_reaches_tenant(&None));
        assert!(ingestor_cleanup_reaches_tenant(&Some(
            DEFAULT_TENANT.to_owned()
        )));
        assert!(ingestor_cleanup_reaches_tenant(&Some(String::new())));
        assert!(!ingestor_cleanup_reaches_tenant(&Some("acme".to_owned())));
    }

    #[test]
    fn retention_date_validation_enforces_strict_calendar_format() {
        assert_eq!(
            validate_retention_date("2025-01-15").unwrap(),
            NaiveDate::from_ymd_opt(2025, 1, 15).unwrap()
        );
        assert_eq!(
            validate_retention_date("2024-02-29").unwrap(),
            NaiveDate::from_ymd_opt(2024, 2, 29).unwrap()
        );

        for invalid in [
            "",
            " ",
            "/",
            "2025",
            "2025-01",
            "2025-1-5",
            "2025-02-29",
            "2025-02-30",
            "2025-13-01",
            "date=2025-01-15",
            "../2025-01-15",
            "2025-01-15/extra",
            "2025-01-15 ",
        ] {
            assert!(
                validate_retention_date(invalid).is_err(),
                "expected invalid retention date to be rejected: {invalid:?}"
            );
        }
    }

    #[test]
    fn manifest_matching_uses_exact_date_segment_not_substring() {
        let segments = retention_date_segments(&["2025-01-15".to_owned()]).unwrap();
        assert_eq!(segments, vec!["date=2025-01-15"]);

        // Exact date segment matches.
        assert!(manifest_matches_retention_segments(
            "s3://bucket/my-stream/date=2025-01-15/manifest.json.zst",
            &segments,
        ));
        // A stream literally named after the date with a different partition date must NOT match.
        assert!(!manifest_matches_retention_segments(
            "s3://bucket/2025-01-15/date=2025-02-01/manifest.json.zst",
            &segments,
        ));
        // Different date segment must NOT match.
        assert!(!manifest_matches_retention_segments(
            "s3://bucket/my-stream/date=2025-01-16/manifest.json.zst",
            &segments,
        ));
        // Range or suffixed segment must NOT match by substring.
        assert!(!manifest_matches_retention_segments(
            "s3://bucket/my-stream/date=2025-01-150/manifest.json.zst",
            &segments,
        ));
    }
}

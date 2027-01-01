/*
 * Parseable Server (C) 2022 - 2027 Parseable, Inc.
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
    collections::{BTreeMap, BTreeSet},
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use chrono::{DateTime, Days, Timelike, Utc};
use futures_util::{StreamExt, stream};
use relative_path::RelativePathBuf;
use serde::{Deserialize, Serialize};
use tracing::{debug, error, warn};

use crate::{
    handlers::http::{
        cluster::{get_node_info, utils::check_liveness},
        modal::{NodeMetadata, NodeType, query_server::QUERIER_META},
    },
    option::Mode,
    parseable::{DEFAULT_TENANT, PARSEABLE},
    storage::{
        ObjectStorageError, STREAM_ROOT_DIRECTORY, StreamType,
        field_stats::{DATASET_STATS_STREAM_NAME, ensure_dataset_stats_stream},
        field_stats_worker::{
            DatasetStatsFile, DatasetStatsJob, DatasetStatsJobState, execute_local_job,
        },
    },
    tenants::TENANT_METADATA,
    utils::{extract_datetime, get_hash},
};

const SCAN_INTERVAL: Duration = Duration::from_secs(60);
pub const DATASET_STATS_SAFETY_DELAY_MINUTES: i64 = 3;
pub const DATASET_STATS_RECOVERY_LOOKBACK_MINUTES: i64 = 10;
const JOB_LEASE: Duration = Duration::from_secs(5 * 60);
const MAX_CONCURRENT_STREAM_SCANS: usize = 16;
static SCAN_RUNNING: AtomicBool = AtomicBool::new(false);

#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamCheckpoint {
    pub latest_processed_minute: Option<DateTime<Utc>>,
    #[serde(default)]
    pub latest_scanned_minute: Option<DateTime<Utc>>,
    pub minutes: BTreeMap<String, BTreeSet<String>>,
    #[serde(default)]
    pub pending: BTreeMap<String, PendingStatsJob>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingStatsJob {
    pub job_id: String,
    pub minute: DateTime<Utc>,
    pub files: Vec<DatasetStatsFile>,
}

pub fn start_dataset_stats_scheduler() {
    if !PARSEABLE.options.collect_dataset_stats {
        return;
    }
    tokio::spawn(async {
        sleep_until_next_minute().await;
        let mut interval = tokio::time::interval(SCAN_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            if SCAN_RUNNING.swap(true, Ordering::AcqRel) {
                continue;
            }
            if let Err(error) = scan().await {
                error!("Dataset-stats scan failed: {error}");
            }
            SCAN_RUNNING.store(false, Ordering::Release);
        }
    });
}

async fn sleep_until_next_minute() {
    let seconds = 60 - u64::from(Utc::now().second());
    tokio::time::sleep(Duration::from_secs(seconds)).await;
}

async fn scan() -> anyhow::Result<()> {
    if !is_elected_coordinator().await? {
        return Ok(());
    }
    let tenants = PARSEABLE
        .list_tenants()
        .map(|values| values.into_iter().map(Some).collect())
        .unwrap_or_else(|| vec![None]);
    let mut work = Vec::new();
    for tenant_id in tenants {
        if tenant_id
            .as_deref()
            .is_some_and(|tenant| TENANT_METADATA.is_workspace_suspended(tenant))
        {
            continue;
        }
        ensure_dataset_stats_stream(&tenant_id).await?;
        for dataset in PARSEABLE.streams.list(&tenant_id) {
            let Ok(stream) = PARSEABLE.get_stream(&dataset, &tenant_id) else {
                continue;
            };
            if !stream.is_deleting() && stream.get_stream_type() != StreamType::Internal {
                work.push((tenant_id.clone(), dataset));
            }
        }
    }
    stream::iter(work).for_each_concurrent(MAX_CONCURRENT_STREAM_SCANS, |(tenant_id, dataset)| async move {
        if let Err(error) = scan_dataset(&dataset, &tenant_id).await {
            warn!(dataset, tenant = ?tenant_id, "Dataset-stats stream scan failed: {error}");
        }
    }).await;
    Ok(())
}

async fn is_elected_coordinator() -> anyhow::Result<bool> {
    if PARSEABLE.options.mode == Mode::All {
        return Ok(true);
    }
    let Some(local) = QUERIER_META.get() else {
        return Ok(false);
    };
    let nodes: Vec<NodeMetadata> = get_node_info(NodeType::Querier, &None).await?;
    let mut live = stream::iter(nodes)
        .filter_map(|node| async move {
            check_liveness(&node.domain_name)
                .await
                .then_some(node.node_id)
        })
        .collect::<Vec<_>>()
        .await;
    live.sort();
    Ok(live
        .first()
        .is_some_and(|node_id| node_id == &local.node_id))
}

async fn scan_dataset(dataset: &str, tenant_id: &Option<String>) -> anyhow::Result<()> {
    let end =
        minute_boundary(Utc::now()) - chrono::Duration::minutes(DATASET_STATS_SAFETY_DELAY_MINUTES);
    let mut checkpoint = load_checkpoint(dataset, tenant_id).await?;
    let start = checkpoint_scan_start(&checkpoint, end);
    let manifests = PARSEABLE
        .metastore
        .get_manifest_files_for_dates(dataset, tenant_id, &candidate_dates(start, end))
        .await?;
    let mut minutes = BTreeMap::new();
    for manifest in manifests.into_values().flatten() {
        for file in manifest.files {
            let Some(minute) = extract_datetime(&file.file_path).map(|value| value.and_utc())
            else {
                continue;
            };
            if minute >= start && minute <= end {
                minutes.entry(minute).or_insert_with(Vec::new).push(file);
            }
        }
    }
    for pending in checkpoint.pending.values() {
        minutes.entry(pending.minute).or_default();
    }
    for (minute, files) in minutes {
        let key = minute_key(minute);
        let pending = if let Some(pending) = checkpoint.pending.get(&key) {
            pending.clone()
        } else {
            let processed = checkpoint.minutes.entry(key.clone()).or_default();
            let new_files = files
                .into_iter()
                .filter(|file| !processed.contains(&file.file_path))
                .map(|file| DatasetStatsFile {
                    path: file.file_path,
                    size: file.file_size,
                })
                .collect::<Vec<_>>();
            if new_files.is_empty() {
                continue;
            }
            let pending = pending_job(dataset, tenant_id, minute, new_files);
            checkpoint.pending.insert(key.clone(), pending.clone());
            // Persist the exact file set before publication. A retry therefore
            // retains the same stats_id even if more files arrive meanwhile.
            save_checkpoint(dataset, tenant_id, &checkpoint).await?;
            pending
        };
        let job = DatasetStatsJob {
            job_id: pending.job_id.clone(),
            lease_id: uuid::Uuid::new_v4().to_string(),
            tenant_id: tenant_id.clone(),
            dataset: dataset.to_owned(),
            minute,
            files: pending.files.clone(),
            lease_expires_at: Utc::now() + chrono::Duration::from_std(JOB_LEASE)?,
            status_url: None,
        };
        let status = execute_local_job(job).await;
        if status.state != DatasetStatsJobState::Completed {
            warn!(job_id = %status.job_id, error = ?status.error, "Dataset-stats local job failed");
            continue;
        }
        checkpoint
            .minutes
            .entry(key.clone())
            .or_default()
            .extend(pending.files.into_iter().map(|file| file.path));
        checkpoint.pending.remove(&key);
        checkpoint.latest_processed_minute = Some(
            checkpoint
                .latest_processed_minute
                .map_or(minute, |latest| latest.max(minute)),
        );
        save_checkpoint(dataset, tenant_id, &checkpoint).await?;
    }
    checkpoint.latest_scanned_minute = Some(
        checkpoint
            .latest_scanned_minute
            .map_or(end, |latest| latest.max(end)),
    );
    let oldest = minute_key(checkpoint_history_start(Utc::now()));
    checkpoint.minutes.retain(|minute, _| minute >= &oldest);
    save_checkpoint(dataset, tenant_id, &checkpoint).await?;
    debug!(dataset, tenant = ?tenant_id, "Dataset-stats stream scan completed");
    Ok(())
}

/// Starts after the last successful scan, including scans that found no data.
/// Existing checkpoints fall back to the last processed minute, while a new
/// dataset starts with the bounded recovery window.
pub fn checkpoint_scan_start(checkpoint: &StreamCheckpoint, end: DateTime<Utc>) -> DateTime<Utc> {
    let recent_start = end - chrono::Duration::minutes(DATASET_STATS_RECOVERY_LOOKBACK_MINUTES - 1);
    checkpoint
        .latest_scanned_minute
        .or(checkpoint.latest_processed_minute)
        .map_or(recent_start, |latest| latest + chrono::Duration::minutes(1))
}

/// Retains completed paths for every minute that a normal scan can still
/// discover, including the settling delay.
pub fn checkpoint_history_start(now: DateTime<Utc>) -> DateTime<Utc> {
    minute_boundary(now)
        - chrono::Duration::minutes(
            DATASET_STATS_RECOVERY_LOOKBACK_MINUTES + DATASET_STATS_SAFETY_DELAY_MINUTES,
        )
}

fn pending_job(
    dataset: &str,
    tenant_id: &Option<String>,
    minute: DateTime<Utc>,
    files: Vec<DatasetStatsFile>,
) -> PendingStatsJob {
    let mut paths = files
        .iter()
        .map(|file| file.path.as_str())
        .collect::<Vec<_>>();
    paths.sort_unstable();
    PendingStatsJob {
        job_id: get_hash(&format!(
            "{}/{}/{}:{}",
            tenant_id.as_deref().unwrap_or(DEFAULT_TENANT),
            dataset,
            minute_key(minute),
            paths.join("\n")
        )),
        minute,
        files,
    }
}

async fn load_checkpoint(
    dataset: &str,
    tenant_id: &Option<String>,
) -> Result<StreamCheckpoint, ObjectStorageError> {
    match PARSEABLE
        .storage()
        .get_object_store()
        .get_object(&checkpoint_path(dataset, tenant_id), tenant_id)
        .await
    {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map_err(|error| ObjectStorageError::Invalid(error.into())),
        Err(ObjectStorageError::NoSuchKey(_)) => Ok(StreamCheckpoint::default()),
        Err(error) => Err(error),
    }
}

async fn save_checkpoint(
    dataset: &str,
    tenant_id: &Option<String>,
    checkpoint: &StreamCheckpoint,
) -> Result<(), ObjectStorageError> {
    let bytes = serde_json::to_vec(checkpoint)
        .map_err(|error| ObjectStorageError::Invalid(error.into()))?;
    PARSEABLE
        .storage()
        .get_object_store()
        .put_object(
            &checkpoint_path(dataset, tenant_id),
            bytes.into(),
            tenant_id,
        )
        .await
}

fn checkpoint_path(dataset: &str, tenant_id: &Option<String>) -> RelativePathBuf {
    let file_name = format!("{dataset}.json");
    RelativePathBuf::from_iter([
        tenant_id.as_deref().unwrap_or(""),
        DATASET_STATS_STREAM_NAME,
        STREAM_ROOT_DIRECTORY,
        "checkpoints",
        file_name.as_str(),
    ])
}
fn minute_boundary(time: DateTime<Utc>) -> DateTime<Utc> {
    time.with_second(0)
        .and_then(|time| time.with_nanosecond(0))
        .expect("valid minute")
}
fn minute_key(minute: DateTime<Utc>) -> String {
    minute.format("%Y-%m-%dT%H:%M").to_string()
}
fn candidate_dates(start: DateTime<Utc>, end: DateTime<Utc>) -> Vec<String> {
    let mut date = start.date_naive();
    let mut values = Vec::new();
    while date <= end.date_naive() {
        values.push(format!("date={date}"));
        let Some(next) = date.checked_add_days(Days::new(1)) else {
            break;
        };
        date = next;
    }
    values
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};

    use crate::storage::field_stats_worker::DatasetStatsFile;

    use super::{
        StreamCheckpoint, candidate_dates, checkpoint_history_start, checkpoint_path,
        checkpoint_scan_start, pending_job,
    };

    #[test]
    fn date_scan_crosses_midnight_without_duplicates() {
        let start = Utc.with_ymd_and_hms(2026, 12, 25, 23, 58, 0).unwrap();
        let end = Utc.with_ymd_and_hms(2026, 12, 26, 0, 3, 0).unwrap();
        assert_eq!(
            candidate_dates(start, end),
            vec!["date=2026-12-25", "date=2026-12-26"]
        );
    }

    #[test]
    fn checkpoint_is_tenant_and_dataset_scoped() {
        assert_eq!(
            checkpoint_path("logs", &Some("acme".into())).as_str(),
            "acme/pstats/.stream/checkpoints/logs.json"
        );
        assert_eq!(
            checkpoint_path("logs", &None).as_str(),
            "pstats/.stream/checkpoints/logs.json"
        );
    }

    #[test]
    fn pending_job_identity_is_stable_for_the_same_file_set() {
        let minute = Utc.with_ymd_and_hms(2026, 12, 25, 23, 58, 0).unwrap();
        let first = pending_job(
            "logs",
            &None,
            minute,
            vec![
                DatasetStatsFile {
                    path: "b.parquet".into(),
                    size: 2,
                },
                DatasetStatsFile {
                    path: "a.parquet".into(),
                    size: 1,
                },
            ],
        );
        let second = pending_job(
            "logs",
            &None,
            minute,
            vec![
                DatasetStatsFile {
                    path: "a.parquet".into(),
                    size: 1,
                },
                DatasetStatsFile {
                    path: "b.parquet".into(),
                    size: 2,
                },
            ],
        );

        assert_eq!(first.job_id, second.job_id);
    }

    #[test]
    fn scan_start_advances_after_empty_scans_and_catches_up_after_an_outage() {
        let end = Utc.with_ymd_and_hms(2026, 12, 31, 10, 0, 0).unwrap();
        let recent = StreamCheckpoint::default();
        assert_eq!(
            checkpoint_scan_start(&recent, end),
            Utc.with_ymd_and_hms(2026, 12, 31, 9, 51, 0).unwrap()
        );

        let outage = StreamCheckpoint {
            latest_processed_minute: Some(Utc.with_ymd_and_hms(2026, 12, 31, 8, 0, 0).unwrap()),
            ..StreamCheckpoint::default()
        };
        assert_eq!(
            checkpoint_scan_start(&outage, end),
            Utc.with_ymd_and_hms(2026, 12, 31, 8, 1, 0).unwrap()
        );

        let idle = StreamCheckpoint {
            latest_processed_minute: Some(Utc.with_ymd_and_hms(2026, 12, 31, 8, 0, 0).unwrap()),
            latest_scanned_minute: Some(Utc.with_ymd_and_hms(2026, 12, 31, 9, 59, 0).unwrap()),
            ..StreamCheckpoint::default()
        };
        assert_eq!(checkpoint_scan_start(&idle, end), end);
        assert_eq!(
            checkpoint_history_start(end),
            Utc.with_ymd_and_hms(2026, 12, 31, 9, 47, 0).unwrap()
        );
    }
}

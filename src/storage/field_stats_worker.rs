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
    sync::{
        Arc, Weak,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use actix_web::{HttpResponse, Responder, web};
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, Semaphore};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::{
    INTRA_CLUSTER_CLIENT,
    catalog::manifest::File,
    handlers::http::middleware::{
        CLUSTER_SECRET, CLUSTER_SECRET_HEADER, INTRA_CLUSTER_TENANT_HEADER,
    },
    hottier::GLOBAL_HOTTIER,
    parseable::{DEFAULT_TENANT, PARSEABLE},
    storage::field_stats::{
        DATASET_STATS_STREAM_NAME, FieldStatsSource, calculate_field_stats_for_sources,
        ingest_dataset_stats,
    },
};

pub const MAX_CONCURRENT_DATASET_STATS_JOBS: usize = 16;
const STATUS_RETRY_INTERVAL: Duration = Duration::from_secs(2);
const STATUS_RETRY_ATTEMPTS: usize = 3;

static JOB_SLOTS: Lazy<Arc<Semaphore>> =
    Lazy::new(|| Arc::new(Semaphore::new(MAX_CONCURRENT_DATASET_STATS_JOBS)));
static ACTIVE_JOBS: Lazy<DashMap<String, CancellationToken>> = Lazy::new(DashMap::new);
static ACTIVE_JOB_LEASES: Lazy<DashMap<String, String>> = Lazy::new(DashMap::new);
static COMPLETED_JOBS: Lazy<DashMap<String, DateTime<Utc>>> = Lazy::new(DashMap::new);
static LAST_COMPLETED_PRUNE: AtomicI64 = AtomicI64::new(0);
static PSTATS_PUBLISH_LOCKS: Lazy<DashMap<String, Weak<Mutex<()>>>> = Lazy::new(DashMap::new);

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DatasetStatsJob {
    pub job_id: String,
    pub lease_id: String,
    pub tenant_id: Option<String>,
    pub dataset: String,
    pub minute: DateTime<Utc>,
    pub files: Vec<DatasetStatsFile>,
    pub lease_expires_at: DateTime<Utc>,
    pub status_url: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DatasetStatsFile {
    pub path: String,
    pub size: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DatasetStatsJobState {
    Started,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DatasetStatsJobStatus {
    pub job_id: String,
    pub lease_id: String,
    pub state: DatasetStatsJobState,
    pub error: Option<String>,
}

pub(crate) async fn start_job(job: web::Json<DatasetStatsJob>) -> impl Responder {
    let job = job.into_inner();
    prune_completed_jobs();
    if job.lease_expires_at <= Utc::now() {
        return HttpResponse::BadRequest().body("dataset-stats lease has already expired");
    }
    if COMPLETED_JOBS.contains_key(&job.job_id) {
        let completed = job.clone();
        tokio::spawn(async move {
            report_status(
                &completed,
                job_status(&completed, DatasetStatsJobState::Completed, None),
            )
            .await;
        });
        return HttpResponse::Accepted().finish();
    }
    if let Some(active_lease) = ACTIVE_JOB_LEASES.get(&job.job_id) {
        return if *active_lease == job.lease_id {
            HttpResponse::Accepted().finish()
        } else {
            HttpResponse::Conflict().body("dataset-stats job already has an active lease")
        };
    }

    let token = CancellationToken::new();
    ACTIVE_JOBS.insert(job.lease_id.clone(), token.clone());
    ACTIVE_JOB_LEASES.insert(job.job_id.clone(), job.lease_id.clone());
    tokio::spawn(async move {
        let status = run_job(job.clone(), token).await;
        ACTIVE_JOBS.remove(&job.lease_id);
        ACTIVE_JOB_LEASES.remove_if(&job.job_id, |_, lease_id| lease_id == &job.lease_id);
        if status.state == DatasetStatsJobState::Completed {
            COMPLETED_JOBS.insert(job.job_id.clone(), Utc::now());
        }
        report_status(&job, status).await;
    });
    HttpResponse::Accepted().finish()
}

fn prune_completed_jobs() {
    let now = Utc::now().timestamp();
    let previous = LAST_COMPLETED_PRUNE.load(Ordering::Relaxed);
    if now - previous < 60
        || LAST_COMPLETED_PRUNE
            .compare_exchange(previous, now, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
    {
        return;
    }
    let retain_after = Utc::now() - chrono::Duration::minutes(20);
    COMPLETED_JOBS.retain(|_, completed_at| *completed_at >= retain_after);
}

pub(crate) async fn cancel_job(lease_id: web::Path<String>) -> impl Responder {
    if let Some(job) = ACTIVE_JOBS.get(lease_id.as_str()) {
        job.cancel();
        HttpResponse::Accepted().finish()
    } else {
        HttpResponse::NotFound().finish()
    }
}

async fn run_job(job: DatasetStatsJob, token: CancellationToken) -> DatasetStatsJobStatus {
    let started_job = job.clone();
    tokio::spawn(async move {
        report_status(
            &started_job,
            DatasetStatsJobStatus {
                job_id: started_job.job_id.clone(),
                lease_id: started_job.lease_id.clone(),
                state: DatasetStatsJobState::Started,
                error: None,
            },
        )
        .await;
    });

    let remaining = match (job.lease_expires_at - Utc::now()).to_std() {
        Ok(remaining) if !remaining.is_zero() => remaining,
        _ => return job_status(&job, DatasetStatsJobState::Cancelled, None),
    };
    let result = tokio::select! {
        _ = token.cancelled() => Err(anyhow::anyhow!("job cancelled")),
        result = tokio::time::timeout(remaining, async {
            let payload = calculate_job(&job, &token).await?;
            publish_job(&job, payload, &token).await
        }) => {
            match result {
                Ok(result) => result,
                Err(_) => {
                    token.cancel();
                    Err(anyhow::anyhow!("dataset-stats lease expired"))
                },
            }
        }
    };

    match result {
        Ok(()) => job_status(&job, DatasetStatsJobState::Completed, None),
        Err(error) if token.is_cancelled() || Utc::now() >= job.lease_expires_at => job_status(
            &job,
            DatasetStatsJobState::Cancelled,
            Some(error.to_string()),
        ),
        Err(error) => job_status(&job, DatasetStatsJobState::Failed, Some(error.to_string())),
    }
}

/// Execute a job in-process. The OSS scheduler uses this after electing one
/// live querier as the coordinator for a scan.
pub async fn execute_local_job(job: DatasetStatsJob) -> DatasetStatsJobStatus {
    run_job(job, CancellationToken::new()).await
}

async fn calculate_job(
    job: &DatasetStatsJob,
    token: &CancellationToken,
) -> anyhow::Result<Option<crate::storage::field_stats::DatasetStats>> {
    let _slot = JOB_SLOTS.acquire().await?;
    ensure_active(job, token)?;

    // Refresh metadata, schema, and immutable configuration for every job. A
    // newly created distributed dataset can already exist in the querier map
    // while its first global schema has not reached that querier yet.
    if !PARSEABLE
        .create_stream_and_schema_from_storage(&job.dataset, &job.tenant_id)
        .await?
    {
        anyhow::bail!("Stream not found: {}", job.dataset);
    }
    let stream = PARSEABLE.get_stream(&job.dataset, &job.tenant_id)?;
    let schema = stream.get_schema();
    ensure_stats_schema(&job.dataset, schema.as_ref())?;
    let data_format = stream.data_format()?;
    let mut object_files = job
        .files
        .iter()
        .map(|file| File {
            file_path: file.path.clone(),
            file_size: file.size,
            ..File::default()
        })
        .collect::<Vec<_>>();
    let hot_files = if let Some(hot_tier) = GLOBAL_HOTTIER.get() {
        hot_tier
            .get_hot_tier_manifest_files(&mut object_files)
            .await
            .unwrap_or_else(|error| {
                warn!(job_id = %job.job_id, "Could not inspect hot tier for stats job: {error}");
                Vec::new()
            })
    } else {
        Vec::new()
    };
    info!(
        job_id = %job.job_id,
        hot_tier_files = hot_files.len(),
        object_store_files = object_files.len(),
        "Resolved dataset-stats source files"
    );
    let mut sources = object_files
        .into_iter()
        .map(|file| FieldStatsSource::Object(file.file_path.into()))
        .collect::<Vec<_>>();
    if let Some(hot_tier) = GLOBAL_HOTTIER.get() {
        for file in hot_files {
            match hot_tier.disk_path(&file.file_path) {
                Ok(path) => sources.push(FieldStatsSource::Local(path)),
                Err(error) => {
                    debug!(path = %file.file_path, "Hot-tier stats path unavailable: {error}");
                    sources.push(FieldStatsSource::Object(file.file_path.into()));
                }
            }
        }
    }

    let stats = calculate_field_stats_for_sources(
        &job.dataset,
        job.job_id.clone(),
        sources,
        schema.as_ref(),
        PARSEABLE.options.max_field_statistics,
        &job.tenant_id,
        data_format,
        token.clone(),
    )
    .await?;
    ensure_active(job, token)?;
    Ok(stats)
}

fn ensure_stats_schema(dataset: &str, schema: &arrow_schema::Schema) -> anyhow::Result<()> {
    anyhow::ensure!(
        !schema.fields().is_empty(),
        "Stream schema is empty: {dataset}"
    );
    Ok(())
}

async fn publish_job(
    job: &DatasetStatsJob,
    stats: Option<crate::storage::field_stats::DatasetStats>,
    token: &CancellationToken,
) -> anyhow::Result<()> {
    let stats = stats.ok_or_else(|| {
        anyhow::anyhow!(
            "dataset-stats job produced no field statistics for {}",
            job.dataset
        )
    })?;
    let (tenant_key, publish_lock) = tenant_publish_lock(&job.tenant_id);
    let publish_guard = tokio::select! {
        _ = token.cancelled() => anyhow::bail!("job cancelled before publication"),
        guard = publish_lock.lock() => guard,
    };
    ensure_active(job, token)?;
    let result: anyhow::Result<()> = async {
        ingest_dataset_stats(stats, job.minute, &job.tenant_id).await?;
        ensure_active(job, token)?;
        let pstats = PARSEABLE.get_stream(DATASET_STATS_STREAM_NAME, &job.tenant_id)?;
        let tenant = job.tenant_id.clone();
        tokio::task::spawn_blocking(move || pstats.flush_and_convert(false, true, &tenant))
            .await??;
        ensure_active(job, token)?;
        PARSEABLE
            .storage()
            .get_object_store()
            .upload_files_from_staging(DATASET_STATS_STREAM_NAME, job.tenant_id.clone())
            .await?;
        Ok(())
    }
    .await;
    drop(publish_guard);
    release_tenant_publish_lock(&tenant_key, &publish_lock);
    result?;
    debug!(
        job_id = %job.job_id,
        dataset = %job.dataset,
        minute = %job.minute,
        parquet_files = job.files.len(),
        "Dataset-stats prefix completed and pstats parquet was written to object storage"
    );
    Ok(())
}

fn tenant_publish_lock(tenant_id: &Option<String>) -> (String, Arc<Mutex<()>>) {
    use dashmap::mapref::entry::Entry;

    let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT).to_owned();
    let lock = match PSTATS_PUBLISH_LOCKS.entry(tenant.clone()) {
        Entry::Occupied(mut entry) => match entry.get().upgrade() {
            Some(lock) => lock,
            None => {
                let lock = Arc::new(Mutex::new(()));
                entry.insert(Arc::downgrade(&lock));
                lock
            }
        },
        Entry::Vacant(entry) => {
            let lock = Arc::new(Mutex::new(()));
            entry.insert(Arc::downgrade(&lock));
            lock
        }
    };
    (tenant, lock)
}

fn release_tenant_publish_lock(tenant: &str, lock: &Arc<Mutex<()>>) {
    let weak = Arc::downgrade(lock);
    PSTATS_PUBLISH_LOCKS.remove_if(tenant, |_, existing| {
        existing.ptr_eq(&weak) && Arc::strong_count(lock) == 1
    });
}

fn ensure_active(job: &DatasetStatsJob, token: &CancellationToken) -> anyhow::Result<()> {
    anyhow::ensure!(!token.is_cancelled(), "job cancelled");
    anyhow::ensure!(
        Utc::now() < job.lease_expires_at,
        "dataset-stats lease expired"
    );
    Ok(())
}

fn job_status(
    job: &DatasetStatsJob,
    state: DatasetStatsJobState,
    error: Option<String>,
) -> DatasetStatsJobStatus {
    DatasetStatsJobStatus {
        job_id: job.job_id.clone(),
        lease_id: job.lease_id.clone(),
        state,
        error,
    }
}

async fn report_status(job: &DatasetStatsJob, status: DatasetStatsJobStatus) {
    let Some(url) = &job.status_url else {
        return;
    };
    for attempt in 1..=STATUS_RETRY_ATTEMPTS {
        match INTRA_CLUSTER_CLIENT
            .post(url)
            .headers(internal_headers(&job.tenant_id))
            .json(&status)
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => return,
            Ok(response) => {
                warn!(job_id = %job.job_id, attempt, status = %response.status(), "Dataset-stats status update rejected")
            }
            Err(error) => {
                warn!(job_id = %job.job_id, attempt, "Dataset-stats status update failed: {error}")
            }
        }
        tokio::time::sleep(STATUS_RETRY_INTERVAL).await;
    }
    error!(job_id = %job.job_id, state = ?status.state, "Dataset-stats status update exhausted retries");
}

fn internal_headers(tenant_id: &Option<String>) -> reqwest::header::HeaderMap {
    let mut headers = reqwest::header::HeaderMap::new();
    if let Some((_, hash)) = CLUSTER_SECRET.get() {
        headers.insert(
            CLUSTER_SECRET_HEADER,
            hash.parse().expect("valid cluster hash"),
        );
        headers.insert(
            INTRA_CLUSTER_TENANT_HEADER,
            tenant_id
                .as_deref()
                .unwrap_or(DEFAULT_TENANT)
                .parse()
                .expect("valid tenant header"),
        );
        headers.insert(
            "intra-cluster-userid",
            PARSEABLE
                .options
                .username
                .parse()
                .expect("valid username header"),
        );
    }
    headers
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::{Duration, Utc};
    use tokio_util::sync::CancellationToken;

    use super::{
        DatasetStatsJob, PSTATS_PUBLISH_LOCKS, ensure_active, ensure_stats_schema, publish_job,
        release_tenant_publish_lock, tenant_publish_lock,
    };

    #[test]
    fn expired_or_cancelled_lease_cannot_publish() {
        let mut job = DatasetStatsJob {
            job_id: "job".into(),
            lease_id: "lease".into(),
            tenant_id: None,
            dataset: "logs".into(),
            minute: Utc::now(),
            files: Vec::new(),
            lease_expires_at: Utc::now() - Duration::seconds(1),
            status_url: None,
        };
        let token = CancellationToken::new();
        assert!(ensure_active(&job, &token).is_err());

        job.lease_expires_at = Utc::now() + Duration::minutes(1);
        token.cancel();
        assert!(ensure_active(&job, &token).is_err());
    }

    #[test]
    fn publish_locks_are_shared_per_tenant_and_pruned() {
        let tenant_a = Some("publish-lock-test-a".to_owned());
        let tenant_b = Some("publish-lock-test-b".to_owned());
        let (key_a, lock_a) = tenant_publish_lock(&tenant_a);
        let (_, same_tenant_lock) = tenant_publish_lock(&tenant_a);
        let (key_b, lock_b) = tenant_publish_lock(&tenant_b);

        assert!(Arc::ptr_eq(&lock_a, &same_tenant_lock));
        assert!(!Arc::ptr_eq(&lock_a, &lock_b));

        drop(same_tenant_lock);
        release_tenant_publish_lock(&key_a, &lock_a);
        assert!(!PSTATS_PUBLISH_LOCKS.contains_key(&key_a));

        release_tenant_publish_lock(&key_b, &lock_b);
        assert!(!PSTATS_PUBLISH_LOCKS.contains_key(&key_b));
    }

    #[test]
    fn empty_schema_is_not_eligible_for_stats() {
        assert!(ensure_stats_schema("logs", &arrow_schema::Schema::empty()).is_err());
        assert!(
            ensure_stats_schema(
                "logs",
                &arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "message",
                    arrow_schema::DataType::Utf8,
                    true,
                )]),
            )
            .is_ok()
        );
    }

    #[tokio::test]
    async fn empty_stats_are_failed_instead_of_checkpointed() {
        let job = DatasetStatsJob {
            job_id: "empty-stats".into(),
            lease_id: "lease".into(),
            tenant_id: None,
            dataset: "logs".into(),
            minute: Utc::now(),
            files: Vec::new(),
            lease_expires_at: Utc::now() + Duration::minutes(1),
            status_url: None,
        };
        assert!(
            publish_job(&job, None, &CancellationToken::new())
                .await
                .is_err()
        );
    }
}

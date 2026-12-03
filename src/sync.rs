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

use chrono::{TimeDelta, Timelike};
use dashmap::DashMap;
use once_cell::sync::Lazy;
use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::runtime::Runtime;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::{Duration, Instant, interval_at, sleep};
use tokio::{select, task};
use tracing::{Instrument, error, info, info_span, trace, warn};

pub static FLUSH_AND_CONVERT_RUNTIME: Lazy<Runtime> =
    Lazy::new(|| Runtime::new().expect("Runtime should be constructible"));

const MAX_PERIODIC_LOCAL_SYNC_CYCLES_VAR: &str = "MAX_PERIODIC_LOCAL_SYNC_CYCLES";
static MAX_PERIODIC_LOCAL_SYNC_CYCLES: Lazy<usize> = Lazy::new(|| {
    // Fast-sync mode flushes current-minute files on every tick; serialize to a
    // single periodic cycle so two cycles cannot concurrently claim the same
    // root Arrow file and double-count pending memory vs. published Parquet.
    if TEST_FAST_SYNC_INTERVAL.is_some() {
        return 1;
    }
    if let Ok(var) = std::env::var(MAX_PERIODIC_LOCAL_SYNC_CYCLES_VAR)
        && let Ok(var) = var.parse::<u32>()
        && var > 0
    {
        var as usize
    } else {
        2
    }
});

const TEST_FAST_SYNC_SECS_VAR: &str = "P_TEST_FAST_SYNC_SECS";

fn parse_test_fast_sync_secs(raw: Option<&str>) -> Option<Duration> {
    let secs = raw?.trim().parse::<u64>().ok()?;
    (1..60).contains(&secs).then(|| Duration::from_secs(secs))
}

static TEST_FAST_SYNC_INTERVAL: Lazy<Option<Duration>> = Lazy::new(|| {
    let interval =
        parse_test_fast_sync_secs(std::env::var(TEST_FAST_SYNC_SECS_VAR).ok().as_deref());
    if let Some(interval) = interval {
        warn!(
            "{TEST_FAST_SYNC_SECS_VAR}={} enabled: flushing current-minute staging data and syncing to object store every {}s (test-only)",
            interval.as_secs(),
            interval.as_secs()
        );
    }
    interval
});
static LOCAL_SYNC_SLOTS: Lazy<Arc<Semaphore>> =
    Lazy::new(|| Arc::new(Semaphore::new(*MAX_PERIODIC_LOCAL_SYNC_CYCLES)));
// A rotation-only tick may still be sealing a detached writer when the last
// conversion permit returns. Shutdown must wait for that rename too.
static ROTATION_ONLY: Lazy<Arc<tokio::sync::Mutex<()>>> = Lazy::new(Default::default);
static OBJECT_STORE_SYNC_SLOT: Lazy<Arc<Semaphore>> = Lazy::new(|| Arc::new(Semaphore::new(1)));

/// A sync pass's claim on a staged Parquet file, which keeps other passes
/// from uploading the same file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UploadClaim {
    /// Selected for upload and waiting for an upload slot. The waiting task
    /// releases the claim if it is dropped, so a queued claim never expires,
    /// however long the queue is.
    Queued,
    /// The upload began at this instant. A claim that is still here five
    /// minutes later was leaked by a pass that failed after uploading, and
    /// is dropped so the file can be retried.
    Started(std::time::Instant),
    /// Uploaded and published in the snapshot; its field stats and its
    /// removal from staging are still to come. A published file must never
    /// be uploaded again, so this claim does not expire either: the pass
    /// that published it removes it, or hands the file to pending cleanup
    /// if it is dropped first.
    Published,
}

pub static ACTIVE_OBJECT_STORE_SYNC_FILES: Lazy<DashMap<PathBuf, UploadClaim>> =
    Lazy::new(DashMap::new);
async fn wait_for_local_sync_permits() -> OwnedSemaphorePermit {
    let max_cycles = *MAX_PERIODIC_LOCAL_SYNC_CYCLES;
    if LOCAL_SYNC_SLOTS.available_permits() < max_cycles {
        warn!("Waiting for existing local_sync cycles before shutdown sync");
    }
    Arc::clone(&LOCAL_SYNC_SLOTS)
        .acquire_many_owned(max_cycles as u32)
        .await
        .expect("Local sync semaphore should remain open")
}

pub async fn shutdown_local_sync_flush_and_convert() {
    let _permits = wait_for_local_sync_permits().await;
    let _rotation = ROTATION_ONLY.lock().await;
    let mut local_sync_joinset = JoinSet::new();

    PARSEABLE
        .streams
        .flush_and_convert(&mut local_sync_joinset, false, true);

    while let Some(res) = local_sync_joinset.join_next().await {
        match res {
            Ok(Ok(_)) => info!("Successfully converted arrow files to parquet."),
            Ok(Err(err)) => error!("Failed to convert arrow files to parquet. {err:?}"),
            Err(err) => error!("Failed to join async task: {err}"),
        }
    }
}

use crate::alerts::alert_enums::{AlertKey, AlertTask, alert_key};
use crate::alerts::alert_traits::AlertTrait;
use crate::alerts::alerts_utils;
use crate::metrics::{CONVERSION_TASK_DURATION, OBJECT_STORE_SYNC_DURATION};
use crate::parseable::PARSEABLE;
use crate::storage::object_storage::sync_all_streams;
use crate::{LOCAL_SYNC_INTERVAL, STORAGE_UPLOAD_INTERVAL};

// Calculates the instant that is the start of the next minute
fn next_minute() -> Instant {
    let now = chrono::Utc::now();
    let time_till = now
        .with_second(0)
        .expect("Start of the minute")
        .signed_duration_since(now)
        + TimeDelta::minutes(1);

    Instant::now() + time_till.to_std().expect("Valid duration")
}

pub async fn monitor_task_duration<F, Fut, T>(
    task_name: &str,
    threshold: Duration,
    duration_metric: &prometheus::HistogramVec,
    phase: &str,
    f: F,
) -> T
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = T> + Send,
    T: Send + 'static,
{
    let mut future = tokio::spawn(async move { f().await });
    let mut warned_once = false;
    let start_time = Instant::now();

    loop {
        select! {
            _ = sleep(threshold), if !warned_once => {
                warn!(
                    "Task '{task_name}' is taking longer than expected: (threshold: {threshold:?})",
                );
                warned_once = true;
            },
            res = &mut future => {
                let elapsed = start_time.elapsed();
                duration_metric
                    .with_label_values(&[phase])
                    .observe(elapsed.as_secs_f64());
                if warned_once {
                    warn!(
                        "Task '{task_name}' took longer than expected: {:?} (threshold: {threshold:?})",
                        elapsed
                    );
                }
                break res.expect("Task handle shouldn't error");
            }
        }
    }
}

type SyncTaskTuple = (
    task::JoinHandle<()>,
    oneshot::Receiver<()>,
    oneshot::Sender<()>,
);

fn panic_payload_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(msg) = payload.downcast_ref::<&str>() {
        (*msg).to_owned()
    } else if let Some(msg) = payload.downcast_ref::<String>() {
        msg.clone()
    } else {
        "non-string panic payload".to_owned()
    }
}

/// Awaits a spawned sync worker `JoinHandle`, extracting and logging any panic
/// payload cleanly. Returns `true` if the worker panicked or exited abnormally.
async fn await_sync_worker(task_name: &str, handle: task::JoinHandle<()>) -> bool {
    match handle.await {
        Ok(()) => false,
        Err(join_err) if join_err.is_panic() => {
            let msg = panic_payload_message(join_err.into_panic());
            error!("Panic in {task_name} task: {msg}");
            true
        }
        Err(join_err) => {
            error!("{task_name} task exited abnormally: {join_err:?}");
            true
        }
    }
}

async fn supervise_sync_tasks<FL, FR>(
    mut cancel_rx: oneshot::Receiver<()>,
    mut spawn_local: FL,
    mut spawn_remote: FR,
    restart_backoff: Duration,
) -> anyhow::Result<()>
where
    FL: FnMut() -> SyncTaskTuple,
    FR: FnMut() -> SyncTaskTuple,
{
    let (mut localsync_handler, mut localsync_outbox, mut localsync_inbox) = spawn_local();
    let (mut remote_sync_handler, mut remote_sync_outbox, mut remote_sync_inbox) = spawn_remote();
    loop {
        select! {
            _ = &mut cancel_rx => {
                remote_sync_inbox.send(()).unwrap_or(());
                localsync_inbox.send(()).unwrap_or(());
                if let Err(e) = localsync_handler.await {
                    error!("Error joining localsync_handler: {e:?}");
                }
                if let Err(e) = remote_sync_handler.await {
                    error!("Error joining remote_sync_handler: {e:?}");
                }
                return Ok(());
            },
            _ = &mut localsync_outbox => {
                if let Err(e) = localsync_handler.await {
                    error!("Error joining localsync_handler: {e:?}");
                }
                error!(
                    backoff_ms = restart_backoff.as_millis() as u64,
                    "Local sync task exited unexpectedly; restarting"
                );
                if !restart_backoff.is_zero() {
                    select! {
                        _ = &mut cancel_rx => {
                            remote_sync_inbox.send(()).unwrap_or(());
                            if let Err(e) = remote_sync_handler.await {
                                error!("Error joining remote_sync_handler: {e:?}");
                            }
                            return Ok(());
                        }
                        _ = sleep(restart_backoff) => {}
                    }
                }
                (localsync_handler, localsync_outbox, localsync_inbox) = spawn_local();
            },
            _ = &mut remote_sync_outbox => {
                if let Err(e) = remote_sync_handler.await {
                    error!("Error joining remote_sync_handler: {e:?}");
                }
                error!(
                    backoff_ms = restart_backoff.as_millis() as u64,
                    "Object store sync task exited unexpectedly; restarting"
                );
                if !restart_backoff.is_zero() {
                    select! {
                        _ = &mut cancel_rx => {
                            localsync_inbox.send(()).unwrap_or(());
                            if let Err(e) = localsync_handler.await {
                                error!("Error joining localsync_handler: {e:?}");
                            }
                            return Ok(());
                        }
                        _ = sleep(restart_backoff) => {}
                    }
                }
                (remote_sync_handler, remote_sync_outbox, remote_sync_inbox) = spawn_remote();
            },
        }
    }
}

/// Flushes arrows onto disk every `LOCAL_SYNC_INTERVAL` seconds, packs arrows into parquet every
/// `STORAGE_CONVERSION_INTERVAL` secondsand uploads them every `STORAGE_UPLOAD_INTERVAL` seconds.
#[tokio::main(flavor = "multi_thread")]
pub async fn handler(cancel_rx: oneshot::Receiver<()>) -> anyhow::Result<()> {
    supervise_sync_tasks(
        cancel_rx,
        local_sync,
        object_store_sync,
        Duration::from_secs(1),
    )
    .await
}

pub fn object_store_sync() -> (
    task::JoinHandle<()>,
    oneshot::Receiver<()>,
    oneshot::Sender<()>,
) {
    let (outbox_tx, outbox_rx) = oneshot::channel::<()>();
    let (inbox_tx, inbox_rx) = oneshot::channel::<()>();

    let handle = task::spawn(async move {
        info!("Object store sync task started");
        let mut inbox_rx = inbox_rx;

        let result = tokio::spawn(async move {
            let mut sync_interval = match *TEST_FAST_SYNC_INTERVAL {
                Some(interval) => interval_at(Instant::now() + interval, interval),
                None => interval_at(next_minute(), STORAGE_UPLOAD_INTERVAL),
            };

            loop {
                select! {
                    _ = sync_interval.tick() => {
                        let Ok(_permit) = Arc::clone(&OBJECT_STORE_SYNC_SLOT).try_acquire_owned() else {
                            warn!("Previous object_store_sync cycle still running, skipping this tick");
                            continue;
                        };
                        async {
                            trace!("Syncing Parquets to Object Store... ");

                            // Monitor the duration of sync_all_streams execution
                            monitor_task_duration(
                                "object_store_sync_all_streams",
                                Duration::from_secs(PARSEABLE.options.object_store_sync_threshold),
                                &OBJECT_STORE_SYNC_DURATION,
                                "periodic",
                                || async {
                                    let mut joinset = JoinSet::new();
                                    sync_all_streams(&mut joinset);

                                    // Wait for all spawned tasks to complete
                                    while let Some(res) = joinset.join_next().await {
                                        log_join_result(res, "object store sync");
                                    }
                                }
                            ).await;
                        }.instrument(info_span!("object_store_sync_cycle")).await;
                    },
                    res = &mut inbox_rx => {
                        match res {
                            Ok(_) => break,
                            Err(_) => {
                                warn!("Inbox channel closed unexpectedly");
                                break;
                            }
                        }
                    }
                }
            }
        });

        let _ = await_sync_worker("object store sync", result).await;

        let _ = outbox_tx.send(());
        info!("Object store sync task ended");
    });

    (handle, outbox_rx, inbox_tx)
}

/// Flush arrows onto disk and convert them into parquet files
pub fn local_sync() -> (
    task::JoinHandle<()>,
    oneshot::Receiver<()>,
    oneshot::Sender<()>,
) {
    let (outbox_tx, outbox_rx) = oneshot::channel::<()>();
    let (inbox_tx, inbox_rx) = oneshot::channel::<()>();

    let handle = task::spawn(async move {
        info!("Local sync task started");
        let mut inbox_rx = inbox_rx;

        let result = tokio::spawn(async move {
            let mut sync_interval = match *TEST_FAST_SYNC_INTERVAL {
                Some(interval) => interval_at(Instant::now() + interval, interval),
                None => interval_at(next_minute(), LOCAL_SYNC_INTERVAL),
            };
            sync_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut active_cycles = JoinSet::new();

            loop {
                select! {
                    _ = sync_interval.tick() => {
                        if let Some(permit) = conversion_slot_or_rotate(&LOCAL_SYNC_SLOTS, || {
                            PARSEABLE.streams.rotate_writers(TEST_FAST_SYNC_INTERVAL.is_some());
                        }).await {
                            active_cycles.spawn(run_periodic_local_sync_cycle(permit));
                        }
                    },
                    completed = active_cycles.join_next(), if !active_cycles.is_empty() => {
                        if let Some(Err(err)) = completed {
                            error!("Panic in local_sync cycle: {err:?}");
                        }
                    },
                    res = &mut inbox_rx => {
                        match res {
                            Ok(_) => break,
                            Err(_) => {
                                warn!("Inbox channel closed unexpectedly");
                                break;
                            }
                        }
                    }
                }
            }

            while let Some(result) = active_cycles.join_next().await {
                if let Err(err) = result {
                    error!("Panic in local_sync cycle during shutdown: {err:?}");
                }
            }
        });

        let _ = await_sync_worker("local sync", result).await;

        let _ = outbox_tx.send(());
        info!("Local sync task ended");
    });

    (handle, outbox_rx, inbox_tx)
}

pub(crate) async fn conversion_slot_or_rotate(
    slots: &Arc<Semaphore>,
    rotate: impl FnOnce() + Send + 'static,
) -> Option<OwnedSemaphorePermit> {
    if let Ok(permit) = slots.clone().try_acquire_owned() {
        return Some(permit);
    }
    let Ok(rotation) = Arc::clone(&ROTATION_ONLY).try_lock_owned() else {
        return None;
    };
    if let Err(err) = task::spawn_blocking(move || {
        let _rotation = rotation;
        rotate();
    })
    .await
    {
        error!(%err, "Writer rotation task failed");
    }
    None
}

async fn run_periodic_local_sync_cycle(_permit: OwnedSemaphorePermit) {
    // Monitor the duration of flush_and_convert execution.
    async {
        monitor_task_duration(
            "local_sync_flush_and_convert",
            Duration::from_secs(PARSEABLE.options.local_sync_threshold),
            &CONVERSION_TASK_DURATION,
            "periodic",
            || async {
                let mut joinset = JoinSet::new();
                let flush_current = TEST_FAST_SYNC_INTERVAL.is_some();
                PARSEABLE
                    .streams
                    .flush_and_convert(&mut joinset, false, flush_current);

                while let Some(res) = joinset.join_next().await {
                    log_join_result(res, "flush and convert");
                }
            },
        )
        .await;
    }
    .instrument(info_span!("local_sync_cycle"))
    .await;
}

/// Runs startup local and object-store sync.
#[tokio::main(flavor = "current_thread")]
pub async fn sync_start() -> anyhow::Result<()> {
    sync_start_inner(None).await
}

/// Runs startup sync and signals as soon as processing-file ownership has
/// been snapshotted. Periodic sync may then run during backlog conversion.
#[tokio::main(flavor = "current_thread")]
pub async fn sync_start_and_signal(
    startup_snapshot_complete: std::sync::mpsc::Sender<()>,
) -> anyhow::Result<()> {
    sync_start_inner(Some(startup_snapshot_complete)).await
}

async fn sync_start_inner(
    startup_snapshot_complete: Option<std::sync::mpsc::Sender<()>>,
) -> anyhow::Result<()> {
    let startup_plans = PARSEABLE.streams.prepare_startup_sync();
    if let Some(startup_snapshot_complete) = startup_snapshot_complete {
        let _ = startup_snapshot_complete.send(());
    }

    async {
        // Monitor local sync duration at startup
        monitor_task_duration(
            "startup_local_sync",
            Duration::from_secs(PARSEABLE.options.local_sync_threshold),
            &CONVERSION_TASK_DURATION,
            "startup",
            || async move {
                // Plans contain all paths from the startup snapshot. Execute
                // streams and their event-minute groups sequentially to keep
                // recovery memory bounded.
                for plan in startup_plans {
                    match task::spawn_blocking(move || plan.execute()).await {
                        Ok(result) => log_join_result(Ok(result), "startup flush and convert"),
                        Err(err) => error!("Issue joining startup flush and convert task: {err}"),
                    }
                }
            },
        )
        .await;
    }
    .instrument(info_span!("local_sync_startup"))
    .await;

    if OBJECT_STORE_SYNC_SLOT.available_permits() == 0 {
        warn!("Waiting for periodic object_store_sync before startup object-store sync");
    }
    let _object_store_sync_permit = Arc::clone(&OBJECT_STORE_SYNC_SLOT)
        .acquire_owned()
        .await
        .expect("Object-store sync semaphore should remain open");
    async {
        // Monitor object store sync duration at startup
        monitor_task_duration(
            "startup_object_store_sync",
            Duration::from_secs(PARSEABLE.options.object_store_sync_threshold),
            &OBJECT_STORE_SYNC_DURATION,
            "startup",
            || async {
                let mut object_store_joinset = JoinSet::new();
                sync_all_streams(&mut object_store_joinset);
                while let Some(res) = object_store_joinset.join_next().await {
                    log_join_result(res, "object store sync");
                }
            },
        )
        .await;
    }
    .instrument(info_span!("object_store_sync_startup"))
    .await;

    Ok(())
}

fn log_join_result<T, E>(res: Result<Result<T, E>, tokio::task::JoinError>, context: &str)
where
    E: std::fmt::Debug,
{
    match res {
        Ok(Ok(_)) => info!("Successfully completed {context}."),
        Ok(Err(err)) => warn!("Failed to complete {context}. {err:?}"),
        Err(err) => error!("Issue joining {context} task: {err}"),
    }
}

/// A separate runtime for running all alert tasks
#[tokio::main(flavor = "multi_thread")]
pub async fn alert_runtime(mut rx: mpsc::Receiver<AlertTask>) -> Result<(), anyhow::Error> {
    let mut alert_tasks = HashMap::new();

    // this is the select! loop which will keep waiting for the alert task to finish or get cancelled
    while let Some(task) = rx.recv().await {
        apply_alert_task(&mut alert_tasks, task, spawn_alert_evaluation);
    }
    Ok(())
}

/// Starts or cancels the evaluation task of one alert. Tasks are kept by
/// tenant and alert ID. An alert ID is only unique within a tenant (alerts
/// are stored per tenant, and a copy or restore can give two tenants the same
/// ID), so two tenants' alerts with one ID each get a task, and cancelling
/// one tenant's never touches the other's. `spawn` starts the
/// evaluation loop of an alert that has no task yet.
fn apply_alert_task(
    alert_tasks: &mut HashMap<AlertKey, task::JoinHandle<()>>,
    task: AlertTask,
    spawn: impl FnOnce(Box<dyn AlertTrait>) -> task::JoinHandle<()>,
) {
    match task {
        AlertTask::Create(alert) => {
            let key = alert_key(*alert.get_id(), alert.get_tenant_id());
            // check if the alert already exists
            if alert_tasks.contains_key(&key) {
                error!("Alert with id {} already exists", alert.get_id());
                return;
            }

            // store the handle in the map, since it is not awaited, it will keep on running
            alert_tasks.insert(key, spawn(alert));
        }
        AlertTask::Delete(ulid, tenant) => {
            // check if the alert exists
            if let Some(handle) = alert_tasks.remove(&(tenant, ulid)) {
                // cancel the task
                handle.abort();
                trace!("Alert with id {} deleted from evaluation tasks list", ulid);
            } else {
                error!(
                    "Alert with id {} does not exist in evaluation tasks list",
                    ulid
                );
            }
        }
    }
}

/// Evaluates `alert` every evaluation interval until the task is aborted.
fn spawn_alert_evaluation(alert: Box<dyn AlertTrait>) -> task::JoinHandle<()> {
    let id = *alert.get_id();
    tokio::spawn(async move {
        let mut retry_counter = 0;
        loop {
            let sleep_duration = match alerts_utils::evaluate_alert(&*alert).await {
                Ok(_) => {
                    retry_counter = 0;
                    alert.get_eval_frequency()
                }
                Err(err) => {
                    let retry_delay =
                        if alert.get_query_type() == crate::alerts::AlertQueryType::Promql {
                            alert.get_eval_frequency()
                        } else {
                            1
                        };
                    warn!(
                        "Error while evaluation- {}\nRetrying after sleeping for {} minute(s)",
                        err, retry_delay
                    );
                    retry_counter += 1;

                    if retry_counter > 3
                        && alert.get_query_type() != crate::alerts::AlertQueryType::Promql
                    {
                        error!(
                            "Alert with id {} failed to evaluate after 3 retries with err- {}",
                            id, err
                        );
                        break;
                    }
                    retry_delay
                }
            };
            tokio::time::sleep(Duration::from_secs(sleep_duration * 60)).await;
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn shutdown_waits_for_rotation_after_conversion_permit_returns() {
        let slots = Arc::new(Semaphore::new(1));
        let permit = slots.clone().try_acquire_owned().unwrap();
        let (entered, rotating) = oneshot::channel();
        let (resume, wait) = std::sync::mpsc::channel();
        let tick = tokio::spawn(async move {
            conversion_slot_or_rotate(&slots, move || {
                entered.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(30)).unwrap();
            })
            .await
        });
        rotating.await.unwrap();
        drop(permit);
        assert!(ROTATION_ONLY.try_lock().is_err());
        resume.send(()).unwrap();
        assert!(tick.await.unwrap().is_none());
        let _shutdown = tokio::time::timeout(Duration::from_secs(30), ROTATION_ONLY.lock())
            .await
            .unwrap();
    }

    #[test]
    fn parse_test_fast_sync_secs_validates_bounds() {
        assert_eq!(parse_test_fast_sync_secs(None), None);
        assert_eq!(parse_test_fast_sync_secs(Some("")), None);
        assert_eq!(parse_test_fast_sync_secs(Some("0")), None);
        assert_eq!(parse_test_fast_sync_secs(Some("60")), None);
        assert_eq!(parse_test_fast_sync_secs(Some("abc")), None);
        assert_eq!(
            parse_test_fast_sync_secs(Some("1")),
            Some(Duration::from_secs(1))
        );
        assert_eq!(
            parse_test_fast_sync_secs(Some(" 2 ")),
            Some(Duration::from_secs(2))
        );
        assert_eq!(
            parse_test_fast_sync_secs(Some("59")),
            Some(Duration::from_secs(59))
        );
    }

    #[tokio::test]
    async fn await_sync_worker_catches_and_reports_task_panic() {
        let panicking = tokio::spawn(async {
            panic!("simulated local sync panic");
        });
        assert!(await_sync_worker("local sync", panicking).await);

        let clean = tokio::spawn(async {});
        assert!(!await_sync_worker("local sync", clean).await);
    }

    #[tokio::test]
    async fn supervisor_restarts_local_sync_after_panic_instead_of_silently_exiting() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let local_starts = Arc::new(AtomicUsize::new(0));
        let (restarted_tx, restarted_rx) = oneshot::channel();
        let restarted_tx = Arc::new(std::sync::Mutex::new(Some(restarted_tx)));

        let local_starts_clone = Arc::clone(&local_starts);
        let spawn_local = move || {
            let attempt = local_starts_clone.fetch_add(1, Ordering::SeqCst) + 1;
            let (outbox_tx, outbox_rx) = oneshot::channel::<()>();
            let (inbox_tx, inbox_rx) = oneshot::channel::<()>();
            let restarted_tx = Arc::clone(&restarted_tx);
            let handle = task::spawn(async move {
                let worker = tokio::spawn(async move {
                    if attempt == 1 {
                        panic!("boom in local_sync worker");
                    }
                    if let Some(tx) = restarted_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    let _ = inbox_rx.await;
                });
                let _ = await_sync_worker("local sync", worker).await;
                let _ = outbox_tx.send(());
            });
            (handle, outbox_rx, inbox_tx)
        };

        let spawn_remote = || {
            let (outbox_tx, outbox_rx) = oneshot::channel::<()>();
            let (inbox_tx, inbox_rx) = oneshot::channel::<()>();
            let handle = task::spawn(async move {
                let _ = inbox_rx.await;
                let _ = outbox_tx.send(());
            });
            (handle, outbox_rx, inbox_tx)
        };

        let (cancel_tx, cancel_rx) = oneshot::channel();
        let supervisor = tokio::spawn(supervise_sync_tasks(
            cancel_rx,
            spawn_local,
            spawn_remote,
            Duration::from_millis(5),
        ));

        tokio::time::timeout(Duration::from_secs(5), restarted_rx)
            .await
            .expect("supervisor must restart local_sync after panic")
            .unwrap();
        assert_eq!(local_starts.load(Ordering::SeqCst), 2);

        cancel_tx.send(()).unwrap();
        supervisor.await.unwrap().unwrap();
    }
}

#[cfg(test)]
mod alert_task_tests {
    use ulid::Ulid;

    use super::*;
    use crate::alerts::alert_structs::AlertConfig;
    use crate::alerts::alert_types::ThresholdAlert;

    fn alert(id: Ulid, tenant: Option<&str>) -> Box<dyn AlertTrait> {
        let mut config: AlertConfig = serde_json::from_value(serde_json::json!({
            "version": "v2", "id": id, "severity": "high", "title": "Errors",
            "queryType": "code", "query": "SELECT COUNT(*) FROM logs", "datasets": ["logs"],
            "alertType": "threshold",
            "thresholdConfig": {"operator": ">", "value": 1.0},
            "evalConfig": {"rollingWindow": {"evalStart": "5m", "evalEnd": "now", "evalFrequency": 1}},
            "targets": [], "notificationState": "notify", "notificationConfig": {"interval": 1},
            "created": chrono::Utc::now()
        }))
        .unwrap();
        config.tenant_id = tenant.map(str::to_owned);
        Box::new(ThresholdAlert::from(config))
    }

    /// A stand-in for an evaluation loop: runs until aborted.
    fn never_ending(_alert: Box<dyn AlertTrait>) -> task::JoinHandle<()> {
        tokio::spawn(std::future::pending())
    }

    async fn cancelled(handle: &task::AbortHandle) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !handle.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a deleted alert's task is cancelled");
    }

    #[tokio::test]
    async fn tenants_with_the_same_alert_id_each_get_a_task() {
        let id = Ulid::new();
        let mut tasks = HashMap::new();

        apply_alert_task(
            &mut tasks,
            AlertTask::Create(alert(id, Some("acme"))),
            never_ending,
        );
        apply_alert_task(
            &mut tasks,
            AlertTask::Create(alert(id, Some("globex"))),
            never_ending,
        );
        apply_alert_task(&mut tasks, AlertTask::Create(alert(id, None)), never_ending);

        let mut keys: Vec<_> = tasks.keys().cloned().collect();
        keys.sort();
        assert_eq!(
            keys,
            [
                (crate::parseable::DEFAULT_TENANT.to_owned(), id),
                ("acme".to_owned(), id),
                ("globex".to_owned(), id),
            ]
        );

        // A second task for an alert that already has one is not started
        apply_alert_task(
            &mut tasks,
            AlertTask::Create(alert(id, Some("acme"))),
            |_| panic!("an alert is only scheduled once"),
        );
        assert_eq!(tasks.len(), 3);
        for (_, handle) in tasks {
            handle.abort();
        }
    }

    #[tokio::test]
    async fn deleting_a_task_leaves_the_same_id_in_another_tenant_running() {
        let id = Ulid::new();
        let mut tasks = HashMap::new();
        apply_alert_task(
            &mut tasks,
            AlertTask::Create(alert(id, Some("acme"))),
            never_ending,
        );
        apply_alert_task(
            &mut tasks,
            AlertTask::Create(alert(id, Some("globex"))),
            never_ending,
        );
        let handle = |tasks: &HashMap<AlertKey, task::JoinHandle<()>>, tenant: &str| {
            tasks.get(&(tenant.to_owned(), id)).unwrap().abort_handle()
        };
        let (acme, globex) = (handle(&tasks, "acme"), handle(&tasks, "globex"));

        apply_alert_task(
            &mut tasks,
            AlertTask::Delete(id, "globex".to_owned()),
            never_ending,
        );

        cancelled(&globex).await;
        assert_eq!(tasks.len(), 1);
        assert!(
            !acme.is_finished(),
            "the other tenant's alert was cancelled"
        );

        // Deleting it again, or an ID the tenant does not have, changes nothing
        for task in [
            AlertTask::Delete(id, "globex".to_owned()),
            AlertTask::Delete(Ulid::new(), "acme".to_owned()),
        ] {
            apply_alert_task(&mut tasks, task, never_ending);
        }
        assert_eq!(tasks.len(), 1);
        tokio::task::yield_now().await;
        assert!(!acme.is_finished());

        apply_alert_task(
            &mut tasks,
            AlertTask::Delete(id, "acme".to_owned()),
            never_ending,
        );
        assert!(tasks.is_empty());
        cancelled(&acme).await;
    }
}

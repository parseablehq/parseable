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

#[cfg(target_os = "linux")]
use std::path::{Path, PathBuf};
#[cfg(target_os = "linux")]
use std::sync::OnceLock;
use std::sync::{Arc, LazyLock, atomic::AtomicBool};

use actix_web::{
    body::MessageBody,
    dev::{ServiceRequest, ServiceResponse},
    error::Error,
    error::ErrorServiceUnavailable,
    middleware::Next,
};
use sysinfo::{MemoryRefreshKind, ProcessRefreshKind, ProcessesToUpdate, RefreshKind, System};
use tokio::{
    select,
    time::{Duration, MissedTickBehavior, interval},
};
use tracing::{info, trace, warn};

use crate::analytics::{SYS_INFO, refresh_process_info};
use crate::metrics::{record_disk_metrics, record_process_cpu_time, record_process_metrics_sample};
use crate::parseable::PARSEABLE;

const PROCESS_METRICS_SAMPLE_INTERVAL: Duration = Duration::from_secs(5);
#[cfg(target_os = "linux")]
const CGROUP_V2_CPU_MAX_FILE: &str = "cpu.max";
#[cfg(target_os = "linux")]
const CGROUP_V1_CPU_QUOTA_FILE: &str = "cpu.cfs_quota_us";
#[cfg(target_os = "linux")]
const CGROUP_V1_CPU_PERIOD_FILE: &str = "cpu.cfs_period_us";

static SERVER_OK: LazyLock<Arc<AtomicBool>> = LazyLock::new(|| Arc::new(AtomicBool::new(true)));

#[cfg(target_os = "linux")]
fn cpu_quota_cores(quota: &str, period: &str) -> Result<Option<f64>, ()> {
    let quota = quota.trim();
    if quota == "max" || quota == "-1" {
        return Ok(None);
    }

    let quota = quota.parse::<f64>().map_err(|_| ())?;
    let period = period.trim().parse::<f64>().map_err(|_| ())?;
    if quota <= 0.0 || period <= 0.0 {
        return Err(());
    }

    Ok(Some(quota / period))
}

#[cfg(target_os = "linux")]
fn cgroup_directory(pathname: &str, root: &str, mount_point: &Path) -> Option<PathBuf> {
    let pathname = Path::new(pathname);
    if pathname == Path::new("/") {
        return Some(mount_point.to_path_buf());
    }
    Some(mount_point.join(pathname.strip_prefix(root).ok()?))
}

/// Where this process's CPU quota is read from. The cgroup a process is in,
/// and where its hierarchy is mounted, do not change while it runs, but the
/// quota in these files can (an in-place resize), so only the location is
/// resolved once and the files are read on every sample.
#[cfg(target_os = "linux")]
#[derive(Debug, Clone, PartialEq)]
enum CgroupCpuFiles {
    V2 { cpu_max: PathBuf },
    V1 { quota: PathBuf, period: PathBuf },
}

/// `None` when the process has no CPU cgroup this code can read, which is
/// as permanent as a resolved location.
#[cfg(target_os = "linux")]
static CGROUP_CPU_FILES: OnceLock<Option<CgroupCpuFiles>> = OnceLock::new();

/// Finds the CPU quota files from `/proc/self/cgroup` and
/// `/proc/self/mountinfo`. `Err` when those cannot be read, which may be
/// transient and is not remembered.
#[cfg(target_os = "linux")]
fn resolve_cgroup_cpu_files() -> Result<Option<CgroupCpuFiles>, ()> {
    let process = procfs::process::Process::myself().map_err(|_| ())?;
    let cgroups = process.cgroups().map_err(|_| ())?.0;
    let mounts = process.mountinfo().map_err(|_| ())?.0;

    if let (Some(cgroup), Some(mount)) = (
        cgroups.iter().find(|group| group.hierarchy == 0),
        mounts.iter().find(|mount| mount.fs_type == "cgroup2"),
    ) {
        return Ok(
            cgroup_directory(&cgroup.pathname, &mount.root, &mount.mount_point).map(|directory| {
                CgroupCpuFiles::V2 {
                    cpu_max: directory.join(CGROUP_V2_CPU_MAX_FILE),
                }
            }),
        );
    }

    let Some(cgroup) = cgroups
        .iter()
        .find(|group| group.controllers.iter().any(|item| item == "cpu"))
    else {
        return Ok(None);
    };
    let Some(mount) = mounts
        .iter()
        .find(|mount| mount.fs_type == "cgroup" && mount.super_options.contains_key("cpu"))
    else {
        return Ok(None);
    };
    Ok(
        cgroup_directory(&cgroup.pathname, &mount.root, &mount.mount_point).map(|directory| {
            CgroupCpuFiles::V1 {
                quota: directory.join(CGROUP_V1_CPU_QUOTA_FILE),
                period: directory.join(CGROUP_V1_CPU_PERIOD_FILE),
            }
        }),
    )
}

#[cfg(target_os = "linux")]
fn read_cgroup_cpu_limit(files: &CgroupCpuFiles) -> Result<Option<f64>, ()> {
    match files {
        CgroupCpuFiles::V2 { cpu_max } => {
            let cpu_max = std::fs::read_to_string(cpu_max).map_err(|_| ())?;
            let mut values = cpu_max.split_whitespace();
            cpu_quota_cores(values.next().ok_or(())?, values.next().ok_or(())?)
        }
        CgroupCpuFiles::V1 { quota, period } => {
            let quota = std::fs::read_to_string(quota).map_err(|_| ())?;
            let period = std::fs::read_to_string(period).map_err(|_| ())?;
            cpu_quota_cores(&quota, &period)
        }
    }
}

#[cfg(target_os = "linux")]
fn cgroup_cpu_limit_cores() -> Result<Option<f64>, ()> {
    let files = match CGROUP_CPU_FILES.get() {
        Some(files) => files,
        None => {
            let resolved = resolve_cgroup_cpu_files()?;
            CGROUP_CPU_FILES.get_or_init(|| resolved)
        }
    };
    read_cgroup_cpu_limit(files.as_ref().ok_or(())?)
}

#[cfg(not(target_os = "linux"))]
fn cgroup_cpu_limit_cores() -> Result<Option<f64>, ()> {
    Err(())
}

pub fn cpu_limit_cores() -> f64 {
    match cgroup_cpu_limit_cores() {
        Ok(Some(limit)) => limit,
        Ok(None) => num_cpus::get() as f64,
        Err(()) => 0.0,
    }
}

/// Reads the CPU time this process has used since it started, for the CPU
/// cores gauge.
///
/// On Linux it reads this process's own `/proc/self/stat`: one small file,
/// no other process looked at, no lock shared with anything and no thread
/// pool involved.
///
/// Elsewhere, and on Linux if that file cannot be read, it asks `sysinfo`
/// through a handle of its own. The shared `SYS_INFO` handle is refreshed and
/// held by others (the process metrics sample, the analytics report, the
/// about page), so a reading taken through it would wait for them. A
/// `sysinfo` refresh still looks at more than this process (on Linux it lists
/// `/proc` before it filters) and spreads that over the rayon pool it is
/// called on, so it is run on a one-thread pool of its own, never on the
/// global pool that ingestion uses.
#[derive(Default)]
struct ProcessCpuTimeReader {
    /// Made on first use
    sysinfo: Option<(System, sysinfo::Pid)>,
}

/// Where a `sysinfo` refresh for the CPU time reading runs.
static CPU_TIME_SYSINFO_POOL: LazyLock<Option<rayon::ThreadPool>> = LazyLock::new(|| {
    rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .thread_name(|_| "cpu-time-sample".to_owned())
        .build()
        .ok()
});

/// The CPU time this process has used, from its own `/proc/self/stat`.
#[cfg(target_os = "linux")]
fn own_cpu_time_from_proc() -> Option<std::time::Duration> {
    let stat = procfs::process::Process::myself().ok()?.stat().ok()?;
    let ticks_per_second = procfs::ticks_per_second();
    (ticks_per_second > 0).then(|| {
        std::time::Duration::from_millis(
            stat.utime.saturating_add(stat.stime).saturating_mul(1_000) / ticks_per_second,
        )
    })
}

impl ProcessCpuTimeReader {
    /// The CPU time used so far and the moment it was read. Blocking: it
    /// reads `/proc` on Linux. `None` where the platform reports no such
    /// figure for the current process.
    fn read(&mut self) -> Option<(std::time::Instant, std::time::Duration)> {
        #[cfg(target_os = "linux")]
        {
            if let Some(cpu_time) = own_cpu_time_from_proc() {
                return Some((std::time::Instant::now(), cpu_time));
            }
        }
        self.read_with_sysinfo()
    }

    fn read_with_sysinfo(&mut self) -> Option<(std::time::Instant, std::time::Duration)> {
        if self.sysinfo.is_none() {
            self.sysinfo = Some((System::new(), sysinfo::get_current_pid().ok()?));
        }
        let (system, pid) = self.sysinfo.as_mut()?;
        let pid = *pid;
        let mut refresh = || {
            system.refresh_processes_specifics(
                ProcessesToUpdate::Some(&[pid]),
                true,
                // Only the CPU figures, and not each process's threads
                ProcessRefreshKind::nothing().with_cpu().without_tasks(),
            );
        };
        match CPU_TIME_SYSINFO_POOL.as_ref() {
            Some(pool) => pool.install(refresh),
            None => refresh(),
        }
        let cpu_time = system.process(pid)?.accumulated_cpu_time();
        Some((
            std::time::Instant::now(),
            std::time::Duration::from_millis(cpu_time),
        ))
    }
}

/// Stops the task when dropped.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Feeds the CPU cores gauge from a task of its own, so that a reading is
/// neither delayed by the other samples the resource monitor takes in turn
/// (memory, the shared system handle, disk usage) nor skipped while the
/// monitor waits out a rejection period.
fn spawn_process_cpu_time_sampler() -> AbortOnDrop {
    AbortOnDrop(tokio::spawn(async move {
        let mut reader = ProcessCpuTimeReader::default();
        let mut sample_interval = interval(PROCESS_METRICS_SAMPLE_INTERVAL);
        // A late reading is followed by the next one a full interval later,
        // not by a burst of readings to catch up
        sample_interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            sample_interval.tick().await;
            let sampled = tokio::task::spawn_blocking(move || {
                let reading = reader.read();
                (reader, reading)
            })
            .await;
            let reading = match sampled {
                Ok((returned, reading)) => {
                    reader = returned;
                    reading
                }
                Err(error) => {
                    warn!("Process CPU time sampling stopped: {error}");
                    return;
                }
            };
            if let Some((at, cpu_time)) = reading {
                record_process_cpu_time(at, cpu_time);
            }
        }
    }))
}

async fn sample_process_metrics() {
    // Refreshing and reading `/proc` blocks, so all of it runs off the
    // async workers.
    let process_metrics = tokio::task::spawn_blocking(|| {
        let process_metrics = sysinfo::get_current_pid().ok().and_then(|pid| {
            let mut sys = SYS_INFO.lock().unwrap();
            refresh_process_info(&mut sys, pid);
            let total_mem = if let Some(cgroup) = sys.cgroup_limits() {
                cgroup.total_memory
            } else {
                sys.total_memory()
            };
            sys.process(pid)
                .map(|process| (process.cpu_usage() as f64, process.memory(), total_mem))
        });

        process_metrics.map(|(cpu_usage, memory_bytes, total_mem)| {
            (cpu_usage, memory_bytes, total_mem, cpu_limit_cores())
        })
    })
    .await
    .unwrap();
    if let Some((cpu_usage, memory_bytes, total_mem, cpu_limit_cores)) = process_metrics {
        record_process_metrics_sample(cpu_usage, memory_bytes, total_mem, cpu_limit_cores);
    }

    let staging_path = PARSEABLE.options.staging_dir().clone();
    let hot_tier_path = PARSEABLE.hot_tier_dir().clone();
    tokio::task::spawn_blocking(move || {
        record_disk_metrics("staging", &staging_path);
        if let Some(hot_tier_path) = hot_tier_path {
            record_disk_metrics("hottier", &hot_tier_path);
        }
    })
    .await
    .unwrap();
}

/// Whether memory use is within `memory_threshold` (a fraction) of the
/// cgroup limit, or of host memory outside a cgroup. Blocking: it reads
/// `/proc` and the cgroup files.
fn memory_within_threshold(memory_threshold: f64) -> bool {
    // Created with memory already refreshed.
    let system = System::new_with_specifics(
        RefreshKind::nothing().with_memory(MemoryRefreshKind::everything()),
    );
    if let Some(cgroup) = system.cgroup_limits() {
        (cgroup.rss as f64) <= memory_threshold * (cgroup.total_memory as f64)
    } else {
        (system.used_memory() as f64) <= memory_threshold * (system.total_memory() as f64)
    }
}

/// Spawn a background task to monitor system resources
pub fn spawn_resource_monitor(shutdown_rx: tokio::sync::oneshot::Receiver<()>) {
    tokio::spawn(async move {
        // Runs until this task ends, whichever way it ends
        let _cpu_time_sampler = spawn_process_cpu_time_sampler();
        let resource_check_interval = PARSEABLE.options.resource_check_interval;
        let mut check_interval = interval(Duration::from_secs(resource_check_interval));
        let mut process_metrics_interval = interval(PROCESS_METRICS_SAMPLE_INTERVAL);
        let mut shutdown_rx = shutdown_rx;

        let memory_threshold = (PARSEABLE.options.memory_utilization_threshold / 100.0) as f64;

        loop {
            select! {
                _ = check_interval.tick() => {
                    if !PARSEABLE.options.resource_check_enabled {
                        continue;
                    }

                    // Off the async workers: it reads `/proc` and cgroup files.
                    let resource_ok = match tokio::task::spawn_blocking(move || {
                        memory_within_threshold(memory_threshold)
                    })
                    .await
                    {
                        Ok(resource_ok) => resource_ok,
                        Err(error) => {
                            warn!("Resource check failed, keeping the previous state: {error}");
                            continue;
                        }
                    };
                    SERVER_OK.store(resource_ok, std::sync::atomic::Ordering::SeqCst);

                    // Log state changes
                    if resource_ok {
                        info!("Resource utilization back to normal - requests will be accepted");
                    } else {
                        warn!("Resource utilization too high - requests will be rejected");

                        // sleep for rejection duration (+ the check interval)
                        let rejection_delay = tokio::time::sleep(Duration::from_secs(
                            PARSEABLE.options.rejection_duration,
                        ));
                        tokio::pin!(rejection_delay);

                        loop {
                            select! {
                                _ = &mut rejection_delay => break,
                                _ = process_metrics_interval.tick() => {
                                    sample_process_metrics().await;
                                },
                                _ = &mut shutdown_rx => {
                                    trace!("Resource monitor shutting down");
                                    return;
                                }
                            }
                        }
                    }
                },
                _ = process_metrics_interval.tick() => {
                    sample_process_metrics().await;
                },
                _ = &mut shutdown_rx => {
                    trace!("Resource monitor shutting down");
                    break;
                }
            }
        }
    });
}

#[cfg(test)]
mod cpu_time_reader_tests {
    use std::time::{Duration, Instant};

    use super::ProcessCpuTimeReader;

    /// More work than the counter's resolution (10 ms on Linux)
    fn use_cpu() {
        let busy_until = Instant::now() + Duration::from_millis(200);
        let mut work = 0u64;
        while Instant::now() < busy_until {
            work = std::hint::black_box(work.wrapping_mul(31).wrapping_add(1));
        }
    }

    #[test]
    fn process_cpu_time_is_read_without_the_shared_system_handle() {
        let mut reader = ProcessCpuTimeReader::default();
        // Held as the analytics report holds it while it refreshes: a reading
        // that needed the shared handle would never return
        let _shared = crate::analytics::SYS_INFO
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let (first_at, first) = reader.read().expect("a reading of this process");
        use_cpu();
        let (second_at, second) = reader.read().expect("a reading of this process");

        assert!(second_at > first_at);
        // A counter: it only grows
        assert!(
            second > first,
            "no CPU time counted: {first:?} then {second:?}"
        );
    }

    /// On Linux the reading comes from the process's own stat file, and the
    /// `sysinfo` handle is never made.
    #[cfg(target_os = "linux")]
    #[test]
    fn process_cpu_time_comes_from_the_process_own_stat_file_on_linux() {
        let before = super::own_cpu_time_from_proc().expect("/proc/self/stat is readable");
        let mut reader = ProcessCpuTimeReader::default();
        let (_, read) = reader.read().expect("a reading of this process");
        assert!(read >= before);
        assert!(reader.sysinfo.is_none(), "sysinfo was used on Linux");
    }

    /// The fallback agrees with the direct reading: the same counter.
    #[test]
    fn the_sysinfo_fallback_reads_the_same_counter() {
        let mut reader = ProcessCpuTimeReader::default();
        let (first_at, first) = reader
            .read_with_sysinfo()
            .expect("a reading of this process");
        use_cpu();
        let (second_at, second) = reader
            .read_with_sysinfo()
            .expect("a reading of this process");
        assert!(second_at > first_at);
        assert!(
            second > first,
            "no CPU time counted: {first:?} then {second:?}"
        );
        #[cfg(target_os = "linux")]
        {
            let direct = super::own_cpu_time_from_proc().expect("/proc/self/stat is readable");
            // Read just after, so not less; other test threads keep using CPU,
            // so only a loose upper bound
            assert!(direct >= second, "{direct:?} < {second:?}");
            assert!(
                direct - second < Duration::from_secs(60),
                "{direct:?}, {second:?}"
            );
        }
    }
}

/// Middleware to check system resource utilization before processing requests
/// Returns 503 Service Unavailable if resources are over-utilized
pub async fn check_resource_utilization_middleware(
    req: ServiceRequest,
    next: Next<impl MessageBody>,
) -> Result<ServiceResponse<impl MessageBody>, Error> {
    let resource_ok = SERVER_OK.load(std::sync::atomic::Ordering::SeqCst);

    if !resource_ok {
        let error_msg = "Server resources over-utilized";
        warn!(
            "Rejecting request to {} due to resource constraints",
            req.path()
        );
        return Err(ErrorServiceUnavailable(error_msg));
    }

    // Continue processing the request if resource utilization is within limits
    next.call(req).await
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::{
        CGROUP_CPU_FILES, CgroupCpuFiles, cgroup_cpu_limit_cores, cpu_quota_cores,
        read_cgroup_cpu_limit, resolve_cgroup_cpu_files,
    };

    #[test]
    fn parses_limited_and_unlimited_cpu_quotas() {
        assert_eq!(cpu_quota_cores("50000", "100000"), Ok(Some(0.5)));
        assert_eq!(cpu_quota_cores("max", "100000"), Ok(None));
        assert_eq!(cpu_quota_cores("-1", "100000"), Ok(None));
    }

    #[test]
    fn rejects_invalid_cpu_quotas() {
        assert_eq!(cpu_quota_cores("invalid", "100000"), Err(()));
        assert_eq!(cpu_quota_cores("50000", "0"), Err(()));
    }

    #[test]
    fn cached_cgroup_location_rereads_the_quota_files() {
        let directory = tempfile::tempdir().unwrap();
        let cpu_max = directory.path().join("cpu.max");
        let v2 = CgroupCpuFiles::V2 {
            cpu_max: cpu_max.clone(),
        };
        // A missing file is an error, as before.
        assert_eq!(read_cgroup_cpu_limit(&v2), Err(()));
        std::fs::write(&cpu_max, "50000 100000\n").unwrap();
        assert_eq!(read_cgroup_cpu_limit(&v2), Ok(Some(0.5)));
        // A changed quota is seen on the next read of the same location.
        std::fs::write(&cpu_max, "max 100000\n").unwrap();
        assert_eq!(read_cgroup_cpu_limit(&v2), Ok(None));
        std::fs::write(&cpu_max, "200000 100000\n").unwrap();
        assert_eq!(read_cgroup_cpu_limit(&v2), Ok(Some(2.0)));
        std::fs::write(&cpu_max, "50000\n").unwrap();
        assert_eq!(read_cgroup_cpu_limit(&v2), Err(()));

        let quota = directory.path().join("cpu.cfs_quota_us");
        let period = directory.path().join("cpu.cfs_period_us");
        let v1 = CgroupCpuFiles::V1 {
            quota: quota.clone(),
            period: period.clone(),
        };
        std::fs::write(&quota, "25000\n").unwrap();
        assert_eq!(read_cgroup_cpu_limit(&v1), Err(()));
        std::fs::write(&period, "100000\n").unwrap();
        assert_eq!(read_cgroup_cpu_limit(&v1), Ok(Some(0.25)));
        std::fs::write(&quota, "-1\n").unwrap();
        assert_eq!(read_cgroup_cpu_limit(&v1), Ok(None));
    }

    #[test]
    fn cgroup_location_is_resolved_once() {
        // Whatever this host has, repeated reads agree with a fresh resolution.
        let first = cgroup_cpu_limit_cores();
        let resolved = CGROUP_CPU_FILES.get().cloned();
        if let Ok(fresh) = resolve_cgroup_cpu_files() {
            assert_eq!(resolved, Some(fresh.clone()));
            let expected = fresh.as_ref().ok_or(()).and_then(read_cgroup_cpu_limit);
            assert_eq!(first, expected);
        }
        assert_eq!(cgroup_cpu_limit_cores(), first);
        assert_eq!(CGROUP_CPU_FILES.get().cloned(), resolved);
    }
}

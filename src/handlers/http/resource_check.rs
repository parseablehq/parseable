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
use std::sync::{Arc, LazyLock, RwLock, atomic::AtomicBool};

use actix_web::{
    HttpResponse,
    body::MessageBody,
    dev::{ServiceRequest, ServiceResponse},
    error::{Error, InternalError},
    http::header::RETRY_AFTER,
    middleware::Next,
};
use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};
use tokio::{
    select,
    time::{Duration, Instant, MissedTickBehavior, interval},
};
use tracing::{info, trace, warn};

use crate::analytics::{SYS_INFO, refresh_process_info};
use crate::metrics::{
    record_disk_metrics, record_jemalloc_metrics, record_process_cpu_time,
    record_process_metrics_sample,
};
use crate::parseable::PARSEABLE;

const PROCESS_METRICS_SAMPLE_INTERVAL: Duration = Duration::from_secs(5);
const MEMORY_CHECK_INTERVAL: Duration = Duration::from_millis(500);
const SOFT_RELIEF_MIN_INTERVAL: Duration = Duration::from_secs(2);
/// Hysteresis margin below the hard watermark before ingest resumes.
pub const HARD_WATERMARK_HYSTERESIS_PCT: f64 = 7.0;
#[cfg(target_os = "linux")]
const CGROUP_V2_CPU_MAX_FILE: &str = "cpu.max";
#[cfg(target_os = "linux")]
const CGROUP_V1_CPU_QUOTA_FILE: &str = "cpu.cfs_quota_us";
#[cfg(target_os = "linux")]
const CGROUP_V1_CPU_PERIOD_FILE: &str = "cpu.cfs_period_us";
#[cfg(target_os = "linux")]
const CGROUP_V2_MEMORY_MAX_FILE: &str = "memory.max";
#[cfg(target_os = "linux")]
const CGROUP_V2_MEMORY_CURRENT_FILE: &str = "memory.current";
#[cfg(target_os = "linux")]
const CGROUP_V1_MEMORY_LIMIT_FILE: &str = "memory.limit_in_bytes";
#[cfg(target_os = "linux")]
const CGROUP_V1_MEMORY_USAGE_FILE: &str = "memory.usage_in_bytes";
#[cfg(target_os = "linux")]
const CGROUP_MEMORY_STAT_FILE: &str = "memory.stat";
/// Values at or above 2^56 bytes (~72 PB) represent Linux's cgroup v1
/// "unlimited" `PAGE_COUNTER_MAX` sentinel rather than a real memory cap.
#[cfg(target_os = "linux")]
const CGROUP_V1_UNLIMITED_THRESHOLD: u64 = 1u64 << 56;
#[cfg(target_os = "linux")]
const MAX_CGROUP_ANCESTOR_DEPTH: usize = 64;

static SERVER_OK: LazyLock<Arc<AtomicBool>> = LazyLock::new(|| Arc::new(AtomicBool::new(true)));

type MemoryPressureHook = Arc<dyn Fn() + Send + Sync + 'static>;

static MEMORY_PRESSURE_HOOKS: LazyLock<RwLock<Vec<MemoryPressureHook>>> =
    LazyLock::new(|| RwLock::new(Vec::new()));

/// Registers a callback invoked when memory utilization reaches the soft
/// watermark (for example, to evict or flush in-memory staging writers).
pub fn register_memory_pressure_hook<F>(hook: F)
where
    F: Fn() + Send + Sync + 'static,
{
    let mut hooks = MEMORY_PRESSURE_HOOKS
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    hooks.push(Arc::new(hook));
}

/// Invokes all registered memory-pressure eviction callbacks.
pub fn trigger_memory_pressure_eviction() {
    let hooks = {
        let guard = MEMORY_PRESSURE_HOOKS
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.clone()
    };
    for hook in hooks {
        hook();
    }
}

/// Snapshot of current memory usage and effective memory limit in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemorySnapshot {
    pub used_bytes: u64,
    pub limit_bytes: u64,
}

impl MemorySnapshot {
    /// Utilization as a percentage in `[0.0, ..)`. Returns `0.0` when limit is zero.
    pub fn utilization_pct(&self) -> f64 {
        if self.limit_bytes == 0 {
            return 0.0;
        }
        (self.used_bytes as f64 / self.limit_bytes as f64) * 100.0
    }
}

/// Action chosen by [`MemoryPressureController`] for a sampled utilization percentage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PressureAction {
    Normal,
    SoftTrim,
    HardReject,
}

/// Two-watermark memory pressure controller with hysteresis on hard-watermark recovery.
#[derive(Debug, Clone)]
pub struct MemoryPressureController {
    soft_threshold_pct: f64,
    hard_threshold_pct: f64,
    recover_threshold_pct: f64,
    rejecting: bool,
}

impl MemoryPressureController {
    pub fn new(soft_threshold_pct: f64, hard_threshold_pct: f64) -> Self {
        let hard_threshold_pct = hard_threshold_pct.clamp(0.0, 100.0);
        let soft_threshold_pct = soft_threshold_pct.clamp(0.0, hard_threshold_pct);
        let recover_threshold_pct = if hard_threshold_pct <= HARD_WATERMARK_HYSTERESIS_PCT {
            hard_threshold_pct * 0.5
        } else {
            hard_threshold_pct - HARD_WATERMARK_HYSTERESIS_PCT
        };
        Self {
            soft_threshold_pct,
            hard_threshold_pct,
            recover_threshold_pct,
            rejecting: false,
        }
    }

    pub fn is_rejecting(&self) -> bool {
        self.rejecting
    }

    pub fn recover_threshold_pct(&self) -> f64 {
        self.recover_threshold_pct
    }

    pub fn evaluate(&mut self, usage_pct: f64) -> PressureAction {
        if self.rejecting {
            let recovered = if self.recover_threshold_pct == 0.0 {
                usage_pct <= 0.0
            } else {
                usage_pct < self.recover_threshold_pct
            };
            if recovered {
                self.rejecting = false;
                if usage_pct >= self.soft_threshold_pct && self.soft_threshold_pct > 0.0 {
                    PressureAction::SoftTrim
                } else {
                    PressureAction::Normal
                }
            } else {
                PressureAction::HardReject
            }
        } else if usage_pct >= self.hard_threshold_pct {
            self.rejecting = true;
            PressureAction::HardReject
        } else if usage_pct >= self.soft_threshold_pct {
            PressureAction::SoftTrim
        } else {
            PressureAction::Normal
        }
    }
}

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

#[cfg(target_os = "linux")]
#[derive(Debug, Clone, PartialEq, Eq)]
enum CgroupMemoryFiles {
    V2 {
        directory: PathBuf,
        mount_point: PathBuf,
    },
    V1 {
        directory: PathBuf,
        mount_point: PathBuf,
    },
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone)]
struct CgroupEntry {
    hierarchy: u32,
    controllers: Vec<String>,
    pathname: String,
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone)]
struct MountEntry {
    root: String,
    mount_point: PathBuf,
    fs_type: String,
    has_memory_controller: bool,
}

#[cfg(target_os = "linux")]
static CGROUP_MEMORY_FILES: OnceLock<Option<CgroupMemoryFiles>> = OnceLock::new();

#[cfg(target_os = "linux")]
static HOST_MEM_TOTAL_BYTES: OnceLock<u64> = OnceLock::new();

#[cfg(target_os = "linux")]
fn parse_cgroup_v2_memory_limit(raw: &str) -> Result<Option<u64>, ()> {
    let trimmed = raw.trim();
    if trimmed == "max" {
        return Ok(None);
    }
    let bytes = trimmed.parse::<u64>().map_err(|_| ())?;
    if bytes == 0 {
        return Err(());
    }
    Ok(Some(bytes))
}

#[cfg(target_os = "linux")]
fn parse_cgroup_v1_memory_limit(raw: &str) -> Result<Option<u64>, ()> {
    let trimmed = raw.trim();
    let bytes = trimmed.parse::<u64>().map_err(|_| ())?;
    if bytes == 0 {
        return Err(());
    }
    if bytes >= CGROUP_V1_UNLIMITED_THRESHOLD {
        return Ok(None);
    }
    Ok(Some(bytes))
}

#[cfg(target_os = "linux")]
fn parse_memory_stat_field(raw: &str, key: &str) -> Option<u64> {
    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        if parts.next() == Some(key) {
            return parts.next().and_then(|v| v.parse::<u64>().ok());
        }
    }
    None
}

#[cfg(target_os = "linux")]
fn parse_proc_meminfo(raw: &str) -> Option<(u64, Option<u64>)> {
    let mut mem_total = None;
    let mut mem_available = None;
    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            mem_total = rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<u64>().ok())
                .map(|kb| kb.saturating_mul(1024));
        } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
            mem_available = rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<u64>().ok())
                .map(|kb| kb.saturating_mul(1024));
        }
        if mem_total.is_some() && mem_available.is_some() {
            break;
        }
    }
    Some((mem_total?, mem_available))
}

#[cfg(target_os = "linux")]
fn parse_proc_statm_rss(raw: &str, page_size: u64) -> Option<u64> {
    let resident_pages = raw.split_whitespace().nth(1)?.parse::<u64>().ok()?;
    Some(resident_pages.saturating_mul(page_size))
}

#[cfg(target_os = "linux")]
fn unescape_mount_field(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 3 < bytes.len()
            && bytes[i + 1..i + 4]
                .iter()
                .all(|b| (b'0'..=b'7').contains(b))
        {
            let val =
                ((bytes[i + 1] - b'0') << 6) | ((bytes[i + 2] - b'0') << 3) | (bytes[i + 3] - b'0');
            out.push(val);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap_or_else(|_| raw.to_owned())
}

#[cfg(target_os = "linux")]
fn resolve_cgroup_memory_files_from(
    cgroups: &[CgroupEntry],
    mounts: &[MountEntry],
) -> Option<CgroupMemoryFiles> {
    let v2 = if let (Some(cgroup), Some(mount)) = (
        cgroups.iter().find(|group| group.hierarchy == 0),
        mounts.iter().find(|mount| mount.fs_type == "cgroup2"),
    ) {
        let root = unescape_mount_field(&mount.root);
        let mount_point = PathBuf::from(unescape_mount_field(&mount.mount_point.to_string_lossy()));
        cgroup_directory(&cgroup.pathname, &root, &mount_point).map(|directory| {
            CgroupMemoryFiles::V2 {
                directory,
                mount_point,
            }
        })
    } else {
        None
    };

    let v1 = cgroups
        .iter()
        .find(|group| group.controllers.iter().any(|item| item == "memory"))
        .and_then(|cgroup| {
            let mount = mounts
                .iter()
                .find(|mount| mount.fs_type == "cgroup" && mount.has_memory_controller)?;
            let root = unescape_mount_field(&mount.root);
            let mount_point =
                PathBuf::from(unescape_mount_field(&mount.mount_point.to_string_lossy()));
            cgroup_directory(&cgroup.pathname, &root, &mount_point).map(|directory| {
                CgroupMemoryFiles::V1 {
                    directory,
                    mount_point,
                }
            })
        });

    // On hybrid hosts (unified v2 mount + v1 memory controller), prefer v2 only
    // when v1 does not own the memory controller, or when v2 exposes memory.max.
    match (v2, v1) {
        (Some(v2_files), None) => Some(v2_files),
        (None, Some(v1_files)) => Some(v1_files),
        (Some(v2_files), Some(v1_files)) => {
            if let CgroupMemoryFiles::V2 { ref directory, .. } = v2_files
                && directory.join(CGROUP_V2_MEMORY_MAX_FILE).exists()
            {
                Some(v2_files)
            } else {
                Some(v1_files)
            }
        }
        (None, None) => None,
    }
}

#[cfg(target_os = "linux")]
fn resolve_cgroup_memory_files() -> Result<Option<CgroupMemoryFiles>, ()> {
    let process = procfs::process::Process::myself().map_err(|_| ())?;
    let cgroups: Vec<CgroupEntry> = process
        .cgroups()
        .map_err(|_| ())?
        .0
        .into_iter()
        .map(|group| CgroupEntry {
            hierarchy: group.hierarchy,
            controllers: group.controllers,
            pathname: group.pathname,
        })
        .collect();
    let mounts: Vec<MountEntry> = process
        .mountinfo()
        .map_err(|_| ())?
        .0
        .into_iter()
        .map(|mount| MountEntry {
            root: mount.root,
            mount_point: mount.mount_point,
            fs_type: mount.fs_type,
            has_memory_controller: mount.super_options.contains_key("memory"),
        })
        .collect();
    Ok(resolve_cgroup_memory_files_from(&cgroups, &mounts))
}

#[cfg(target_os = "linux")]
fn read_cgroup_memory(
    files: &CgroupMemoryFiles,
    host_mem_total: u64,
) -> Result<Option<MemorySnapshot>, ()> {
    match files {
        CgroupMemoryFiles::V2 {
            directory,
            mount_point,
        } => {
            let mut most_pressured: Option<MemorySnapshot> = None;
            let mut saw_any_limit_file = false;
            let mut current_dir = Some(directory.as_path());
            let mut depth = 0usize;

            while let Some(dir) = current_dir {
                if !dir.starts_with(mount_point) || depth >= MAX_CGROUP_ANCESTOR_DEPTH {
                    break;
                }
                depth += 1;
                if let Ok(raw_max) = std::fs::read_to_string(dir.join(CGROUP_V2_MEMORY_MAX_FILE)) {
                    saw_any_limit_file = true;
                    if let Some(limit) = parse_cgroup_v2_memory_limit(&raw_max)? {
                        let effective_limit = if host_mem_total > 0 {
                            limit.min(host_mem_total)
                        } else {
                            limit
                        };
                        if let Ok(raw_cur) =
                            std::fs::read_to_string(dir.join(CGROUP_V2_MEMORY_CURRENT_FILE))
                            && let Ok(current) = raw_cur.trim().parse::<u64>()
                        {
                            let (anon, inactive_file) =
                                match std::fs::read_to_string(dir.join(CGROUP_MEMORY_STAT_FILE)) {
                                    Ok(stat) => (
                                        parse_memory_stat_field(&stat, "anon").unwrap_or(0),
                                        parse_memory_stat_field(&stat, "inactive_file")
                                            .unwrap_or(0),
                                    ),
                                    Err(_) => (0, 0),
                                };
                            let used_bytes = current.saturating_sub(inactive_file).max(anon);
                            let candidate = MemorySnapshot {
                                used_bytes,
                                limit_bytes: effective_limit,
                            };
                            let replace = most_pressured.is_none_or(|best| {
                                let c_pct = candidate.utilization_pct();
                                let b_pct = best.utilization_pct();
                                c_pct > b_pct
                                    || (c_pct == b_pct && candidate.limit_bytes < best.limit_bytes)
                            });
                            if replace {
                                most_pressured = Some(candidate);
                            }
                        }
                    }
                }
                if dir == mount_point {
                    break;
                }
                current_dir = dir.parent();
            }

            if let Some(snapshot) = most_pressured {
                Ok(Some(snapshot))
            } else if saw_any_limit_file {
                Ok(None)
            } else {
                Err(())
            }
        }
        CgroupMemoryFiles::V1 {
            directory,
            mount_point,
        } => {
            let mut most_pressured: Option<MemorySnapshot> = None;
            let mut saw_any_limit_file = false;
            let mut current_dir = Some(directory.as_path());
            let mut depth = 0usize;

            while let Some(dir) = current_dir {
                if !dir.starts_with(mount_point) || depth >= MAX_CGROUP_ANCESTOR_DEPTH {
                    break;
                }
                depth += 1;
                if let Ok(raw_limit) =
                    std::fs::read_to_string(dir.join(CGROUP_V1_MEMORY_LIMIT_FILE))
                {
                    saw_any_limit_file = true;
                    if let Some(limit) = parse_cgroup_v1_memory_limit(&raw_limit)? {
                        let effective_limit = if host_mem_total > 0 {
                            limit.min(host_mem_total)
                        } else {
                            limit
                        };
                        if let Ok(raw_usage) =
                            std::fs::read_to_string(dir.join(CGROUP_V1_MEMORY_USAGE_FILE))
                            && let Ok(usage) = raw_usage.trim().parse::<u64>()
                        {
                            let cache =
                                match std::fs::read_to_string(dir.join(CGROUP_MEMORY_STAT_FILE)) {
                                    Ok(stat) => parse_memory_stat_field(&stat, "total_cache")
                                        .or_else(|| parse_memory_stat_field(&stat, "cache"))
                                        .unwrap_or(0),
                                    Err(_) => 0,
                                };
                            let used_bytes = usage.saturating_sub(cache);
                            let candidate = MemorySnapshot {
                                used_bytes,
                                limit_bytes: effective_limit,
                            };
                            let replace = most_pressured.is_none_or(|best| {
                                let c_pct = candidate.utilization_pct();
                                let b_pct = best.utilization_pct();
                                c_pct > b_pct
                                    || (c_pct == b_pct && candidate.limit_bytes < best.limit_bytes)
                            });
                            if replace {
                                most_pressured = Some(candidate);
                            }
                        }
                    }
                }
                if dir == mount_point {
                    break;
                }
                current_dir = dir.parent();
            }

            if let Some(snapshot) = most_pressured {
                Ok(Some(snapshot))
            } else if saw_any_limit_file {
                Ok(None)
            } else {
                Err(())
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn read_cgroup_min_limit(files: &CgroupMemoryFiles, host_mem_total: u64) -> Option<u64> {
    let mut min_limit: Option<u64> = None;
    let (directory, mount_point, is_v2) = match files {
        CgroupMemoryFiles::V2 {
            directory,
            mount_point,
        } => (directory.as_path(), mount_point.as_path(), true),
        CgroupMemoryFiles::V1 {
            directory,
            mount_point,
        } => (directory.as_path(), mount_point.as_path(), false),
    };
    let mut current_dir = Some(directory);
    let mut depth = 0usize;
    while let Some(dir) = current_dir {
        if !dir.starts_with(mount_point) || depth >= MAX_CGROUP_ANCESTOR_DEPTH {
            break;
        }
        depth += 1;
        let parsed = if is_v2 {
            std::fs::read_to_string(dir.join(CGROUP_V2_MEMORY_MAX_FILE))
                .ok()
                .and_then(|raw| parse_cgroup_v2_memory_limit(&raw).ok().flatten())
        } else {
            std::fs::read_to_string(dir.join(CGROUP_V1_MEMORY_LIMIT_FILE))
                .ok()
                .and_then(|raw| parse_cgroup_v1_memory_limit(&raw).ok().flatten())
        };
        if let Some(limit) = parsed {
            min_limit = Some(min_limit.map_or(limit, |best| best.min(limit)));
        }
        if dir == mount_point {
            break;
        }
        current_dir = dir.parent();
    }
    min_limit.map(|limit| {
        if host_mem_total > 0 {
            limit.min(host_mem_total)
        } else {
            limit
        }
    })
}

#[cfg(target_os = "linux")]
fn host_mem_total_bytes() -> u64 {
    *HOST_MEM_TOTAL_BYTES.get_or_init(|| {
        std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|raw| parse_proc_meminfo(&raw))
            .map(|(total, _)| total)
            .unwrap_or_else(|| {
                let mut sys = System::new();
                sys.refresh_memory();
                sys.total_memory()
            })
    })
}

#[cfg(not(target_os = "linux"))]
fn host_mem_total_bytes() -> u64 {
    let mut sys = System::new();
    sys.refresh_memory();
    sys.total_memory()
}

#[cfg(target_os = "linux")]
fn read_linux_memory_snapshot() -> Option<MemorySnapshot> {
    let host_total = host_mem_total_bytes();
    let files = CGROUP_MEMORY_FILES
        .get_or_init(|| resolve_cgroup_memory_files().ok().flatten())
        .as_ref();
    if let Some(files) = files
        && let Ok(Some(snapshot)) = read_cgroup_memory(files, host_total)
    {
        return Some(snapshot);
    }

    if let Ok(raw_meminfo) = std::fs::read_to_string("/proc/meminfo")
        && let Some((total, available)) = parse_proc_meminfo(&raw_meminfo)
        && total > 0
    {
        let used = match available {
            Some(avail) => total.saturating_sub(avail),
            None => std::fs::read_to_string("/proc/self/statm")
                .ok()
                .and_then(|raw| parse_proc_statm_rss(&raw, procfs::page_size()))
                .unwrap_or(0),
        };
        return Some(MemorySnapshot {
            used_bytes: used,
            limit_bytes: total,
        });
    }

    if host_total > 0
        && let Ok(raw_statm) = std::fs::read_to_string("/proc/self/statm")
        && let Some(rss) = parse_proc_statm_rss(&raw_statm, procfs::page_size())
    {
        return Some(MemorySnapshot {
            used_bytes: rss,
            limit_bytes: host_total,
        });
    }

    None
}

/// Reusable memory usage reader that avoids rebuilding `sysinfo::System` on
/// every check tick.
#[derive(Default)]
struct MemoryUsageReader {
    #[cfg(not(target_os = "linux"))]
    sysinfo: Option<System>,
}

impl MemoryUsageReader {
    fn read(&mut self) -> Option<MemorySnapshot> {
        #[cfg(target_os = "linux")]
        {
            read_linux_memory_snapshot()
        }
        #[cfg(not(target_os = "linux"))]
        {
            let sys = self.sysinfo.get_or_insert_with(System::new);
            sys.refresh_memory();
            let limit = sys.total_memory();
            (limit > 0).then(|| MemorySnapshot {
                used_bytes: sys.used_memory(),
                limit_bytes: limit,
            })
        }
    }
}

static LAST_MEMORY_SNAPSHOT: std::sync::Mutex<Option<(Instant, MemorySnapshot)>> =
    std::sync::Mutex::new(None);

fn update_cached_memory_snapshot(snapshot: MemorySnapshot) {
    if let Ok(mut guard) = LAST_MEMORY_SNAPSHOT.lock() {
        *guard = Some((Instant::now(), snapshot));
    }
}

/// Returns the most recent memory snapshot if sampled within the last second,
/// avoiding redundant blocking `/proc` or cgroup scans on concurrent queries.
pub fn cached_memory_snapshot() -> Option<MemorySnapshot> {
    let guard = LAST_MEMORY_SNAPSHOT.lock().ok()?;
    let (sampled_at, snapshot) = (*guard)?;
    (sampled_at.elapsed() <= Duration::from_secs(1)).then_some(snapshot)
}

/// Reads current memory usage and effective memory limit without rebuilding
/// `sysinfo::System` on Linux.
pub fn read_memory_snapshot() -> Option<MemorySnapshot> {
    let mut reader = MemoryUsageReader::default();
    let snapshot = reader.read();
    if let Some(s) = snapshot {
        update_cached_memory_snapshot(s);
    }
    snapshot
}

/// Returns the effective memory limit in bytes (smallest finite cgroup v2/v1
/// ancestor limit clamped by host `MemTotal`, or host `MemTotal` when unlimited).
pub fn effective_memory_limit_bytes() -> u64 {
    #[cfg(target_os = "linux")]
    {
        let host_total = host_mem_total_bytes();
        let files = CGROUP_MEMORY_FILES
            .get_or_init(|| resolve_cgroup_memory_files().ok().flatten())
            .as_ref();
        if let Some(files) = files
            && let Some(limit) = read_cgroup_min_limit(files, host_total)
            && limit > 0
        {
            return limit;
        }
        if host_total > 0 {
            return host_total;
        }
    }
    read_memory_snapshot()
        .map(|snapshot| snapshot.limit_bytes)
        .filter(|limit| *limit > 0)
        .unwrap_or_else(host_mem_total_bytes)
}

#[cfg(test)]
pub(crate) static SOFT_PRESSURE_TEST_LOCK: LazyLock<tokio::sync::Mutex<()>> =
    LazyLock::new(|| tokio::sync::Mutex::new(()));

/// Releases non-essential caches (including all shards of the small-file body
/// and bound `ParquetMetaData` cache), invokes registered memory-pressure
/// eviction hooks (such as in-memory staging writers), and purges jemalloc
/// dirty pages.
pub(crate) fn run_soft_pressure_relief() {
    let field_stats_evicted = crate::storage::field_stats::clear_staged_field_stats_cache();
    let metadata_evicted = crate::catalog::manifest::clear_parquet_metadata_cache();
    // Decoded manifests and stream JSONs that are past their TTL. They are
    // never served again, yet stay resident until the cache is next used.
    // The live ones are left to the queries sharing them: they are bounded,
    // expire within seconds, and dropping them would only make those queries
    // fetch and decode them again while memory is short.
    let stream_metadata = crate::metastore::metadata_cache::evict_expired();
    let decoded_manifests =
        crate::metastore::decoded_manifest_cache::DECODED_MANIFEST_CACHE.evict_under_pressure();
    let small_file_bytes = crate::query::clear_small_file_cache();
    trigger_memory_pressure_eviction();
    if let Err(err) = crate::utils::allocator::purge_all_arenas() {
        warn!("jemalloc arena purge failed under memory pressure: {err}");
    }
    info!(
        field_stats_evicted,
        metadata_evicted,
        stream_metadata_evicted = stream_metadata.entries,
        stream_metadata_bytes = stream_metadata.bytes,
        decoded_manifests_evicted = decoded_manifests.entries,
        decoded_manifests_bytes = decoded_manifests.bytes,
        small_file_bytes,
        "Memory soft-pressure relief completed"
    );
}

async fn sample_process_metrics() {
    // Refreshing and reading `/proc` blocks, so all of it runs off the
    // async workers.
    let process_metrics = tokio::task::spawn_blocking(|| {
        let total_mem = effective_memory_limit_bytes();
        let process_metrics = sysinfo::get_current_pid().ok().and_then(|pid| {
            let mut sys = SYS_INFO.lock().unwrap();
            refresh_process_info(&mut sys, pid);
            sys.process(pid)
                .map(|process| (process.cpu_usage() as f64, process.memory(), total_mem))
        });

        record_jemalloc_metrics();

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

/// Spawn a background task to monitor system resources with two-watermark
/// adaptive backpressure and hysteresis recovery.
pub fn spawn_resource_monitor(shutdown_rx: tokio::sync::oneshot::Receiver<()>) {
    tokio::spawn(async move {
        // Runs until this task ends, whichever way it ends
        let _cpu_time_sampler = spawn_process_cpu_time_sampler();
        let mut check_interval = interval(MEMORY_CHECK_INTERVAL);
        check_interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut process_metrics_interval = interval(PROCESS_METRICS_SAMPLE_INTERVAL);
        process_metrics_interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut shutdown_rx = shutdown_rx;

        let mut reader = Some(MemoryUsageReader::default());
        let mut controller = MemoryPressureController::new(
            PARSEABLE.options.memory_soft_threshold as f64,
            PARSEABLE.options.memory_utilization_threshold as f64,
        );
        let mut last_soft_relief: Option<Instant> = None;

        loop {
            select! {
                _ = check_interval.tick() => {
                    if !PARSEABLE.options.resource_check_enabled {
                        continue;
                    }

                    // Off the async workers: reads cgroup files or `/proc/meminfo`.
                    let mut owned_reader = reader.take().unwrap_or_default();
                    let sampled = match tokio::task::spawn_blocking(move || {
                        let snapshot = owned_reader.read();
                        (owned_reader, snapshot)
                    })
                    .await
                    {
                        Ok((returned, snapshot)) => {
                            reader = Some(returned);
                            snapshot
                        }
                        Err(error) => {
                            warn!("Resource check failed, keeping the previous state: {error}");
                            continue;
                        }
                    };

                    let Some(snapshot) = sampled else {
                        continue;
                    };
                    update_cached_memory_snapshot(snapshot);

                    let usage_pct = snapshot.utilization_pct();
                    let was_rejecting = controller.is_rejecting();
                    let action = controller.evaluate(usage_pct);
                    let now = Instant::now();
                    let should_run_soft_relief = last_soft_relief
                        .is_none_or(|prev| now.duration_since(prev) >= SOFT_RELIEF_MIN_INTERVAL);

                    match action {
                        PressureAction::Normal => {
                            crate::parseable::set_memory_staging_external_pressure(false);
                            if was_rejecting {
                                SERVER_OK.store(true, std::sync::atomic::Ordering::SeqCst);
                                info!(
                                    usage_pct = format_args!("{usage_pct:.1}%"),
                                    "Memory utilization recovered below hysteresis threshold - requests will be accepted"
                                );
                            }
                        }
                        PressureAction::SoftTrim => {
                            crate::parseable::set_memory_staging_external_pressure(true);
                            if was_rejecting {
                                SERVER_OK.store(true, std::sync::atomic::Ordering::SeqCst);
                                info!(
                                    usage_pct = format_args!("{usage_pct:.1}%"),
                                    "Memory utilization recovered below hard hysteresis threshold - requests will be accepted"
                                );
                            }
                            if should_run_soft_relief {
                                last_soft_relief = Some(now);
                                let _ = tokio::task::spawn_blocking(run_soft_pressure_relief).await;
                            }
                        }
                        PressureAction::HardReject => {
                            crate::parseable::set_memory_staging_external_pressure(true);
                            if !was_rejecting {
                                SERVER_OK.store(false, std::sync::atomic::Ordering::SeqCst);
                                warn!(
                                    usage_pct = format_args!("{usage_pct:.1}%"),
                                    used_bytes = snapshot.used_bytes,
                                    limit_bytes = snapshot.limit_bytes,
                                    recover_below_pct = controller.recover_threshold_pct(),
                                    "Memory utilization exceeded hard threshold - rejecting ingest requests"
                                );
                            }
                            if should_run_soft_relief {
                                last_soft_relief = Some(now);
                                let _ = tokio::task::spawn_blocking(run_soft_pressure_relief).await;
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

/// Middleware to check system resource utilization before processing requests.
/// Returns HTTP 503 Service Unavailable with `Retry-After: 1` if resources are over-utilized.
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
        let response = HttpResponse::ServiceUnavailable()
            .insert_header((RETRY_AFTER, "1"))
            .body(error_msg);
        return Err(InternalError::from_response(error_msg, response).into());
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

    #[test]
    fn cgroup_v2_parses_max_nested_limits_working_set_and_clamps_to_host_mem() {
        use super::{
            CgroupMemoryFiles, MemorySnapshot, parse_cgroup_v2_memory_limit, read_cgroup_memory,
        };

        assert_eq!(parse_cgroup_v2_memory_limit("max\n"), Ok(None));
        assert_eq!(
            parse_cgroup_v2_memory_limit("1073741824\n"),
            Ok(Some(1073741824))
        );
        assert_eq!(parse_cgroup_v2_memory_limit("0\n"), Err(()));
        assert_eq!(parse_cgroup_v2_memory_limit("bogus\n"), Err(()));

        let mount = tempfile::tempdir().unwrap();
        let pod_dir = mount.path().join("kubepods").join("pod123");
        let container_dir = pod_dir.join("container456");
        std::fs::create_dir_all(&container_dir).unwrap();

        let v2 = CgroupMemoryFiles::V2 {
            directory: container_dir.clone(),
            mount_point: mount.path().to_path_buf(),
        };

        // Missing files produce Err(()).
        assert_eq!(read_cgroup_memory(&v2, 8 * 1024 * 1024 * 1024), Err(()));

        // Unlimited leaf with no constrained parent returns Ok(None).
        std::fs::write(container_dir.join("memory.max"), "max\n").unwrap();
        assert_eq!(read_cgroup_memory(&v2, 8 * 1024 * 1024 * 1024), Ok(None));

        // Parent pod sets 2 GiB limit while leaf is "max" -> inherits parent's limit and usage.
        let two_gib = 2 * 1024 * 1024 * 1024u64;
        std::fs::write(pod_dir.join("memory.max"), format!("{two_gib}\n")).unwrap();
        std::fs::write(pod_dir.join("memory.current"), "1500000000\n").unwrap();
        std::fs::write(
            pod_dir.join("memory.stat"),
            "anon 800000000\nfile 700000000\ninactive_file 500000000\n",
        )
        .unwrap();
        assert_eq!(
            read_cgroup_memory(&v2, 8 * 1024 * 1024 * 1024),
            Ok(Some(MemorySnapshot {
                // 1_500_000_000 - 500_000_000 = 1_000_000_000 (>= anon 800_000_000)
                used_bytes: 1_000_000_000,
                limit_bytes: two_gib,
            }))
        );

        // Tighter leaf limit overrides parent limit.
        let one_gib = 1024 * 1024 * 1024u64;
        std::fs::write(container_dir.join("memory.max"), format!("{one_gib}\n")).unwrap();
        std::fs::write(container_dir.join("memory.current"), "900000000\n").unwrap();
        std::fs::write(
            container_dir.join("memory.stat"),
            "anon 600000000\ninactive_file 400000000\n",
        )
        .unwrap();
        assert_eq!(
            read_cgroup_memory(&v2, 8 * 1024 * 1024 * 1024),
            Ok(Some(MemorySnapshot {
                // 900M - 400M = 500M, floored by anon 600M -> 600M
                used_bytes: 600_000_000,
                limit_bytes: one_gib,
            }))
        );

        // Clamped by host MemTotal when container limit exceeds host RAM;
        // both pod (1000M) and container (600M) clamp to host_mem, so the
        // higher-pressure ancestor (pod, 1000M / 512 MiB) is reported.
        let host_mem = 512 * 1024 * 1024u64;
        assert_eq!(
            read_cgroup_memory(&v2, host_mem),
            Ok(Some(MemorySnapshot {
                used_bytes: 1_000_000_000,
                limit_bytes: host_mem,
            }))
        );
    }

    #[test]
    fn cgroup_v1_parses_limits_unlimited_sentinel_total_cache_and_clamps() {
        use super::{
            CgroupMemoryFiles, MemorySnapshot, parse_cgroup_v1_memory_limit, read_cgroup_memory,
        };

        // Typical Linux kernel cgroup v1 unlimited sentinel (i64::MAX rounded to page size)
        assert_eq!(
            parse_cgroup_v1_memory_limit("9223372036854771712\n"),
            Ok(None)
        );
        assert_eq!(parse_cgroup_v1_memory_limit("0\n"), Err(()));
        assert_eq!(
            parse_cgroup_v1_memory_limit("2147483648\n"),
            Ok(Some(2147483648))
        );

        let mount = tempfile::tempdir().unwrap();
        let container_dir = mount.path().join("docker").join("abc123");
        std::fs::create_dir_all(&container_dir).unwrap();

        let v1 = CgroupMemoryFiles::V1 {
            directory: container_dir.clone(),
            mount_point: mount.path().to_path_buf(),
        };

        std::fs::write(
            container_dir.join("memory.limit_in_bytes"),
            "9223372036854771712\n",
        )
        .unwrap();
        assert_eq!(read_cgroup_memory(&v1, 8 * 1024 * 1024 * 1024), Ok(None));

        let four_gib = 4 * 1024 * 1024 * 1024u64;
        std::fs::write(
            container_dir.join("memory.limit_in_bytes"),
            format!("{four_gib}\n"),
        )
        .unwrap();
        std::fs::write(container_dir.join("memory.usage_in_bytes"), "3000000000\n").unwrap();
        std::fs::write(
            container_dir.join("memory.stat"),
            "cache 200000000\ntotal_cache 500000000\nrss 2400000000\n",
        )
        .unwrap();
        assert_eq!(
            read_cgroup_memory(&v1, 8 * 1024 * 1024 * 1024),
            Ok(Some(MemorySnapshot {
                used_bytes: 2_500_000_000,
                limit_bytes: four_gib,
            }))
        );

        // Clamped by host MemTotal when v1 limit > host RAM.
        let host_mem = 2 * 1024 * 1024 * 1024u64;
        assert_eq!(
            read_cgroup_memory(&v1, host_mem),
            Ok(Some(MemorySnapshot {
                used_bytes: 2_500_000_000,
                limit_bytes: host_mem,
            }))
        );
    }

    #[test]
    fn resolve_cgroup_memory_files_handles_v2_v1_nested_paths_and_mountinfo() {
        use std::path::PathBuf;

        use super::{CgroupEntry, CgroupMemoryFiles, MountEntry, resolve_cgroup_memory_files_from};

        // Cgroup v2 nested path under mount root "/"
        let v2_resolved = resolve_cgroup_memory_files_from(
            &[CgroupEntry {
                hierarchy: 0,
                controllers: vec![],
                pathname: "/kubepods/burstable/pod1/c1".into(),
            }],
            &[MountEntry {
                root: "/".into(),
                mount_point: PathBuf::from("/sys/fs/cgroup"),
                fs_type: "cgroup2".into(),
                has_memory_controller: false,
            }],
        );
        assert_eq!(
            v2_resolved,
            Some(CgroupMemoryFiles::V2 {
                directory: PathBuf::from("/sys/fs/cgroup/kubepods/burstable/pod1/c1"),
                mount_point: PathBuf::from("/sys/fs/cgroup"),
            })
        );

        // Cgroup v2 inside container cgroup namespace (pathname == "/")
        let v2_ns = resolve_cgroup_memory_files_from(
            &[CgroupEntry {
                hierarchy: 0,
                controllers: vec![],
                pathname: "/".into(),
            }],
            &[MountEntry {
                root: "/kubepods/pod1/c1".into(),
                mount_point: PathBuf::from("/sys/fs/cgroup"),
                fs_type: "cgroup2".into(),
                has_memory_controller: false,
            }],
        );
        assert_eq!(
            v2_ns,
            Some(CgroupMemoryFiles::V2 {
                directory: PathBuf::from("/sys/fs/cgroup"),
                mount_point: PathBuf::from("/sys/fs/cgroup"),
            })
        );

        // Cgroup v1 with memory controller and bind-mounted root
        let v1_resolved = resolve_cgroup_memory_files_from(
            &[
                CgroupEntry {
                    hierarchy: 3,
                    controllers: vec!["cpu".into()],
                    pathname: "/docker/c1".into(),
                },
                CgroupEntry {
                    hierarchy: 5,
                    controllers: vec!["memory".into()],
                    pathname: "/docker/c1/sub".into(),
                },
            ],
            &[
                MountEntry {
                    root: "/".into(),
                    mount_point: PathBuf::from("/sys/fs/cgroup/cpu"),
                    fs_type: "cgroup".into(),
                    has_memory_controller: false,
                },
                MountEntry {
                    root: "/docker/c1".into(),
                    mount_point: PathBuf::from("/sys/fs/cgroup/memory"),
                    fs_type: "cgroup".into(),
                    has_memory_controller: true,
                },
            ],
        );
        assert_eq!(
            v1_resolved,
            Some(CgroupMemoryFiles::V1 {
                directory: PathBuf::from("/sys/fs/cgroup/memory/sub"),
                mount_point: PathBuf::from("/sys/fs/cgroup/memory"),
            })
        );

        // Non-cgroup host (no cgroup mounts) returns None cleanly
        assert_eq!(resolve_cgroup_memory_files_from(&[], &[]), None);
    }

    #[test]
    fn parses_proc_meminfo_and_statm_fallback() {
        use super::{parse_proc_meminfo, parse_proc_statm_rss};

        let sample = "\
MemTotal:       16384000 kB\n\
MemFree:         2000000 kB\n\
MemAvailable:    6384000 kB\n";
        let (total, avail) = parse_proc_meminfo(sample).unwrap();
        assert_eq!(total, 16_384_000 * 1024);
        assert_eq!(avail, Some(6_384_000 * 1024));

        // Older kernels without MemAvailable
        let no_avail = "MemTotal:       4096 kB\nMemFree:        1024 kB\n";
        assert_eq!(parse_proc_meminfo(no_avail), Some((4096 * 1024, None)));

        // /proc/self/statm resident pages * page_size
        assert_eq!(
            parse_proc_statm_rss("10000 2500 500 100 0 2000 0\n", 4096),
            Some(2500 * 4096)
        );
    }
}

#[cfg(test)]
mod backpressure_tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use actix_web::{
        App, HttpResponse, http::header::RETRY_AFTER, middleware::from_fn, test as actix_test, web,
    };

    use super::{
        HARD_WATERMARK_HYSTERESIS_PCT, MemoryPressureController, MemorySnapshot, PressureAction,
        SERVER_OK, check_resource_utilization_middleware, effective_memory_limit_bytes,
        read_memory_snapshot, register_memory_pressure_hook, run_soft_pressure_relief,
    };

    #[test]
    fn two_watermark_controller_hysteresis_transitions() {
        let mut ctrl = MemoryPressureController::new(75.0, 85.0);
        assert_eq!(
            ctrl.recover_threshold_pct(),
            85.0 - HARD_WATERMARK_HYSTERESIS_PCT
        );
        assert!(!ctrl.is_rejecting());

        // Below soft watermark -> Normal
        assert_eq!(ctrl.evaluate(50.0), PressureAction::Normal);
        assert_eq!(ctrl.evaluate(74.9), PressureAction::Normal);
        assert!(!ctrl.is_rejecting());

        // Soft watermark [75%, 85%) -> SoftTrim without rejecting
        assert_eq!(ctrl.evaluate(75.0), PressureAction::SoftTrim);
        assert_eq!(ctrl.evaluate(84.9), PressureAction::SoftTrim);
        assert!(!ctrl.is_rejecting());

        // Crossing hard watermark >= 85% -> HardReject
        assert_eq!(ctrl.evaluate(85.0), PressureAction::HardReject);
        assert!(ctrl.is_rejecting());

        // Hysteresis holds rejection between [78.0%, 85.0%) to avoid flapping
        assert_eq!(ctrl.evaluate(84.0), PressureAction::HardReject);
        assert_eq!(ctrl.evaluate(80.0), PressureAction::HardReject);
        assert_eq!(ctrl.evaluate(78.0), PressureAction::HardReject);
        assert!(ctrl.is_rejecting());

        // Dropping strictly below 78.0% recovers immediately (into SoftTrim since >= 75%)
        assert_eq!(ctrl.evaluate(77.9), PressureAction::SoftTrim);
        assert!(!ctrl.is_rejecting());

        // Dropping below soft returns to Normal
        assert_eq!(ctrl.evaluate(74.9), PressureAction::Normal);
        assert!(!ctrl.is_rejecting());

        // Direct drop from HardReject to below soft recovers straight to Normal
        assert_eq!(ctrl.evaluate(90.0), PressureAction::HardReject);
        assert!(ctrl.is_rejecting());
        assert_eq!(ctrl.evaluate(60.0), PressureAction::Normal);
        assert!(!ctrl.is_rejecting());
    }

    #[test]
    fn memory_snapshot_utilization_and_host_reading() {
        let snap = MemorySnapshot {
            used_bytes: 750,
            limit_bytes: 1000,
        };
        assert!((snap.utilization_pct() - 75.0).abs() < 1e-9);
        assert_eq!(
            MemorySnapshot {
                used_bytes: 100,
                limit_bytes: 0,
            }
            .utilization_pct(),
            0.0
        );

        let live = read_memory_snapshot().expect("memory snapshot should be readable on host");
        assert!(live.limit_bytes > 0);
        assert_eq!(effective_memory_limit_bytes(), live.limit_bytes);
    }

    #[test]
    fn soft_pressure_relief_invokes_registered_hook_and_clears_caches() {
        use crate::metastore::metadata_cache::METADATA_CACHE;

        let _soft_guard = super::SOFT_PRESSURE_TEST_LOCK.blocking_lock();

        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&hits);
        register_memory_pressure_hook(move || {
            hits_clone.fetch_add(1, Ordering::SeqCst);
        });

        let dummy_path = std::path::Path::new("/tmp/parseable-soft-pressure-test.parquet");
        crate::storage::field_stats::cache_staged_field_stats(dummy_path, 16, Vec::new());

        // A manifest of a query that is past its TTL in the process-wide
        // metadata cache (which a TTL of zero turns off). Nothing serves it
        // any more, but it is still held.
        let stream = "soft-pressure-relief-test";
        let ttl = METADATA_CACHE.ttl();
        if ttl <= std::time::Duration::from_secs(5)
            && let Some((_slot, lease)) = METADATA_CACHE.reserve_manifest_slot(stream, &None, "m")
        {
            lease
                .expect("no other test reserves this manifest")
                .fulfill(Some(crate::catalog::manifest::Manifest::default()));
            std::thread::sleep(ttl + std::time::Duration::from_millis(20));
        }

        run_soft_pressure_relief();

        assert!(
            hits.load(Ordering::SeqCst) >= 1,
            "registered memory pressure hook must be invoked"
        );
        assert!(
            crate::storage::field_stats::take_staged_field_stats(dummy_path, 16).is_none(),
            "staged field stats cache should be cleared under soft pressure"
        );
        assert!(
            !METADATA_CACHE.holds_manifest(stream, &None, "m"),
            "expired stream metadata should be dropped under soft pressure"
        );
    }

    #[actix_web::test]
    async fn middleware_returns_503_with_retry_after_1_when_overloaded() {
        let app = actix_test::init_service(
            App::new().service(
                web::scope("/api/v1")
                    .wrap(from_fn(check_resource_utilization_middleware))
                    .route("/logstream/test", web::post().to(HttpResponse::Ok)),
            ),
        )
        .await;

        // Guard ensures SERVER_OK is restored even if an assertion panics.
        struct RestoreServerOk;
        impl Drop for RestoreServerOk {
            fn drop(&mut self) {
                SERVER_OK.store(true, Ordering::SeqCst);
            }
        }
        let _restore = RestoreServerOk;

        SERVER_OK.store(false, Ordering::SeqCst);
        let req = actix_test::TestRequest::post()
            .uri("/api/v1/logstream/test")
            .to_request();
        let err = actix_test::try_call_service(&app, req)
            .await
            .expect_err("overloaded middleware must reject with 503 error response");
        let resp = err.error_response();
        assert_eq!(
            resp.status(),
            actix_web::http::StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            resp.headers()
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );

        // Once SERVER_OK recovers, requests succeed immediately.
        SERVER_OK.store(true, Ordering::SeqCst);
        let req = actix_test::TestRequest::post()
            .uri("/api/v1/logstream/test")
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
    }
}

#[cfg(test)]
mod track_e {
    use super::*;
    use proptest::prelude::*;

    fn threshold() -> impl Strategy<Value = f64> {
        prop_oneof![Just(0.0), Just(100.0), 0.0..=7.0, 0.0..=100.0]
    }

    proptest! {
        #[test]
        fn rejection_always_has_a_recovery_point(soft in threshold(), hard in threshold()) {
            let mut controller = MemoryPressureController::new(soft, hard);
            prop_assert_eq!(controller.evaluate(hard), PressureAction::HardReject);
            let recovery = controller.recover_threshold_pct();
            prop_assert!((0.0..=hard).contains(&recovery));
            if recovery > 0.0 {
                prop_assert_eq!(controller.evaluate(recovery), PressureAction::HardReject);
            }
            prop_assert_ne!(controller.evaluate(0.0), PressureAction::HardReject);
            prop_assert!(!controller.is_rejecting());
            prop_assert_eq!(controller.evaluate(hard), PressureAction::HardReject);
        }

        #[cfg(target_os = "linux")]
        #[test]
        fn parses_numeric_memory_fields(bytes in prop_oneof![any::<u64>(), Just(0), Just(u64::MAX), Just(CGROUP_V1_UNLIMITED_THRESHOLD - 1), Just(CGROUP_V1_UNLIMITED_THRESHOLD)], available in any::<u64>()) {
            let raw = format!(" \t{bytes}\n");
            let v2 = if bytes == 0 { Err(()) } else { Ok(Some(bytes)) };
            let v1 = v2.map(|limit| limit.filter(|&limit| limit < CGROUP_V1_UNLIMITED_THRESHOLD));
            prop_assert_eq!(parse_cgroup_v2_memory_limit(&raw), v2);
            prop_assert_eq!(parse_cgroup_v1_memory_limit(&raw), v1);
            let stat = format!("anon_extra 42\ninactive_file {available}\nanon\t{bytes}\n");
            prop_assert_eq!(parse_memory_stat_field(&stat, "anon"), Some(bytes));
            prop_assert_eq!(parse_memory_stat_field(&stat, "missing"), None);
            let info = format!("MemAvailable: {available} kB\nMemTotal: {bytes} kB\n");
            prop_assert_eq!(parse_proc_meminfo(&info), Some((bytes.saturating_mul(1024), Some(available.saturating_mul(1024)))));
        }

        #[cfg(target_os = "linux")]
        #[test]
        fn mount_escape_round_trips_utf8(path in any::<String>()) {
            let encoded: String = path.bytes().map(|byte| format!("\\{byte:03o}")).collect();
            prop_assert_eq!(unescape_mount_field(&encoded), path);
        }

        #[cfg(target_os = "linux")]
        #[test]
        fn malformed_memory_fields_are_rejected(suffix in any::<String>()) {
            let invalid = format!("!{suffix}");
            prop_assert_eq!(parse_cgroup_v2_memory_limit(&invalid), Err(()));
            prop_assert_eq!(parse_cgroup_v1_memory_limit(&invalid), Err(()));
            let stat = format!("anon {invalid}");
            prop_assert_eq!(parse_memory_stat_field(&stat, "anon"), None);
            let info = format!("MemTotal: {invalid}");
            prop_assert_eq!(parse_proc_meminfo(&info), None);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parent_pressure_wins_over_low_child_usage() {
        let root = tempfile::tempdir().unwrap();
        let child = root.path().join("child");
        std::fs::create_dir(&child).unwrap();
        for (limit_file, usage_file, files) in [
            (
                CGROUP_V2_MEMORY_MAX_FILE,
                CGROUP_V2_MEMORY_CURRENT_FILE,
                CgroupMemoryFiles::V2 {
                    directory: child.clone(),
                    mount_point: root.path().to_owned(),
                },
            ),
            (
                CGROUP_V1_MEMORY_LIMIT_FILE,
                CGROUP_V1_MEMORY_USAGE_FILE,
                CgroupMemoryFiles::V1 {
                    directory: child.clone(),
                    mount_point: root.path().to_owned(),
                },
            ),
        ] {
            for (dir, usage, limit) in [(root.path(), "95", "100"), (child.as_path(), "1", "50")] {
                std::fs::write(dir.join(limit_file), limit).unwrap();
                std::fs::write(dir.join(usage_file), usage).unwrap();
            }
            let snapshot = read_cgroup_memory(&files, 1000).unwrap().unwrap();
            assert_eq!((snapshot.used_bytes, snapshot.limit_bytes), (95, 100));
        }
    }
}

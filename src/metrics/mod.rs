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

pub mod prom_utils;
use std::{
    collections::VecDeque,
    path::Path,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

use crate::{
    handlers::{TelemetryType, http::metrics_path},
    stats::FullStats,
    utils::disk::disk_usage_for_path,
};
use actix_web::Responder;
use actix_web_prometheus::{PrometheusMetrics, PrometheusMetricsBuilder};
use error::MetricsError;
use once_cell::sync::Lazy;
use prometheus::{
    Gauge, GaugeVec, HistogramOpts, HistogramVec, IntCounterVec, IntGaugeVec, Opts, Registry,
    core::{Atomic, AtomicF64},
};

pub const METRICS_NAMESPACE: &str = env!("CARGO_PKG_NAME");

const SYNC_TASK_DURATION_BUCKETS: &[f64] = &[
    15.0, 30.0, 45.0, 60.0, 90.0, 120.0, 150.0, 180.0, 300.0, 600.0,
];

pub const QUERY_EXECUTE_TIME_BUCKETS: &[f64] = &[
    0.1, 0.2, 0.5, 1.0, 5.0, 15.0, 30.0, 45.0, 60.0, 90.0, 120.0, 150.0, 180.0,
];

pub static METRICS_REGISTRY: Lazy<Registry> = Lazy::new(|| {
    let registry = Registry::new();
    custom_metrics(&registry);
    registry
});

pub static EVENTS_INGESTED: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("events_ingested", "Events ingested for a stream").namespace(METRICS_NAMESPACE),
        &["stream", "format", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static EVENTS_INGESTED_SIZE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "events_ingested_size",
            "Events ingested size bytes for a stream",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "format", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static STORAGE_SIZE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("storage_size", "Storage size bytes for a stream").namespace(METRICS_NAMESPACE),
        &["type", "stream", "format", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static EVENTS_DELETED: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("events_deleted", "Events deleted for a stream").namespace(METRICS_NAMESPACE),
        &["stream", "format", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static EVENTS_DELETED_SIZE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "events_deleted_size",
            "Events deleted size bytes for a stream",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "format", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static DELETED_EVENTS_STORAGE_SIZE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "deleted_events_storage_size",
            "Deleted events storage size bytes for a stream",
        )
        .namespace(METRICS_NAMESPACE),
        &["type", "stream", "format", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static LIFETIME_EVENTS_INGESTED: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "lifetime_events_ingested",
            "Lifetime events ingested for a stream",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "format", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static LIFETIME_EVENTS_INGESTED_SIZE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "lifetime_events_ingested_size",
            "Lifetime events ingested size bytes for a stream",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "format", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static LIFETIME_EVENTS_STORAGE_SIZE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "lifetime_events_storage_size",
            "Lifetime events storage size bytes for a stream",
        )
        .namespace(METRICS_NAMESPACE),
        &["type", "stream", "format", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static EVENTS_INGESTED_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "events_ingested_date",
            "Events ingested for a stream on a particular date",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "format", "date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static EVENTS_INGESTED_SIZE_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "events_ingested_size_date",
            "Events ingested size in bytes for a stream on a particular date",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "format", "date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static EVENTS_STORAGE_SIZE_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "events_storage_size_date",
            "Events storage size in bytes for a stream on a particular date",
        )
        .namespace(METRICS_NAMESPACE),
        &["type", "stream", "format", "date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static STAGING_FILES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("staging_files", "Active Staging files").namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

/// Sealed staging files set aside because their schema conflicts with each
/// other or with the stream's, see `parseable::streams::schema_quarantine`.
pub static STAGING_QUARANTINED_FILES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "staging_quarantined_files",
            "Staging files quarantined for a schema conflict",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

/// Rows in the files counted by `STAGING_QUARANTINED_FILES`.
pub static STAGING_QUARANTINED_ROWS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "staging_quarantined_rows",
            "Rows in staging files quarantined for a schema conflict",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

/// Arrow files a stream's quarantine directory holds now. Set from the
/// directory at start-up and after every move, so it survives restarts and
/// follows what an operator removes; the counters above only count moves
/// made by this process.
pub static STAGING_QUARANTINE_FILES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "staging_quarantine_files",
            "Staging files held in quarantine for a schema conflict",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

/// Size of the files counted by `STAGING_QUARANTINE_FILES`.
pub static STAGING_QUARANTINE_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "staging_quarantine_bytes",
            "Size of the staging files held in quarantine for a schema conflict",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

/// Custom header fields left out of an event because the stream already has
/// a field of that name whose type cannot hold the header's value.
pub static HEADER_FIELDS_NOT_APPLIED: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "ingest_header_fields_not_applied",
            "Custom header fields not applied because the stream's field of that name has another type",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

/// Conversion groups published although their schema could not be staged for
/// upload: the files agree with the stream's schema, and the schema staged on
/// this node does not. The staged schema cannot be uploaded until that is
/// resolved, so every occurrence is counted and logged.
pub static STAGED_SCHEMA_CONFLICTS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "staging_staged_schema_conflicts",
            "Conversion groups published while the schema staged for upload contradicts the stream's schema",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static DISK_USED_BYTES: Lazy<GaugeVec> = Lazy::new(|| {
    GaugeVec::new(
        Opts::new("disk_used_bytes", "Used disk space in bytes").namespace(METRICS_NAMESPACE),
        &["disk_type"],
    )
    .expect("metric can be created")
});

pub static DISK_TOTAL_BYTES: Lazy<GaugeVec> = Lazy::new(|| {
    GaugeVec::new(
        Opts::new("disk_total_bytes", "Total disk space in bytes").namespace(METRICS_NAMESPACE),
        &["disk_type"],
    )
    .expect("metric can be created")
});

pub fn record_disk_metrics(disk_type: &str, path: &Path) {
    if let Some(disk) = disk_usage_for_path(path) {
        DISK_USED_BYTES
            .with_label_values(&[disk_type])
            .set(disk.used_space as f64);
        DISK_TOTAL_BYTES
            .with_label_values(&[disk_type])
            .set(disk.total_space as f64);
    }
}

pub static ACTIVE_NODES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("active_nodes", "Number of active nodes").namespace(METRICS_NAMESPACE),
        &["node_type"],
    )
    .expect("metric can be created")
});

pub static INACTIVE_NODES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("inactive_nodes", "Number of inactive nodes").namespace(METRICS_NAMESPACE),
        &["node_type"],
    )
    .expect("metric can be created")
});

pub static PROCESS_CPU_USAGE_PERCENT_AVG: Lazy<Gauge> = Lazy::new(|| {
    Gauge::with_opts(
        Opts::new(
            "process_cpu_usage_percent_avg",
            "Lifetime average CPU usage percent for this Parseable process",
        )
        .namespace(METRICS_NAMESPACE),
    )
    .expect("metric can be created")
});

pub static PROCESS_CPU_USAGE_CORES: Lazy<Gauge> = Lazy::new(|| {
    Gauge::with_opts(
        Opts::new(
            "process_cpu_usage_cores",
            "Average CPU cores used by this Parseable process over the last minute",
        )
        .namespace(METRICS_NAMESPACE),
    )
    .expect("metric can be created")
});

pub static PROCESS_CPU_LIMIT_CORES: Lazy<Gauge> = Lazy::new(|| {
    Gauge::with_opts(
        Opts::new(
            "process_cpu_limit_cores",
            "Cgroup CPU limit in cores, available logical CPUs when unlimited, or zero when detection fails",
        )
        .namespace(METRICS_NAMESPACE),
    )
    .expect("metric can be created")
});

pub static PROCESS_MEMORY_BYTES_AVG: Lazy<Gauge> = Lazy::new(|| {
    Gauge::with_opts(
        Opts::new(
            "process_memory_bytes_avg",
            "Lifetime average resident memory used by this Parseable process in bytes",
        )
        .namespace(METRICS_NAMESPACE),
    )
    .expect("metric can be created")
});

pub static PROCESS_MEMORY_LIMIT_BYTES: Lazy<Gauge> = Lazy::new(|| {
    Gauge::with_opts(
        Opts::new(
            "process_memory_limit_bytes",
            "Cgroup memory limit in bytes, or total system memory when cgroup limits are unavailable",
        )
        .namespace(METRICS_NAMESPACE),
    )
    .expect("metric can be created")
});

pub static JEMALLOC_ALLOCATED_BYTES: Lazy<Gauge> = Lazy::new(|| {
    Gauge::with_opts(
        Opts::new(
            "jemalloc_allocated_bytes",
            "Total bytes allocated by the application as reported by jemalloc stats.allocated",
        )
        .namespace(METRICS_NAMESPACE),
    )
    .expect("metric can be created")
});

pub static MEMORY_STAGING_BYTES: Lazy<Gauge> = Lazy::new(|| {
    Gauge::with_opts(
        Opts::new(
            "memory_staging_bytes",
            "Total Arrow heap bytes currently cached by in-memory staging across all streams",
        )
        .namespace(METRICS_NAMESPACE),
    )
    .expect("metric can be created")
});

pub static MEMORY_STAGING_BUDGET_BYTES: Lazy<Gauge> = Lazy::new(|| {
    Gauge::with_opts(
        Opts::new(
            "memory_staging_budget_bytes",
            "Configured global memory staging cache budget in bytes",
        )
        .namespace(METRICS_NAMESPACE),
    )
    .expect("metric can be created")
});

pub static JEMALLOC_ACTIVE_BYTES: Lazy<Gauge> = Lazy::new(|| {
    Gauge::with_opts(
        Opts::new(
            "jemalloc_active_bytes",
            "Total bytes in active pages allocated by the application as reported by jemalloc stats.active",
        )
        .namespace(METRICS_NAMESPACE),
    )
    .expect("metric can be created")
});

pub static JEMALLOC_RESIDENT_BYTES: Lazy<Gauge> = Lazy::new(|| {
    Gauge::with_opts(
        Opts::new(
            "jemalloc_resident_bytes",
            "Total bytes in physically resident data pages mapped by jemalloc stats.resident",
        )
        .namespace(METRICS_NAMESPACE),
    )
    .expect("metric can be created")
});

pub static JEMALLOC_RETAINED_BYTES: Lazy<Gauge> = Lazy::new(|| {
    Gauge::with_opts(
        Opts::new(
            "jemalloc_retained_bytes",
            "Total bytes in retained virtual memory mappings as reported by jemalloc stats.retained",
        )
        .namespace(METRICS_NAMESPACE),
    )
    .expect("metric can be created")
});

pub static JEMALLOC_MAPPED_BYTES: Lazy<Gauge> = Lazy::new(|| {
    Gauge::with_opts(
        Opts::new(
            "jemalloc_mapped_bytes",
            "Total bytes in active extents mapped by jemalloc stats.mapped",
        )
        .namespace(METRICS_NAMESPACE),
    )
    .expect("metric can be created")
});

pub static PROCESS_METRICS_INIT: OnceLock<(f64, u64)> = OnceLock::new();
pub struct ProcessMetricsAccumulator {
    cpu_usage_avg: AtomicF64,
    memory_bytes_avg: AtomicF64,
}

impl Default for ProcessMetricsAccumulator {
    fn default() -> Self {
        // PROCESS_METRICS_INIT must be initialized by now
        let (cpu, mem) = *PROCESS_METRICS_INIT.get().unwrap();
        Self {
            cpu_usage_avg: AtomicF64::new(cpu),
            memory_bytes_avg: AtomicF64::new(mem as f64),
        }
    }
}

impl ProcessMetricsAccumulator {
    fn record(&self, cpu_usage_percent: f64, memory_bytes: u64) -> (f64, f64) {
        // Exponentially Weighted Moving Average is better than
        // a lifetime average
        // A spike which occurred 5 days ago should not affect the average utilization
        // for the last minute
        // α = 1 - exp(-Δt / τ) = 1 - exp(-5/60) ≈ 0.0800
        // S_new = S_old + α * (x_new - S_old)
        let s_cpu_old = self.cpu_usage_avg.get();
        let s_cpu_new = s_cpu_old + 0.08 * (cpu_usage_percent - s_cpu_old);

        let s_mem_old = self.memory_bytes_avg.get();
        let s_mem_new = s_mem_old + 0.08 * (memory_bytes as f64 - s_mem_old);

        // update accumulator
        self.cpu_usage_avg.set(s_cpu_new);
        self.memory_bytes_avg.set(s_mem_new);

        (s_cpu_new, s_mem_new)
    }

    pub fn get_cpu(&self) -> f64 {
        self.cpu_usage_avg.get()
    }

    pub fn get_mem(&self) -> f64 {
        self.memory_bytes_avg.get()
    }
}

pub static PROCESS_METRICS_ACCUMULATOR: Lazy<ProcessMetricsAccumulator> =
    Lazy::new(ProcessMetricsAccumulator::default);

/// How far back the CPU cores average looks.
const CPU_USAGE_CORES_WINDOW: Duration = Duration::from_secs(60);
/// How much older than the window its first reading may be. Readings come
/// every 5 seconds, give or take, so the reading the average starts from is
/// rarely exactly a minute old; one much older than that means sampling
/// stopped for a while.
const CPU_USAGE_CORES_WINDOW_SLACK: Duration = Duration::from_secs(15);
/// Readings kept at most. At the 5 second sample interval a minute takes 13.
const CPU_USAGE_CORES_MAX_READINGS: usize = 64;

/// Readings of the CPU time this process has used since it started, each with
/// the moment it was taken, oldest first.
///
/// The average is the CPU time used between the oldest and the newest reading
/// divided by the time that actually passed between them. The CPU time is a
/// counter the operating system keeps for the process and the moments are
/// this window's own, so nothing else that samples the process changes what
/// is measured, and readings that are not evenly spaced count for the time
/// they cover.
///
/// The oldest reading is about a minute old: the newest one that is at least
/// `CPU_USAGE_CORES_WINDOW` old, or the first one there is while a minute has
/// not passed yet. It is never more than `CPU_USAGE_CORES_WINDOW_SLACK` older
/// than that. When sampling stops for longer (the server was stalled or
/// suspended), the readings from before the gap are dropped rather than
/// averaged in, and the average starts again from the first reading after it.
#[derive(Default)]
struct CpuUsageCoresWindow {
    readings: VecDeque<(Instant, Duration)>,
}

impl CpuUsageCoresWindow {
    /// Adds a reading and returns the average number of cores used over the
    /// window. `None` while there is nothing to compare the reading with: for
    /// the first one, for one that is not after the reading before it, and
    /// for the first one after a long gap.
    fn observe(&mut self, at: Instant, cpu_time: Duration) -> Option<f64> {
        match self.readings.back() {
            // Not a later reading of the same counter: start again from it
            Some((last_at, last_cpu_time)) if at < *last_at || cpu_time < *last_cpu_time => {
                self.readings.clear();
            }
            // Two readings at one moment: the later one replaces the earlier
            Some((last_at, _)) if at == *last_at => {
                self.readings.pop_back();
            }
            _ => {}
        }
        self.readings.push_back((at, cpu_time));
        // The oldest reading kept is the newest one that is a window old
        while self.readings.len() > 2
            && at.duration_since(self.readings[1].0) >= CPU_USAGE_CORES_WINDOW
        {
            self.readings.pop_front();
        }
        // unless that one is from before a gap in sampling
        while self.readings.front().is_some_and(|(oldest_at, _)| {
            at.duration_since(*oldest_at) > CPU_USAGE_CORES_WINDOW + CPU_USAGE_CORES_WINDOW_SLACK
        }) {
            self.readings.pop_front();
        }
        while self.readings.len() > CPU_USAGE_CORES_MAX_READINGS {
            self.readings.pop_front();
        }

        let (oldest_at, oldest_cpu_time) = *self.readings.front()?;
        let elapsed = at.duration_since(oldest_at);
        (!elapsed.is_zero())
            .then(|| (cpu_time - oldest_cpu_time).as_secs_f64() / elapsed.as_secs_f64())
    }
}

static CPU_USAGE_CORES_WINDOW_STATE: Lazy<Mutex<CpuUsageCoresWindow>> = Lazy::new(Default::default);

/// Records a reading of the CPU time this process has used since it started,
/// taken at `at`, and publishes the average number of cores used over the last
/// minute (1.0 is one logical CPU fully used). The first reading publishes
/// nothing: there is no interval to average over yet.
pub fn record_process_cpu_time(at: Instant, cpu_time: Duration) {
    // The window is plain data: a panic while it was locked cannot have left
    // it unusable.
    let mut window = CPU_USAGE_CORES_WINDOW_STATE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(average) = window.observe(at, cpu_time) {
        PROCESS_CPU_USAGE_CORES.set(average);
    }
}

pub fn record_process_metrics_sample(
    cpu_usage_percent: f64,
    memory_bytes: u64,
    total_mem: u64,
    cpu_limit_cores: f64,
) {
    if PROCESS_METRICS_INIT.get().is_none() {
        // first measurement
        let _ = PROCESS_METRICS_INIT.set((cpu_usage_percent, memory_bytes));
    }
    let (average_cpu_usage, average_memory_bytes) =
        PROCESS_METRICS_ACCUMULATOR.record(cpu_usage_percent, memory_bytes);
    PROCESS_CPU_USAGE_PERCENT_AVG.set(average_cpu_usage);
    PROCESS_CPU_LIMIT_CORES.set(cpu_limit_cores);
    PROCESS_MEMORY_BYTES_AVG.set(average_memory_bytes);
    PROCESS_MEMORY_LIMIT_BYTES.set(total_mem as f64);
}

pub fn record_jemalloc_metrics_sample(stats: crate::utils::allocator::JemallocStats) {
    JEMALLOC_ALLOCATED_BYTES.set(stats.allocated as f64);
    JEMALLOC_ACTIVE_BYTES.set(stats.active as f64);
    JEMALLOC_RESIDENT_BYTES.set(stats.resident as f64);
    JEMALLOC_RETAINED_BYTES.set(stats.retained as f64);
    JEMALLOC_MAPPED_BYTES.set(stats.mapped as f64);
}

pub fn record_jemalloc_metrics() {
    if let Some(stats) = crate::utils::allocator::read_jemalloc_stats() {
        record_jemalloc_metrics_sample(stats);
    }
    MEMORY_STAGING_BYTES.set(crate::parseable::total_memory_staging_bytes() as f64);
    MEMORY_STAGING_BUDGET_BYTES.set(crate::parseable::memory_staging_budget_bytes() as f64);
}

#[cfg(test)]
mod process_metrics_tests {
    use crate::metrics::PROCESS_METRICS_INIT;

    use std::time::{Duration, Instant};

    use super::{
        CPU_USAGE_CORES_MAX_READINGS, CpuUsageCoresWindow, ProcessMetricsAccumulator,
        custom_metrics, record_process_cpu_time,
    };

    #[test]
    fn averages_process_metric_samples() {
        // init PROCESS_METRICS_INIT
        PROCESS_METRICS_INIT.get_or_init(|| (10.0, 100));
        let accumulator = ProcessMetricsAccumulator::default();

        assert_eq!(accumulator.record(10.0, 100), (10.0, 100.0));
        assert_eq!(accumulator.record(20.0, 300), (10.8, 116.0));
    }

    fn seconds(seconds: f64) -> Duration {
        Duration::from_secs_f64(seconds)
    }

    #[test]
    fn cpu_usage_cores_needs_two_readings() {
        let start = Instant::now();
        let mut window = CpuUsageCoresWindow::default();

        // A process that has already used a minute of CPU: the first reading
        // says nothing about how fast it is using CPU now
        assert_eq!(window.observe(start, seconds(60.0)), None);
        // 2.5 CPU-seconds in the next 5 seconds
        assert_eq!(
            window.observe(start + seconds(5.0), seconds(62.5)),
            Some(0.5)
        );
    }

    #[test]
    fn cpu_usage_cores_covers_the_last_minute() {
        let start = Instant::now();
        let mut window = CpuUsageCoresWindow::default();
        let mut cpu_time = Duration::ZERO;
        let mut average = None;
        // One core for a minute, then two cores, read every 5 seconds
        for reading in 0..=36u32 {
            if reading > 0 {
                cpu_time += seconds(if reading <= 12 { 5.0 } else { 10.0 });
            }
            average = window.observe(start + reading * seconds(5.0), cpu_time);
            match reading {
                0 => assert_eq!(average, None),
                1..=12 => assert_eq!(average, Some(1.0), "reading {reading}"),
                // The first minute leaves the window one reading at a time
                13..=23 => assert!(
                    average.is_some_and(|cores| cores > 1.0 && cores < 2.0),
                    "reading {reading}: {average:?}"
                ),
                _ => assert_eq!(average, Some(2.0), "reading {reading}"),
            }
        }
        assert_eq!(average, Some(2.0));
        // A minute at this interval is 13 readings
        assert_eq!(window.readings.len(), 13);
    }

    #[test]
    fn cpu_usage_cores_weights_readings_by_the_time_they_cover() {
        let start = Instant::now();
        let mut window = CpuUsageCoresWindow::default();
        window.observe(start, Duration::ZERO);
        // One core for a second, then idle for ten: readings bunched together
        // after a stall do not count as much as the long interval
        assert_eq!(
            window.observe(start + seconds(1.0), seconds(1.0)),
            Some(1.0)
        );
        assert_eq!(
            window.observe(start + seconds(11.0), seconds(1.0)),
            Some(1.0 / 11.0)
        );
    }

    #[test]
    fn cpu_usage_cores_starts_again_from_a_reading_that_went_back() {
        let start = Instant::now();
        let mut window = CpuUsageCoresWindow::default();
        window.observe(start, seconds(100.0));
        assert_eq!(
            window.observe(start + seconds(5.0), seconds(105.0)),
            Some(1.0)
        );
        // A counter cannot go back: nothing is published from such a reading
        assert_eq!(window.observe(start + seconds(10.0), seconds(1.0)), None);
        assert_eq!(
            window.observe(start + seconds(15.0), seconds(3.5)),
            Some(0.5)
        );
    }

    #[test]
    fn cpu_usage_cores_averages_over_the_time_that_actually_passed() {
        let start = Instant::now();
        let mut window = CpuUsageCoresWindow::default();
        // One core, read every 5 seconds, then a reading 8 seconds late
        for reading in 0..=11u32 {
            window.observe(start + reading * seconds(5.0), reading * seconds(5.0));
        }
        // From the reading at 5 seconds: 63 CPU-seconds in 63 seconds
        assert_eq!(
            window.observe(start + seconds(68.0), seconds(68.0)),
            Some(1.0)
        );
        assert_eq!(
            window.readings.front(),
            Some(&(start + seconds(5.0), seconds(5.0)))
        );
    }

    #[test]
    fn cpu_usage_cores_starts_again_after_a_gap_in_sampling() {
        let start = Instant::now();
        let mut window = CpuUsageCoresWindow::default();
        // A burst of four cores, then nothing is read for two minutes
        window.observe(start, Duration::ZERO);
        assert_eq!(
            window.observe(start + seconds(5.0), seconds(20.0)),
            Some(4.0)
        );
        // The burst is not part of the last minute, and the minute before
        // this reading was not sampled: nothing to publish from it
        assert_eq!(window.observe(start + seconds(125.0), seconds(20.0)), None);
        assert_eq!(window.readings.len(), 1);
        // The next reading is averaged from the one after the gap
        assert_eq!(
            window.observe(start + seconds(130.0), seconds(30.0)),
            Some(2.0)
        );
    }

    #[test]
    fn cpu_usage_cores_keeps_the_later_of_two_readings_at_one_moment() {
        let start = Instant::now();
        let mut window = CpuUsageCoresWindow::default();
        window.observe(start, Duration::ZERO);
        window.observe(start + seconds(5.0), seconds(5.0));
        assert_eq!(
            window.observe(start + seconds(5.0), seconds(6.0)),
            Some(1.2)
        );
        assert_eq!(window.readings.len(), 2);
    }

    #[test]
    fn cpu_usage_cores_keeps_a_bounded_number_of_readings() {
        let start = Instant::now();
        let mut window = CpuUsageCoresWindow::default();
        // Far more readings than a minute should hold, a millisecond apart
        for reading in 0..10_000u32 {
            window.observe(start + reading * seconds(0.001), reading * seconds(0.001));
        }
        assert_eq!(window.readings.len(), CPU_USAGE_CORES_MAX_READINGS);
    }

    #[test]
    fn cpu_usage_cores_is_exported_from_the_second_reading_on() {
        let registry = prometheus::Registry::new();
        custom_metrics(&registry);
        let exported = || {
            registry
                .gather()
                .iter()
                .find(|family| family.get_name() == "parseable_process_cpu_usage_cores")
                .expect("the gauge is registered under upstream's name")
                .get_metric()[0]
                .get_gauge()
                .get_value()
        };

        // Only this test records readings in the test process
        let start = Instant::now();
        record_process_cpu_time(start, seconds(30.0));
        assert_eq!(exported(), 0.0, "the first reading is not a rate");
        record_process_cpu_time(start + seconds(10.0), seconds(45.0));
        assert_eq!(exported(), 1.5);
    }

    #[test]
    fn jemalloc_gauges_are_registered_and_updated() {
        let registry = prometheus::Registry::new();
        custom_metrics(&registry);

        super::record_jemalloc_metrics_sample(crate::utils::allocator::JemallocStats {
            allocated: 1_000,
            active: 2_000,
            resident: 3_000,
            retained: 4_000,
            mapped: 5_000,
        });

        let families = registry.gather();
        let value_of = |name: &str| {
            families
                .iter()
                .find(|family| family.get_name() == name)
                .unwrap_or_else(|| panic!("missing metric {name}"))
                .get_metric()[0]
                .get_gauge()
                .get_value()
        };

        assert_eq!(value_of("parseable_jemalloc_allocated_bytes"), 1_000.0);
        assert_eq!(value_of("parseable_jemalloc_active_bytes"), 2_000.0);
        assert_eq!(value_of("parseable_jemalloc_resident_bytes"), 3_000.0);
        assert_eq!(value_of("parseable_jemalloc_retained_bytes"), 4_000.0);
        assert_eq!(value_of("parseable_jemalloc_mapped_bytes"), 5_000.0);
    }
}

pub static QUERY_EXECUTE_TIME: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new("query_execute_time", "Query execute time")
            .namespace(METRICS_NAMESPACE)
            .buckets(QUERY_EXECUTE_TIME_BUCKETS.to_vec()),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static CONVERSION_TASK_DURATION: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "conversion_task_duration",
            "Local conversion task duration in seconds",
        )
        .namespace(METRICS_NAMESPACE)
        .buckets(SYNC_TASK_DURATION_BUCKETS.to_vec()),
        &["phase"],
    )
    .expect("metric can be created")
});

pub static OBJECT_STORE_SYNC_DURATION: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "object_store_sync_duration",
            "Object store sync duration in seconds",
        )
        .namespace(METRICS_NAMESPACE)
        .buckets(SYNC_TASK_DURATION_BUCKETS.to_vec()),
        &["phase"],
    )
    .expect("metric can be created")
});

pub static QUERY_CACHE_HIT: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new("QUERY_CACHE_HIT", "Full Cache hit").namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static ALERTS_STATES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new("alerts_states", "Alerts States").namespace(METRICS_NAMESPACE),
        &["stream", "name", "state", "tenant_id"],
    )
    .expect("metric can be created")
});

// Billing Metrics - Counter type metrics for billing/usage tracking
pub static TOTAL_EVENTS_INGESTED_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_events_ingested_by_date",
            "Total events ingested by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_EVENTS_INGESTED_SIZE_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_events_ingested_size_by_date",
            "Total events ingested size in bytes by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_PARQUETS_STORED_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_parquets_stored_by_date",
            "Total parquet files stored by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_PARQUETS_STORED_SIZE_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_parquets_stored_size_by_date",
            "Total parquet files stored size in bytes by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_QUERY_CALLS_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new("total_query_calls_by_date", "Total query calls by date")
            .namespace(METRICS_NAMESPACE),
        &["date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_FILES_SCANNED_IN_HOTTIER_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_files_scanned_in_hottier_by_date",
            "Total files scanned in hottier by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_FILES_SCANNED_IN_QUERY_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_files_scanned_in_query_by_date",
            "Total files scanned in queries by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_BYTES_SCANNED_IN_QUERY_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_bytes_scanned_in_query_by_date",
            "Total bytes scanned in queries by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_OBJECT_STORE_CALLS_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_object_store_calls_by_date",
            "Total object store calls by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["method", "date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_FILES_SCANNED_IN_OBJECT_STORE_CALLS_BY_DATE: Lazy<IntCounterVec> =
    Lazy::new(|| {
        IntCounterVec::new(
            Opts::new(
                "total_files_scanned_in_object_store_calls_by_date",
                "Total files scanned in object store calls by date",
            )
            .namespace(METRICS_NAMESPACE),
            &["method", "date", "tenant_id"],
        )
        .expect("metric can be created")
    });

pub static PARTIAL_FILE_SCANS_IN_OBJECT_STORE_CALLS_BY_DATE: Lazy<IntCounterVec> =
    Lazy::new(|| {
        IntCounterVec::new(
            Opts::new(
                "partial_file_scans_in_object_store_calls_by_date",
                "Partial file scans in object store calls by date",
            )
            .namespace(METRICS_NAMESPACE),
            &["method", "date", "tenant_id"],
        )
        .expect("metric can be created")
    });

pub static TOTAL_BYTES_SCANNED_IN_OBJECT_STORE_CALLS_BY_DATE: Lazy<IntCounterVec> =
    Lazy::new(|| {
        IntCounterVec::new(
            Opts::new(
                "total_bytes_scanned_in_object_store_calls_by_date",
                "Total bytes scanned in object store calls by date",
            )
            .namespace(METRICS_NAMESPACE),
            &["method", "date", "tenant_id"],
        )
        .expect("metric can be created")
    });

pub static TOTAL_INPUT_LLM_TOKENS_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_input_llm_tokens_by_date",
            "Total input LLM tokens used by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["provider", "model", "date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_OUTPUT_LLM_TOKENS_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_output_llm_tokens_by_date",
            "Total output LLM tokens used by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["provider", "model", "date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_CACHED_LLM_TOKENS_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_cached_llm_tokens_by_date",
            "Total cached LLM tokens used by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["provider", "model", "date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_REASONING_LLM_TOKENS_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_reasoning_llm_tokens_by_date",
            "Total reasoning LLM tokens used by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["provider", "model", "date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static STORAGE_REQUEST_RESPONSE_TIME: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new("storage_request_response_time", "Storage Request Latency")
            .namespace(METRICS_NAMESPACE),
        &["provider", "method", "status"],
    )
    .expect("metric can be created")
});

pub static STORAGE_REQUESTS_INFLIGHT: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "storage_requests_inflight",
            "Number of in-flight object store requests",
        )
        .namespace(METRICS_NAMESPACE),
        &["provider", "method"],
    )
    .expect("metric can be created")
});

pub static STORAGE_READ_BYTES_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "storage_read_bytes_total",
            "Body bytes returned successfully by an object store",
        )
        .namespace(METRICS_NAMESPACE),
        &["provider"],
    )
    .expect("metric can be created")
});

pub static STORAGE_READ_RANGES_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "storage_read_ranges_total",
            "Logical byte ranges requested from an object store",
        )
        .namespace(METRICS_NAMESPACE),
        &["provider"],
    )
    .expect("metric can be created")
});

pub static HOT_TIER_SOURCE_WATERMARK_SECONDS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "hot_tier_source_watermark_seconds",
            "Latest source timestamp observed by hot tier",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static HOT_TIER_ACTIVE_MISSING_FILES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "hot_tier_active_missing_files",
            "Missing files in the active hot-tier window",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static HOT_TIER_ACTIVE_MISSING_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "hot_tier_active_missing_bytes",
            "Missing bytes in the active hot-tier window",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static HOT_TIER_OLDEST_MISSING_LAG_SECONDS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "hot_tier_oldest_missing_lag_seconds",
            "Age of the oldest missing hot-tier file",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static HOT_TIER_INFLIGHT_FILES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "hot_tier_inflight_files",
            "Hot-tier files currently being processed",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static HOT_TIER_USED_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "hot_tier_used_bytes",
            "Bytes committed in hot-tier runtime state",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static HOT_TIER_RESERVED_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "hot_tier_reserved_bytes",
            "Bytes reserved by in-flight hot-tier downloads",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static HOT_TIER_DOWNLOAD_BYTES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "hot_tier_download_bytes",
            "Bytes successfully downloaded into hot tier",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static HOT_TIER_DOWNLOAD_OUTCOMES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new("hot_tier_download_outcomes", "Hot-tier download outcomes")
            .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id", "outcome"],
    )
    .expect("metric can be created")
});

pub static HOT_TIER_INVENTORY_DURATION: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "hot_tier_inventory_duration_seconds",
            "Hot-tier inventory duration",
        )
        .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static HOT_TIER_TICK_DURATION: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new("hot_tier_tick_duration_seconds", "Hot-tier pass duration")
            .namespace(METRICS_NAMESPACE),
        &["stream", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_METRICS_COLLECTED_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_metrics_collected_by_date",
            "Total metrics collected by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["team", "date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_METRICS_COLLECTED_SIZE_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_metrics_collected_size_by_date",
            "Total metrics collected size in bytes by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["team", "date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_LOGS_COLLECTED_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_logs_collected_by_date",
            "Total logs collected by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["team", "date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_LOGS_COLLECTED_SIZE_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_logs_collected_size_by_date",
            "Total logs collected size in bytes by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["team", "date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_TRACES_COLLECTED_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_traces_collected_by_date",
            "Total traces collected by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["team", "date", "tenant_id"],
    )
    .expect("metric can be created")
});

pub static TOTAL_TRACES_COLLECTED_SIZE_BY_DATE: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "total_traces_collected_size_by_date",
            "Total traces collected size in bytes by date",
        )
        .namespace(METRICS_NAMESPACE),
        &["team", "date", "tenant_id"],
    )
    .expect("metric can be created")
});

fn custom_metrics(registry: &Registry) {
    registry
        .register(Box::new(EVENTS_INGESTED.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(EVENTS_INGESTED_SIZE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(STORAGE_SIZE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(EVENTS_DELETED.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(EVENTS_DELETED_SIZE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(DELETED_EVENTS_STORAGE_SIZE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(LIFETIME_EVENTS_INGESTED.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(LIFETIME_EVENTS_INGESTED_SIZE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(LIFETIME_EVENTS_STORAGE_SIZE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(EVENTS_INGESTED_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(EVENTS_INGESTED_SIZE_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(EVENTS_STORAGE_SIZE_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(STAGING_FILES.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(STAGING_QUARANTINED_FILES.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(STAGING_QUARANTINED_ROWS.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(STAGING_QUARANTINE_FILES.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(STAGING_QUARANTINE_BYTES.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(HEADER_FIELDS_NOT_APPLIED.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(STAGED_SCHEMA_CONFLICTS.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(DISK_USED_BYTES.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(DISK_TOTAL_BYTES.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(ACTIVE_NODES.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(INACTIVE_NODES.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(PROCESS_CPU_USAGE_PERCENT_AVG.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(PROCESS_CPU_USAGE_CORES.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(PROCESS_CPU_LIMIT_CORES.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(PROCESS_MEMORY_BYTES_AVG.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(PROCESS_MEMORY_LIMIT_BYTES.clone()))
        .expect("metric can be registered");
    for metric in [
        &*JEMALLOC_ALLOCATED_BYTES,
        &*JEMALLOC_ACTIVE_BYTES,
        &*JEMALLOC_RESIDENT_BYTES,
        &*JEMALLOC_RETAINED_BYTES,
        &*JEMALLOC_MAPPED_BYTES,
        &*MEMORY_STAGING_BYTES,
        &*MEMORY_STAGING_BUDGET_BYTES,
    ] {
        registry
            .register(Box::new(metric.clone()))
            .expect("metric can be registered");
    }
    registry
        .register(Box::new(QUERY_EXECUTE_TIME.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(CONVERSION_TASK_DURATION.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(OBJECT_STORE_SYNC_DURATION.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(QUERY_CACHE_HIT.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(ALERTS_STATES.clone()))
        .expect("metric can be registered");
    // Register billing metrics
    registry
        .register(Box::new(TOTAL_EVENTS_INGESTED_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_EVENTS_INGESTED_SIZE_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_PARQUETS_STORED_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_PARQUETS_STORED_SIZE_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_QUERY_CALLS_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_FILES_SCANNED_IN_QUERY_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_FILES_SCANNED_IN_HOTTIER_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_BYTES_SCANNED_IN_QUERY_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_OBJECT_STORE_CALLS_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(
            TOTAL_FILES_SCANNED_IN_OBJECT_STORE_CALLS_BY_DATE.clone(),
        ))
        .expect("metric can be registered");
    registry
        .register(Box::new(
            PARTIAL_FILE_SCANS_IN_OBJECT_STORE_CALLS_BY_DATE.clone(),
        ))
        .expect("metric can be registered");
    registry
        .register(Box::new(
            TOTAL_BYTES_SCANNED_IN_OBJECT_STORE_CALLS_BY_DATE.clone(),
        ))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_INPUT_LLM_TOKENS_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_OUTPUT_LLM_TOKENS_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_CACHED_LLM_TOKENS_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_REASONING_LLM_TOKENS_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(STORAGE_REQUEST_RESPONSE_TIME.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(STORAGE_REQUESTS_INFLIGHT.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(STORAGE_READ_BYTES_TOTAL.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(STORAGE_READ_RANGES_TOTAL.clone()))
        .expect("metric can be registered");
    for metric in [
        &*HOT_TIER_SOURCE_WATERMARK_SECONDS,
        &*HOT_TIER_ACTIVE_MISSING_FILES,
        &*HOT_TIER_ACTIVE_MISSING_BYTES,
        &*HOT_TIER_OLDEST_MISSING_LAG_SECONDS,
        &*HOT_TIER_INFLIGHT_FILES,
        &*HOT_TIER_USED_BYTES,
        &*HOT_TIER_RESERVED_BYTES,
    ] {
        registry
            .register(Box::new(metric.clone()))
            .expect("metric can be registered");
    }
    registry
        .register(Box::new(HOT_TIER_DOWNLOAD_BYTES.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(HOT_TIER_DOWNLOAD_OUTCOMES.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(HOT_TIER_INVENTORY_DURATION.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(HOT_TIER_TICK_DURATION.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_METRICS_COLLECTED_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_METRICS_COLLECTED_SIZE_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_LOGS_COLLECTED_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_LOGS_COLLECTED_SIZE_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_TRACES_COLLECTED_BY_DATE.clone()))
        .expect("metric can be registered");
    registry
        .register(Box::new(TOTAL_TRACES_COLLECTED_SIZE_BY_DATE.clone()))
        .expect("metric can be registered");
}

pub fn build_metrics_handler() -> PrometheusMetrics {
    // Force initialization of the global registry
    let _ = &*METRICS_REGISTRY;

    let prometheus = PrometheusMetricsBuilder::new(METRICS_NAMESPACE)
        .registry(METRICS_REGISTRY.clone())
        .endpoint(metrics_path().as_str())
        .build()
        .expect("Prometheus initialization");

    prom_process_metrics(&prometheus);
    prometheus
}

#[cfg(target_os = "linux")]
fn prom_process_metrics(metrics: &PrometheusMetrics) {
    use prometheus::process_collector::ProcessCollector;
    metrics
        .registry
        .register(Box::new(ProcessCollector::for_self()))
        .expect("metric can be registered");
}

#[cfg(not(target_os = "linux"))]
fn prom_process_metrics(_metrics: &PrometheusMetrics) {}

pub async fn fetch_stats_from_storage(stream_name: &str, stats: FullStats, tenant_id: &str) {
    EVENTS_INGESTED
        .with_label_values(&[stream_name, "json", tenant_id])
        .set(stats.current_stats.events as i64);
    EVENTS_INGESTED_SIZE
        .with_label_values(&[stream_name, "json", tenant_id])
        .set(stats.current_stats.ingestion as i64);
    STORAGE_SIZE
        .with_label_values(&["data", stream_name, "parquet", tenant_id])
        .set(stats.current_stats.storage as i64);
    EVENTS_DELETED
        .with_label_values(&[stream_name, "json", tenant_id])
        .set(stats.deleted_stats.events as i64);
    EVENTS_DELETED_SIZE
        .with_label_values(&[stream_name, "json", tenant_id])
        .set(stats.deleted_stats.ingestion as i64);
    DELETED_EVENTS_STORAGE_SIZE
        .with_label_values(&["data", stream_name, "parquet", tenant_id])
        .set(stats.deleted_stats.storage as i64);

    LIFETIME_EVENTS_INGESTED
        .with_label_values(&[stream_name, "json", tenant_id])
        .set(stats.lifetime_stats.events as i64);
    LIFETIME_EVENTS_INGESTED_SIZE
        .with_label_values(&[stream_name, "json", tenant_id])
        .set(stats.lifetime_stats.ingestion as i64);
    LIFETIME_EVENTS_STORAGE_SIZE
        .with_label_values(&["data", stream_name, "parquet", tenant_id])
        .set(stats.lifetime_stats.storage as i64);
}

// Helper functions for tracking billing metrics
pub fn increment_events_ingested_by_date(count: u64, date: &str, tenant_id: &str) {
    TOTAL_EVENTS_INGESTED_BY_DATE
        .with_label_values(&[date, tenant_id])
        .inc_by(count);
}

pub fn increment_events_ingested_size_by_date(
    size: u64,
    date: &str,
    telemetry_type: TelemetryType,
    tenant_id: &str,
) {
    TOTAL_EVENTS_INGESTED_SIZE_BY_DATE
        .with_label_values(&[date, tenant_id])
        .inc_by(size);
    match telemetry_type {
        TelemetryType::Logs | TelemetryType::Events => {
            TOTAL_LOGS_COLLECTED_SIZE_BY_DATE
                .with_label_values(&["all", date, tenant_id])
                .inc_by(size);
        }
        TelemetryType::Metrics => {
            TOTAL_METRICS_COLLECTED_SIZE_BY_DATE
                .with_label_values(&["all", date, tenant_id])
                .inc_by(size);
        }
        TelemetryType::Traces => {
            TOTAL_TRACES_COLLECTED_SIZE_BY_DATE
                .with_label_values(&["all", date, tenant_id])
                .inc_by(size);
        }
    }
}

pub fn increment_parquets_stored_by_date(date: &str, tenant_id: &str) {
    TOTAL_PARQUETS_STORED_BY_DATE
        .with_label_values(&[date, tenant_id])
        .inc();
}

pub fn increment_parquets_stored_size_by_date(size: u64, date: &str, tenant_id: &str) {
    TOTAL_PARQUETS_STORED_SIZE_BY_DATE
        .with_label_values(&[date, tenant_id])
        .inc_by(size);
}

pub fn increment_query_calls_by_date(date: &str, tenant_id: &str) {
    TOTAL_QUERY_CALLS_BY_DATE
        .with_label_values(&[date, tenant_id])
        .inc();
}

pub fn increment_files_scanned_in_query_by_date(count: u64, date: &str, tenant_id: &str) {
    TOTAL_FILES_SCANNED_IN_QUERY_BY_DATE
        .with_label_values(&[date, tenant_id])
        .inc_by(count);
}

pub fn increment_files_scanned_in_hottier_by_date(
    count: u64,
    date: &str,
    tenant_id: &str,
    stream_name: &str,
) {
    TOTAL_FILES_SCANNED_IN_HOTTIER_BY_DATE
        .with_label_values(&[stream_name, date, tenant_id])
        .inc_by(count);
}

pub fn increment_bytes_scanned_in_query_by_date(bytes: u64, date: &str, tenant_id: &str) {
    TOTAL_BYTES_SCANNED_IN_QUERY_BY_DATE
        .with_label_values(&[date, tenant_id])
        .inc_by(bytes);
}

pub fn increment_object_store_calls_by_date(method: &str, date: &str, tenant_id: &str) {
    TOTAL_OBJECT_STORE_CALLS_BY_DATE
        .with_label_values(&[method, date, tenant_id])
        .inc();
}

pub fn increment_partial_file_scans_in_object_store_calls_by_date(
    method: &str,
    count: u64,
    date: &str,
    tenant_id: &str,
) {
    PARTIAL_FILE_SCANS_IN_OBJECT_STORE_CALLS_BY_DATE
        .with_label_values(&[method, date, tenant_id])
        .inc_by(count);
}

pub fn increment_files_scanned_in_object_store_calls_by_date(
    method: &str,
    count: u64,
    date: &str,
    tenant_id: &str,
) {
    TOTAL_FILES_SCANNED_IN_OBJECT_STORE_CALLS_BY_DATE
        .with_label_values(&[method, date, tenant_id])
        .inc_by(count);
}

pub fn increment_bytes_scanned_in_object_store_calls_by_date(
    method: &str,
    bytes: u64,
    date: &str,
    tenant_id: &str,
) {
    TOTAL_BYTES_SCANNED_IN_OBJECT_STORE_CALLS_BY_DATE
        .with_label_values(&[method, date, tenant_id])
        .inc_by(bytes);
}

pub fn increment_input_llm_tokens_by_date(
    provider: &str,
    model: &str,
    tokens: u64,
    date: &str,
    tenant_id: &str,
) {
    TOTAL_INPUT_LLM_TOKENS_BY_DATE
        .with_label_values(&[provider, model, date, tenant_id])
        .inc_by(tokens);
}

pub fn increment_output_llm_tokens_by_date(
    provider: &str,
    model: &str,
    tokens: u64,
    date: &str,
    tenant_id: &str,
) {
    TOTAL_OUTPUT_LLM_TOKENS_BY_DATE
        .with_label_values(&[provider, model, date, tenant_id])
        .inc_by(tokens);
}

pub fn increment_cached_llm_tokens_by_date(
    provider: &str,
    model: &str,
    tokens: u64,
    date: &str,
    tenant_id: &str,
) {
    TOTAL_CACHED_LLM_TOKENS_BY_DATE
        .with_label_values(&[provider, model, date, tenant_id])
        .inc_by(tokens);
}

pub fn increment_reasoning_llm_tokens_by_date(
    provider: &str,
    model: &str,
    tokens: u64,
    date: &str,
    tenant_id: &str,
) {
    TOTAL_REASONING_LLM_TOKENS_BY_DATE
        .with_label_values(&[provider, model, date, tenant_id])
        .inc_by(tokens);
}

pub fn increment_metrics_collected_by_date(count: u64, date: &str, tenant_id: &str) {
    TOTAL_METRICS_COLLECTED_BY_DATE
        .with_label_values(&["all", date, tenant_id])
        .inc_by(count);
}

pub fn increment_logs_collected_by_date(count: u64, date: &str, tenant_id: &str) {
    TOTAL_LOGS_COLLECTED_BY_DATE
        .with_label_values(&["all", date, tenant_id])
        .inc_by(count);
}

pub fn increment_traces_collected_by_date(count: u64, date: &str, tenant_id: &str) {
    TOTAL_TRACES_COLLECTED_BY_DATE
        .with_label_values(&["all", date, tenant_id])
        .inc_by(count);
}

use actix_web::HttpResponse;
use prometheus::Encoder;

pub async fn get() -> Result<impl Responder, MetricsError> {
    let buffer = get_metrics_helper()?;

    Ok(HttpResponse::Ok()
        .content_type("text/plain; version=0.0.4")
        .body(buffer))
}

/// This node's metrics in the Prometheus text format: the body a scrape of
/// its `/metrics` endpoint returns, without the HTTP request.
pub fn get_metrics_helper() -> Result<Vec<u8>, MetricsError> {
    encode_registry(&METRICS_REGISTRY)
}

pub(crate) fn encode_registry(registry: &Registry) -> Result<Vec<u8>, MetricsError> {
    let mut buffer = Vec::new();
    let encoder = prometheus::TextEncoder::new();
    let metric_families = registry.gather();
    encoder.encode(&metric_families, &mut buffer).map_err(|e| {
        MetricsError::Custom(
            e.to_string(),
            actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
        )
    })?;
    Ok(buffer)
}

pub mod error {

    use actix_web::http::StatusCode;
    use actix_web::http::header::ContentType;

    #[derive(Debug, thiserror::Error)]
    pub enum MetricsError {
        #[error("{0}")]
        Custom(String, StatusCode),
    }

    impl actix_web::ResponseError for MetricsError {
        fn status_code(&self) -> StatusCode {
            match self {
                Self::Custom(_, status) => *status,
            }
        }

        fn error_response(&self) -> actix_web::HttpResponse<actix_web::body::BoxBody> {
            actix_web::HttpResponse::build(self.status_code())
                .insert_header(ContentType::plaintext())
                .body(self.to_string())
        }
    }
}

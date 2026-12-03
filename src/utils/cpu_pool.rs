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

//! Bounded FIFO CPU-offload worker pool for HTTP/OTLP/Kafka ingestion.
//!
//! Uses `std::sync::{Mutex, Condvar}` (Linux futex) directly so idle workers
//! park in the kernel with zero `sched_yield` syscalls, instead of Rayon's
//! 33x `sched_yield` idle spin-loop and speculative multi-thread wakeups.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

use once_cell::sync::Lazy;

const INGEST_WORKERS_VAR: &str = "P_INGEST_WORKERS";
const INGEST_CPU_QUEUE_MAX_VAR: &str = "P_INGEST_CPU_QUEUE_MAX";
/// Default upper bound on queued ingest CPU jobs. Generous enough never to
/// trip under high-concurrency benchmarks while bounding memory under overload.
pub const DEFAULT_INGEST_CPU_QUEUE_MAX: usize = 4096;
/// Brief userspace PAUSE poll (~1 us) before entering FUTEX_WAIT to catch
/// immediate back-to-back arrivals under burst load without emitting any
/// `sched_yield` syscall.
const IDLE_PAUSE_ITERS: u32 = 64;

/// Returned by [`FutexWorkerPool::try_spawn`] and [`try_spawn_ingest`] when
/// the pool's bounded job queue is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("ingest CPU worker pool queue is full ({limit} queued jobs)")]
pub struct PoolFullError {
    pub limit: usize,
}

type Job = Box<dyn FnOnce() + Send + 'static>;

struct PoolState {
    queue: VecDeque<Job>,
    idle_workers: usize,
    pending_wakeups: usize,
    shutdown: bool,
}

struct SharedPool {
    state: Mutex<PoolState>,
    cvar: Condvar,
    queued: AtomicUsize,
}

pub struct FutexWorkerPool {
    shared: Arc<SharedPool>,
    num_threads: usize,
    max_queue: usize,
}

impl FutexWorkerPool {
    pub fn new(num_threads: usize, name_prefix: &str) -> Self {
        Self::with_max_queue(num_threads, name_prefix, resolve_ingest_queue_max())
    }

    pub fn with_max_queue(num_threads: usize, name_prefix: &str, max_queue: usize) -> Self {
        let num_threads = num_threads.max(1);
        let max_queue = max_queue.max(1);
        let shared = Arc::new(SharedPool {
            state: Mutex::new(PoolState {
                queue: VecDeque::with_capacity(256.min(max_queue)),
                idle_workers: 0,
                pending_wakeups: 0,
                shutdown: false,
            }),
            cvar: Condvar::new(),
            queued: AtomicUsize::new(0),
        });
        for idx in 0..num_threads {
            let shared = Arc::clone(&shared);
            thread::Builder::new()
                .name(format!("{name_prefix}-{idx}"))
                .spawn(move || worker_loop(shared))
                .expect("ingest CPU worker thread should spawn");
        }
        Self {
            shared,
            num_threads,
            max_queue,
        }
    }

    #[inline]
    pub fn num_threads(&self) -> usize {
        self.num_threads
    }

    #[inline]
    pub fn max_queue(&self) -> usize {
        self.max_queue
    }

    #[inline]
    pub fn queued(&self) -> usize {
        self.shared.queued.load(Ordering::Relaxed)
    }

    /// Attempts to enqueue `f` on the worker pool without exceeding `max_queue`.
    /// Returns [`PoolFullError`] immediately when the queue is saturated so
    /// callers can shed load instead of growing memory unboundedly.
    #[inline]
    pub fn try_spawn<F>(&self, f: F) -> Result<(), PoolFullError>
    where
        F: FnOnce() + Send + 'static,
    {
        // Fast reject before heap-boxing the closure when clearly saturated.
        if self.shared.queued.load(Ordering::Relaxed) >= self.max_queue {
            return Err(PoolFullError {
                limit: self.max_queue,
            });
        }
        // Allocate outside the lock so heap allocation never extends critical section.
        let job: Job = Box::new(f);
        let should_notify = {
            let mut guard = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.queue.len() >= self.max_queue {
                return Err(PoolFullError {
                    limit: self.max_queue,
                });
            }
            guard.queue.push_back(job);
            self.shared.queued.fetch_add(1, Ordering::Release);
            if guard.idle_workers > guard.pending_wakeups {
                guard.pending_wakeups += 1;
                true
            } else {
                false
            }
        };
        if should_notify {
            self.shared.cvar.notify_one();
        }
        Ok(())
    }

    #[inline]
    pub fn spawn<F>(&self, f: F)
    where
        F: FnOnce() + Send + 'static,
    {
        // Allocate outside the lock so heap allocation never extends critical section.
        let job: Job = Box::new(f);
        let should_notify = {
            let mut guard = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.queue.push_back(job);
            self.shared.queued.fetch_add(1, Ordering::Release);
            if guard.idle_workers > guard.pending_wakeups {
                guard.pending_wakeups += 1;
                true
            } else {
                false
            }
        };
        if should_notify {
            self.shared.cvar.notify_one();
        }
    }
}

impl Drop for FutexWorkerPool {
    fn drop(&mut self) {
        let mut guard = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.shutdown = true;
        drop(guard);
        self.shared.cvar.notify_all();
    }
}

fn worker_loop(shared: Arc<SharedPool>) {
    loop {
        let job = pop_next_job(&shared);
        let Some(job) = job else {
            return;
        };
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job)) {
            let message = if let Some(s) = payload.downcast_ref::<&str>() {
                (*s).to_owned()
            } else if let Some(s) = payload.downcast_ref::<String>() {
                s.clone()
            } else {
                "non-string panic payload".to_owned()
            };
            tracing::error!(
                panic = %message,
                "FutexWorkerPool job panicked"
            );
        }
    }
}

#[inline]
fn pop_next_job(shared: &SharedPool) -> Option<Job> {
    // Fast check before brief userspace PAUSE to catch immediate burst arrivals.
    for _ in 0..IDLE_PAUSE_ITERS {
        if shared.queued.load(Ordering::Acquire) > 0 {
            let mut guard = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(job) = guard.queue.pop_front() {
                shared.queued.fetch_sub(1, Ordering::Relaxed);
                return Some(job);
            }
            drop(guard);
        }
        std::hint::spin_loop();
    }

    let mut guard = shared.state.lock().unwrap_or_else(|e| e.into_inner());
    loop {
        if let Some(job) = guard.queue.pop_front() {
            shared.queued.fetch_sub(1, Ordering::Relaxed);
            return Some(job);
        }
        if guard.shutdown {
            return None;
        }
        guard.idle_workers += 1;
        guard = shared.cvar.wait(guard).unwrap_or_else(|e| e.into_inner());
        guard.idle_workers -= 1;
        guard.pending_wakeups = guard.pending_wakeups.saturating_sub(1);
    }
}

fn default_ingest_workers(avail_cpus: usize) -> usize {
    avail_cpus.clamp(2, 16)
}

fn resolve_ingest_workers() -> usize {
    std::env::var(INGEST_WORKERS_VAR)
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(|| {
            let avail = thread::available_parallelism()
                .map(usize::from)
                .unwrap_or_else(|_| num_cpus::get());
            default_ingest_workers(avail)
        })
}

fn resolve_ingest_queue_max() -> usize {
    std::env::var(INGEST_CPU_QUEUE_MAX_VAR)
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_INGEST_CPU_QUEUE_MAX)
}

static INGEST_CPU_POOL: Lazy<FutexWorkerPool> =
    Lazy::new(|| FutexWorkerPool::new(resolve_ingest_workers(), "ingest-cpu"));

#[inline]
pub fn spawn_ingest<F>(f: F)
where
    F: FnOnce() + Send + 'static,
{
    INGEST_CPU_POOL.spawn(f);
}

#[inline]
pub fn try_spawn_ingest<F>(f: F) -> Result<(), PoolFullError>
where
    F: FnOnce() + Send + 'static,
{
    INGEST_CPU_POOL.try_spawn(f)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn default_worker_sizing_matches_core_bounds() {
        assert_eq!(default_ingest_workers(1), 2);
        assert_eq!(default_ingest_workers(2), 2);
        assert_eq!(default_ingest_workers(4), 4);
        assert_eq!(default_ingest_workers(8), 8);
        assert_eq!(default_ingest_workers(16), 16);
        assert_eq!(default_ingest_workers(64), 16);
    }

    #[test]
    fn futex_pool_executes_jobs_and_survives_worker_panic() {
        let pool = FutexWorkerPool::new(2, "test-ingest-cpu");
        assert_eq!(pool.num_threads(), 2);

        // Panic in a job must not kill the worker thread.
        pool.spawn(|| panic!("expected test panic"));

        let (tx, rx) = mpsc::channel();
        for i in 0..64usize {
            let tx = tx.clone();
            pool.spawn(move || {
                tx.send(i).unwrap();
            });
        }
        drop(tx);

        let mut received: Vec<usize> = rx.iter().collect();
        received.sort_unstable();
        assert_eq!(received, (0..64).collect::<Vec<_>>());
    }

    #[test]
    fn try_spawn_enforces_queue_bound_and_recovers_after_drain() {
        use std::sync::Barrier;

        let pool = FutexWorkerPool::with_max_queue(1, "test-bounded-cpu", 2);
        assert_eq!(pool.max_queue(), 2);

        let started = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let started_worker = Arc::clone(&started);
        let release_worker = Arc::clone(&release);

        // Occupy the single worker thread so subsequent jobs sit in the queue.
        pool.try_spawn(move || {
            started_worker.wait();
            release_worker.wait();
        })
        .unwrap();
        started.wait();

        let (tx, rx) = mpsc::channel();
        for i in 0..2usize {
            let tx = tx.clone();
            pool.try_spawn(move || {
                tx.send(i).unwrap();
            })
            .unwrap();
        }
        assert_eq!(pool.queued(), 2);

        // Queue is now at capacity; additional jobs must be rejected immediately.
        assert_eq!(pool.try_spawn(|| {}), Err(PoolFullError { limit: 2 }));

        // Release the worker and verify queued jobs complete and capacity recovers.
        release.wait();
        assert_eq!(rx.recv().unwrap(), 0);
        assert_eq!(rx.recv().unwrap(), 1);

        let tx_after = tx.clone();
        pool.try_spawn(move || {
            tx_after.send(99).unwrap();
        })
        .unwrap();
        assert_eq!(rx.recv().unwrap(), 99);
    }
}

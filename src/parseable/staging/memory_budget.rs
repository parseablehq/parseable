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
 *
 */

//! Process-wide byte budget for Arrow batches cached by memory staging.
//!
//! Memory staging is a read-acceleration cache: every acknowledged row is
//! already flushed to its staging file before it is cached, so a batch that
//! does not fit the budget is simply not cached and is read from disk by
//! queries instead.

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use once_cell::sync::Lazy;
use tracing::{info, warn};

pub const MEMORY_STAGING_MAX_BYTES_VAR: &str = "P_MEMORY_STAGING_MAX_BYTES";

/// Fraction of effective memory used when no explicit budget is configured.
const DEFAULT_BUDGET_PERCENT: u64 = 10;
const MAX_AUTO_BUDGET_BYTES: usize = 512 * 1024 * 1024;
/// Used when neither cgroup nor host memory can be read.
const FALLBACK_BUDGET_BYTES: usize = 256 * 1024 * 1024;
/// Once over budget, caching resumes only below this share of the budget.
const RESUME_PERCENT: usize = 80;

/// Bytes held by staging memory caches, and the limit they are held to.
///
/// Every `MemWriter` adds what it caches and subtracts the same amount when it
/// drops the batches or is dropped, so `used` returns to exactly zero once all
/// caches are gone. Subtraction saturates: a bookkeeping error can only make
/// the gauge read low, never wrap around.
#[derive(Debug)]
pub struct StagingMemoryBudget {
    used: AtomicUsize,
    limit: AtomicUsize,
    shedding: AtomicBool,
    external_pressure: AtomicBool,
}

impl StagingMemoryBudget {
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            used: AtomicUsize::new(0),
            limit: AtomicUsize::new(limit),
            shedding: AtomicBool::new(false),
            external_pressure: AtomicBool::new(false),
        })
    }

    pub fn set_external_pressure(&self, active: bool) {
        self.external_pressure.store(active, Ordering::Release);
        if active {
            self.shedding.store(true, Ordering::Release);
        }
    }

    pub fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    pub fn limit(&self) -> usize {
        self.limit.load(Ordering::Acquire)
    }

    /// Reserve room for other segments while allowing a small budget to cache
    /// at least one ordinary batch.
    pub fn segment_limit(&self) -> usize {
        let limit = self.limit();
        (limit / 2).max(1024 * 1024).min(limit)
    }

    pub fn set_limit(&self, limit: usize) {
        self.limit.store(limit, Ordering::Release);
        self.shedding.store(false, Ordering::Release);
    }

    pub(crate) fn add(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let _ = self
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                Some(used.saturating_add(bytes))
            });
    }

    pub(crate) fn sub(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let _ = self
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                Some(used.saturating_sub(bytes))
            });
    }

    /// Atomically reserves `incoming` bytes against the budget if within the
    /// limit (and not under external memory pressure). Returns `true` when
    /// `incoming` has already been added to `used`; the caller must track and
    /// reconcile it.
    pub(crate) fn try_reserve(&self, incoming: usize) -> bool {
        if self.external_pressure.load(Ordering::Acquire) {
            return false;
        }
        let limit = self.limit();
        if limit == 0 {
            return false;
        }
        let resume = limit / 100 * RESUME_PERCENT + limit % 100 * RESUME_PERCENT / 100;
        let reserved = self
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                let after = used.checked_add(incoming)?;
                if after > limit {
                    return None;
                }
                if self.shedding.load(Ordering::Acquire) && after > resume {
                    return None;
                }
                Some(after)
            });
        match reserved {
            Ok(_) => {
                if self.shedding.load(Ordering::Acquire) {
                    self.shedding.store(false, Ordering::Release);
                }
                true
            }
            Err(used) => {
                if used.checked_add(incoming).is_none_or(|after| after > limit) {
                    self.shedding.store(true, Ordering::Release);
                }
                false
            }
        }
    }

    /// Whether `incoming` more bytes may be cached. Over the limit the budget
    /// sheds until usage falls below `RESUME_PERCENT` of it, so a stream at
    /// the limit does not flap between caching and evicting on every batch.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn admit(&self, incoming: usize) -> bool {
        if self.external_pressure.load(Ordering::Acquire) {
            return false;
        }
        let limit = self.limit();
        if limit == 0 {
            return false;
        }
        let after = self.used().saturating_add(incoming);
        if after > limit {
            self.shedding.store(true, Ordering::Release);
            return false;
        }
        if self.shedding.load(Ordering::Acquire) {
            let resume = limit / 100 * RESUME_PERCENT + limit % 100 * RESUME_PERCENT / 100;
            if after > resume {
                return false;
            }
            self.shedding.store(false, Ordering::Release);
        }
        true
    }

    /// Whether usage is above the limit.
    pub fn is_over(&self) -> bool {
        self.used() > self.limit()
    }
}

/// CLI/env wrapper for `P_MEMORY_STAGING_MAX_BYTES` supporting numeric bytes,
/// `0` (disk-only), and `auto` / empty string (capped automatic sizing).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryStagingBudget(pub Option<usize>);

impl std::str::FromStr for MemoryStagingBudget {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        parse_budget(value).map(Self)
    }
}

/// Parses a `P_MEMORY_STAGING_MAX_BYTES` value: a byte count, `0` for
/// disk-only staging reads, or empty/`auto` for the automatic size.
pub fn parse_budget(value: &str) -> Result<Option<usize>, String> {
    let value = value.trim();
    if value.is_empty() || value.eq_ignore_ascii_case("auto") {
        return Ok(None);
    }
    value
        .parse::<usize>()
        .map(Some)
        .map_err(|err| format!("invalid {MEMORY_STAGING_MAX_BYTES_VAR} {value:?}: {err}"))
}

/// `DEFAULT_BUDGET_PERCENT` of the effective cgroup/host memory limit.
pub fn auto_budget_bytes() -> usize {
    let total = crate::handlers::http::resource_check::effective_memory_limit_bytes();
    auto_budget_for(total)
}

fn auto_budget_for(total: u64) -> usize {
    if total == 0 {
        return FALLBACK_BUDGET_BYTES;
    }
    let share = total / 100 * DEFAULT_BUDGET_PERCENT + total % 100 * DEFAULT_BUDGET_PERCENT / 100;
    share.min(MAX_AUTO_BUDGET_BYTES as u64) as usize
}

fn initial_budget() -> usize {
    let configured = match std::env::var(MEMORY_STAGING_MAX_BYTES_VAR) {
        Ok(value) => match parse_budget(&value) {
            Ok(configured) => configured,
            Err(err) => {
                warn!("{err}; using the automatic memory staging budget");
                None
            }
        },
        Err(_) => None,
    };
    let budget = configured.unwrap_or_else(auto_budget_bytes);
    info!("Memory staging cache budget: {budget} bytes");
    budget
}

static GLOBAL_BUDGET: Lazy<Arc<StagingMemoryBudget>> =
    Lazy::new(|| StagingMemoryBudget::new(initial_budget()));

/// The budget shared by every stream's staging cache.
pub fn global_budget() -> &'static Arc<StagingMemoryBudget> {
    &GLOBAL_BUDGET
}

/// Arrow heap bytes currently cached by memory staging across all streams.
pub fn total_memory_staging_bytes() -> usize {
    GLOBAL_BUDGET.used()
}

/// The configured memory staging budget in bytes; `0` means disk-only.
pub fn memory_staging_budget_bytes() -> usize {
    GLOBAL_BUDGET.limit()
}

/// Signals external process/cgroup memory pressure (e.g. soft watermark) so
/// `MemWriter` stops re-caching batches until pressure clears.
pub fn set_memory_staging_external_pressure(active: bool) {
    GLOBAL_BUDGET.set_external_pressure(active);
}

/// Applies an explicit budget, or the automatic one for `None`.
pub fn configure_memory_staging_budget(bytes: Option<usize>) {
    GLOBAL_BUDGET.set_limit(bytes.unwrap_or_else(auto_budget_bytes));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accounting_saturates_and_returns_to_zero() {
        let budget = StagingMemoryBudget::new(100);
        budget.add(40);
        budget.sub(50);
        assert_eq!(budget.used(), 0);
        budget.add(usize::MAX);
        budget.add(1);
        assert_eq!(budget.used(), usize::MAX);
        budget.sub(usize::MAX);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn admission_has_hysteresis_and_zero_disables_caching() {
        let budget = StagingMemoryBudget::new(100);
        assert!(budget.admit(100));
        budget.add(90);
        assert!(!budget.admit(20), "over the limit");
        budget.sub(5);
        assert!(!budget.admit(1), "shedding until below 80%");
        budget.sub(10);
        assert!(budget.admit(5), "75 + 5 is at the resume mark");
        assert!(budget.admit(10), "no longer shedding");
        let disabled = StagingMemoryBudget::new(0);
        assert!(!disabled.admit(0));
    }

    #[test]
    fn automatic_sizing_caps_large_hosts_and_preserves_small_limits() {
        assert_eq!(auto_budget_for(0), 256 << 20);
        assert_eq!(auto_budget_for(10_499), 1_049);
        assert_eq!(auto_budget_for(24 << 30), 512 << 20);
        assert_eq!(auto_budget_for(u64::MAX), 512 << 20);
        for (limit, segment) in [(0, 0), (100, 100), (512 << 20, 256 << 20)] {
            assert_eq!(StagingMemoryBudget::new(limit).segment_limit(), segment);
        }
    }

    #[test]
    fn budget_values_parse() {
        assert_eq!(parse_budget(""), Ok(None));
        assert_eq!(parse_budget("auto"), Ok(None));
        assert_eq!(parse_budget("0"), Ok(Some(0)));
        assert_eq!(parse_budget(" 1024 "), Ok(Some(1024)));
        assert!(parse_budget("-1").is_err());
        assert!(auto_budget_bytes() > 0);
    }
}

#[cfg(test)]
mod track_e {
    use super::*;
    use proptest::prelude::*;
    use std::{sync::Barrier, thread};

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]
        #[test]
        fn concurrent_reservations_stay_within_limit(
            limit in 12usize..4096,
            workers in 3usize..9,
        ) {
            let budget = StagingMemoryBudget::new(limit);
            let barrier = Barrier::new(workers + 1);
            let charge = limit / 3 + 1;
            let admitted = AtomicUsize::new(0);
            thread::scope(|scope| {
                for _ in 0..workers {
                    scope.spawn(|| {
                        barrier.wait();
                        let reserved = budget.try_reserve(charge);
                        if reserved {
                            admitted.fetch_add(1, Ordering::Relaxed);
                        }
                        barrier.wait();
                        barrier.wait();
                        if reserved {
                            budget.sub(charge);
                        }
                        barrier.wait();
                        assert!(!budget.try_reserve(1));
                    });
                }
                barrier.wait();
                barrier.wait();
                let held = budget.used();
                budget.set_external_pressure(true);
                barrier.wait();
                barrier.wait();
                assert_eq!(held, 2 * charge);
                assert_eq!(held, admitted.load(Ordering::Relaxed) * charge);
                assert!(held <= budget.limit());
            });
            prop_assert_eq!(budget.used(), 0);
            budget.set_external_pressure(false);
            prop_assert!(budget.try_reserve(1));
            budget.sub(1);
            prop_assert_eq!(budget.used(), 0);
        }
    }

    #[test]
    fn reservation_rejects_overflow_at_maximum_limit() {
        let budget = StagingMemoryBudget::new(usize::MAX);
        assert!(budget.try_reserve(usize::MAX));
        assert!(!budget.try_reserve(1));
        assert_eq!(budget.used(), usize::MAX);
        budget.sub(usize::MAX);
        assert_eq!(budget.used(), 0);
    }
}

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
use sysinfo::{MemoryRefreshKind, RefreshKind, System};
use tracing::{info, warn};

pub const MEMORY_STAGING_MAX_BYTES_VAR: &str = "P_MEMORY_STAGING_MAX_BYTES";

/// Fraction of effective memory used when no explicit budget is configured.
const DEFAULT_BUDGET_PERCENT: u64 = 25;
/// Used when neither cgroup nor host memory can be read.
const FALLBACK_BUDGET_BYTES: usize = 512 * 1024 * 1024;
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
}

impl StagingMemoryBudget {
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            used: AtomicUsize::new(0),
            limit: AtomicUsize::new(limit),
            shedding: AtomicBool::new(false),
        })
    }

    pub fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    pub fn limit(&self) -> usize {
        self.limit.load(Ordering::Acquire)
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

    /// Whether `incoming` more bytes may be cached. Over the limit the budget
    /// sheds until usage falls below `RESUME_PERCENT` of it, so a stream at
    /// the limit does not flap between caching and evicting on every batch.
    pub(crate) fn admit(&self, incoming: usize) -> bool {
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

/// `DEFAULT_BUDGET_PERCENT` of the cgroup memory limit, or of host memory.
pub fn auto_budget_bytes() -> usize {
    let sys = System::new_with_specifics(
        RefreshKind::nothing().with_memory(MemoryRefreshKind::nothing().with_ram()),
    );
    let total = sys
        .cgroup_limits()
        .map(|cgroup| cgroup.total_memory)
        .filter(|total| *total > 0)
        .unwrap_or_else(|| sys.total_memory());
    if total == 0 {
        return FALLBACK_BUDGET_BYTES;
    }
    usize::try_from(total / 100 * DEFAULT_BUDGET_PERCENT).unwrap_or(usize::MAX)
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
    fn budget_values_parse() {
        assert_eq!(parse_budget(""), Ok(None));
        assert_eq!(parse_budget("auto"), Ok(None));
        assert_eq!(parse_budget("0"), Ok(Some(0)));
        assert_eq!(parse_budget(" 1024 "), Ok(Some(1024)));
        assert!(parse_budget("-1").is_err());
        assert!(auto_budget_bytes() > 0);
    }
}

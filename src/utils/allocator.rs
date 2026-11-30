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

//! Allocator introspection and memory purging helpers backed by `tikv-jemalloc-ctl`.

/// Snapshot of global jemalloc memory statistics in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JemallocStats {
    /// Total bytes allocated by the application (`stats.allocated`).
    pub allocated: usize,
    /// Total bytes in active pages allocated by the application (`stats.active`).
    pub active: usize,
    /// Total bytes in physically resident data pages mapped by jemalloc (`stats.resident`).
    pub resident: usize,
    /// Total bytes in retained virtual memory mappings (`stats.retained`).
    pub retained: usize,
    /// Total bytes in active extents mapped by jemalloc (`stats.mapped`).
    pub mapped: usize,
}

#[cfg(all(not(target_env = "msvc"), not(feature = "hotpath")))]
mod imp {
    use std::{
        ffi::{CStr, c_char, c_int, c_void},
        ptr,
        sync::OnceLock,
    };

    use tikv_jemalloc_ctl::{epoch, stats};

    use super::JemallocStats;

    /// `MALLCTL_ARENAS_ALL` from `jemalloc/include/jemalloc/jemalloc_macros.h.in`.
    pub(crate) const MALLCTL_ARENAS_ALL: usize = 4096;
    const PURGE_ALL_ARENAS_NAME: &CStr = c"arena.4096.purge";

    // `arena.<MALLCTL_ARENAS_ALL>.purge` enforces `NEITHER_READ_NOR_WRITE()` in
    // jemalloc's `ctl.c`, which requires `oldp == NULL`, `oldlenp == NULL`,
    // `newp == NULL`, and `newlen == 0`. `tikv_jemalloc_ctl::raw::write` passes
    // a non-null pointer even for ZSTs, so call the prefixed `_rjem_mallctl`
    // symbol directly.
    unsafe extern "C" {
        #[link_name = "_rjem_mallctl"]
        fn rjem_mallctl(
            name: *const c_char,
            oldp: *mut c_void,
            oldlenp: *mut usize,
            newp: *mut c_void,
            newlen: usize,
        ) -> c_int;
    }

    struct StatsMibs {
        epoch: tikv_jemalloc_ctl::epoch_mib,
        allocated: stats::allocated_mib,
        active: stats::active_mib,
        resident: stats::resident_mib,
        retained: stats::retained_mib,
        mapped: stats::mapped_mib,
    }

    static STATS_MIBS: OnceLock<Option<StatsMibs>> = OnceLock::new();

    fn stats_mibs() -> Option<&'static StatsMibs> {
        STATS_MIBS
            .get_or_init(|| {
                Some(StatsMibs {
                    epoch: epoch::mib().ok()?,
                    allocated: stats::allocated::mib().ok()?,
                    active: stats::active::mib().ok()?,
                    resident: stats::resident::mib().ok()?,
                    retained: stats::retained::mib().ok()?,
                    mapped: stats::mapped::mib().ok()?,
                })
            })
            .as_ref()
    }

    /// Immediately purges all unused dirty pages across every jemalloc arena
    /// (`arena.4096.purge`), returning physical pages to the OS via `madvise`.
    pub fn purge_all_arenas() -> Result<(), String> {
        // SAFETY: `PURGE_ALL_ARENAS_NAME` is a valid NUL-terminated static C string
        // and all output/input pointers are null with zero length, matching
        // jemalloc's `arena.<MALLCTL_ARENAS_ALL>.purge` mallctl contract.
        let ret = unsafe {
            rjem_mallctl(
                PURGE_ALL_ARENAS_NAME.as_ptr(),
                ptr::null_mut(),
                ptr::null_mut(),
                ptr::null_mut(),
                0,
            )
        };
        if ret == 0 {
            Ok(())
        } else {
            Err(format!(
                "jemalloc arena.{MALLCTL_ARENAS_ALL}.purge failed: {}",
                std::io::Error::from_raw_os_error(ret)
            ))
        }
    }

    /// Advances the jemalloc statistics epoch and reads global allocator counters.
    pub fn read_jemalloc_stats() -> Option<JemallocStats> {
        let mibs = stats_mibs()?;
        mibs.epoch.advance().ok()?;
        Some(JemallocStats {
            allocated: mibs.allocated.read().ok()?,
            active: mibs.active.read().ok()?,
            resident: mibs.resident.read().ok()?,
            retained: mibs.retained.read().ok()?,
            mapped: mibs.mapped.read().ok()?,
        })
    }
}

#[cfg(not(all(not(target_env = "msvc"), not(feature = "hotpath"))))]
mod imp {
    use super::JemallocStats;

    pub fn purge_all_arenas() -> Result<(), String> {
        Ok(())
    }

    pub fn read_jemalloc_stats() -> Option<JemallocStats> {
        None
    }
}

pub use imp::{purge_all_arenas, read_jemalloc_stats};

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(all(not(target_env = "msvc"), not(feature = "hotpath")))]
    #[test]
    fn reads_jemalloc_stats_and_purges_all_arenas() {
        let stats = read_jemalloc_stats().expect("jemalloc stats should be readable");
        assert!(stats.active >= stats.allocated);
        assert!(stats.resident >= stats.active);
        assert!(stats.mapped >= stats.active);
        assert_eq!(imp::MALLCTL_ARENAS_ALL, 4096);

        purge_all_arenas().expect("arena.4096.purge should succeed");
        let after = read_jemalloc_stats().expect("jemalloc stats readable after purge");
        assert!(after.active >= after.allocated);
    }
}

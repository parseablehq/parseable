use std::process::exit;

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
#[cfg(feature = "kafka")]
use parseable::connectors;
use parseable::{
    IngestServer, ParseableServer, QueryServer, Server,
    analytics::{SYS_INFO, refresh_sys_info},
    banner,
    handlers::http::resource_check::{cpu_limit_cores, effective_memory_limit_bytes},
    metrics,
    option::Mode,
    parseable::PARSEABLE,
    rbac, storage,
};
use tokio::signal::ctrl_c;
use tokio::sync::oneshot;
use tracing::Level;
use tracing::{info, warn};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Registry, fmt};

use crate::metrics::{record_jemalloc_metrics, record_process_metrics_sample};

#[cfg(all(not(target_env = "msvc"), not(feature = "hotpath")))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(all(not(target_env = "msvc"), not(feature = "hotpath")))]
#[repr(transparent)]
pub struct MallocConf(*const std::ffi::c_char);

#[cfg(all(not(target_env = "msvc"), not(feature = "hotpath")))]
// SAFETY: Points to a static NUL-terminated C string literal that is never mutated.
unsafe impl Sync for MallocConf {}

/// Compiled-in jemalloc defaults tuned for bounded RSS under bursty ingest and
/// query workloads. Runtime `_RJEM_MALLOC_CONF` takes higher precedence and
/// continues to override these defaults.
///
/// `background_thread:true` has jemalloc's own threads do the decay purging
/// (returning freed pages to the OS), so a burst of frees, such as a staging
/// cache evicted at a minute rollover, is not purged by the next ingest
/// request on that arena. The `background_threads` feature of
/// `tikv-jemallocator` already builds jemalloc with this as its default; it
/// is repeated here so that this list is the whole configuration and stays in
/// force if that feature is ever dropped.
///
/// `cache_oblivious:false` stops jemalloc from padding every large allocation
/// (anything above its 14 KiB small-class limit) with one extra page to
/// randomise where the allocation starts within its first page. Arrow buffers,
/// IPC messages and request bodies are mostly such allocations, so the padding
/// was a 4 KiB tax on each of them: up to a quarter of a 16 KiB buffer. The
/// randomisation only spreads cache-index conflicts between allocations whose
/// first lines are hot; turning it off costs no CPU.
///
/// `dirty_decay_ms` and `narenas` are deliberately not tightened: profiling
/// under load showed lower values trade the memory for `madvise` and arena
/// contention (far more CPU, several times slower SQL).
#[cfg(all(not(target_env = "msvc"), not(feature = "hotpath")))]
#[used]
#[unsafe(export_name = "_rjem_malloc_conf")]
pub static MALLOC_CONF: MallocConf = MallocConf(
    c"dirty_decay_ms:1000,muzzy_decay_ms:0,narenas:16,tcache_max:16384,background_thread:true,cache_oblivious:false"
        .as_ptr(),
);

#[actix_web::main]
#[cfg_attr(feature = "hotpath", hotpath::main)]
async fn main() -> anyhow::Result<()> {
    init_logger();

    // Install the rustls crypto provider before any TLS operations.
    // This is required for rustls 0.23+ which needs an explicit crypto provider.
    // If the installation fails, log a warning but continue execution.
    if let Err(e) = rustls::crypto::ring::default_provider().install_default() {
        warn!("Failed to install rustls crypto provider: {:?}", e);
    }

    // Offline commands bypass server initialization and interactive configuration.
    if std::env::args()
        .any(|a| a == "--metadata-migration" || a.starts_with("--metadata-migration="))
    {
        use clap::Parser;
        use parseable::cli::{Cli, StorageOptions};
        use parseable::storage::ObjectStorageProvider;
        parseable::interactive::load_env_file();
        let cli = Cli::parse();
        let (options, provider): (_, &dyn ObjectStorageProvider) = match &cli.storage {
            StorageOptions::Local(a) => (&a.options, &a.storage),
            StorageOptions::S3(a) => (&a.options, &a.storage),
            StorageOptions::Blob(a) => (&a.options, &a.storage),
            StorageOptions::Gcs(a) => (&a.options, &a.storage),
        };
        if options.migration.metadata_migration.is_some() {
            return parseable::metastore::metastores::postgres_metastore::run_migration(
                provider, options,
            )
            .await;
        }
    }

    PARSEABLE.metastore.initiate_connection().await?;

    // these are empty ptrs so mem footprint should be minimal
    let server: Box<dyn ParseableServer> = match &PARSEABLE.options.mode {
        Mode::Query => Box::new(QueryServer),
        Mode::Ingest => Box::new(IngestServer),
        Mode::Index => {
            println!(
                "Indexing is an enterprise feature. Check out https://www.parseable.com/pricing to know more!"
            );
            exit(0)
        }
        Mode::Prism => {
            println!(
                "Prism is an enterprise feature. Check out https://www.parseable.com/pricing to know more!"
            );
            exit(0)
        }
        Mode::All => Box::new(Server),
    };

    // load metadata from persistence
    let parseable_json = server.load_metadata().await?;
    let metadata = storage::resolve_parseable_metadata(&parseable_json, &None).await?;
    banner::print(&PARSEABLE, &metadata).await;
    // initialize the rbac map
    rbac::map::init(&metadata);
    // keep metadata info in mem
    metadata.set_global();

    // Spawn a task to trigger graceful shutdown on appropriate signal
    let (shutdown_trigger, shutdown_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        block_until_shutdown_signal().await;

        // Trigger graceful shutdown
        warn!("Received shutdown signal, notifying server to shut down...");
        shutdown_trigger.send(()).unwrap();
    });

    let prometheus = metrics::build_metrics_handler();
    // init process metrics
    refresh_sys_info();
    let process_metrics = tokio::task::spawn_blocking(|| {
        let process_metrics = {
            let sys = SYS_INFO.lock().unwrap();
            let total_mem = effective_memory_limit_bytes();
            sysinfo::get_current_pid()
                .ok()
                .and_then(|pid| sys.process(pid))
                .map(|process| (process.cpu_usage() as f64, process.memory(), total_mem))
        };

        process_metrics.map(|(cpu_usage, memory_bytes, total_mem)| {
            (cpu_usage, memory_bytes, total_mem, cpu_limit_cores())
        })
    })
    .await
    .unwrap();
    // first measurement
    if let Some((cpu_usage, memory_bytes, total_mem, cpu_limit_cores)) = process_metrics {
        record_process_metrics_sample(cpu_usage, memory_bytes, total_mem, cpu_limit_cores);
    }
    record_jemalloc_metrics();
    parseable::handlers::http::resource_check::register_memory_pressure_hook(|| {
        parseable::parseable::PARSEABLE
            .streams
            .evict_pending_or_segments(0);
    });

    // Start servers
    #[cfg(feature = "kafka")]
    {
        let parseable_server = server.init(&prometheus, shutdown_rx);
        let connectors = connectors::init(&prometheus);

        tokio::try_join!(parseable_server, connectors)?;
    }

    #[cfg(not(feature = "kafka"))]
    {
        let parseable_server = server.init(&prometheus, shutdown_rx);
        parseable_server.await?;
    }

    Ok(())
}

pub fn init_logger() {
    let filter_layer = EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        let default_level = if cfg!(debug_assertions) {
            Level::DEBUG
        } else {
            Level::WARN
        };
        EnvFilter::new(default_level.to_string())
    });

    let fmt_layer = fmt::layer()
        .with_thread_names(true)
        .with_thread_ids(true)
        .with_line_number(true)
        .with_timer(tracing_subscriber::fmt::time::UtcTime::rfc_3339())
        .with_target(true)
        .compact();

    Registry::default()
        .with(filter_layer)
        .with(fmt_layer)
        .init();
}

#[cfg(windows)]
/// Asynchronously blocks until a shutdown signal is received
pub async fn block_until_shutdown_signal() {
    _ = ctrl_c().await;
    info!("Received a CTRL+C event");
}

#[cfg(unix)]
/// Asynchronously blocks until a shutdown signal is received
pub async fn block_until_shutdown_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    let mut sigterm =
        signal(SignalKind::terminate()).expect("Failed to create SIGTERM signal handler");

    tokio::select! {
        _ = ctrl_c() => info!("Received SIGINT signal"),
        _ = sigterm.recv() => info!("Received SIGTERM signal"),
    }
}

#[cfg(all(test, not(target_env = "msvc"), not(feature = "hotpath")))]
mod jemalloc_conf_tests {
    #[test]
    fn compiled_in_malloc_conf_is_applied_by_jemalloc() {
        // Skip default checks if the caller explicitly overrode runtime config.
        if std::env::var_os("_RJEM_MALLOC_CONF").is_some()
            || std::env::var_os("MALLOC_CONF").is_some()
        {
            return;
        }
        let narenas = tikv_jemalloc_ctl::opt::narenas::read().expect("opt.narenas readable");
        let tcache_max =
            tikv_jemalloc_ctl::opt::tcache_max::read().expect("opt.tcache_max readable");
        // SAFETY: `opt.dirty_decay_ms` and `opt.muzzy_decay_ms` are `ssize_t` (`isize`) in jemalloc.
        let dirty_decay_ms: isize =
            unsafe { tikv_jemalloc_ctl::raw::read(b"opt.dirty_decay_ms\0") }
                .expect("opt.dirty_decay_ms readable");
        let muzzy_decay_ms: isize =
            unsafe { tikv_jemalloc_ctl::raw::read(b"opt.muzzy_decay_ms\0") }
                .expect("opt.muzzy_decay_ms readable");

        assert_eq!(dirty_decay_ms, 1000);
        assert_eq!(muzzy_decay_ms, 0);
        assert_eq!(narenas, 16);
        assert_eq!(tcache_max, 16384);

        // SAFETY: `opt.cache_oblivious` is a `bool` in jemalloc.
        let cache_oblivious: bool =
            unsafe { tikv_jemalloc_ctl::raw::read(b"opt.cache_oblivious\0") }
                .expect("opt.cache_oblivious readable");
        assert!(
            !cache_oblivious,
            "compiled-in cache_oblivious:false was not applied"
        );

        // Checked on Linux, where jemalloc always has background threads.
        // Other platforms may be built without them; there is then nothing
        // to check.
        // SAFETY: `opt.background_thread` is a `bool` in jemalloc.
        let requested = unsafe { tikv_jemalloc_ctl::raw::read::<bool>(b"opt.background_thread\0") };
        if cfg!(target_os = "linux") {
            assert!(
                requested.expect("opt.background_thread readable on linux"),
                "compiled-in background_thread:true was not applied"
            );
            // The option is the request; this is the state it results in.
            assert!(
                tikv_jemalloc_ctl::background_thread::read().expect("background_thread readable"),
                "jemalloc background threads are not running"
            );
        }

        parseable::utils::allocator::purge_all_arenas().expect("purge_all_arenas succeeds");
        let stats = parseable::utils::allocator::read_jemalloc_stats()
            .expect("read_jemalloc_stats returns live stats under jemalloc");
        assert!(stats.allocated > 0);
        assert!(stats.resident >= stats.active);
    }
}

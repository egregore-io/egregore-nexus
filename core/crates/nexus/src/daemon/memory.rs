//! Daemon memory bounds, allocator/runtime tuning, periodic hygiene, and `status` self-reporting.
//!
//! Live profiling of a long-running daemon (`7h30m`, 15 online sessions) showed 98.9% of daemon
//! anonymous memory (`1.74 GiB`) spread across 144 glibc 64 MiB malloc arenas driven by 98 Tokio
//! runtime/blocking threads and glibc's dynamic `M_MMAP_THRESHOLD` inflation, compounded by
//! unbounded in-process dedupe sets and oversized/leaked daemon-side terminal screen models.
//!
//! This module owns:
//! - Process-wide glibc arena/mmap tuning (`configure_process_allocator`) and periodic heap +
//!   SQLite page-cache trimming (`run_memory_hygiene`);
//! - Bounded Tokio runtime sizing per invocation mode (`daemon`, `mux-host`, CLI);
//! - The structured [`DaemonMemoryReport`] surfaced by `local.daemon.storeStatus` and rendered by
//!   `nexus daemon status`.

use std::time::Duration;

use nexus_store::repos::{ChildStreamEvents, StreamEvents};
use nexus_store::Store;
use serde::{Deserialize, Serialize};

use crate::daemon::app::AppState;

/// Default glibc arena cap (`M_ARENA_MAX`) when running on Linux GNU libc.
pub const DEFAULT_MALLOC_ARENA_MAX: i32 = 4;
/// Fixed glibc `M_MMAP_THRESHOLD` (128 KiB). Setting this explicitly disables glibc's dynamic
/// threshold inflation (up to 32 MiB), so large transient buffers return to the OS via `munmap`
/// immediately on free instead of fragmenting 64 MiB arenas.
pub const DEFAULT_MALLOC_MMAP_THRESHOLD_BYTES: i32 = 128 * 1024;
/// Minimum Tokio worker threads for `nexus daemon run`.
pub const DEFAULT_DAEMON_MIN_WORKERS: usize = 2;
/// Maximum default Tokio worker threads for `nexus daemon run` (avoids spawning 24+ idle workers
/// and corresponding allocator arenas on high-core desktops).
pub const DEFAULT_DAEMON_MAX_WORKERS: usize = 8;
/// Maximum default Tokio blocking pool threads for `nexus daemon run`.
///
/// Linux uses `epoll` for `tokio::process` pipes, so `16` bounds glibc 64 MiB malloc arenas.
/// On Windows, `tokio::process` pipes use blocking synchronous `NtReadFile` reads that occupy a
/// blocking-pool thread for each silent child pipe, so a 16-thread cap starves `spawn_blocking`
/// once ~8+ child processes are alive.
#[cfg(not(windows))]
pub const DEFAULT_DAEMON_MAX_BLOCKING_THREADS: usize = 16;
#[cfg(windows)]
pub const DEFAULT_DAEMON_MAX_BLOCKING_THREADS: usize = 128;
/// Worker thread count for lightweight single-session/CLI invocations (`mux-host`, `mcp`, CLI).
pub const DEFAULT_AUX_WORKERS: usize = 2;
/// Blocking pool cap for lightweight single-session/CLI invocations.
pub const DEFAULT_AUX_MAX_BLOCKING_THREADS: usize = 4;
/// Idle keep-alive before Tokio reaps excess blocking threads.
pub const DEFAULT_BLOCKING_KEEP_ALIVE: Duration = Duration::from_secs(5);
/// Default interval between periodic SQLite `PRAGMA shrink_memory` + glibc `malloc_trim(0)` passes.
pub const DEFAULT_MEMORY_TRIM_INTERVAL_MS: i64 = 60 * 1_000;

/// Invocation mode used to size the process Tokio runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessRuntimeMode {
    Daemon,
    MuxHost,
    Cli,
}

/// Resolved Tokio runtime thread pool parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeSizing {
    pub worker_threads: usize,
    pub max_blocking_threads: usize,
    pub thread_keep_alive: Duration,
}

/// Resolve Tokio runtime thread sizing for `mode` given host parallelism and optional env overrides.
pub fn resolve_runtime_sizing(
    mode: ProcessRuntimeMode,
    available_parallelism: usize,
    worker_override: Option<&str>,
    blocking_override: Option<&str>,
) -> RuntimeSizing {
    let cpus = available_parallelism.max(1);
    match mode {
        ProcessRuntimeMode::Daemon => {
            let default_workers = cpus.clamp(DEFAULT_DAEMON_MIN_WORKERS, DEFAULT_DAEMON_MAX_WORKERS);
            let worker_threads = parse_clamped_usize(worker_override, 1, 64).unwrap_or(default_workers);
            let max_blocking_threads = parse_clamped_usize(blocking_override, 2, 128)
                .unwrap_or(DEFAULT_DAEMON_MAX_BLOCKING_THREADS);
            RuntimeSizing {
                worker_threads,
                max_blocking_threads,
                thread_keep_alive: DEFAULT_BLOCKING_KEEP_ALIVE,
            }
        }
        ProcessRuntimeMode::MuxHost | ProcessRuntimeMode::Cli => RuntimeSizing {
            worker_threads: DEFAULT_AUX_WORKERS,
            max_blocking_threads: DEFAULT_AUX_MAX_BLOCKING_THREADS,
            thread_keep_alive: DEFAULT_BLOCKING_KEEP_ALIVE,
        },
    }
}

/// Build the bounded Tokio runtime for `mode` using environment overrides when present.
pub fn build_tokio_runtime(mode: ProcessRuntimeMode) -> std::io::Result<tokio::runtime::Runtime> {
    let cpus = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(DEFAULT_DAEMON_MIN_WORKERS);
    let worker_override = std::env::var("NEXUS_DAEMON_WORKER_THREADS").ok();
    let blocking_override = std::env::var("NEXUS_DAEMON_MAX_BLOCKING_THREADS").ok();
    let sizing = resolve_runtime_sizing(
        mode,
        cpus,
        worker_override.as_deref(),
        blocking_override.as_deref(),
    );
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(sizing.worker_threads)
        .max_blocking_threads(sizing.max_blocking_threads)
        .thread_keep_alive(sizing.thread_keep_alive)
        .build()
}

/// Resolve `NEXUS_MALLOC_ARENA_MAX` (clamped `1..=64`, falling back to [`DEFAULT_MALLOC_ARENA_MAX`]).
pub fn resolve_malloc_arena_max(raw: Option<&str>) -> i32 {
    raw.map(str::trim)
        .and_then(|value| value.parse::<i32>().ok())
        .filter(|value| *value >= 1)
        .map(|value| value.min(64))
        .unwrap_or(DEFAULT_MALLOC_ARENA_MAX)
}

/// Resolve `NEXUS_MEMORY_TRIM_INTERVAL_MS`. Unset/invalid uses [`DEFAULT_MEMORY_TRIM_INTERVAL_MS`];
/// an explicit `<= 0` disables periodic trimming.
pub fn memory_trim_interval_ms_from_env(raw: Option<&str>) -> i64 {
    match raw.map(str::trim).and_then(|value| value.parse::<i64>().ok()) {
        Some(ms) if ms <= 0 => 0,
        Some(ms) => ms,
        None => DEFAULT_MEMORY_TRIM_INTERVAL_MS,
    }
}

/// Configure glibc malloc arenas and mmap threshold before spawning worker threads.
///
/// Must be called early in `main` before creating the Tokio runtime. No-op on non-glibc targets.
pub fn configure_process_allocator() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        let arena_override = std::env::var("NEXUS_MALLOC_ARENA_MAX").ok();
        let arena_max = resolve_malloc_arena_max(arena_override.as_deref());
        // SAFETY: `mallopt` is a thread-safe glibc configuration routine invoked here prior to
        // runtime thread creation with valid glibc parameter constants (`M_ARENA_MAX`,
        // `M_MMAP_THRESHOLD`) and positive bounded values.
        unsafe {
            let _ = libc::mallopt(libc::M_ARENA_MAX, arena_max);
            let _ = libc::mallopt(libc::M_MMAP_THRESHOLD, DEFAULT_MALLOC_MMAP_THRESHOLD_BYTES);
        }
    }
}

/// Ask the system allocator to return freed heap pages back to the OS (`malloc_trim(0)` on glibc).
/// Returns `true` if memory was released, `false` otherwise or on non-glibc targets.
pub fn trim_process_heap() -> bool {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        // SAFETY: `malloc_trim(0)` is a thread-safe glibc routine that returns free pages from
        // allocator arenas back to the OS without invalidating any live allocations.
        unsafe { libc::malloc_trim(0) != 0 }
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    {
        false
    }
}

/// Run one lightweight daemon memory hygiene pass: shrink SQLite page caches on both transport
/// and identity connections, then ask glibc to trim freed arena pages back to the OS.
pub async fn run_memory_hygiene(store: &Store) -> bool {
    if let Err(err) = store.shrink_memory().await {
        tracing::debug!(error = %err, "sqlite shrink_memory during hygiene pass failed");
    }
    trim_process_heap()
}

/// OS-level process memory and descriptor telemetry sampled inside the daemon.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonProcessMemory {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rss_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rss_anon_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rss_file_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_rss_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub virtual_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threads: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_fds: Option<u32>,
}

/// SQLite and volatile stream-store memory accounting.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonStoreMemory {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport_db_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_db_bytes: Option<u64>,
    pub stream_events_rows: usize,
    pub stream_events_bytes: usize,
    pub stream_events_sessions: usize,
    #[serde(default)]
    pub child_stream_rows: usize,
    #[serde(default)]
    pub child_stream_bytes: usize,
    #[serde(default)]
    pub child_stream_sessions: usize,
}

/// In-memory projection and tool-call buffer accounting.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonBufferMemory {
    pub projection_events: usize,
    pub projection_bytes: usize,
    pub projection_seen: usize,
    pub projection_dropped: u64,
    pub tool_call_topics: usize,
    pub tool_call_events: usize,
    pub fleet_events: usize,
}

/// Live per-subsystem runtime object counts retained inside the daemon.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonRuntimeMemory {
    pub pty_backends: usize,
    pub terminal_screens: usize,
    pub acp_sessions: usize,
    pub delivery_loops: usize,
    pub native_forwarders: usize,
    pub subagent_buckets: usize,
}

/// Structured daemon memory self-report returned by `local.daemon.storeStatus` and printed by
/// `nexus daemon status`.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonMemoryReport {
    pub process: DaemonProcessMemory,
    pub store: DaemonStoreMemory,
    pub buffers: DaemonBufferMemory,
    pub runtimes: DaemonRuntimeMemory,
}

/// Parse Linux `/proc/<pid>/status` text into [`DaemonProcessMemory`].
///
/// Exposed as a pure parser so unit tests can verify exact KiB-to-byte conversion and missing-field
/// resilience on every platform.
pub fn parse_proc_status_memory(raw: &str) -> DaemonProcessMemory {
    let mut mem = DaemonProcessMemory::default();
    for line in raw.lines() {
        let Some((key, rest)) = line.split_once(':') else {
            continue;
        };
        let value = rest.trim();
        match key.trim() {
            "VmRSS" => mem.rss_bytes = parse_proc_kib(value),
            "RssAnon" => mem.rss_anon_bytes = parse_proc_kib(value),
            "RssFile" => mem.rss_file_bytes = parse_proc_kib(value),
            "VmHWM" => mem.peak_rss_bytes = parse_proc_kib(value),
            "VmSwap" => mem.swap_bytes = parse_proc_kib(value),
            "VmSize" => mem.virtual_bytes = parse_proc_kib(value),
            "Threads" => {
                mem.threads = value
                    .split_whitespace()
                    .next()
                    .and_then(|token| token.parse::<u32>().ok());
            }
            _ => {}
        }
    }
    mem
}

/// Sample current process memory, thread count, and open FD count from `/proc/self` on Linux.
pub fn read_process_memory() -> DaemonProcessMemory {
    #[cfg(target_os = "linux")]
    {
        let mut mem = std::fs::read_to_string("/proc/self/status")
            .map(|raw| parse_proc_status_memory(&raw))
            .unwrap_or_default();
        mem.open_fds = std::fs::read_dir("/proc/self/fd")
            .ok()
            .map(|entries| entries.count().min(u32::MAX as usize) as u32);
        mem
    }
    #[cfg(not(target_os = "linux"))]
    {
        DaemonProcessMemory::default()
    }
}

/// Collect a live [`DaemonMemoryReport`] from the running [`AppState`].
pub async fn collect_daemon_memory_report(state: &AppState) -> DaemonMemoryReport {
    let process = read_process_memory();

    let transport_db_bytes = state
        .store
        .transport_db_size_bytes()
        .await
        .ok()
        .flatten();
    let identity_db_bytes = state
        .store
        .identity_db_size_bytes()
        .await
        .ok()
        .flatten();
    let stream_stats = StreamEvents::new(&state.store)
        .stats()
        .await
        .unwrap_or_default();
    let child_stream_stats = ChildStreamEvents::new(&state.store)
        .stats()
        .await
        .unwrap_or_default();

    let buffers = match state.ws.gateway_stream_publisher() {
        Some(gw) => {
            let proj = gw.projection_stats();
            let tool = gw.tool_call_stats();
            DaemonBufferMemory {
                projection_events: proj.events,
                projection_bytes: proj.bytes,
                projection_seen: proj.seen,
                projection_dropped: proj.dropped,
                tool_call_topics: tool.topics,
                tool_call_events: tool.events,
                // Wire-compat field: fleet status no longer has its own ring.
                fleet_events: 0,
            }
        }
        None => DaemonBufferMemory::default(),
    };

    let runtimes = state.memory_runtime_counts();

    DaemonMemoryReport {
        process,
        store: DaemonStoreMemory {
            transport_db_bytes,
            identity_db_bytes,
            stream_events_rows: stream_stats.rows,
            stream_events_bytes: stream_stats.bytes,
            stream_events_sessions: stream_stats.sessions,
            child_stream_rows: child_stream_stats.rows,
            child_stream_bytes: child_stream_stats.bytes,
            child_stream_sessions: child_stream_stats.sessions,
        },
        buffers,
        runtimes,
    }
}

/// Format a byte count into a compact human-readable binary unit (`B`, `KiB`, `MiB`, `GiB`).
pub fn format_memory_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.1} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

/// Format a [`DaemonMemoryReport`] into operator-readable lines for `nexus daemon status`.
pub fn format_memory_report_lines(report: &DaemonMemoryReport) -> Vec<String> {
    let opt_bytes = |value: Option<u64>| {
        value
            .map(format_memory_bytes)
            .unwrap_or_else(|| "n/a".into())
    };
    let opt_u32 = |value: Option<u32>| {
        value
            .map(|v| v.to_string())
            .unwrap_or_else(|| "n/a".into())
    };

    let mut lines = Vec::with_capacity(4);
    let mut process_line = format!(
        "memory: rss={} peak_rss={} swap={} threads={} fds={}",
        opt_bytes(report.process.rss_bytes),
        opt_bytes(report.process.peak_rss_bytes),
        opt_bytes(report.process.swap_bytes),
        opt_u32(report.process.threads),
        opt_u32(report.process.open_fds),
    );
    if report.process.rss_anon_bytes.is_some() || report.process.rss_file_bytes.is_some() {
        process_line.push_str(&format!(
            " anon={} file={}",
            opt_bytes(report.process.rss_anon_bytes),
            opt_bytes(report.process.rss_file_bytes),
        ));
    }
    lines.push(process_line);
    let mut store_line = format!(
        "  store: transport={} identity={} stream_events={} rows ({}, {} sessions)",
        opt_bytes(report.store.transport_db_bytes),
        opt_bytes(report.store.identity_db_bytes),
        report.store.stream_events_rows,
        format_memory_bytes(report.store.stream_events_bytes as u64),
        report.store.stream_events_sessions,
    );
    if report.store.child_stream_rows > 0 || report.store.child_stream_bytes > 0 {
        store_line.push_str(&format!(
            " child_stream={} rows ({}, {} sessions)",
            report.store.child_stream_rows,
            format_memory_bytes(report.store.child_stream_bytes as u64),
            report.store.child_stream_sessions,
        ));
    }
    lines.push(store_line);
    lines.push(format!(
        "  buffers: projection={} events ({}, seen={}, dropped={}) tool_calls={} topics ({} events) fleet={} events",
        report.buffers.projection_events,
        format_memory_bytes(report.buffers.projection_bytes as u64),
        report.buffers.projection_seen,
        report.buffers.projection_dropped,
        report.buffers.tool_call_topics,
        report.buffers.tool_call_events,
        report.buffers.fleet_events,
    ));
    lines.push(format!(
        "  runtimes: pty={} screens={} acp={} loops={} forwarders={} subagents={}",
        report.runtimes.pty_backends,
        report.runtimes.terminal_screens,
        report.runtimes.acp_sessions,
        report.runtimes.delivery_loops,
        report.runtimes.native_forwarders,
        report.runtimes.subagent_buckets,
    ));
    lines
}

fn parse_proc_kib(value: &str) -> Option<u64> {
    let mut parts = value.split_whitespace();
    let num = parts.next()?.parse::<u64>().ok()?;
    let unit = parts.next().unwrap_or("kB");
    match unit {
        "kB" | "KB" => Some(num.saturating_mul(1024)),
        "B" => Some(num),
        "mB" | "MB" => Some(num.saturating_mul(1024 * 1024)),
        _ => Some(num.saturating_mul(1024)),
    }
}

fn parse_clamped_usize(raw: Option<&str>, min: usize, max: usize) -> Option<usize> {
    raw.map(str::trim)
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .map(|value| value.clamp(min, max))
}

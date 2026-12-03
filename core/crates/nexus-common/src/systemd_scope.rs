//! Shared transient `systemd --user --scope` builder and bounded non-blocking availability probe.
//!
//! Used by `nexus-mux`, `nexus-harness-codex`, and `nexus-agent` to enforce
//! per-agent / per-harness `MemoryHigh`, `MemoryMax`, and `TasksMax` properties on spawned
//! runtimes without duplicating argv construction, validation, or bounded
//! process-group cleanup logic.

use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(target_os = "linux")]
use std::sync::atomic::AtomicU8;
use std::time::Duration;

use crate::agent_memory::ScopeMemoryLimits;

/// Opt-out environment variable that disables transient user-scope wrapping.
pub const NO_SYSTEMD_SCOPE_ENV: &str = "NEXUS_NO_SYSTEMD_SCOPE";

/// Default bounded wall-clock budget for probing `systemd-run --user --scope`.
pub const DEFAULT_SYSTEMD_PROBE_BUDGET: Duration = Duration::from_secs(2);

static UNIT_NONCE: AtomicU64 = AtomicU64::new(1);

/// Completed availability cache: `0` = unknown, `1` = available, `2` = unavailable.
/// Only completed probe outcomes (`Exited(true|false)` or missing binary/user bus) are cached;
/// timeouts and caller cancellations never poison the cache or block concurrent callers.
#[cfg(target_os = "linux")]
static CACHED_SCOPE_AVAILABLE: AtomicU8 = AtomicU8::new(0);

/// Result of running a bounded, cancellation-safe probe command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundedCommandOutcome {
    Exited(bool),
    TimedOutReaped,
    TimedOutReapPending,
    SpawnFailed,
}

fn sanitize_unit_component(raw: &str, max_len: usize) -> String {
    let mut out = String::with_capacity(raw.len().min(max_len));
    for ch in raw.chars() {
        if out.len() >= max_len {
            break;
        }
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    let trimmed = out.trim_matches(['_', '-']);
    if trimmed.is_empty() {
        "unit".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Build the `systemd-run` option prefix up to and including `"--"` for a named `.scope` unit
/// with optional `MemoryHigh`, `MemoryMax`, and `TasksMax` properties.
///
/// Validates and normalizes `memory_high` / `memory_max` into systemd decimal-byte strings (or
/// `"infinity"`) via [`crate::agent_memory::format_systemd_memory_property`] and `tasks_max` via
/// [`crate::agent_memory::format_systemd_tasks_max_property`].
pub fn systemd_scope_prefix_args_with_limits(
    unit: &str,
    before_daemon: bool,
    limits: &ScopeMemoryLimits,
) -> Result<Vec<String>, String> {
    if unit.is_empty() || unit.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(format!("invalid systemd scope unit name {unit:?}"));
    }

    let mut args = Vec::with_capacity(10);
    args.push("--user".to_string());
    args.push("--scope".to_string());
    args.push("--quiet".to_string());
    args.push("--collect".to_string());
    args.push(format!("--unit={unit}"));
    if before_daemon {
        args.push("--property=Before=nexus-daemon.service".to_string());
    }
    if let Some(high) = limits.memory_high.as_deref() {
        let normalized = crate::agent_memory::format_systemd_memory_property(high)?;
        args.push(format!("--property=MemoryHigh={normalized}"));
    }
    if let Some(max) = limits.memory_max.as_deref() {
        let normalized = crate::agent_memory::format_systemd_memory_property(max)?;
        args.push(format!("--property=MemoryMax={normalized}"));
    }
    if let Some(tasks_max) = limits.tasks_max {
        let normalized = crate::agent_memory::format_systemd_tasks_max_property(tasks_max)?;
        args.push(format!("--property=TasksMax={normalized}"));
    }
    args.push("--".to_string());
    Ok(args)
}

/// Build the `systemd-run` option prefix up to and including `"--"` for a named `.scope` unit.
///
/// Validates and normalizes `memory_high` / `memory_max` into systemd decimal-byte strings (or
/// `"infinity"`) via [`crate::agent_memory::format_systemd_memory_property`].
pub fn systemd_scope_prefix_args(
    unit: &str,
    before_daemon: bool,
    memory_high: Option<&str>,
    memory_max: Option<&str>,
) -> Result<Vec<String>, String> {
    let limits = ScopeMemoryLimits {
        memory_high: memory_high.map(str::to_string),
        memory_max: memory_max.map(str::to_string),
        tasks_max: None,
    };
    systemd_scope_prefix_args_with_limits(unit, before_daemon, &limits)
}

/// Build the `systemd-run --user --scope` `(program, argv)` wrapping `program` and `args` with
/// optional `MemoryHigh`, `MemoryMax`, and `TasksMax` properties.
pub fn build_systemd_user_scope_command_with_limits(
    kind: &str,
    name: &str,
    program: &str,
    args: &[String],
    before_daemon: bool,
    limits: &ScopeMemoryLimits,
) -> Result<(String, Vec<String>), String> {
    let kind_part = sanitize_unit_component(kind, 16);
    let name_part = sanitize_unit_component(name, 48);
    let nonce = UNIT_NONCE.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let unit = format!("nexus-{kind_part}-{name_part}-{pid}-{nonce}.scope");

    let mut wrapped = systemd_scope_prefix_args_with_limits(&unit, before_daemon, limits)?;
    wrapped.push(program.to_string());
    wrapped.extend(args.iter().cloned());
    Ok(("systemd-run".to_string(), wrapped))
}

/// Build the `systemd-run --user --scope` `(program, argv)` wrapping `program` and `args`.
pub fn build_systemd_user_scope_command_with_memory(
    kind: &str,
    name: &str,
    program: &str,
    args: &[String],
    before_daemon: bool,
    memory_high: Option<&str>,
    memory_max: Option<&str>,
) -> Result<(String, Vec<String>), String> {
    let limits = ScopeMemoryLimits {
        memory_high: memory_high.map(str::to_string),
        memory_max: memory_max.map(str::to_string),
        tasks_max: None,
    };
    build_systemd_user_scope_command_with_limits(kind, name, program, args, before_daemon, &limits)
}

#[cfg(unix)]
fn signal_process_group(pgid: u32, signal: libc::c_int) {
    let Ok(raw_pgid) = libc::pid_t::try_from(pgid) else {
        return;
    };
    if raw_pgid <= 1 {
        return;
    }
    // SAFETY: `raw_pgid > 1` addresses the dedicated process group created via `process_group(0)`
    // whose root child has not yet been reaped.
    unsafe {
        let _ = libc::kill(-raw_pgid, signal);
    }
}

#[cfg(unix)]
fn reap_detached_child_pid(pid: Option<u32>) {
    let Some(pid) = pid.and_then(|p| libc::pid_t::try_from(p).ok()) else {
        return;
    };
    let _ = std::thread::Builder::new()
        .name("nexus-scope-probe-reaper".into())
        .spawn(move || {
            let mut status: libc::c_int = 0;
            loop {
                // SAFETY: Reaps the owned child PID so cancelled or timed-out probes never leave
                // zombie processes behind.
                let rc = unsafe { libc::waitpid(pid, &mut status, 0) };
                if rc >= 0 {
                    break;
                }
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() != Some(libc::EINTR) {
                    break;
                }
            }
        });
}

#[cfg(unix)]
struct BoundedAsyncChildGuard {
    child: Option<tokio::process::Child>,
    pgid: Option<u32>,
}

#[cfg(unix)]
impl BoundedAsyncChildGuard {
    fn new(child: tokio::process::Child) -> Self {
        let pgid = child.id();
        Self {
            child: Some(child),
            pgid,
        }
    }

    fn kill_group_now(&mut self) {
        if let Some(pgid) = self.pgid {
            signal_process_group(pgid, libc::SIGKILL);
        }
        if let Some(child) = self.child.as_mut() {
            let _ = child.start_kill();
        }
    }

    fn disarm_after_exit(&mut self) {
        self.child = None;
    }

    fn handoff_to_retained_reaper(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        let pgid = self.pgid;
        if let Some(pgid) = pgid {
            signal_process_group(pgid, libc::SIGKILL);
        }
        let _ = child.start_kill();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                if let Some(pgid) = pgid {
                    signal_process_group(pgid, libc::SIGKILL);
                }
                let _ = child.start_kill();
                let _ = child.wait().await;
            });
        } else {
            let pid = child.id();
            drop(child);
            reap_detached_child_pid(pid);
        }
    }
}

#[cfg(unix)]
impl Drop for BoundedAsyncChildGuard {
    fn drop(&mut self) {
        if self.child.is_some() {
            self.handoff_to_retained_reaper();
        }
    }
}

/// Run `program` with `args` asynchronously inside its own process group, enforcing `budget` and
/// guaranteeing cancellation-safe process-group SIGKILL + retained reap before the first await.
#[cfg(unix)]
pub async fn run_bounded_command_async(
    program: &str,
    args: &[&str],
    budget: Duration,
) -> BoundedCommandOutcome {
    let deadline = tokio::time::Instant::now() + budget;
    let reap_slice = (budget / 5).min(Duration::from_millis(50));
    let wait_deadline = deadline - reap_slice;

    let mut cmd = tokio::process::Command::new(program);
    cmd.args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(false)
        .process_group(0);

    let Ok(child) = cmd.spawn() else {
        return BoundedCommandOutcome::SpawnFailed;
    };
    // Arm RAII cleanup immediately before the first await so dropping/aborting the future before
    // `budget` still kills the owned process group and hands off reap ownership.
    let mut guard = BoundedAsyncChildGuard::new(child);

    let wait_res = tokio::time::timeout_at(
        wait_deadline,
        guard.child.as_mut().expect("child armed").wait(),
    )
    .await;
    match wait_res {
        Ok(Ok(status)) => {
            guard.disarm_after_exit();
            BoundedCommandOutcome::Exited(status.success())
        }
        Ok(Err(_)) => {
            guard.kill_group_now();
            if matches!(
                tokio::time::timeout_at(
                    deadline,
                    guard.child.as_mut().expect("child armed").wait(),
                )
                .await,
                Ok(Ok(_))
            ) {
                guard.disarm_after_exit();
            } else {
                guard.handoff_to_retained_reaper();
            }
            BoundedCommandOutcome::SpawnFailed
        }
        Err(_) => {
            guard.kill_group_now();
            if matches!(
                tokio::time::timeout_at(
                    deadline,
                    guard.child.as_mut().expect("child armed").wait(),
                )
                .await,
                Ok(Ok(_))
            ) {
                guard.disarm_after_exit();
                BoundedCommandOutcome::TimedOutReaped
            } else {
                guard.handoff_to_retained_reaper();
                BoundedCommandOutcome::TimedOutReapPending
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn find_in_path(binary: &str) -> bool {
    if let Some(paths) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&paths) {
            if dir.join(binary).is_file() {
                return true;
            }
        }
    }
    std::path::Path::new("/usr/bin/systemd-run").is_file()
        || std::path::Path::new("/bin/systemd-run").is_file()
}

#[cfg(target_os = "linux")]
fn effective_uid_from_proc() -> Option<String> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("Uid:") {
            return rest.split_whitespace().nth(1).map(str::to_string);
        }
    }
    None
}

#[cfg(target_os = "linux")]
fn user_bus_socket_present() -> bool {
    if std::env::var_os("DBUS_SESSION_BUS_ADDRESS").is_some_and(|value| !value.is_empty()) {
        return true;
    }
    if let Some(runtime_dir) = std::env::var_os("XDG_RUNTIME_DIR").filter(|v| !v.is_empty()) {
        if std::path::Path::new(&runtime_dir).join("bus").exists() {
            return true;
        }
    }
    if let Some(euid) = effective_uid_from_proc() {
        return std::path::Path::new(&format!("/run/user/{euid}/bus")).exists();
    }
    false
}

/// Probe a specific `systemd-run`-compatible executable within `budget` without consulting or
/// mutating the process-global availability cache (test & isolated-executable seam).
#[doc(hidden)]
#[cfg(unix)]
pub async fn probe_systemd_user_scope_binary_with_budget(
    program: &str,
    budget: Duration,
) -> BoundedCommandOutcome {
    let nonce = UNIT_NONCE.fetch_add(1, Ordering::Relaxed);
    let unit = format!("nexus-probe-{}-{nonce}.scope", std::process::id());
    let unit_arg = format!("--unit={unit}");
    let true_bin = if std::path::Path::new("/bin/true").exists() {
        "/bin/true"
    } else {
        "true"
    };
    let args = [
        "--user",
        "--scope",
        "--quiet",
        "--collect",
        unit_arg.as_str(),
        "--",
        true_bin,
    ];
    run_bounded_command_async(program, &args, budget).await
}

/// Return `true` when Linux `systemd-run --user --scope` is available within `budget`.
///
/// Non-blocking and cancellation-safe: spawns `systemd-run` in its own process group with an
/// armed RAII group-SIGKILL + retained-reap guard, never blocks the Tokio reactor or concurrent
/// callers behind a `OnceLock`, and caches only completed probe outcomes.
pub async fn systemd_user_scope_available_with_budget(budget: Duration) -> bool {
    #[cfg(target_os = "linux")]
    {
        match CACHED_SCOPE_AVAILABLE.load(Ordering::Acquire) {
            1 => return true,
            2 => return false,
            _ => {}
        }
        if !find_in_path("systemd-run") || !user_bus_socket_present() {
            CACHED_SCOPE_AVAILABLE.store(2, Ordering::Release);
            return false;
        }
        match probe_systemd_user_scope_binary_with_budget("systemd-run", budget).await {
            BoundedCommandOutcome::Exited(true) => {
                CACHED_SCOPE_AVAILABLE.store(1, Ordering::Release);
                true
            }
            BoundedCommandOutcome::Exited(false) | BoundedCommandOutcome::SpawnFailed => {
                CACHED_SCOPE_AVAILABLE.store(2, Ordering::Release);
                false
            }
            BoundedCommandOutcome::TimedOutReaped | BoundedCommandOutcome::TimedOutReapPending => {
                // Incomplete / stalled probe: fail open to direct spawn for this caller without
                // permanently caching an uncompleted outcome.
                false
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = budget;
        false
    }
}

/// Return `true` when Linux `systemd-run --user --scope` is available within
/// [`DEFAULT_SYSTEMD_PROBE_BUDGET`].
pub async fn systemd_user_scope_available_async() -> bool {
    systemd_user_scope_available_with_budget(DEFAULT_SYSTEMD_PROBE_BUDGET).await
}

/// Optionally wrap `program` + `args` in a transient `systemd --user --scope` unit on Linux
/// with optional `MemoryHigh`, `MemoryMax`, and `TasksMax` properties.
///
/// Validates and normalizes all scope limits BEFORE checking `NEXUS_NO_SYSTEMD_SCOPE`,
/// platform, or systemd availability so invalid limits always fail closed.
pub async fn wrap_in_systemd_user_scope_with_limits_async(
    kind: &str,
    name: &str,
    program: &str,
    args: &[String],
    before_daemon: bool,
    limits: &ScopeMemoryLimits,
) -> Result<Option<(String, Vec<String>)>, String> {
    if let Some(high) = limits.memory_high.as_deref() {
        crate::agent_memory::format_systemd_memory_property(high)?;
    }
    if let Some(max) = limits.memory_max.as_deref() {
        crate::agent_memory::format_systemd_memory_property(max)?;
    }
    if let Some(tasks_max) = limits.tasks_max {
        crate::agent_memory::format_systemd_tasks_max_property(tasks_max)?;
    }

    if std::env::var(NO_SYSTEMD_SCOPE_ENV).ok().as_deref() == Some("1") {
        return Ok(None);
    }
    if !systemd_user_scope_available_async().await {
        return Ok(None);
    }
    build_systemd_user_scope_command_with_limits(kind, name, program, args, before_daemon, limits)
        .map(Some)
}

/// Optionally wrap `program` + `args` in a transient `systemd --user --scope` unit on Linux
/// with optional `MemoryHigh` and `MemoryMax` properties.
///
/// Validates and normalizes `memory_high` / `memory_max` BEFORE checking `NEXUS_NO_SYSTEMD_SCOPE`,
/// platform, or systemd availability so invalid limits always fail closed.
pub async fn wrap_in_systemd_user_scope_with_memory_async(
    kind: &str,
    name: &str,
    program: &str,
    args: &[String],
    before_daemon: bool,
    memory_high: Option<&str>,
    memory_max: Option<&str>,
) -> Result<Option<(String, Vec<String>)>, String> {
    let limits = ScopeMemoryLimits {
        memory_high: memory_high.map(str::to_string),
        memory_max: memory_max.map(str::to_string),
        tasks_max: None,
    };
    wrap_in_systemd_user_scope_with_limits_async(kind, name, program, args, before_daemon, &limits)
        .await
}

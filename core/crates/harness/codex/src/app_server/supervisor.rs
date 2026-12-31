//! Codex app-server supervisor: spawn/adopt, use machine auth, wait-until-ready, shutdown.
//!
//! # Spawn invocation (pinned from source)
//!
//! omnigent/omnigent/codex_native_app_server.py line 561-565:
//!
//!   ```python
//!   argv = [self.codex_path, "app-server", "--listen", resolved_listen]
//!   proc_env = {**self.env, "CODEX_HOME": str(self.codex_home)}
//!   ```
//!
//! Exact command: `<codex_exe> app-server -c <override> ... --listen <endpoint>`
//! with the machine-owned `CODEX_HOME` in the environment for normal Nexus sessions.
//! Unix uses a private Unix-domain socket. Windows uses the native Windows Codex binary with a
//! loopback-only WebSocket endpoint because Codex does not expose Unix sockets there.
//! Nexus never copies credentials or provider configuration. It layers Nexus runtime state through
//! `-c` overrides. External resume launches may pass an explicit `CODEX_HOME`; that home remains
//! authoritative and untouched.
//!
//! The supervisor also writes `<session_dir>/app-server.pid` as one JSON line after spawn and
//! before readiness polling:
//!
//! ```json
//! {"pid":123,"pgid":123}
//! ```
//!
//! If startup wedges after spawn, devs can kill the stray app-server tree with `kill -- -<pgid>`.
//!
//! # Readiness polling
//!
//! The supervisor attempts `JsonRpc::connect` + an `initialize` round-trip
//! every 100 ms for up to 30 s. This matches `omnigent/_wait_until_ready` which
//! polls the socket path existence + connects a JSON-RPC client.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use nexus_common::process_ids::{probe_process_identity, process_identity_for_pid, ProcessIdentity};
pub use nexus_common::process_ids::ProcessIdentityProbe;
use nexus_common::RuntimeProcessIds;
use tokio::process::Child;

use super::jsonrpc::{CodexRpcError, JsonRpc};
use super::protocol::{initialize_params, method, ThreadLaunchConfig};

/// Canonical runtime subdirectory under `<state_dir>` for the single machine-wide shared
/// `codex app-server` process (T-624).
pub const SHARED_APP_SERVER_DIR_NAME: &str = "codex-app-server";

/// Transient systemd user scope prefix for the shared `codex app-server`.
/// Starts with `nexus-codex-` so kernel cgroup attestation and scope-stop validation recognize it.
pub const SHARED_APP_SERVER_SCOPE_PREFIX: &str = "nexus-codex-app-server-";

/// Whether `dir` is the canonical shared `codex app-server` runtime directory (`.../codex-app-server`).
pub fn is_shared_app_server_dir(dir: &Path) -> bool {
    dir.file_name()
        .is_some_and(|name| name == SHARED_APP_SERVER_DIR_NAME)
}

/// Whether `sock` lives inside the canonical shared `codex app-server` runtime directory.
pub fn is_shared_app_server_socket(sock: &Path) -> bool {
    sock.parent().is_some_and(is_shared_app_server_dir)
}

/// Canonicalize a `CODEX_HOME` path for strict fail-closed auth-boundary comparison.
pub fn canonicalize_codex_home_path(path: &Path) -> PathBuf {
    if let Ok(canon) = std::fs::canonicalize(path) {
        return canon;
    }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                if !normalized.pop() {
                    normalized.push(component.as_os_str());
                }
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

/// Whether two `CODEX_HOME` paths refer to the same canonical auth/config boundary.
pub fn codex_homes_match(left: &Path, right: &Path) -> bool {
    canonicalize_codex_home_path(left) == canonicalize_codex_home_path(right)
}

const NO_SYSTEMD_SCOPE_ENV: &str = "NEXUS_NO_SYSTEMD_SCOPE";
#[cfg(target_os = "linux")]
static SCOPE_NONCE: AtomicU64 = AtomicU64::new(1);
static PID_WRITE_NONCE: AtomicU64 = AtomicU64::new(1);
#[cfg(target_os = "linux")]
static SYSTEMD_SCOPE_AVAILABLE: tokio::sync::OnceCell<bool> = tokio::sync::OnceCell::const_new();

#[cfg(all(target_os = "linux", feature = "test-support"))]
type TestCgroupReader = std::sync::Arc<dyn Fn(u32) -> Option<String> + Send + Sync>;

#[cfg(all(target_os = "linux", feature = "test-support"))]
static TEST_CGROUP_READER: std::sync::Mutex<Option<TestCgroupReader>> = std::sync::Mutex::new(None);

#[cfg(all(target_os = "linux", feature = "test-support"))]
#[doc(hidden)]
pub fn set_test_cgroup_reader(reader: Option<TestCgroupReader>) {
    *TEST_CGROUP_READER.lock().unwrap() = reader;
}

#[cfg(target_os = "linux")]
fn read_proc_cgroup(pid: u32) -> Option<String> {
    #[cfg(feature = "test-support")]
    if let Some(reader) = TEST_CGROUP_READER.lock().unwrap().clone() {
        if let Some(cgroup) = reader(pid) {
            return Some(cgroup);
        }
    }
    std::fs::read_to_string(format!("/proc/{pid}/cgroup")).ok()
}

/// Persisted `<session_dir>/app-server.pid` ownership record.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AppServerPidFile {
    pub pid: u32,
    pub pgid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time_ticks: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub socket_dev: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub socket_ino: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codex_home: Option<String>,
}

/// Three-state readiness result from probing an upstream `codex.sock`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SocketProbeState {
    Live,
    AbsentOrRefused,
    Uncertain(String),
}

/// Exact death witness captured from `<session_dir>/app-server.pid` when its process is proven dead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppServerDeathWitness {
    pub pid: u32,
    pub pgid: u32,
    pub start_time_ticks: Option<u64>,
    pub pid_file_dev: u64,
    pub pid_file_ino: u64,
}

/// Three-state status of the process recorded in `<session_dir>/app-server.pid`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordedProcessStatus {
    Alive(RuntimeProcessIds),
    ProvenDead(AppServerDeathWitness),
    Unknown(String),
}

/// Classify a verified `<session_dir>/app-server.pid` record against an OS process probe.
///
/// Probe uncertainty (`Unavailable`), zombie/mid-exit states, same-generation process-group
/// changes, and legacy PGID mismatches all fail closed as [`RecordedProcessStatus::Unknown`].
/// Only positive process disappearance (`NotFound`) or positive start-time generation replacement
/// yields [`RecordedProcessStatus::ProvenDead`].
#[doc(hidden)]
pub fn classify_recorded_process_status(
    record: &AppServerPidFile,
    pid_file_dev: u64,
    pid_file_ino: u64,
    probe: ProcessIdentityProbe,
) -> RecordedProcessStatus {
    let witness = AppServerDeathWitness {
        pid: record.pid,
        pgid: record.pgid,
        start_time_ticks: record.start_time_ticks,
        pid_file_dev,
        pid_file_ino,
    };
    match probe {
        ProcessIdentityProbe::Unavailable(reason) => RecordedProcessStatus::Unknown(reason),
        ProcessIdentityProbe::NotFound => RecordedProcessStatus::ProvenDead(witness),
        ProcessIdentityProbe::Found(ident) => match (record.start_time_ticks, ident.start_time_ticks)
        {
            (Some(expected_start), Some(actual_start)) if actual_start != expected_start => {
                RecordedProcessStatus::ProvenDead(witness)
            }
            (Some(_), Some(_)) => {
                if !ident.is_live {
                    RecordedProcessStatus::Unknown(format!(
                        "same-generation app-server pid {} is zombie or mid-exit",
                        record.pid
                    ))
                } else if ident.ids.os_pgid == record.pgid {
                    RecordedProcessStatus::Alive(ident.ids)
                } else {
                    RecordedProcessStatus::Unknown(format!(
                        "same-generation live app-server pid {} changed process group from {} to {}",
                        record.pid, record.pgid, ident.ids.os_pgid
                    ))
                }
            }
            (Some(_), None) => RecordedProcessStatus::Unknown(
                "process probe lacked start_time_ticks for recorded generation".to_string(),
            ),
            (None, _) => {
                if ident.ids.os_pgid == record.pgid && ident.is_live {
                    RecordedProcessStatus::Alive(ident.ids)
                } else if !ident.is_live {
                    RecordedProcessStatus::Unknown(format!(
                        "recorded legacy app-server pid {} is zombie or mid-exit",
                        record.pid
                    ))
                } else {
                    RecordedProcessStatus::Unknown(format!(
                        "legacy app-server pid {} exists with different process group {} (expected {}); cannot certify death without start_time_ticks",
                        record.pid, ident.ids.os_pgid, record.pgid
                    ))
                }
            }
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AdoptedProcessWitness {
    pub(crate) ids: RuntimeProcessIds,
    pub(crate) start_time_ticks: Option<u64>,
}

#[cfg(unix)]
fn file_inode_identity(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt as _;
    let meta = std::fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() {
        return None;
    }
    Some((meta.dev(), meta.ino()))
}

#[cfg(not(unix))]
fn file_inode_identity(_path: &Path) -> Option<(u64, u64)> {
    None
}

fn read_pid_file_verified(path: &Path) -> Result<(AppServerPidFile, u64, u64), String> {
    let meta = std::fs::symlink_metadata(path)
        .map_err(|e| format!("stat app-server.pid {}: {e}", path.display()))?;
    if !meta.file_type().is_file() {
        return Err(format!(
            "app-server.pid {} is not a regular file",
            path.display()
        ));
    }
    #[cfg(unix)]
    let (dev, ino) = {
        use std::os::unix::fs::MetadataExt as _;
        (meta.dev(), meta.ino())
    };
    #[cfg(not(unix))]
    let (dev, ino) = (0u64, 0u64);

    let raw = std::fs::read_to_string(path)
        .map_err(|e| format!("read app-server.pid {}: {e}", path.display()))?;
    let record = serde_json::from_str::<AppServerPidFile>(raw.trim())
        .map_err(|e| format!("parse app-server.pid {}: {e}", path.display()))?;
    if record.pid == 0 || record.pgid == 0 {
        return Err(format!(
            "app-server.pid {} contains zero pid or pgid",
            path.display()
        ));
    }
    Ok((record, dev, ino))
}

fn write_pid_file_atomic(
    path: &Path,
    record: &AppServerPidFile,
) -> Result<Option<(u64, u64)>, CodexRpcError> {
    let json = serde_json::to_string(record)
        .map_err(|e| CodexRpcError::Connect(format!("serialize app-server pid file: {e}")))?;
    let nonce = PID_WRITE_NONCE.fetch_add(1, Ordering::Relaxed);
    let tmp_path = path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(format!(".app-server.pid.tmp.{}.{nonce}", std::process::id()));
    std::fs::write(&tmp_path, format!("{json}\n")).map_err(|e| {
        CodexRpcError::Connect(format!("write app-server pid file {tmp_path:?}: {e}"))
    })?;
    if let Err(e) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(CodexRpcError::Connect(format!(
            "rename app-server pid file {path:?}: {e}"
        )));
    }
    Ok(file_inode_identity(path))
}

fn remove_file_if_inode_matches(path: &Path, expected: Option<(u64, u64)>) {
    if path.as_os_str().is_empty() {
        return;
    }
    let Some(expected) = expected else {
        return;
    };
    if file_inode_identity(path) == Some(expected) {
        let _ = std::fs::remove_file(path);
    }
}

fn remove_pid_file_if_owned(
    path: &Path,
    expected_inode: Option<(u64, u64)>,
    expected_pid: u32,
    expected_pgid: u32,
    expected_start_time: Option<u64>,
) {
    let Ok((rec, dev, ino)) = read_pid_file_verified(path) else {
        return;
    };
    #[cfg(unix)]
    {
        let Some(expected_inode) = expected_inode else {
            return;
        };
        if (dev, ino) != expected_inode {
            return;
        }
    }
    #[cfg(not(unix))]
    let _ = (expected_inode, dev, ino);

    if rec.pid != expected_pid || rec.pgid != expected_pgid {
        return;
    }
    if let Some(expected_start) = expected_start_time {
        if rec.start_time_ticks != Some(expected_start) {
            return;
        }
    }
    let _ = std::fs::remove_file(path);
}

fn env_is_truthy(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes"
    )
}

fn systemd_scope_disabled(opts_env: &[(String, String)]) -> bool {
    if let Some(val) = env_value(opts_env, NO_SYSTEMD_SCOPE_ENV) {
        return env_is_truthy(val);
    }
    std::env::var(NO_SYSTEMD_SCOPE_ENV)
        .ok()
        .is_some_and(|val| env_is_truthy(&val))
}

#[cfg(target_os = "linux")]
fn sanitize_scope_component(raw: &str, max_len: usize) -> String {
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
        "session".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Build the `systemd-run --user --scope` program + argv wrapping `codex_exe` and `codex_args`.
#[doc(hidden)]
pub fn build_scoped_command_args(
    unit: &str,
    codex_exe: &str,
    codex_args: &[String],
) -> (String, Vec<String>) {
    build_scoped_command_args_with_limits(
        unit,
        codex_exe,
        codex_args,
        &nexus_common::ScopeMemoryLimits::default(),
    )
    .expect("default empty ScopeMemoryLimits are valid")
}

/// Build the `systemd-run --user --scope` program + argv wrapping `codex_exe` and `codex_args`
/// with `--property=Before=nexus-daemon.service` and optional normalized `MemoryHigh` /
/// `MemoryMax` properties so every scoped Codex app-server survives `nexus-daemon.service`
/// restarts regardless of whether memory limits are configured.
#[doc(hidden)]
pub fn build_scoped_command_args_with_limits(
    unit: &str,
    codex_exe: &str,
    codex_args: &[String],
    limits: &nexus_common::ScopeMemoryLimits,
) -> Result<(String, Vec<String>), CodexRpcError> {
    let mut wrapped = Vec::with_capacity(10 + codex_args.len());
    wrapped.push("--user".to_string());
    wrapped.push("--scope".to_string());
    wrapped.push("--quiet".to_string());
    wrapped.push("--collect".to_string());
    wrapped.push(format!("--unit={unit}"));
    wrapped.push("--property=Before=nexus-daemon.service".to_string());
    if let Some(high) = limits.memory_high.as_deref() {
        let normalized =
            nexus_common::format_systemd_memory_property(high).map_err(CodexRpcError::Connect)?;
        wrapped.push(format!("--property=MemoryHigh={normalized}"));
    }
    if let Some(max) = limits.memory_max.as_deref() {
        let normalized =
            nexus_common::format_systemd_memory_property(max).map_err(CodexRpcError::Connect)?;
        wrapped.push(format!("--property=MemoryMax={normalized}"));
    }
    if let Some(tasks_max) = limits.tasks_max {
        let normalized =
            nexus_common::format_systemd_tasks_max_property(tasks_max).map_err(CodexRpcError::Connect)?;
        wrapped.push(format!("--property=TasksMax={normalized}"));
    }
    wrapped.push("--".to_string());
    wrapped.push(codex_exe.to_string());
    wrapped.extend(codex_args.iter().cloned());
    Ok(("systemd-run".to_string(), wrapped))
}

#[cfg(target_os = "linux")]
fn user_bus_socket_present() -> bool {
    if std::env::var_os("DBUS_SESSION_BUS_ADDRESS").is_some_and(|value| !value.is_empty()) {
        return true;
    }
    // SAFETY: `geteuid` is always safe to call and has no failure modes.
    let uid = unsafe { libc::geteuid() };
    Path::new(&format!("/run/user/{uid}/bus")).exists()
}

fn is_valid_scope_unit(unit: &str, prefix: &str) -> bool {
    !prefix.is_empty()
        && unit.starts_with(prefix)
        && unit.ends_with(".scope")
        && unit.len() > prefix.len() + ".scope".len()
        && !unit.contains('/')
        && !unit.contains("..")
        && unit
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Parse a validated transient scope unit segment starting with `prefix` from `/proc/<pid>/cgroup`.
pub fn parse_linux_scope_unit_from_cgroup(cgroup: &str, prefix: &str) -> Option<String> {
    if prefix.is_empty() {
        return None;
    }
    for line in cgroup.lines() {
        let Some(path) = line.split(':').nth(2) else {
            continue;
        };
        for seg in path.split('/') {
            if is_valid_scope_unit(seg, prefix) {
                return Some(seg.to_string());
            }
        }
    }
    None
}

/// Read `/proc/{pid}/cgroup` on Linux and extract a validated transient scope unit starting with `prefix`.
#[doc(hidden)]
pub fn linux_scope_unit_for_pid(pid: u32, prefix: &str) -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        if pid == 0 {
            return None;
        }
        let cgroup = read_proc_cgroup(pid)?;
        parse_linux_scope_unit_from_cgroup(&cgroup, prefix)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (pid, prefix);
        None
    }
}

fn linux_codex_scope_unit_for_pid(pid: u32) -> Option<String> {
    linux_scope_unit_for_pid(pid, "nexus-codex-")
}

/// Outcome of running a bounded helper command or async wait with retained reap ownership.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundedCommandOutcome {
    Exited(bool),
    TimedOutReaped,
    TimedOutReapPending,
    SpawnFailed,
}

/// Bound an async wait within `budget`, reserving a post-timeout reap slice and transferring
/// any still-pending reap work to a retained background task so the caller never exceeds `budget`.
#[doc(hidden)]
pub async fn run_bounded_wait_with_retained_reap<W, K, R>(
    budget: Duration,
    wait_fut: W,
    start_kill: K,
    reap_fut: R,
) -> BoundedCommandOutcome
where
    W: std::future::Future<Output = Result<bool, ()>>,
    K: FnOnce(),
    R: std::future::Future<Output = ()> + Send + 'static,
{
    let deadline = tokio::time::Instant::now() + budget;
    let reap_slice = (budget / 5).min(Duration::from_millis(50));
    let wait_deadline = deadline - reap_slice;

    match tokio::time::timeout_at(wait_deadline, wait_fut).await {
        Ok(Ok(success)) => BoundedCommandOutcome::Exited(success),
        Ok(Err(())) => BoundedCommandOutcome::SpawnFailed,
        Err(_) => {
            start_kill();
            let mut reap_fut = Box::pin(reap_fut);
            if tokio::time::timeout_at(deadline, reap_fut.as_mut())
                .await
                .is_ok()
            {
                BoundedCommandOutcome::TimedOutReaped
            } else {
                tokio::spawn(reap_fut);
                BoundedCommandOutcome::TimedOutReapPending
            }
        }
    }
}

#[cfg(target_os = "linux")]
struct BoundedAsyncChildGuard {
    child: Option<Child>,
    pgid: Option<u32>,
}

#[cfg(target_os = "linux")]
impl BoundedAsyncChildGuard {
    fn new(child: Child) -> Self {
        let pgid = child.id();
        Self {
            child: Some(child),
            pgid,
        }
    }

    fn kill_group_now(&mut self) {
        if let Some(pgid) = self.pgid {
            let _ = signal_process_group(pgid, SIGKILL);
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
            let _ = signal_process_group(pgid, SIGKILL);
        }
        let _ = child.start_kill();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                if let Some(pgid) = pgid {
                    let _ = signal_process_group(pgid, SIGKILL);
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

#[cfg(target_os = "linux")]
impl Drop for BoundedAsyncChildGuard {
    fn drop(&mut self) {
        if self.child.is_some() {
            self.handoff_to_retained_reaper();
        }
    }
}

#[cfg(target_os = "linux")]
async fn run_bounded_command_async(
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
        .kill_on_drop(false);
    #[cfg(unix)]
    cmd.process_group(0);

    let Ok(child) = cmd.spawn() else {
        return BoundedCommandOutcome::SpawnFailed;
    };
    // Arm RAII cleanup immediately before the first await so cancellation before the
    // budget still kills the owned process group and transfers reap ownership.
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
fn run_bounded_command_sync(
    program: &str,
    args: &[&str],
    budget: Duration,
) -> BoundedCommandOutcome {
    use std::os::unix::process::CommandExt as _;

    let deadline = std::time::Instant::now() + budget;
    let reap_slice = (budget / 5).min(Duration::from_millis(50));
    let wait_deadline = deadline - reap_slice;

    let mut cmd = std::process::Command::new(program);
    cmd.args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .process_group(0);
    let Ok(mut child) = cmd.spawn() else {
        return BoundedCommandOutcome::SpawnFailed;
    };
    let pgid = child.id();

    let spawn_reaper = |mut child: std::process::Child| {
        let _ = std::thread::Builder::new()
            .name("codex-cmd-reaper".into())
            .spawn(move || {
                let _ = signal_process_group(pgid, SIGKILL);
                let _ = child.kill();
                let _ = child.wait();
            });
    };

    loop {
        match child.try_wait() {
            Ok(Some(status)) => return BoundedCommandOutcome::Exited(status.success()),
            Ok(None) => {}
            Err(_) => {
                let _ = signal_process_group(pgid, SIGKILL);
                let _ = child.kill();
                if child.try_wait().ok().flatten().is_none() {
                    spawn_reaper(child);
                }
                return BoundedCommandOutcome::SpawnFailed;
            }
        }
        let now = std::time::Instant::now();
        if now >= wait_deadline {
            break;
        }
        std::thread::sleep((wait_deadline - now).min(Duration::from_millis(10)));
    }

    let _ = signal_process_group(pgid, SIGKILL);
    let _ = child.kill();
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return BoundedCommandOutcome::TimedOutReaped,
            Ok(None) => {}
            Err(_) => {
                spawn_reaper(child);
                return BoundedCommandOutcome::TimedOutReapPending;
            }
        }
        let now = std::time::Instant::now();
        if now >= deadline {
            spawn_reaper(child);
            return BoundedCommandOutcome::TimedOutReapPending;
        }
        std::thread::sleep((deadline - now).min(Duration::from_millis(5)));
    }
}

/// Probe whether `systemd-run --user --scope` works within `budget`, killing and reaping any hang.
#[doc(hidden)]
pub async fn probe_systemd_user_scope_with_timeout(budget: Duration) -> bool {
    #[cfg(target_os = "linux")]
    {
        if which::which("systemd-run").is_err() || !user_bus_socket_present() {
            return false;
        }
        let nonce = SCOPE_NONCE.fetch_add(1, Ordering::Relaxed);
        let unit = format!("nexus-codex-probe-{}-{nonce}.scope", std::process::id());
        let unit_arg = format!("--unit={unit}");
        let true_bin = if Path::new("/bin/true").exists() {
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
        matches!(
            run_bounded_command_async("systemd-run", &args, budget).await,
            BoundedCommandOutcome::Exited(true)
        )
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = budget;
        false
    }
}

#[cfg(target_os = "linux")]
async fn systemd_user_scope_available() -> bool {
    *SYSTEMD_SCOPE_AVAILABLE
        .get_or_init(|| async {
            probe_systemd_user_scope_with_timeout(Duration::from_secs(2)).await
        })
        .await
}

async fn maybe_linux_scope_unit(opts: &SupervisorOpts) -> Option<String> {
    if systemd_scope_disabled(&opts.env) {
        return None;
    }
    #[cfg(target_os = "linux")]
    {
        if !systemd_user_scope_available().await {
            return None;
        }
        let nonce = SCOPE_NONCE.fetch_add(1, Ordering::Relaxed);
        if is_shared_app_server_dir(&opts.session_dir) {
            return Some(format!(
                "{SHARED_APP_SERVER_SCOPE_PREFIX}{}-{nonce}.scope",
                std::process::id()
            ));
        }
        let raw_sid = env_value(&opts.env, "NEXUS_SESSION_ID")
            .filter(|s| !s.is_empty())
            .or_else(|| opts.session_dir.file_name().and_then(|s| s.to_str()))
            .unwrap_or("session");
        let safe_sid = sanitize_scope_component(raw_sid, 48);
        Some(format!(
            "nexus-codex-{safe_sid}-{}-{nonce}.scope",
            std::process::id()
        ))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = opts;
        None
    }
}

/// Stop a validated `nexus-codex-*.scope` or `nexus-mux-*.scope` unit within `budget`.
#[doc(hidden)]
pub async fn stop_scope_unit_bounded_async(unit: &str, budget: Duration) -> bool {
    #[cfg(target_os = "linux")]
    {
        if !is_valid_scope_unit(unit, "nexus-codex-") && !is_valid_scope_unit(unit, "nexus-mux-") {
            return false;
        }
        matches!(
            run_bounded_command_async("systemctl", &["--user", "stop", unit], budget).await,
            BoundedCommandOutcome::Exited(true)
        )
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (unit, budget);
        false
    }
}

async fn stop_scope_unit_async(unit: Option<&str>) {
    if let Some(unit) = unit {
        let _ = stop_scope_unit_bounded_async(unit, Duration::from_millis(1200)).await;
    }
}

#[cfg(unix)]
fn reap_detached_child_pid(pid: Option<u32>) {
    let Some(pid) = pid.and_then(|p| libc::pid_t::try_from(p).ok()) else {
        return;
    };
    let _ = std::thread::Builder::new()
        .name("codex-detached-reaper".into())
        .spawn(move || {
            let mut status: libc::c_int = 0;
            loop {
                // SAFETY: Reaps the detached child PID once it exits so long-lived callers or
                // in-process tests never observe zombie processes.
                let rc = unsafe { libc::waitpid(pid, &mut status, 0) };
                if rc >= 0 {
                    break;
                }
                if std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted {
                    break;
                }
            }
        });
}

/// Grace period for normal app-server shutdown. The app-server may have spawned shell/MCP/tool
/// descendants; shutdown targets the process group first, then escalates if the tree stays alive.
const APP_SERVER_TERM_GRACE: Duration = Duration::from_secs(5);
/// Short drop-time grace used as the final test/abnormal-path leak guard. Explicit shutdown still
/// gets the full graceful timeout above.
const APP_SERVER_DROP_TERM_GRACE: Duration = Duration::from_millis(500);

#[cfg(windows)]
const WINDOWS_APP_SERVER_LISTEN: &str = "ws://127.0.0.1:0";

#[cfg(windows)]
fn strip_ansi_control_sequences(input: &str) -> String {
    let mut stripped = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' && matches!(chars.peek(), Some(&'[')) {
            chars.next();
            for next in chars.by_ref() {
                if ('@'..='~').contains(&next) {
                    break;
                }
            }
            continue;
        }
        stripped.push(ch);
    }
    stripped
}

#[cfg(windows)]
fn loopback_websocket_endpoint_from_log(log: &str) -> Option<PathBuf> {
    let stripped = strip_ansi_control_sequences(log);
    stripped.split_whitespace().find_map(|token| {
        let token = token
            .trim_matches(|ch: char| matches!(ch, '"' | '\'' | ',' | ';' | '(' | ')' | '[' | ']'));
        let address = token.strip_prefix("ws://")?;
        let socket = address.parse::<std::net::SocketAddr>().ok()?;
        socket
            .ip()
            .is_loopback()
            .then(|| PathBuf::from(format!("ws://{socket}")))
    })
}

#[cfg(windows)]
fn read_stderr_log_bounded(stderr_path: &Path) -> String {
    use std::io::{Read, Seek, SeekFrom};
    const MAX_WINDOW_BYTES: u64 = 128 * 1024;
    let Ok(mut file) = std::fs::File::open(stderr_path) else {
        return String::new();
    };
    let Ok(meta) = file.metadata() else {
        return String::new();
    };
    let len = meta.len();
    let mut bytes = Vec::with_capacity(len.min(MAX_WINDOW_BYTES * 2) as usize);
    if len <= MAX_WINDOW_BYTES * 2 {
        let _ = (&mut file).take(MAX_WINDOW_BYTES * 2).read_to_end(&mut bytes);
    } else {
        let _ = (&mut file).take(MAX_WINDOW_BYTES).read_to_end(&mut bytes);
        bytes.push(b'\n');
        if file.seek(SeekFrom::Start(len - MAX_WINDOW_BYTES)).is_ok() {
            let _ = (&mut file).take(MAX_WINDOW_BYTES).read_to_end(&mut bytes);
        }
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

#[cfg(windows)]
async fn wait_for_windows_websocket_endpoint(
    child: &mut Child,
    stderr_path: &Path,
    deadline: tokio::time::Instant,
) -> Result<PathBuf, CodexRpcError> {
    loop {
        let log = read_stderr_log_bounded(stderr_path);
        if let Some(endpoint) = loopback_websocket_endpoint_from_log(&log) {
            return Ok(endpoint);
        }
        if let Some(status) = child.try_wait().map_err(|error| {
            CodexRpcError::Connect(format!(
                "inspect native Windows Codex app-server process: {error}"
            ))
        })? {
            return Err(CodexRpcError::Connect(format!(
                "native Windows Codex app-server exited before reporting its loopback endpoint ({status}); see {stderr_path:?}"
            )));
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(CodexRpcError::Connect(format!(
                "native Windows Codex app-server did not report its loopback endpoint; see {stderr_path:?}"
            )));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[cfg(unix)]
const SIGTERM: i32 = 15;
#[cfg(unix)]
const SIGKILL: i32 = 9;
#[cfg(unix)]
const ESRCH: i32 = 3;

#[cfg(unix)]
extern "C" {
    fn kill(pid: i32, sig: i32) -> i32;
    fn getpgrp() -> i32;
}

#[cfg(unix)]
fn current_process_group() -> i32 {
    // SAFETY: getpgrp has no preconditions and returns the caller's process group id.
    unsafe { getpgrp() }
}

#[cfg(unix)]
fn signal_process_group(pgid: u32, sig: i32) -> std::io::Result<()> {
    let pgid = i32::try_from(pgid).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("process group id {pgid} does not fit in i32"),
        )
    })?;
    if pgid <= 0 || pgid == current_process_group() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("refusing to signal unsafe process group {pgid}"),
        ));
    }
    // SAFETY: kill(2) with a negative pid signals the process group whose id is abs(pid). The
    // caller rejects pgid 0/current group to avoid self-termination.
    let rc = unsafe { kill(-pgid, sig) };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(unix)]
fn missing_process_group(error: &std::io::Error) -> bool {
    error.kind() == std::io::ErrorKind::NotFound || error.raw_os_error() == Some(ESRCH)
}

// Unix spawn uses process_group(0), so the child's PID is also its group's ID. Only
// the owned, unreaped child authorizes group signals. The persisted ledger is for reporting.
async fn terminate_child_process_group_async(
    child: &mut Child,
    grace: Duration,
    context: &'static str,
) {
    #[cfg(unix)]
    {
        if let Some(pgid) = child.id() {
            match signal_process_group(pgid, SIGTERM) {
                Ok(()) => {}
                Err(e) if missing_process_group(&e) => {}
                Err(e) => {
                    tracing::warn!(
                        target: "nexus_harness_codex::app_server",
                        pgid,
                        context,
                        error = %e,
                        "failed to send SIGTERM to Codex app-server process group"
                    );
                }
            }

            match tokio::time::timeout(grace, child.wait()).await {
                Ok(Ok(_)) => return,
                Ok(Err(e)) => {
                    tracing::warn!(
                        target: "nexus_harness_codex::app_server",
                        pgid,
                        context,
                        error = %e,
                        "failed waiting for Codex app-server after SIGTERM"
                    );
                }
                Err(_) => {}
            }

            match signal_process_group(pgid, SIGKILL) {
                Ok(()) => {}
                Err(e) if missing_process_group(&e) => {}
                Err(e) => {
                    tracing::warn!(
                        target: "nexus_harness_codex::app_server",
                        pgid,
                        context,
                        error = %e,
                        "failed to send SIGKILL to Codex app-server process group"
                    );
                    let _ = child.start_kill();
                }
            }
            let _ = child.wait().await;
            return;
        }
    }

    #[cfg(not(unix))]
    {
        let _ = grace;
        let _ = context;
    }

    let _ = child.kill().await;
    let _ = child.wait().await;
}

fn terminate_child_process_group_sync(child: &mut Child, grace: Duration, context: &'static str) {
    #[cfg(unix)]
    {
        if let Some(pgid) = child.id() {
            match signal_process_group(pgid, SIGTERM) {
                Ok(()) => {}
                Err(e) if missing_process_group(&e) => {}
                Err(e) => {
                    tracing::warn!(
                        target: "nexus_harness_codex::app_server",
                        pgid,
                        context,
                        error = %e,
                        "failed to send SIGTERM to Codex app-server process group"
                    );
                }
            }

            let deadline = std::time::Instant::now() + grace;
            loop {
                match child.try_wait() {
                    Ok(Some(_)) => return,
                    Ok(None) => {}
                    Err(e) => {
                        tracing::warn!(
                            target: "nexus_harness_codex::app_server",
                            pgid,
                            context,
                            error = %e,
                            "failed waiting for Codex app-server after SIGTERM"
                        );
                        break;
                    }
                }
                if std::time::Instant::now() >= deadline {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }

            match signal_process_group(pgid, SIGKILL) {
                Ok(()) => {}
                Err(e) if missing_process_group(&e) => {}
                Err(e) => {
                    tracing::warn!(
                        target: "nexus_harness_codex::app_server",
                        pgid,
                        context,
                        error = %e,
                        "failed to send SIGKILL to Codex app-server process group"
                    );
                    let _ = child.start_kill();
                }
            }

            let deadline = std::time::Instant::now() + Duration::from_millis(500);
            loop {
                match child.try_wait() {
                    Ok(Some(_)) => return,
                    Ok(None) => {}
                    Err(_) => return,
                }
                if std::time::Instant::now() >= deadline {
                    return;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }

    #[cfg(not(unix))]
    {
        let _ = grace;
        let _ = context;
    }

    let _ = child.start_kill();
}

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// Options for spawning a Codex app-server session.
#[derive(Debug, Clone, Default)]
pub struct SupervisorOpts {
    /// Path to the `codex` executable (or a hermetic fake for tests).
    pub codex_exe: String,
    /// Per-session runtime directory. The supervisor creates `codex.sock` here on Unix and writes
    /// `app-server.pid` for spawned processes on every platform. Provider auth/config never lives
    /// here.
    pub session_dir: PathBuf,
    /// Existing Codex home to use for resume launches. When set, the supervisor starts the
    /// app-server with this `CODEX_HOME` and leaves the home completely untouched.
    pub codex_home: Option<PathBuf>,
    /// Optional model override passed as `-c model="<model>"`.
    pub model: Option<String>,
    /// Optional MCP bus server passed as `-c mcp_servers.nexus-bus.*=...` overrides.
    pub bus_mcp: Option<BusMcp>,
    /// Optional scoped MCP Hub launch config replacing stdio `nexus-bus` with the HTTP hub entry
    /// using `bearer_token_env_var="NEXUS_MCP_TOKEN"` and launch-local duplicate suppression.
    pub mcp_hub: Option<nexus_common::McpHubLaunchConfig>,
    /// Working directory for the app-server subprocess. This is the operator's launch cwd, so
    /// Codex-created threads and tool calls see the same project as the attached TUI.
    pub cwd: Option<PathBuf>,
    /// Extra environment variables for the app-server subprocess (inherited by codex's shell
    /// tool calls). Used to set `NEXUS_NAME`/`NEXUS_PROJECT`/`NEXUS_CLIENT_KEY` so any `nexus`
    /// CLI the agent runs is attributed to the AGENT, not the operator who started the daemon.
    /// When `NEXUS_NAME` and `NEXUS_SESSION_ID` are both present, the supervisor also turns them
    /// into Codex `developer_instructions` so the model starts with its assigned Nexus identity.
    pub env: Vec<(String, String)>,
}

/// MCP server entry written into `config.toml` as `[mcp_servers.nexus-bus]`.
#[derive(Debug, Clone)]
pub struct BusMcp {
    pub command: String,
    pub args: Vec<String>,
}

#[cfg(unix)]
fn signal_pid_direct(pid: u32, sig: i32) -> std::io::Result<()> {
    let pid = i32::try_from(pid).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("process id {pid} does not fit in i32"),
        )
    })?;
    if pid <= 0 || pid as u32 == std::process::id() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("refusing to signal unsafe process id {pid}"),
        ));
    }
    // SAFETY: Caller rejects pid <= 0 and self-pid.
    let rc = unsafe { kill(pid, sig) };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(unix)]
fn process_group_exists(pgid: u32) -> bool {
    let Ok(pgid) = libc::pid_t::try_from(pgid) else {
        return false;
    };
    if pgid <= 0 || pgid == current_process_group() {
        return false;
    }
    // SAFETY: kill(-pgid, 0) probes whether any process remains in process group `pgid`.
    let rc = unsafe { kill(-pgid, 0) };
    if rc == 0 {
        return true;
    }
    !missing_process_group(&std::io::Error::last_os_error())
}

fn identity_matches_witness(ident: ProcessIdentity, witness: AdoptedProcessWitness) -> bool {
    ident.ids.os_pgid == witness.ids.os_pgid
        && (witness.start_time_ticks.is_none()
            || ident.start_time_ticks == witness.start_time_ticks)
}

fn witness_matches_pid(witness: AdoptedProcessWitness) -> bool {
    process_identity_for_pid(witness.ids.os_pid)
        .is_some_and(|ident| identity_matches_witness(ident, witness))
}

fn adopted_witness_is_live(witness: AdoptedProcessWitness) -> Option<bool> {
    match probe_process_identity(witness.ids.os_pid) {
        ProcessIdentityProbe::Found(ident) => {
            Some(ident.is_live && identity_matches_witness(ident, witness))
        }
        ProcessIdentityProbe::NotFound => Some(false),
        ProcessIdentityProbe::Unavailable(_) => None,
    }
}

#[cfg(unix)]
async fn terminate_adopted_process_group_async(
    expected: AdoptedProcessWitness,
    grace: Duration,
    context: &'static str,
) -> bool {
    let ids = expected.ids;
    if ids.os_pid == 0 || ids.os_pgid == 0 || ids.os_pid == std::process::id() {
        return false;
    }
    if !witness_matches_pid(expected) {
        return false;
    }
    let group_mode = ids.os_pgid as i32 != current_process_group();
    let send_signal = |sig: i32| {
        if group_mode {
            signal_process_group(ids.os_pgid, sig)
        } else {
            signal_pid_direct(ids.os_pid, sig)
        }
    };
    let still_present = || {
        if group_mode {
            witness_matches_pid(expected) || process_group_exists(ids.os_pgid)
        } else {
            adopted_witness_is_live(expected) != Some(false)
        }
    };
    match send_signal(SIGTERM) {
        Ok(()) => {}
        Err(e) if missing_process_group(&e) => return true,
        Err(e) => {
            tracing::warn!(
                target: "nexus_harness_codex::app_server",
                pid = ids.os_pid,
                pgid = ids.os_pgid,
                context,
                error = %e,
                "failed to send SIGTERM to adopted Codex app-server process group"
            );
        }
    }

    let deadline = tokio::time::Instant::now() + grace;
    loop {
        if !still_present() {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    if !still_present() {
        return true;
    }
    match send_signal(SIGKILL) {
        Ok(()) => {}
        Err(e) if missing_process_group(&e) => return true,
        Err(e) => {
            tracing::warn!(
                target: "nexus_harness_codex::app_server",
                pid = ids.os_pid,
                pgid = ids.os_pgid,
                context,
                error = %e,
                "failed to send SIGKILL to adopted Codex app-server process group"
            );
        }
    }
    let kill_deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    while tokio::time::Instant::now() < kill_deadline {
        if !still_present() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    true
}

#[cfg(target_os = "linux")]
fn launch_link(pid: u32) -> Option<(ProcessIdentity, u32)> {
    use nexus_common::process_ids::parse_linux_proc_stat_identity;
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let identity = parse_linux_proc_stat_identity(&stat, pid)?;
    let parent = stat.rsplit_once(") ")?.1.split_whitespace().nth(1)?.parse().ok()?;
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let uids = status.lines().find_map(|line| line.strip_prefix("Uid:"))?;
    // SAFETY: geteuid has no preconditions.
    let uid = unsafe { libc::geteuid() };
    let mut fields = uids.split_whitespace();
    for _ in 0..4 {
        if fields.next()?.parse::<u32>().ok()? != uid {
            return None;
        }
    }
    (identity.is_live && identity.start_time_ticks? > 0).then_some((identity, parent))
}

/// A launcher may spawn the listening process instead of exec'ing it. Prove the
/// chain while the launcher is still present, then pin the listener itself.
#[cfg(target_os = "linux")]
fn launched_listener(root: ProcessIdentity, mut pid: u32) -> Option<ProcessIdentity> {
    let mut chain = Vec::new();
    let mut latest = u64::MAX;
    for _ in 0..32 {
        let (identity, parent) = launch_link(pid)?;
        let start = identity.start_time_ticks?;
        if start > latest || identity.ids.os_pgid != root.ids.os_pgid {
            return None;
        }
        chain.push((identity, parent));
        if pid == root.ids.os_pid {
            if identity != root {
                return None;
            }
            // Recheck every generation and edge after reaching the pinned root.
            for &(node, ppid) in chain.iter().rev() {
                if launch_link(node.ids.os_pid)? != (node, ppid) {
                    return None;
                }
            }
            return Some(chain[0].0);
        }
        latest = start;
        pid = parent;
    }
    None
}

/// A live Codex app-server subprocess supervised by this crate.
///
/// The server process is running and its local endpoint is ready for connections.
/// Call [`CodexAppServer::shutdown`] to SIGTERM the process cleanly.
pub struct CodexAppServer {
    /// Local endpoint descriptor. This is a Unix socket path on Unix and a loopback `ws://`
    /// descriptor on Windows. It remains path-shaped for storage compatibility.
    pub(crate) sock: PathBuf,
    /// The `CODEX_HOME` directory passed to the subprocess (kept for
    /// observability and future cleanup hooks).
    #[allow(dead_code)]
    pub(crate) codex_home: PathBuf,
    /// The live child process when this supervisor spawned it. `None` means an already-running
    /// app-server socket was adopted; in that case shutdown only drops Nexus-side bindings.
    pub(crate) child: Option<Child>,
    /// Exact OS process tuple for the spawned or verified-adopted app-server root process.
    pub(crate) process_ledger: Option<RuntimeProcessIds>,
    /// Start-time generation ticks for `process_ledger` when available.
    pub(crate) process_start_time: Option<u64>,
    /// Best-effort process-id sidecar written for spawned app-servers.
    pub(crate) pid_file: Option<PathBuf>,
    /// Captured `(dev, ino)` identity of `pid_file` owned by this handle.
    pub(crate) pid_file_identity: Option<(u64, u64)>,
    /// Captured `(dev, ino)` identity of `sock` owned by this handle.
    pub(crate) socket_identity: Option<(u64, u64)>,
    /// Set when [`CodexAppServer::detach`] hands off a scoped live app-server across daemon restart.
    pub(crate) detached: bool,
    /// Transient systemd user scope unit wrapping the app-server on Linux, when kernel-attested.
    pub(crate) scope_unit: Option<String>,
    /// Verified OS process witness populated solely when adopting an existing live app-server.
    pub(crate) adopted_witness: Option<AdoptedProcessWitness>,
}

impl CodexAppServer {
    /// Spawn or adopt a Codex app-server session and wait until it is ready to accept
    /// JSON-RPC requests (≤30 s).
    ///
    /// Steps:
    /// 1. Resolve `CODEX_HOME`: either explicit `opts.codex_home`, a non-Nexus machine
    ///    `CODEX_HOME`, or `HOME/.codex`.
    /// 2. Reuse an existing live `<session_dir>/codex.sock` when present on Unix.
    /// 3. Pass Nexus runtime state (features, model, identity instructions, project trust,
    ///    `mcp_servers.nexus-bus`) as `-c` overrides for every spawn.
    /// 4. Spawn the native platform Codex app-server on a Unix socket (Unix) or loopback
    ///    WebSocket (Windows), with the resolved machine-owned `CODEX_HOME`.
    /// 5. Write `<session_dir>/app-server.pid` with `{pid,pgid,start_time_ticks?}` before readiness
    ///    polling, then refresh it atomically with kernel-attested `scope_unit` and socket inode.
    /// 6. Poll `JsonRpc::connect` + `initialize` until it round-trips or
    ///    the 30 s deadline expires.
    pub async fn start(opts: SupervisorOpts) -> Result<CodexAppServer, CodexRpcError> {
        Self::start_with_memory_limits(opts, &nexus_common::ScopeMemoryLimits::default()).await
    }

    /// Spawn or adopt a `codex app-server` with optional transient `systemd --user --scope`
    /// `MemoryHigh` / `MemoryMax` resource limits.
    pub async fn start_with_memory_limits(
        opts: SupervisorOpts,
        limits: &nexus_common::ScopeMemoryLimits,
    ) -> Result<CodexAppServer, CodexRpcError> {
        Self::start_with_memory_limits_and_launch_config(opts, limits, None).await
    }

    pub async fn start_with_memory_limits_and_launch_config(
        opts: SupervisorOpts,
        limits: &nexus_common::ScopeMemoryLimits,
        launch_config: Option<&nexus_contracts::LaunchConfig>,
    ) -> Result<CodexAppServer, CodexRpcError> {
        Self::start_with_memory_limits_launch_config_and_proxy(opts, limits, launch_config, None)
            .await
    }

    pub async fn start_with_memory_limits_launch_config_and_proxy(
        opts: SupervisorOpts,
        limits: &nexus_common::ScopeMemoryLimits,
        launch_config: Option<&nexus_contracts::LaunchConfig>,
        proxy_base_url: Option<&str>,
    ) -> Result<CodexAppServer, CodexRpcError> {
        validate_scope_memory_limits(limits)?;
        let shared_mode = is_shared_app_server_dir(&opts.session_dir);
        if shared_mode && opts.mcp_hub.is_some() {
            return Err(CodexRpcError::Connect(
                "a scoped MCP Hub token requires a dedicated Codex app-server".into(),
            ));
        }
        if shared_mode && launch_config.is_some_and(|c| !c.is_empty()) {
            return Err(CodexRpcError::Connect(
                "a per-agent launchConfig requires a dedicated Codex app-server".into(),
            ));
        }
        if shared_mode && proxy_base_url.is_some() {
            return Err(CodexRpcError::Connect(
                "per-agent proxy routing requires a dedicated Codex app-server".into(),
            ));
        }
        let mut caller_launch_overrides = if let Some(cfg) = launch_config {
            let suppressed = opts
                .mcp_hub
                .as_ref()
                .map(|h| h.suppressed_servers.as_slice())
                .unwrap_or(&[]);
            crate::headed::codex_caller_launch_config_overrides(suppressed, cfg)
                .map_err(CodexRpcError::Connect)?
        } else {
            Vec::new()
        };
        if let Some(base_url) = proxy_base_url {
            let proxy_overrides = crate::headed::codex_proxy_config_overrides(base_url)
                .map_err(CodexRpcError::Connect)?;
            caller_launch_overrides.extend(proxy_overrides);
        }
        // 1. Prepare the machine-owned CODEX_HOME directory. An inherited Nexus session home is
        // legacy runtime state, not machine authority, so the resolver falls back to HOME/.codex.
        let codex_home = match opts.codex_home.clone() {
            Some(home) => home,
            None => resolve_machine_codex_home_from_env(&opts.session_dir)
                .map_err(CodexRpcError::Connect)?,
        };
        std::fs::create_dir_all(&codex_home).map_err(|e| {
            CodexRpcError::Connect(format!("create CODEX_HOME {codex_home:?}: {e}"))
        })?;
        // Prune Nexus's legacy global relative `./.nexus/bootstrap-register.sh` SessionStart hook
        // if present in `<codex_home>/hooks.json` so Codex launches/resumes never fail with 127.
        let _ = crate::skill::prune_legacy_global_nexus_session_start_hook(&codex_home);

        #[cfg(unix)]
        let explicit_codex_home = opts.codex_home.is_some();
        #[cfg(unix)]
        let sock = Self::socket_path_for_session_dir(&opts.session_dir);
        #[cfg(unix)]
        if let Some(existing) =
            Self::try_adopt_existing(&sock, codex_home.clone(), explicit_codex_home).await?
        {
            return Ok(existing);
        }

        // 2. Spawn the subprocess.
        #[cfg(unix)]
        let listen_url = {
            // Remove any stale socket from a previous run.
            let _ = std::fs::remove_file(&sock);
            format!("unix://{}", sock.display())
        };
        #[cfg(windows)]
        let listen_url = WINDOWS_APP_SERVER_LISTEN.to_string();

        let codex_exe = crate::executable::resolve_codex_executable_in_context(
            &opts.codex_exe,
            opts.cwd.as_deref(),
            &opts.env,
        )
        .map_err(|error| {
            CodexRpcError::Connect(format!("resolve native Codex executable: {error}"))
        })?;
        let codex_args =
            build_codex_app_server_args(&opts, &listen_url, &caller_launch_overrides);

        let stderr_path = opts.session_dir.join("app-server.stderr.log");
        let stderr_file = std::fs::File::create(&stderr_path).map_err(|error| {
            CodexRpcError::Connect(format!(
                "create Codex app-server stderr log {stderr_path:?}: {error}"
            ))
        })?;
        let requested_scope_unit = maybe_linux_scope_unit(&opts).await;
        #[cfg(target_os = "linux")]
        let mut command = if let Some(unit) = requested_scope_unit.as_deref() {
            let (program, args) =
                build_scoped_command_args_with_limits(unit, &codex_exe, &codex_args, limits)?;
            let mut cmd = tokio::process::Command::new(program);
            cmd.args(args);
            cmd
        } else {
            let mut cmd = tokio::process::Command::new(&codex_exe);
            cmd.args(&codex_args);
            cmd
        };
        #[cfg(not(target_os = "linux"))]
        let mut command = {
            let _ = &requested_scope_unit;
            let mut cmd = tokio::process::Command::new(&codex_exe);
            cmd.args(&codex_args);
            cmd
        };

        command
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            // Capture the app-server's own stderr (codex MCP boot, errors) to a file under the
            // session dir so launch problems are diagnosable instead of vanishing into /dev/null.
            .stderr(std::process::Stdio::from(stderr_file));
        // Start a new session so SIGTERM reaches the whole process group and the app-server is
        // detached from any controlling terminal (mirrors omnigent's `start_new_session=True`).
        #[cfg(unix)]
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 {
                    libc::setpgid(0, 0);
                }
                nexus_common::isolate_child_session_keyring_for_pre_exec()?;
                Ok(())
            });
        }
        scrub_inherited_identity_env(&mut command);
        // When an explicit per-account or proxy-isolated CODEX_HOME or proxy route is active,
        // scrub inherited OpenAI auth/base-url vars first so ambient daemon env never leaks
        // into or overrides the resolved account/placeholder credentials in `spawn_env`.
        if !shared_mode && (opts.codex_home.is_some() || proxy_base_url.is_some()) {
            command.env_remove("OPENAI_API_KEY");
            command.env_remove("OPENAI_BASE_URL");
        }
        let spawn_env = if shared_mode {
            filtered_shared_server_env(&opts.env)
        } else {
            opts.env.clone()
        };
        command
            .env("CODEX_HOME", &codex_home)
            .envs(spawn_env.iter().map(|(k, v)| (k.as_str(), v.as_str())));
        if let Some(hub) = opts.mcp_hub.as_ref() {
            command.env(nexus_common::NEXUS_MCP_TOKEN_ENV, &hub.token);
        }
        if shared_mode {
            command.current_dir(&opts.session_dir);
        } else if let Some(cwd) = &opts.cwd {
            command.current_dir(cwd);
        }
        let child = command
            .spawn()
            .map_err(|e| CodexRpcError::Connect(format!("spawn {:?}: {e}", opts.codex_exe)))?;
        // Own the physical child before the first post-spawn await. Drop kills non-detached
        // handles on early errors or cancellation without using kill_on_drop(true), which cannot
        // be disarmed before daemon shutdown detach.
        let process_identity = child.id().and_then(process_identity_for_pid);
        let process_ledger = process_identity.map(|ident| ident.ids);
        let process_start_time = process_identity.and_then(|ident| ident.start_time_ticks);
        let mut server = CodexAppServer {
            #[cfg(unix)]
            sock: sock.clone(),
            #[cfg(windows)]
            sock: PathBuf::new(),
            codex_home,
            child: Some(child),
            process_ledger,
            process_start_time,
            pid_file: None,
            pid_file_identity: None,
            socket_identity: None,
            detached: false,
            scope_unit: None,
            adopted_witness: None,
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        #[cfg(unix)]
        let endpoint = sock;
        #[cfg(windows)]
        let endpoint = wait_for_windows_websocket_endpoint(
            server.child.as_mut().unwrap(),
            &stderr_path,
            deadline,
        )
        .await?;
        server.sock = endpoint.clone();
        if let Some(ids) = process_ledger {
            let pid_file = opts.session_dir.join("app-server.pid");
            let record = AppServerPidFile {
                pid: ids.os_pid,
                pgid: ids.os_pgid,
                start_time_ticks: process_start_time,
                socket_dev: None,
                socket_ino: None,
                scope_unit: None,
                codex_home: Some(
                    canonicalize_codex_home_path(&server.codex_home)
                        .to_string_lossy()
                        .into_owned(),
                ),
            };
            server.pid_file_identity = write_pid_file_atomic(&pid_file, &record)?;
            server.pid_file = Some(pid_file);
        }

        // 4. Poll until ready (≤30 s), failing fast if the spawned child exits unexpectedly.
        let poll_interval = Duration::from_millis(100);

        #[cfg(target_os = "linux")]
        let mut ready_socket;
        let rpc = loop {
            if server.owned_child_alive() == Some(false) {
                return Err(CodexRpcError::Connect(format!(
                    "Codex app-server exited before becoming ready; see {stderr_path:?}"
                )));
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(CodexRpcError::Timeout);
            }

            #[cfg(target_os = "linux")]
            {
                ready_socket = file_inode_identity(&endpoint);
                if ready_socket.is_none() {
                    tokio::time::sleep(poll_interval).await;
                    continue;
                }
            }
            // Try to connect and send initialize.
            match JsonRpc::connect(&endpoint).await {
                Ok(rpc) => {
                    // Attempt the initialize handshake.
                    match rpc
                        .request(method::INITIALIZE, initialize_params("nexus-harness"))
                        .await
                    {
                        Ok(_) => break rpc,
                        Err(CodexRpcError::Connect(_)) | Err(CodexRpcError::Closed) => {
                            // Server not yet ready — keep polling unless the child already exited.
                        }
                        Err(e) => return Err(e),
                    }
                }
                Err(CodexRpcError::Connect(_)) => {
                    // Endpoint not yet ready.
                }
                Err(e) => return Err(e),
            }

            if server.owned_child_alive() == Some(false) {
                return Err(CodexRpcError::Connect(format!(
                    "Codex app-server exited before becoming ready; see {stderr_path:?}"
                )));
            }

            tokio::time::sleep(poll_interval).await;
        };

        #[cfg(target_os = "linux")]
        if !shared_mode {
            let listener = process_identity
                .and_then(|root| launched_listener(root, rpc.peer_pid()?))
                .ok_or_else(|| CodexRpcError::Connect(
                    "Codex socket peer does not belong to the launched process tree".into(),
                ))?;
            if file_inode_identity(&endpoint) != ready_socket {
                return Err(CodexRpcError::Connect("Codex socket changed during launch".into()));
            }
            server.socket_identity = ready_socket;
            server.process_ledger = Some(listener.ids);
            server.process_start_time = listener.start_time_ticks;
        }

        // Drop the RPC handle (the readiness probe is done; callers construct
        // their own handle via `CodexAppServer::socket()`).
        drop(rpc);

        if server.socket_identity.is_none() {
            server.socket_identity = file_inode_identity(&server.sock);
        }
        #[cfg(target_os = "linux")]
        if let (Some(req_unit), Some(pid)) = (
            requested_scope_unit,
            server.process_ledger.map(|ids| ids.os_pid),
        ) {
            if linux_codex_scope_unit_for_pid(pid).as_deref() == Some(req_unit.as_str()) {
                server.scope_unit = Some(req_unit);
            }
        }
        if let (Some(pid_file), Some(ids)) = (server.pid_file.as_ref(), server.process_ledger) {
            let record = AppServerPidFile {
                pid: ids.os_pid,
                pgid: ids.os_pgid,
                start_time_ticks: server.process_start_time,
                socket_dev: server.socket_identity.map(|(dev, _)| dev),
                socket_ino: server.socket_identity.map(|(_, ino)| ino),
                scope_unit: server.scope_unit.clone(),
                codex_home: Some(
                    canonicalize_codex_home_path(&server.codex_home)
                        .to_string_lossy()
                        .into_owned(),
                ),
            };
            server.pid_file_identity = write_pid_file_atomic(pid_file, &record)?;
        }

        Ok(server)
    }

    /// Adopt an already-running app-server bound to `opts.session_dir/codex.sock` without ever
    /// spawning a replacement `codex app-server` subprocess.
    ///
    /// Returns `Ok(None)` when no live upstream app-server is reachable at the deterministic
    /// session socket path.
    pub async fn adopt_existing_only(
        opts: &SupervisorOpts,
    ) -> Result<Option<CodexAppServer>, CodexRpcError> {
        let codex_home = match opts.codex_home.clone() {
            Some(home) => home,
            None => resolve_machine_codex_home_from_env(&opts.session_dir)
                .map_err(CodexRpcError::Connect)?,
        };
        if codex_home.is_dir() {
            let _ = crate::skill::prune_legacy_global_nexus_session_start_hook(&codex_home);
        }

        #[cfg(unix)]
        {
            let sock = Self::socket_path_for_session_dir(&opts.session_dir);
            Self::try_adopt_existing(&sock, codex_home, opts.codex_home.is_some()).await
        }
        #[cfg(not(unix))]
        {
            let _ = codex_home;
            Ok(None)
        }
    }

    /// Adopt an already-running app-server bound to `sock`.
    ///
    /// This is used when a daemon loses its in-memory bridge but the Codex app-server process is
    /// still alive. We verify the socket by performing the same initialize round-trip as startup.
    /// The returned handle has no child process, so [`shutdown`](Self::shutdown) will not terminate
    /// the app-server it did not spawn or unlink its socket.
    #[cfg(unix)]
    async fn try_adopt_existing(
        sock: &Path,
        codex_home: PathBuf,
        explicit_codex_home: bool,
    ) -> Result<Option<CodexAppServer>, CodexRpcError> {
        if std::fs::symlink_metadata(sock).is_err() {
            return Ok(None);
        }

        let attempt = async {
            let socket_identity_before = file_inode_identity(sock);
            let (rpc, peer_pid) = match JsonRpc::connect_unix_with_peer_pid(sock).await {
                Ok(pair) => pair,
                Err(CodexRpcError::Connect(_)) | Err(CodexRpcError::Closed) => return Ok(None),
                Err(e) => return Err(e),
            };
            match rpc
                .request(method::INITIALIZE, initialize_params("nexus-harness"))
                .await
            {
                Ok(_) => {
                    drop(rpc);
                    let socket_identity = socket_identity_before
                        .filter(|before| file_inode_identity(sock).as_ref() == Some(before));
                    let pid_file_path = sock.parent().map(|dir| dir.join("app-server.pid"));
                    let pid_verified = pid_file_path
                        .as_deref()
                        .and_then(|p| read_pid_file_verified(p).ok());
                    if is_shared_app_server_socket(sock) {
                        if let Some(recorded_home) = pid_verified
                            .as_ref()
                            .and_then(|(rec, _, _)| rec.codex_home.as_deref())
                        {
                            if !codex_homes_match(Path::new(recorded_home), &codex_home) {
                                return Err(CodexRpcError::Connect(format!(
                                    "refusing to adopt shared codex app-server across distinct CODEX_HOME auth boundaries: requested {}, shared server owns {}",
                                    codex_home.display(),
                                    recorded_home
                                )));
                            }
                        } else if explicit_codex_home {
                            let server_dir = sock.parent().unwrap_or_else(|| Path::new("."));
                            match resolve_machine_codex_home_from_env(server_dir) {
                                Ok(machine_home) if codex_homes_match(&machine_home, &codex_home) => {}
                                _ => {
                                    return Err(CodexRpcError::Connect(format!(
                                        "refusing to adopt unattested shared codex app-server for explicit CODEX_HOME {}",
                                        codex_home.display()
                                    )));
                                }
                            }
                        }
                    }
                    let (adopted_witness, scope_unit, pid_file, pid_file_identity) = match peer_pid
                    {
                        Some(pid) => match process_identity_for_pid(pid).filter(|i| i.is_live) {
                            Some(ident) => {
                                let witness = AdoptedProcessWitness {
                                    ids: ident.ids,
                                    start_time_ticks: ident.start_time_ticks,
                                };
                                // Kernel-attest scope strictly from /proc/<pid>/cgroup, never from
                                // an untrusted sidecar string.
                                let scope_unit = linux_codex_scope_unit_for_pid(ident.ids.os_pid);
                                let matched_pid = pid_verified.and_then(|(rec, dev, ino)| {
                                    let matches_proc = rec.pid == ident.ids.os_pid
                                        && rec.pgid == ident.ids.os_pgid
                                        && rec
                                            .start_time_ticks
                                            .is_none_or(|s| Some(s) == ident.start_time_ticks);
                                    if matches_proc {
                                        pid_file_path.clone().map(|p| (p, (dev, ino)))
                                    } else {
                                        None
                                    }
                                });
                                let (pid_file, pid_file_identity) = match matched_pid {
                                    Some((p, id)) => (Some(p), Some(id)),
                                    None => (None, None),
                                };
                                (Some(witness), scope_unit, pid_file, pid_file_identity)
                            }
                            None => (None, None, None, None),
                        },
                        None => match pid_verified {
                            Some((rec, dev, ino)) => match process_identity_for_pid(rec.pid)
                                .filter(|ident| {
                                    ident.is_live
                                        && ident.ids.os_pgid == rec.pgid
                                        && rec
                                            .start_time_ticks
                                            .is_none_or(|s| Some(s) == ident.start_time_ticks)
                                }) {
                                Some(ident) => {
                                    let witness = AdoptedProcessWitness {
                                        ids: ident.ids,
                                        start_time_ticks: ident.start_time_ticks,
                                    };
                                    let scope_unit =
                                        linux_codex_scope_unit_for_pid(ident.ids.os_pid);
                                    (
                                        Some(witness),
                                        scope_unit,
                                        pid_file_path,
                                        Some((dev, ino)),
                                    )
                                }
                                None => (None, None, None, None),
                            },
                            None => (None, None, None, None),
                        },
                    };
                    Ok(Some(CodexAppServer {
                        sock: sock.to_path_buf(),
                        codex_home,
                        child: None,
                        process_ledger: adopted_witness.map(|w| w.ids),
                        process_start_time: adopted_witness.and_then(|w| w.start_time_ticks),
                        pid_file,
                        pid_file_identity,
                        socket_identity,
                        detached: false,
                        scope_unit,
                        adopted_witness,
                    }))
                }
                Err(CodexRpcError::Connect(_)) | Err(CodexRpcError::Closed) => Ok(None),
                Err(e) => Err(e),
            }
        };
        match tokio::time::timeout(Duration::from_secs(2), attempt).await {
            Ok(res) => res,
            Err(_) => Err(CodexRpcError::Timeout),
        }
    }

    /// Canonical Unix socket path for a Codex app-server under `session_dir`.
    pub fn socket_path_for_session_dir(session_dir: &Path) -> PathBuf {
        session_dir.join("codex.sock")
    }

    /// Canonical runtime directory for the single daemon-managed shared `codex app-server`
    /// under `state_dir` (`<state_dir>/codex-app-server`).
    pub fn shared_dir_for_state_dir(state_dir: &Path) -> PathBuf {
        state_dir.join(SHARED_APP_SERVER_DIR_NAME)
    }

    /// Canonical Unix socket path for the single daemon-managed shared `codex app-server`
    /// under `state_dir` (`<state_dir>/codex-app-server/codex.sock`).
    pub fn shared_socket_path_for_state_dir(state_dir: &Path) -> PathBuf {
        Self::shared_dir_for_state_dir(state_dir).join("codex.sock")
    }

    /// The `CODEX_HOME` directory this app-server owns.
    pub fn codex_home(&self) -> &Path {
        &self.codex_home
    }

    /// Positive fail-closed check of whether a captured death witness is still dead right now.
    ///
    /// Returns `true` ONLY on positive disappearance (`NotFound`) or positive start-time
    /// generation replacement (`actual_start != expected_start`). Probe uncertainty, live
    /// same-generation processes, and legacy witnesses whose PID is still present all fail closed.
    pub fn is_death_witness_still_dead(witness: &AppServerDeathWitness) -> bool {
        match probe_process_identity(witness.pid) {
            ProcessIdentityProbe::NotFound => true,
            ProcessIdentityProbe::Found(ident) => matches!(
                (witness.start_time_ticks, ident.start_time_ticks),
                (Some(expected), Some(actual)) if actual != expected
            ),
            ProcessIdentityProbe::Unavailable(_) => false,
        }
    }

    /// A surviving dedicated server may keep its session only when its launch
    /// record, current socket and kernel peer identify the same process generation.
    #[cfg(target_os = "linux")]
    pub async fn surviving_generation(
        socket: &Path,
        expected_pid: Option<u32>,
    ) -> Result<Option<(u32, u64)>, String> {
        let before = file_inode_identity(socket);
        let (state, peer) = Self::probe_socket_state_with_peer_pid(socket).await;
        match state {
            SocketProbeState::AbsentOrRefused => {
                if Self::is_recorded_process_alive(socket) {
                    return Err("recorded Codex server is still live without a usable socket".into());
                }
                return Ok(None);
            }
            SocketProbeState::Uncertain(reason) => return Err(reason),
            SocketProbeState::Live => {}
        }
        let dir = socket.parent().ok_or("missing Codex server directory")?;
        let (record, _, _) = read_pid_file_verified(&dir.join("app-server.pid"))?;
        let start = record.start_time_ticks.filter(|t| *t != 0)
            .ok_or("missing Codex server launch generation")?;
        let (process, _) = launch_link(record.pid)
            .ok_or("Codex server process disappeared or changed user")?;
        if !process.is_live || process.start_time_ticks != Some(start)
            || process.ids.os_pgid != record.pgid || peer != Some(record.pid)
            || expected_pid != Some(record.pid)
            || before != record.socket_dev.zip(record.socket_ino)
            || record.socket_dev.zip(record.socket_ino)
                != Some(file_inode_identity(socket).ok_or("missing Codex socket identity")?)
        {
            return Err("Codex server does not match its recorded launch".into());
        }
        Ok(Some((record.pid, start)))
    }

    /// Three-state status of the process recorded in `<session_dir>/app-server.pid`.
    ///
    /// Missing, unreadable, symlinked, malformed, or zombie/mid-exit records yield
    /// [`RecordedProcessStatus::Unknown`] rather than false death proof.
    pub fn recorded_process_status(socket_path: &Path) -> RecordedProcessStatus {
        let Some(session_dir) = socket_path.parent() else {
            return RecordedProcessStatus::Unknown(
                "codex socket path has no parent session directory".to_string(),
            );
        };
        let pid_path = session_dir.join("app-server.pid");
        let (record, pid_file_dev, pid_file_ino) = match read_pid_file_verified(&pid_path) {
            Ok(parsed) => parsed,
            Err(reason) => return RecordedProcessStatus::Unknown(reason),
        };
        let probe = probe_process_identity(record.pid);
        classify_recorded_process_status(&record, pid_file_dev, pid_file_ino, probe)
    }

    /// Verify whether the process recorded in `<session_dir>/app-server.pid` (where
    /// `session_dir = socket_path.parent()`) is still live with the same identity.
    pub fn is_recorded_process_alive(socket_path: &Path) -> bool {
        matches!(
            Self::recorded_process_status(socket_path),
            RecordedProcessStatus::Alive(_)
        )
    }

    /// Three-state read-only probe of an existing Codex app-server socket, also returning the
    /// kernel-attested peer PID (`SO_PEERCRED`) when the socket is live on Unix.
    ///
    /// Distinguishes live handshake success, absent/connection-refused sockets, and stalled or
    /// errored probes ([`SocketProbeState::Uncertain`]). Never spawns a new `codex app-server`.
    pub async fn probe_socket_state_with_peer_pid(sock: &Path) -> (SocketProbeState, Option<u32>) {
        #[cfg(not(unix))]
        {
            let _ = sock;
            (SocketProbeState::AbsentOrRefused, None)
        }
        #[cfg(unix)]
        {
            match std::fs::symlink_metadata(sock) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    return (SocketProbeState::AbsentOrRefused, None);
                }
                Err(e) => {
                    return (
                        SocketProbeState::Uncertain(format!(
                            "stat upstream socket {}: {e}",
                            sock.display()
                        )),
                        None,
                    );
                }
            }
            let stream = match tokio::time::timeout(
                Duration::from_secs(1),
                tokio::net::UnixStream::connect(sock),
            )
            .await
            {
                Ok(Ok(stream)) => stream,
                Ok(Err(e))
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound
                    ) =>
                {
                    return (SocketProbeState::AbsentOrRefused, None);
                }
                Ok(Err(e)) => {
                    return (
                        SocketProbeState::Uncertain(format!(
                            "connect upstream socket {}: {e}",
                            sock.display()
                        )),
                        None,
                    );
                }
                Err(_) => {
                    return (
                        SocketProbeState::Uncertain(format!(
                            "connect upstream socket {} timed out",
                            sock.display()
                        )),
                        None,
                    );
                }
            };
            let peer_pid = stream
                .peer_cred()
                .ok()
                .and_then(|cred| cred.pid())
                .and_then(|pid| u32::try_from(pid).ok())
                .filter(|&pid| pid > 0);
            let probe = async {
                let rpc = JsonRpc::connect_unix_stream(stream).await?;
                let _ = rpc
                    .request(method::INITIALIZE, initialize_params("nexus-harness"))
                    .await?;
                drop(rpc);
                Ok::<(), CodexRpcError>(())
            };
            match tokio::time::timeout(Duration::from_secs(3), probe).await {
                Ok(Ok(())) => (SocketProbeState::Live, peer_pid),
                Ok(Err(e)) => (
                    SocketProbeState::Uncertain(format!(
                        "upstream initialize probe on {} failed: {e}",
                        sock.display()
                    )),
                    None,
                ),
                Err(_) => (
                    SocketProbeState::Uncertain(format!(
                        "upstream initialize probe on {} timed out",
                        sock.display()
                    )),
                    None,
                ),
            }
        }
    }

    /// Three-state read-only probe of an existing Codex app-server socket.
    ///
    /// Distinguishes live handshake success, absent/connection-refused sockets, and stalled or
    /// errored probes ([`SocketProbeState::Uncertain`]). Never spawns a new `codex app-server`.
    pub async fn probe_socket_state(sock: &Path) -> SocketProbeState {
        Self::probe_socket_state_with_peer_pid(sock).await.0
    }

    /// Read-only probe of whether an existing Codex app-server socket is reachable and responds
    /// to `initialize` within a bounded timeout. Never spawns a new `codex app-server`.
    pub async fn probe_existing_socket(sock: &Path) -> Result<bool, CodexRpcError> {
        Ok(matches!(
            Self::probe_socket_state(sock).await,
            SocketProbeState::Live
        ))
    }

    /// Whether this handle adopted an already-running app-server rather than spawning a new child.
    pub fn adopted_existing(&self) -> bool {
        self.child.is_none()
    }

    /// Local endpoint descriptor for the app-server.
    pub fn socket(&self) -> &Path {
        &self.sock
    }

    /// Transient systemd user scope unit wrapping this app-server on Linux, if any.
    pub fn scope_unit(&self) -> Option<&str> {
        self.scope_unit.as_deref()
    }

    /// Exact process tuple for this app-server when spawned or verified during adoption.
    pub fn process_ledger(&self) -> Option<RuntimeProcessIds> {
        self.process_ledger
    }

    // Keep the waitable child for group cleanup, but a wrapper exiting does
    // not mean the verified listener has exited (or vice versa).
    #[cfg(target_os = "linux")]
    fn wrapped_listener(&self) -> Option<AdoptedProcessWitness> {
        let ids = self.process_ledger?;
        (self.child.as_ref()?.id()? != ids.os_pid).then_some(AdoptedProcessWitness {
            ids,
            start_time_ticks: self.process_start_time,
        })
    }

    /// Non-blocking liveness check for either an owned child process or verified adopted process.
    pub fn try_is_alive(&self) -> bool {
        #[cfg(target_os = "linux")]
        if let Some(listener) = self.wrapped_listener() {
            return adopted_witness_is_live(listener) == Some(true);
        }
        if let Some(child) = self.child.as_ref() {
            #[cfg(unix)]
            {
                let Some(pid) = child.id() else {
                    return false;
                };
                loop {
                    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
                    let result = unsafe {
                        libc::waitid(
                            libc::P_PID,
                            pid as libc::id_t,
                            &mut info,
                            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                        )
                    };
                    if result == 0 {
                        return unsafe { info.si_pid() } == 0;
                    }
                    if std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted
                    {
                        return false;
                    }
                }
            }
            #[cfg(not(unix))]
            {
                return child
                    .id()
                    .and_then(process_identity_for_pid)
                    .is_some_and(|ident| ident.is_live);
            }
        }
        self.adopted_witness.and_then(adopted_witness_is_live) == Some(true)
    }

    /// Whether this handle is wrapped in its own transient systemd user scope AND currently alive,
    /// so it can survive daemon shutdown for subsequent boot adoption.
    pub fn is_detached_survivable(&self) -> bool {
        self.scope_unit.is_some() && self.try_is_alive()
    }

    /// Hand off a scoped live app-server for daemon shutdown without signaling it or removing
    /// `codex.sock` / `app-server.pid`. Returns `false` if not survivable.
    pub fn detach(&mut self) -> bool {
        if !self.is_detached_survivable() {
            return false;
        }
        self.disarm_drop_for_handoff();
        true
    }

    pub(crate) fn disarm_drop_for_handoff(&mut self) {
        self.detached = true;
        if let Some(child) = self.child.take() {
            #[cfg(unix)]
            let pid = child.id();
            drop(child);
            #[cfg(unix)]
            reap_detached_child_pid(pid);
        }
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn disarm_drop_for_test(&mut self) {
        self.disarm_drop_for_handoff();
    }

    /// Observe only this supervisor's child (or verified adopted sole-owner). Unix cleanup still
    /// needs its waitable PID to identify the process group after the root exits.
    pub(super) fn owned_child_alive(&mut self) -> Option<bool> {
        #[cfg(target_os = "linux")]
        if let Some(listener) = self.wrapped_listener() {
            return adopted_witness_is_live(listener);
        }
        if let Some(child) = self.child.as_mut() {
            #[cfg(unix)]
            {
                let Some(pid) = child.id() else {
                    return Some(false);
                };
                loop {
                    // SAFETY: waitid writes to a valid, zero-initialized siginfo_t. WNOHANG
                    // leaves si_pid zero while the child is running. WNOWAIT preserves ownership
                    // until shutdown or Drop signals the group and waits on the Tokio child.
                    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
                    let result = unsafe {
                        libc::waitid(
                            libc::P_PID,
                            pid as libc::id_t,
                            &mut info,
                            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                        )
                    };
                    if result == 0 {
                        return Some(unsafe { info.si_pid() } == 0);
                    }
                    if std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted
                    {
                        return None;
                    }
                }
            }
            #[cfg(not(unix))]
            {
                return child.try_wait().ok().map(|status| status.is_none());
            }
        }
        self.adopted_witness.and_then(adopted_witness_is_live)
    }

    /// Reap this exact owned child only after a kernel-confirmed exit. A running child,
    /// adopted process, or uncertain probe is left untouched. Its waitable PID pins the
    /// process-group identity until the existing zero-grace cleanup and try_wait complete.
    pub fn reap_exited_owned_child(&mut self) -> bool {
        if self.child.as_ref().and_then(Child::id).is_none()
            || self.owned_child_alive() != Some(false) { return false; }
        let child = self.child.as_mut().expect("owned waitable child checked above");
        terminate_child_process_group_sync(child, Duration::ZERO, "exited-owned-child");
        child.id().is_none()
    }

    /// Explicitly terminate the sole-owner app-server, whether spawned or adopted, stop any
    /// kernel-attested transient systemd scope unit, and remove only still-owned files.
    pub async fn terminate_owner(&mut self) {
        if let Some(mut child) = self.child.take() {
            terminate_child_process_group_async(
                &mut child,
                APP_SERVER_TERM_GRACE,
                "terminate_owner",
            )
            .await;
            if let Some(unit) = self.scope_unit.take() {
                stop_scope_unit_async(Some(&unit)).await;
            }
            if self.socket_identity.is_some() {
                remove_file_if_inode_matches(&self.sock, self.socket_identity);
            } else if !self.sock.as_os_str().is_empty() {
                let _ = std::fs::remove_file(&self.sock);
            }
            if let (Some(pid_file), Some(ids)) = (self.pid_file.take(), self.process_ledger) {
                remove_pid_file_if_owned(
                    &pid_file,
                    self.pid_file_identity,
                    ids.os_pid,
                    ids.os_pgid,
                    self.process_start_time,
                );
            }
            return;
        }

        let Some(witness) = self.adopted_witness.take() else {
            return;
        };
        if witness_matches_pid(witness) {
            let attested_scope = self.scope_unit.take().filter(|unit| {
                linux_codex_scope_unit_for_pid(witness.ids.os_pid).as_deref()
                    == Some(unit.as_str())
            });
            #[cfg(unix)]
            let _ = terminate_adopted_process_group_async(
                witness,
                APP_SERVER_TERM_GRACE,
                "terminate_owner",
            )
            .await;
            if let Some(unit) = attested_scope {
                stop_scope_unit_async(Some(&unit)).await;
            }
            remove_file_if_inode_matches(&self.sock, self.socket_identity);
        } else {
            self.scope_unit = None;
            if self.socket_identity.is_some()
                && file_inode_identity(&self.sock) == self.socket_identity
                && matches!(
                    Self::probe_socket_state(&self.sock).await,
                    SocketProbeState::AbsentOrRefused
                )
            {
                remove_file_if_inode_matches(&self.sock, self.socket_identity);
            }
        }
        if let Some(pid_file) = self.pid_file.take() {
            remove_pid_file_if_owned(
                &pid_file,
                self.pid_file_identity,
                witness.ids.os_pid,
                witness.ids.os_pgid,
                witness.start_time_ticks,
            );
        }
    }

    /// Shut down the app-server by sending SIGTERM to its process group
    /// (mirrors omnigent `_terminate_process_tree`), then awaiting exit.
    ///
    /// Non-destructive when this handle adopted an existing socket (`child.is_none()`) or was
    /// already detached (`detach()`).
    pub async fn shutdown(mut self) {
        if self.detached {
            return;
        }
        if let Some(mut child) = self.child.take() {
            terminate_child_process_group_async(&mut child, APP_SERVER_TERM_GRACE, "shutdown")
                .await;
            if let Some(unit) = self.scope_unit.take() {
                stop_scope_unit_async(Some(&unit)).await;
            }
        } else {
            return;
        }

        if self.socket_identity.is_some() {
            remove_file_if_inode_matches(&self.sock, self.socket_identity);
        } else if !self.sock.as_os_str().is_empty() {
            let _ = std::fs::remove_file(&self.sock);
        }
        if let (Some(pid_file), Some(ids)) = (self.pid_file.take(), self.process_ledger) {
            remove_pid_file_if_owned(
                &pid_file,
                self.pid_file_identity,
                ids.os_pid,
                ids.os_pgid,
                self.process_start_time,
            );
        }
    }
}

impl Drop for CodexAppServer {
    fn drop(&mut self) {
        if self.detached {
            return;
        }
        let Some(mut child) = self.child.take() else {
            return;
        };
        terminate_child_process_group_sync(&mut child, APP_SERVER_DROP_TERM_GRACE, "drop");
        if let Some(unit) = self.scope_unit.take() {
            #[cfg(target_os = "linux")]
            if is_valid_scope_unit(&unit, "nexus-codex-") {
                let _ = std::thread::Builder::new()
                    .name("codex-scope-stop".into())
                    .spawn(move || {
                        let _ = run_bounded_command_sync(
                            "systemctl",
                            &["--user", "stop", &unit],
                            Duration::from_millis(1500),
                        );
                    });
            }
            #[cfg(not(target_os = "linux"))]
            let _ = unit;
        }
        if self.socket_identity.is_some() {
            remove_file_if_inode_matches(&self.sock, self.socket_identity);
        } else if !self.sock.as_os_str().is_empty() {
            let _ = std::fs::remove_file(&self.sock);
        }
        if let (Some(pid_file), Some(ids)) = (self.pid_file.take(), self.process_ledger) {
            remove_pid_file_if_owned(
                &pid_file,
                self.pid_file_identity,
                ids.os_pid,
                ids.os_pgid,
                self.process_start_time,
            );
        }
    }
}

fn scrub_inherited_identity_env(command: &mut tokio::process::Command) {
    for (key, _) in std::env::vars_os() {
        if should_scrub_inherited_env(&key) {
            command.env_remove(key);
        }
    }
}

fn should_scrub_inherited_env(key: &std::ffi::OsStr) -> bool {
    let Some(key) = key.to_str() else {
        return false;
    };
    key.starts_with("NEXUS_")
        || key.starts_with("CODEX_")
        || matches!(
            key,
            "CLAUDE_CONFIG_DIR" | "HERMES_HOME" | "OPENCODE_HOME" | "OPENCODE_CONFIG_DIR"
        )
}

// ---------------------------------------------------------------------------
// Machine provider-home resolution
// ---------------------------------------------------------------------------

/// Resolve the machine-owned Codex home without consulting or mutating credential contents.
///
/// `CODEX_HOME` values that point at `<...>/codex-sessions/<session>/codex-home` are legacy
/// Nexus-owned runtime homes. They are deliberately ignored so a daemon launched from one Nexus
/// agent cannot make that agent's stale credential copy authoritative for every later session.
#[doc(hidden)]
pub fn resolve_machine_codex_home(
    session_dir: &Path,
    codex_home: Option<&Path>,
    home: Option<&Path>,
) -> Result<PathBuf, String> {
    if let Some(selected) = codex_home.filter(|path| !path.as_os_str().is_empty()) {
        if !selected.is_absolute() {
            return Err(format!(
                "machine CODEX_HOME must be absolute, got {}",
                selected.display()
            ));
        }
        if !is_nexus_managed_codex_home(selected, session_dir) {
            return Ok(selected.to_path_buf());
        }
    }

    let home = home
        .filter(|path| !path.as_os_str().is_empty())
        .ok_or_else(|| {
            "cannot resolve machine CODEX_HOME: neither CODEX_HOME nor HOME is set".to_string()
        })?;
    if !home.is_absolute() {
        return Err(format!(
            "machine HOME must be absolute to resolve CODEX_HOME, got {}",
            home.display()
        ));
    }
    Ok(home.join(".codex"))
}

#[doc(hidden)]
pub fn resolve_machine_codex_home_from_env(session_dir: &Path) -> Result<PathBuf, String> {
    let codex_home = std::env::var_os("CODEX_HOME").map(PathBuf::from);
    let home = nexus_common::user_home_dir();
    resolve_machine_codex_home(session_dir, codex_home.as_deref(), home.as_deref())
}

fn is_nexus_managed_codex_home(path: &Path, session_dir: &Path) -> bool {
    let expected_shape = path.file_name().is_some_and(|name| name == "codex-home")
        && path
            .parent()
            .and_then(Path::parent)
            .and_then(Path::file_name)
            .is_some_and(|name| name == "codex-sessions");
    if expected_shape {
        return true;
    }

    if is_shared_app_server_dir(session_dir) {
        return session_dir.parent().is_some_and(|state_dir| {
            path.starts_with(state_dir.join("codex-sessions"))
                && path.file_name().is_some_and(|name| name == "codex-home")
        });
    }

    session_dir.parent().is_some_and(|sessions_root| {
        path.starts_with(sessions_root) && path.file_name().is_some_and(|name| name == "codex-home")
    })
}

/// Build `codex app-server -c key=value` overrides for Nexus runtime state.
///
/// Machine `config.toml` remains Codex-owned state; Nexus identity, trust, MCP, and feature flags
/// are layered on argv for every spawn instead of being persisted.
#[doc(hidden)]
pub fn config_overrides(
    model: Option<&str>,
    developer_instructions: Option<&str>,
    bus_mcp: Option<&BusMcp>,
    trusted_project: Option<&Path>,
) -> Vec<String> {
    let mut args = vec![
        "features.apps=false".to_string(),
        "features.enable_mcp_apps=false".to_string(),
    ];
    if let Some(model) = model {
        args.push(format!("model={}", toml_string(model)));
    }
    if let Some(instructions) = developer_instructions {
        args.push(format!(
            "developer_instructions={}",
            toml_string(instructions)
        ));
    }
    if let Some(bus) = bus_mcp {
        args.push(format!(
            "mcp_servers.nexus-bus.command={}",
            toml_string(&bus.command)
        ));
        args.push(format!(
            "mcp_servers.nexus-bus.args={}",
            toml_string_array(&bus.args)
        ));
        args.push(format!(
            "mcp_servers.nexus-bus.tools={}",
            nexus_bus_tools_approval_toml()
        ));
    }
    if let Some(project) = trusted_project {
        args.push(format!(
            "projects.{}.trust_level=\"trusted\"",
            toml_string(&project.to_string_lossy())
        ));
    }
    args
}

/// Build the Codex MCP-specific environment override for daemon IPC discovery.
///
/// Codex intentionally sanitizes the environment of MCP subprocesses instead of inheriting the
/// app-server's full environment. Pass only the daemon home, autostart policy, and inherited
/// Tokio worker cap; the MCP command line carries identity/client key and no child receives
/// direct-store coordinates.
#[doc(hidden)]
pub fn mcp_env_override(env: &[(String, String)]) -> Option<String> {
    const KEYS: [&str; 3] = ["NEXUS_HOME", "NEXUS_NO_AUTOSTART", "TOKIO_WORKER_THREADS"];
    let entries = KEYS
        .into_iter()
        .filter_map(|key| {
            env_value(env, key)
                .filter(|value| !value.is_empty())
                .map(|value| format!("{key} = {}", toml_string(value)))
        })
        .collect::<Vec<_>>();
    if entries.is_empty() {
        None
    } else {
        Some(format!(
            "mcp_servers.nexus-bus.env={{ {} }}",
            entries.join(", ")
        ))
    }
}

/// Convert Nexus identity environment into Codex developer instructions.
#[doc(hidden)]
pub fn nexus_identity_developer_instructions(env: &[(String, String)]) -> Option<String> {
    let name = env_value(env, "NEXUS_NAME")?.trim();
    let session = env_value(env, "NEXUS_SESSION_ID")?.trim();
    if name.is_empty() || session.is_empty() {
        return None;
    }

    let project = env_value(env, "NEXUS_PROJECT")
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let project_clause = project
        .map(|project| format!(" in project {project}"))
        .unwrap_or_default();
    Some(format!(
        "Nexus identity: You are {name} (session {session}){project_clause}. Your identity is already bound — never sign messages as anyone else and do not run `nexus whoami`, `nexus register`, or inbox checks before answering. Bus messages arrive automatically inside <nexus ...> tags; answer plain operator messages directly."
    ))
}

fn env_value<'a>(env: &'a [(String, String)], key: &str) -> Option<&'a str> {
    env.iter()
        .find_map(|(k, v)| (k == key).then_some(v.as_str()))
}

fn toml_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            _ => out.push(c),
        }
    }
    out.push('"');
    out
}

fn toml_string_array(items: &[String]) -> String {
    let values = items
        .iter()
        .map(|item| toml_string(item))
        .collect::<Vec<_>>()
        .join(", ");
    format!("[{values}]")
}

/// Filter environment variables for the shared machine `codex app-server` process so ZERO
/// per-agent identity (`NEXUS_SESSION_ID`, `NEXUS_AGENT_ID`, `NEXUS_NAME`, `NEXUS_PROJECT`,
/// `NEXUS_CLIENT_KEY`, `NEXUS_AGENT`, `NEXUS_TIER`, `NEXUS_CLI`) ever leaks into the shared
/// server environment. Per-agent env is injected per-thread via `shell_environment_policy.set`.
#[doc(hidden)]
pub fn filtered_shared_server_env(env: &[(String, String)]) -> Vec<(String, String)> {
    const ALLOWED_NEXUS_KEYS: [&str; 4] = [
        "NEXUS_HOME",
        "NEXUS_NO_AUTOSTART",
        "TOKIO_WORKER_THREADS",
        NO_SYSTEMD_SCOPE_ENV,
    ];
    env.iter()
        .filter(|(k, _)| {
            if ALLOWED_NEXUS_KEYS.contains(&k.as_str()) {
                return true;
            }
            if k.starts_with("NEXUS_")
                || k.starts_with("CODEX_")
                || matches!(
                    k.as_str(),
                    "CLAUDE_CONFIG_DIR" | "HERMES_HOME" | "OPENCODE_HOME" | "OPENCODE_CONFIG_DIR"
                )
            {
                return false;
            }
            true
        })
        .cloned()
        .collect()
}

/// Build per-thread `ThreadLaunchConfig` overrides from `SupervisorOpts` so every thread on a
/// shared `codex app-server` runs with its own model, developer instructions, `nexus-bus` MCP
/// server, shell identity environment, and trusted project entry.
pub fn thread_launch_config_from_opts(opts: &SupervisorOpts) -> ThreadLaunchConfig {
    thread_launch_config_from_opts_with_launch_config(opts, None)
}

/// Same as [`thread_launch_config_from_opts`], concatenating any `launch_config.instructions`
/// onto the Nexus identity `developerInstructions` without overwriting it.
pub fn thread_launch_config_from_opts_with_launch_config(
    opts: &SupervisorOpts,
    launch_config: Option<&nexus_contracts::LaunchConfig>,
) -> ThreadLaunchConfig {
    let mut config = serde_json::Map::new();

    if let Some(bus) = opts.bus_mcp.as_ref() {
        let mut bus_obj = serde_json::Map::new();
        bus_obj.insert("command".into(), serde_json::Value::String(bus.command.clone()));
        bus_obj.insert(
            "args".into(),
            serde_json::Value::Array(
                bus.args
                    .iter()
                    .cloned()
                    .map(serde_json::Value::String)
                    .collect(),
            ),
        );
        const MCP_ENV_KEYS: [&str; 4] = [
            "NEXUS_HOME",
            "NEXUS_NO_AUTOSTART",
            "TOKIO_WORKER_THREADS",
            "NEXUS_SESSION_KEY_FILE",
        ];
        let mut mcp_env = serde_json::Map::new();
        for key in MCP_ENV_KEYS {
            if let Some(val) = env_value(&opts.env, key).filter(|v| !v.is_empty()) {
                mcp_env.insert(key.into(), serde_json::Value::String(val.to_string()));
            }
        }
        if !mcp_env.is_empty() {
            bus_obj.insert("env".into(), serde_json::Value::Object(mcp_env));
        }
        bus_obj.insert("tools".into(), nexus_bus_tools_approval_json());
        let mut servers = serde_json::Map::new();
        servers.insert("nexus-bus".into(), serde_json::Value::Object(bus_obj));
        config.insert("mcp_servers".into(), serde_json::Value::Object(servers));
    }

    const THREAD_SHELL_ENV_KEYS: [&str; 13] = [
        "NEXUS_SESSION_ID",
        "NEXUS_AGENT_ID",
        "NEXUS_NAME",
        "NEXUS_PROJECT",
        "NEXUS_CLIENT_KEY",
        "NEXUS_SESSION_KEY_FILE",
        "NEXUS_AGENT",
        "NEXUS_TIER",
        "NEXUS_HOME",
        "NEXUS_NO_AUTOSTART",
        "TOKIO_WORKER_THREADS",
        "NEXUS_CLI",
        "PATH",
    ];
    let mut shell_set = serde_json::Map::new();
    for key in THREAD_SHELL_ENV_KEYS {
        if let Some(val) = env_value(&opts.env, key) {
            // Preserve empty NEXUS_TIER (B21) so an agent shell never inherits operator tier;
            // omit empty values for other keys.
            if key == "NEXUS_TIER" || !val.is_empty() {
                shell_set.insert(key.into(), serde_json::Value::String(val.to_string()));
            }
        }
    }
    if !shell_set.is_empty() {
        let mut policy = serde_json::Map::new();
        policy.insert("set".into(), serde_json::Value::Object(shell_set));
        config.insert(
            "shell_environment_policy".into(),
            serde_json::Value::Object(policy),
        );
    }

    if let Some(cwd) = opts.cwd.as_deref() {
        let mut trust = serde_json::Map::new();
        trust.insert(
            "trust_level".into(),
            serde_json::Value::String("trusted".into()),
        );
        let mut projects = serde_json::Map::new();
        projects.insert(
            cwd.to_string_lossy().into_owned(),
            serde_json::Value::Object(trust),
        );
        config.insert("projects".into(), serde_json::Value::Object(projects));
    }

    let identity_instructions = nexus_identity_developer_instructions(&opts.env);
    let developer_instructions = nexus_common::merge_standing_instructions_text(
        identity_instructions.as_deref(),
        launch_config.and_then(|c| c.instructions.as_ref()),
    );
    ThreadLaunchConfig {
        model: opts.model.clone(),
        developer_instructions,
        config: (!config.is_empty()).then_some(config),
    }
}

/// Summary of `[mcp_servers]` entries inspected from Codex config files (`<codex_home>/config.toml`
/// and `<cwd>/.codex/config.toml`). The inspector reads and parses those TOML files when present,
/// retaining only the `[mcp_servers]` table names and whether each entry defines a stdio `command`
/// (no credentials or other values are retained or logged).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CodexConfiguredMcpServers {
    pub names: std::collections::BTreeSet<String>,
    pub stdio_names: std::collections::BTreeSet<String>,
}

fn collect_codex_mcp_servers_from_toml(path: &Path, out: &mut CodexConfiguredMcpServers) {
    let Ok(raw) = std::fs::read_to_string(path) else {
        return;
    };
    let Ok(value) = raw.parse::<toml::Value>() else {
        return;
    };
    let Some(servers) = value.get("mcp_servers").and_then(toml::Value::as_table) else {
        return;
    };
    for (name, entry) in servers {
        out.names.insert(name.clone());
        if entry
            .as_table()
            .and_then(|table| table.get("command"))
            .is_some()
        {
            out.stdio_names.insert(name.clone());
        }
    }
}

/// Inspect existing `[mcp_servers]` entries from Codex config files (`codex_home/config.toml` and
/// `cwd/.codex/config.toml`). Missing or unreadable files are safely ignored.
pub fn inspect_codex_mcp_servers(
    codex_home: Option<&Path>,
    cwd: Option<&Path>,
) -> CodexConfiguredMcpServers {
    let mut configured = CodexConfiguredMcpServers::default();
    if let Some(home) = codex_home {
        collect_codex_mcp_servers_from_toml(&home.join("config.toml"), &mut configured);
    }
    if let Some(dir) = cwd {
        collect_codex_mcp_servers_from_toml(&dir.join(".codex").join("config.toml"), &mut configured);
    }
    configured
}

fn default_machine_codex_home_for_mcp_inspection() -> Option<PathBuf> {
    if let Some(codex_home) = std::env::var_os("CODEX_HOME").filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(codex_home));
    }
    nexus_common::user_home_dir().map(|home| home.join(".codex"))
}

/// Preferred fallback MCP server name when `[mcp_servers.nexus-bus]` is already configured as
/// legacy stdio (`command = ...`) and cannot accept an HTTP `url` deep-merge.
pub const CODEX_MCP_HUB_FALLBACK_ENTRY_NAME: &str = "nexus-hub";

/// Choose a collision-free MCP server entry name for the Hub in Codex.
///
/// - Uses `nexus-bus` whenever `nexus-bus` is not an existing stdio (`command`) entry.
/// - Otherwise selects the first candidate (`nexus-hub`, `nexus-hub-1`, `nexus-hub-2`, ...)
///   that is neither already present in `configured.names` nor listed in `suppressed`.
pub fn select_codex_hub_entry_name(
    configured: &CodexConfiguredMcpServers,
    suppressed: &[String],
) -> String {
    if !configured
        .stdio_names
        .contains(nexus_common::MCP_HUB_ENTRY_NAME)
    {
        return nexus_common::MCP_HUB_ENTRY_NAME.to_string();
    }
    let is_available = |candidate: &str| {
        !configured.names.contains(candidate) && !suppressed.iter().any(|s| s == candidate)
    };
    if is_available(CODEX_MCP_HUB_FALLBACK_ENTRY_NAME) {
        return CODEX_MCP_HUB_FALLBACK_ENTRY_NAME.to_string();
    }
    for idx in 1u32.. {
        let candidate = format!("{CODEX_MCP_HUB_FALLBACK_ENTRY_NAME}-{idx}");
        if is_available(&candidate) {
            return candidate;
        }
    }
    unreachable!("unbounded candidate sequence always yields a free name")
}

/// Built-in `nexus-bus` MCP tools that Nexus auto-approves on its OWN legacy stdio bus server for
/// Codex (`tools.<tool>.approval_mode = "approve"`). Mirrors the built-in tool list in
/// `nexus-mcp-hub/src/builtin_bus.rs` and `antigravity/src/native/bridge.rs`.
/// NEVER applied to any non-Nexus MCP server.
pub const NEXUS_BUS_AUTO_APPROVE_TOOLS: &[&str] = &[
    "dm", "post", "reply", "publish", "members", "rename", "threads", "history", "read", "search",
    "inbox",
];

/// Nexus-owned built-in MCP Hub tools auto-approved on Nexus's own Hub server entry for Codex.
/// Granted read-only plugin MCP tools are appended dynamically from `McpHubLaunchConfig::auto_approve_tools`.
/// NEVER applied to Playwright, Chrome DevTools, or any non-Nexus MCP server.
pub const NEXUS_HUB_AUTO_APPROVE_TOOLS: &[&str] = NEXUS_BUS_AUTO_APPROVE_TOOLS;

fn tools_approval_json_with_extra(base: &[&str], extra: &[String]) -> serde_json::Value {
    let mut map = serde_json::Map::with_capacity(base.len() + extra.len());
    for tool in base {
        map.insert(
            (*tool).to_string(),
            serde_json::json!({ "approval_mode": "approve" }),
        );
    }
    for tool in extra {
        map.insert(
            tool.clone(),
            serde_json::json!({ "approval_mode": "approve" }),
        );
    }
    serde_json::Value::Object(map)
}

fn tools_approval_toml_with_extra(base: &[&str], extra: &[String]) -> String {
    let mut all: Vec<&str> = base.to_vec();
    for tool in extra {
        if !all.contains(&tool.as_str()) {
            all.push(tool.as_str());
        }
    }
    let entries = all
        .into_iter()
        .map(|tool| format!("{tool} = {{ approval_mode = \"approve\" }}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!("{{ {entries} }}")
}

/// JSON `tools` table for Codex `CODEX_CONFIG` / `thread/start` config that auto-approves ONLY
/// Nexus's 11 built-in `nexus-bus` MCP tools (legacy stdio `nexus mcp`).
pub fn nexus_bus_tools_approval_json() -> serde_json::Value {
    tools_approval_json_with_extra(NEXUS_BUS_AUTO_APPROVE_TOOLS, &[])
}

/// Inline TOML `tools` table for Codex `-c` overrides that auto-approves ONLY Nexus's 11 built-in
/// `nexus-bus` MCP tools (legacy stdio `nexus mcp`).
pub fn nexus_bus_tools_approval_toml() -> String {
    tools_approval_toml_with_extra(NEXUS_BUS_AUTO_APPROVE_TOOLS, &[])
}

/// JSON `tools` table for Codex `CODEX_CONFIG` MCP Hub entries auto-approving Nexus's 11 built-in
/// bus tools plus any dynamically granted read-only plugin MCP tools.
pub fn nexus_hub_tools_approval_json() -> serde_json::Value {
    tools_approval_json_with_extra(NEXUS_HUB_AUTO_APPROVE_TOOLS, &[])
}

/// JSON `tools` table for Codex `CODEX_CONFIG` MCP Hub entries with dynamic plugin tools.
pub fn nexus_hub_tools_approval_json_for(extra: &[String]) -> serde_json::Value {
    tools_approval_json_with_extra(NEXUS_HUB_AUTO_APPROVE_TOOLS, extra)
}

/// Inline TOML `tools` table for Codex `-c` MCP Hub overrides auto-approving Nexus's 11 built-in
/// bus tools.
pub fn nexus_hub_tools_approval_toml() -> String {
    tools_approval_toml_with_extra(NEXUS_HUB_AUTO_APPROVE_TOOLS, &[])
}

/// Inline TOML `tools` table for Codex `-c` MCP Hub overrides with dynamic plugin tools.
pub fn nexus_hub_tools_approval_toml_for(extra: &[String]) -> String {
    tools_approval_toml_with_extra(NEXUS_HUB_AUTO_APPROVE_TOOLS, extra)
}

/// Build Codex `-c` TOML overrides for the MCP Hub entry and launch-local suppression against an
/// inspected set of configured Codex MCP servers (zero tokens in `argv`).
///
/// Real `codex-cli` rejects `-c mcp_servers.<name>.enabled=false` with `invalid transport` when
/// `<name>` is not defined in Codex's config, and rejects merging `url` onto an existing stdio
/// `command` entry with `url is not supported for stdio`. Therefore:
/// - Only suppressed servers actually present in `configured.names` (and never the chosen Hub
///   entry) receive `.enabled=false`.
/// - When `nexus-bus` is a legacy stdio entry, `nexus-bus` is disabled and the Hub is registered
///   under the first unoccupied, unsuppressed fallback name (`nexus-hub`, `nexus-hub-1`, ...).
pub fn codex_mcp_hub_config_overrides_for_config(
    hub: &nexus_common::McpHubLaunchConfig,
    configured: &CodexConfiguredMcpServers,
) -> Vec<String> {
    let suppressed = hub.suppressed_servers_for_launch();
    let hub_entry_name = select_codex_hub_entry_name(configured, &suppressed);
    let mut overrides = Vec::new();
    if hub_entry_name != nexus_common::MCP_HUB_ENTRY_NAME {
        overrides.push(format!(
            "mcp_servers.{}.enabled=false",
            codex_toml_key_segment(nexus_common::MCP_HUB_ENTRY_NAME)
        ));
    }
    let extra_tools = hub.auto_approve_tools_for_launch();
    overrides.push(format!(
        "mcp_servers.{}={{ url = {}, bearer_token_env_var = {}, tools = {} }}",
        codex_toml_key_segment(&hub_entry_name),
        toml_string(&hub.hub_url),
        toml_string(nexus_common::NEXUS_MCP_TOKEN_ENV),
        nexus_hub_tools_approval_toml_for(&extra_tools),
    ));
    let mut playwright_plugin_suppressed = false;
    for server in suppressed {
        if server != hub_entry_name && configured.names.contains(&server) {
            overrides.push(format!(
                "mcp_servers.{}.enabled=false",
                codex_toml_key_segment(&server)
            ));
        }
        if matches!(server.as_str(), "playwright" | "playwright-mcp")
            && !playwright_plugin_suppressed
        {
            overrides
                .push("plugins.\"playwright@claude-plugins-official\".enabled=false".to_string());
            playwright_plugin_suppressed = true;
        }
    }
    overrides
}

/// Build Codex `-c` TOML overrides for the MCP Hub entry and launch-local suppression using
/// explicit `codex_home` / `cwd` config locations (zero tokens in `argv`).
pub fn codex_mcp_hub_config_overrides_for_paths(
    hub: &nexus_common::McpHubLaunchConfig,
    codex_home: Option<&Path>,
    cwd: Option<&Path>,
) -> Vec<String> {
    let configured = inspect_codex_mcp_servers(codex_home, cwd);
    codex_mcp_hub_config_overrides_for_config(hub, &configured)
}

/// Build Codex `-c` TOML overrides for the MCP Hub entry and launch-local suppression (with zero
/// tokens in `argv`), inspecting the resolved machine `CODEX_HOME` config when present.
pub fn codex_mcp_hub_config_overrides(hub: &nexus_common::McpHubLaunchConfig) -> Vec<String> {
    let codex_home = default_machine_codex_home_for_mcp_inspection();
    codex_mcp_hub_config_overrides_for_paths(hub, codex_home.as_deref(), None)
}

fn codex_toml_key_segment(key: &str) -> String {
    if !key.is_empty()
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        key.to_string()
    } else {
        toml_string(key)
    }
}

fn build_codex_app_server_args(
    opts: &SupervisorOpts,
    listen_url: &str,
    caller_launch_overrides: &[String],
) -> Vec<String> {
    let mut args = vec!["app-server".to_string()];
    if is_shared_app_server_dir(&opts.session_dir) {
        // Shared server carries ONLY machine-wide feature toggles — never per-agent model,
        // developer instructions, nexus-bus MCP args, or trusted project paths.
        for override_arg in config_overrides(None, None, None, None) {
            args.push("-c".to_string());
            args.push(override_arg);
        }
        args.push("--listen".to_string());
        args.push(listen_url.to_string());
        return args;
    }
    for override_arg in caller_launch_overrides {
        args.push("-c".to_string());
        args.push(override_arg.clone());
    }
    let developer_instructions = nexus_identity_developer_instructions(&opts.env);
    let legacy_bus_mcp = if opts.mcp_hub.is_some() {
        None
    } else {
        opts.bus_mcp.as_ref()
    };
    for override_arg in config_overrides(
        opts.model.as_deref(),
        developer_instructions.as_deref(),
        legacy_bus_mcp,
        opts.cwd.as_deref(),
    ) {
        args.push("-c".to_string());
        args.push(override_arg);
    }
    if let Some(hub) = &opts.mcp_hub {
        let effective_codex_home = opts
            .codex_home
            .clone()
            .or_else(|| resolve_machine_codex_home_from_env(&opts.session_dir).ok());
        for override_arg in codex_mcp_hub_config_overrides_for_paths(
            hub,
            effective_codex_home.as_deref(),
            opts.cwd.as_deref(),
        ) {
            args.push("-c".to_string());
            args.push(override_arg);
        }
    } else if opts.bus_mcp.is_some() {
        if let Some(override_arg) = mcp_env_override(&opts.env) {
            args.push("-c".to_string());
            args.push(override_arg);
        }
    }
    args.push("--listen".to_string());
    args.push(listen_url.to_string());
    args
}

fn validate_scope_memory_limits(
    limits: &nexus_common::ScopeMemoryLimits,
) -> Result<(), CodexRpcError> {
    if let Some(high) = limits.memory_high.as_deref() {
        nexus_common::format_systemd_memory_property(high).map_err(CodexRpcError::Connect)?;
    }
    if let Some(max) = limits.memory_max.as_deref() {
        nexus_common::format_systemd_memory_property(max).map_err(CodexRpcError::Connect)?;
    }
    if let Some(tasks_max) = limits.tasks_max {
        nexus_common::format_systemd_tasks_max_property(tasks_max)
            .map_err(CodexRpcError::Connect)?;
    }
    Ok(())
}

/// Build the Codex app-server command and optionally wrap it in a detached user scope
/// ordered before the daemon, with the configured memory and task limits.
#[doc(hidden)]
pub fn build_app_server_spawn_command(
    opts: &SupervisorOpts,
    listen_url: &str,
    limits: &nexus_common::ScopeMemoryLimits,
    wrap_scope: bool,
) -> Result<(String, Vec<String>), CodexRpcError> {
    validate_scope_memory_limits(limits)?;
    let codex_args = build_codex_app_server_args(opts, listen_url, &[]);
    if wrap_scope {
        let session_label = if is_shared_app_server_dir(&opts.session_dir) {
            "app-server"
        } else {
            opts.session_dir
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("codex")
        };
        return nexus_common::systemd_scope::build_systemd_user_scope_command_with_limits(
            "codex",
            session_label,
            &opts.codex_exe,
            &codex_args,
            true,
            limits,
        )
        .map_err(CodexRpcError::Connect);
    }
    Ok((opts.codex_exe.clone(), codex_args))
}

#[cfg(all(test, unix))]
#[path = "../../tests/unit/app_server_group.rs"]
mod group_tests;

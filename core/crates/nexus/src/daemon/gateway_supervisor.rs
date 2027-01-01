//! Supervised Gateway child lifecycle owned by `nexus daemon run`.
//!
//! The Gateway handles outbound / remote / web access. Nexus itself runs and stays healthy
//! without it: a missing, failing, or crash-looping Gateway is surfaced as status without ever
//! blocking daemon boot or taking the daemon down.

use std::collections::VecDeque;
use std::env;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

const BACKOFF_STEPS_SECS: &[u64] = &[1, 2, 5, 15, 30];
const CRASH_LOOP_THRESHOLD: usize = 5;
const CRASH_LOOP_WINDOW: Duration = Duration::from_secs(300);
const STABLE_UPTIME_RESET: Duration = Duration::from_secs(30);
const DISCOVERY_POLL_INTERVAL: Duration = Duration::from_millis(250);
const CHILD_KILL_WAIT_BUDGET: Duration = Duration::from_millis(1_500);

#[cfg(target_os = "windows")]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GatewaySupervisorState {
    Disabled,
    Starting,
    Healthy,
    Restarting,
    Degraded,
    CrashLoop,
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GatewaySupervisorSnapshot {
    pub supervised: bool,
    pub state: GatewaySupervisorState,
    pub pid: Option<u32>,
    pub url: Option<String>,
    pub restart_count: u32,
    pub consecutive_failures: u32,
    pub last_error: Option<String>,
}

impl Default for GatewaySupervisorSnapshot {
    fn default() -> Self {
        Self {
            supervised: false,
            state: GatewaySupervisorState::Disabled,
            pid: None,
            url: None,
            restart_count: 0,
            consecutive_failures: 0,
            last_error: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewaySpawnSpec {
    pub executable: PathBuf,
    pub args: Vec<String>,
    pub working_dir: PathBuf,
    pub nexus_home: PathBuf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatewaySupervisionPolicy {
    Disabled,
    ExplicitEnabled,
    AutoWhenBundled,
}

pub fn supervision_policy_from_env() -> GatewaySupervisionPolicy {
    match env::var("NEXUS_SUPERVISE_GATEWAY") {
        Ok(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "0" | "false" | "off" | "no" => GatewaySupervisionPolicy::Disabled,
            "1" | "true" | "on" | "yes" => GatewaySupervisionPolicy::ExplicitEnabled,
            _ => GatewaySupervisionPolicy::AutoWhenBundled,
        },
        Err(_) => GatewaySupervisionPolicy::AutoWhenBundled,
    }
}

/// Resolve the sibling bundled Node + Gateway runtime adjacent to `current_exe` (or explicit
/// environment overrides `NEXUS_GATEWAY_NODE_BIN` / `NEXUS_GATEWAY_ENTRY`).
pub fn resolve_bundled_gateway_spec(
    current_exe: &Path,
    nexus_home: &Path,
) -> Option<GatewaySpawnSpec> {
    if let (Ok(node), Ok(entry)) = (
        env::var("NEXUS_GATEWAY_NODE_BIN"),
        env::var("NEXUS_GATEWAY_ENTRY"),
    ) {
        let node_path = PathBuf::from(node.trim());
        let entry_path = PathBuf::from(entry.trim());
        if node_path.is_file() && entry_path.is_file() {
            let working_dir = entry_path
                .parent()
                .and_then(|p| p.parent())
                .unwrap_or_else(|| Path::new("."))
                .to_path_buf();
            return Some(GatewaySpawnSpec {
                executable: node_path,
                args: vec![entry_path.display().to_string(), "--api-only".into()],
                working_dir,
                nexus_home: nexus_home.to_path_buf(),
            });
        }
    }

    let bin_dir = current_exe.parent()?;
    let runtime_root = bin_dir.parent()?;
    let node_name = if cfg!(target_os = "windows") {
        "node.exe"
    } else {
        "node"
    };
    let node_path = [
        runtime_root.join("node-runtime").join(node_name),
        runtime_root.join("node").join(node_name),
    ]
    .into_iter()
    .find(|candidate| candidate.is_file())?;
    let entry_path = runtime_root
        .join("gateway")
        .join("scripts")
        .join(if cfg!(target_os = "linux") { "nexus-gateway.mjs" } else { "gateway-serve.mjs" });
    if entry_path.is_file() {
        return Some(GatewaySpawnSpec {
            executable: node_path,
            args: vec![entry_path.display().to_string(), "--api-only".into()],
            working_dir: runtime_root.to_path_buf(),
            nexus_home: nexus_home.to_path_buf(),
        });
    }
    None
}

fn external_gateway_service_registered() -> bool {
    crate::gateway_service::gateway_service_status()
        .map(|s| s.installed)
        .unwrap_or(false)
}

pub struct GatewaySupervisorHandle {
    cancel: CancellationToken,
    task: Option<JoinHandle<()>>,
    status: Arc<RwLock<GatewaySupervisorSnapshot>>,
}

impl GatewaySupervisorHandle {
    pub fn snapshot(&self) -> GatewaySupervisorSnapshot {
        self.status
            .read()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    pub async fn shutdown_with_budget(mut self, budget: Duration) {
        self.cancel.cancel();
        if let Some(mut task) = self.task.take() {
            if budget.is_zero() || tokio::time::timeout(budget, &mut task).await.is_err() {
                tracing::warn!(
                    target: "nexus::gateway_supervisor",
                    budget_ms = budget.as_millis(),
                    "gateway supervisor shutdown exceeded budget; aborting"
                );
                task.abort();
                let _ = tokio::time::timeout(Duration::from_millis(150), task).await;
            }
        }
        update_status(&self.status, |s| {
            s.state = GatewaySupervisorState::Stopped;
            s.pid = None;
        });
    }
}

/// Spawn the daemon-owned Gateway supervisor when enabled by policy and a Gateway runtime is
/// available. Never blocks daemon boot and never errors fatally into daemon startup.
pub fn spawn_gateway_supervisor(
    nexus_home: PathBuf,
    status: Arc<RwLock<GatewaySupervisorSnapshot>>,
) -> Option<GatewaySupervisorHandle> {
    let policy = supervision_policy_from_env();
    if policy == GatewaySupervisionPolicy::Disabled {
        return None;
    }
    if policy == GatewaySupervisionPolicy::AutoWhenBundled && external_gateway_service_registered()
    {
        tracing::info!(
            target: "nexus::gateway_supervisor",
            "standalone gateway service is installed; daemon will not spawn a duplicate gateway child"
        );
        return None;
    }
    let current_exe = env::current_exe().ok()?;
    let Some(spec) = resolve_bundled_gateway_spec(&current_exe, &nexus_home) else {
        if policy == GatewaySupervisionPolicy::ExplicitEnabled {
            update_status(&status, |s| {
                s.supervised = true;
                s.state = GatewaySupervisorState::Degraded;
                s.last_error = Some(
                    "Bundled Gateway runtime not found; outbound access unavailable while Nexus continues running."
                        .into(),
                );
            });
            tracing::warn!(
                target: "nexus::gateway_supervisor",
                "NEXUS_SUPERVISE_GATEWAY enabled but bundled gateway runtime was not found; continuing without gateway"
            );
        }
        return None;
    };

    Some(spawn_gateway_supervisor_with_spec(
        spec,
        status,
        BACKOFF_STEPS_SECS,
        CRASH_LOOP_THRESHOLD,
        CRASH_LOOP_WINDOW,
        STABLE_UPTIME_RESET,
    ))
}

#[doc(hidden)]
pub fn spawn_gateway_supervisor_with_spec(
    spec: GatewaySpawnSpec,
    status: Arc<RwLock<GatewaySupervisorSnapshot>>,
    backoff_secs: &'static [u64],
    crash_loop_threshold: usize,
    crash_loop_window: Duration,
    stable_uptime_reset: Duration,
) -> GatewaySupervisorHandle {
    let cancel = CancellationToken::new();
    let cancel_child = cancel.clone();
    let status_bg = status.clone();

    update_status(&status, |s| {
        s.supervised = true;
        s.state = GatewaySupervisorState::Starting;
        s.pid = None;
        s.url = None;
        s.last_error = None;
    });

    let task = tokio::spawn(async move {
        run_supervision_loop(
            spec,
            status_bg,
            cancel_child,
            backoff_secs,
            crash_loop_threshold,
            crash_loop_window,
            stable_uptime_reset,
        )
        .await;
    });

    GatewaySupervisorHandle {
        cancel,
        task: Some(task),
        status,
    }
}

async fn run_supervision_loop(
    spec: GatewaySpawnSpec,
    status: Arc<RwLock<GatewaySupervisorSnapshot>>,
    cancel: CancellationToken,
    backoff_secs: &[u64],
    crash_loop_threshold: usize,
    crash_loop_window: Duration,
    stable_uptime_reset: Duration,
) {
    let mut crash_timestamps: VecDeque<Instant> = VecDeque::new();
    let mut backoff_index: usize = 0;

    loop {
        if cancel.is_cancelled() {
            break;
        }

        let started_at = Instant::now();
        update_status(&status, |s| {
            s.supervised = true;
            if s.restart_count == 0 {
                s.state = GatewaySupervisorState::Starting;
            }
            s.pid = None;
        });

        let spawned = spawn_gateway_child(&spec);
        let mut child = match spawned {
            Ok(child) => child,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::gateway_supervisor",
                    %error,
                    "failed to spawn supervised gateway child; nexus daemon continues running"
                );
                let entered_crash_loop = record_failure_and_check_loop(
                    &status,
                    &mut crash_timestamps,
                    crash_loop_threshold,
                    crash_loop_window,
                    format!("Gateway spawn failed: {error}"),
                );
                if entered_crash_loop {
                    break;
                }
                if !sleep_backoff(&cancel, backoff_secs, &mut backoff_index).await {
                    break;
                }
                continue;
            }
        };

        let child_pid = child.id();
        #[cfg(any(target_os = "linux", windows))]
        let registration = child_pid.and_then(ChildRegistration::capture);
        update_status(&status, |s| {
            s.pid = child_pid;
            s.url = None;
            s.state = GatewaySupervisorState::Starting;
            s.last_error = None;
        });

        let stderr_drain = child.stderr.take().map(|stderr| {
            tokio::spawn(async move {
                let mut reader = BufReader::new(stderr).lines();
                while let Ok(Some(line)) = reader.next_line().await {
                    if !line.trim().is_empty() {
                        tracing::debug!(
                            target: "nexus::gateway_supervisor",
                            "gateway child emitted stderr line"
                        );
                    }
                }
            })
        });

        let mut marked_healthy = false;
        let exit_detail: Option<String> = loop {
            let poll_delay = tokio::time::sleep(DISCOVERY_POLL_INTERVAL);
            tokio::select! {
                _ = cancel.cancelled() => {
                    terminate_child_with_budget(&mut child, CHILD_KILL_WAIT_BUDGET).await;
                    if let Some(handle) = stderr_drain {
                        handle.abort();
                    }
                    return;
                }
                wait_res = child.wait() => {
                    let msg = match wait_res {
                        Ok(exit_status) => format!("Gateway exited unexpectedly ({exit_status})"),
                        Err(err) => format!("Gateway wait failed: {err}"),
                    };
                    break Some(msg);
                }
                _ = poll_delay => {
                    if let Some(url) = read_gateway_url_for_pid(&spec.nexus_home, child_pid) {
                        if !marked_healthy {
                            marked_healthy = true;
                            update_status(&status, |s| {
                                s.state = GatewaySupervisorState::Healthy;
                                s.url = Some(url.clone());
                                s.consecutive_failures = 0;
                                s.last_error = None;
                            });
                            tracing::info!(
                                target: "nexus::gateway_supervisor",
                                pid = ?child_pid,
                                %url,
                                "supervised gateway child healthy"
                            );
                        }
                    } else if !cfg!(windows) && !marked_healthy && started_at.elapsed() >= Duration::from_secs(2) {
                        // Child stayed alive past immediate startup even if discovery has not
                        // yet published a port (e.g. unit test fixture or slow first bind).
                        marked_healthy = true;
                        update_status(&status, |s| {
                            s.state = GatewaySupervisorState::Healthy;
                            s.consecutive_failures = 0;
                        });
                    }
                    if marked_healthy && started_at.elapsed() >= stable_uptime_reset {
                        backoff_index = 0;
                        crash_timestamps.clear();
                    }
                }
            }
        };

        #[cfg(any(target_os = "linux", windows))]
        drop(registration);
        if let Some(handle) = stderr_drain {
            handle.abort();
        }
        if cancel.is_cancelled() {
            break;
        }

        #[cfg(windows)]
        if stop_after_refusal(&status, child_pid) {
            return;
        }

        let failure_msg = exit_detail.unwrap_or_else(|| "Gateway exited unexpectedly".into());
        if marked_healthy && started_at.elapsed() >= stable_uptime_reset {
            backoff_index = 0;
            crash_timestamps.clear();
        }
        tracing::warn!(
            target: "nexus::gateway_supervisor",
            detail = %failure_msg,
            "supervised gateway child ended; nexus daemon remains healthy"
        );
        let entered_crash_loop = record_failure_and_check_loop(
            &status,
            &mut crash_timestamps,
            crash_loop_threshold,
            crash_loop_window,
            failure_msg,
        );
        if entered_crash_loop {
            tracing::error!(
                target: "nexus::gateway_supervisor",
                threshold = crash_loop_threshold,
                "supervised gateway entered crash_loop; stopping restarts while nexus daemon stays healthy"
            );
            break;
        }
        if !sleep_backoff(&cancel, backoff_secs, &mut backoff_index).await {
            break;
        }
        update_status(&status, |s| {
            s.restart_count = s.restart_count.saturating_add(1);
        });
    }
}

#[cfg(any(target_os = "linux", windows))]
static SUPERVISED_CHILD: std::sync::Mutex<Option<(u32, u64)>> = std::sync::Mutex::new(None);

#[cfg(any(target_os = "linux", windows))]
pub(super) fn supervises(pid: u32, start: u64) -> bool {
    SUPERVISED_CHILD.lock().is_ok_and(|child| *child == Some((pid, start)))
}

#[cfg(any(target_os = "linux", windows))]
struct ChildRegistration(u32, u64);

#[cfg(any(target_os = "linux", windows))]
impl ChildRegistration {
    fn capture(pid: u32) -> Option<Self> {
        let identity = nexus_common::process_ids::process_identity_for_pid(pid)?;
        let start = identity.start_time_ticks.filter(|ticks| identity.is_live && *ticks != 0)?;
        *SUPERVISED_CHILD.lock().ok()? = Some((pid, start));
        Some(Self(pid, start))
    }
}

#[cfg(any(target_os = "linux", windows))]
impl Drop for ChildRegistration {
    fn drop(&mut self) {
        if let Ok(mut child) = SUPERVISED_CHILD.lock() {
            if *child == Some((self.0, self.1)) {
                *child = None;
            }
        }
    }
}

#[cfg(any(windows, test))]
const ACCESS_REFUSED: &str = "Nexus refused Gateway access to plugin storage";

#[cfg(any(windows, test))]
pub(super) fn record_storage_refusal(status: &Arc<RwLock<GatewaySupervisorSnapshot>>, pid: u32) {
    update_status(status, |s| {
        if s.supervised && s.pid == Some(pid) && s.state == GatewaySupervisorState::Starting {
            s.last_error = Some(ACCESS_REFUSED.into());
            s.state = GatewaySupervisorState::Degraded;
            tracing::warn!(pid, "Gateway storage access refused during startup");
        }
    });
}

#[cfg(any(windows, test))]
fn stop_after_refusal(status: &Arc<RwLock<GatewaySupervisorSnapshot>>, pid: Option<u32>) -> bool {
    let mut stop = false;
    update_status(status, |s| {
        if pid.is_some() && s.pid == pid && s.last_error.as_deref() == Some(ACCESS_REFUSED) {
            s.pid = None;
            s.url = None;
            s.consecutive_failures = s.consecutive_failures.saturating_add(1);
            tracing::error!("Gateway stopped after storage access refusal; automatic restart suspended");
            stop = true;
        }
    });
    stop
}

fn spawn_gateway_child(spec: &GatewaySpawnSpec) -> std::io::Result<Child> {
    let mut cmd = Command::new(&spec.executable);
    cmd.args(&spec.args)
        .current_dir(&spec.working_dir)
        .env("NEXUS_HOME", &spec.nexus_home)
        .env("NEXUS_GATEWAY_DISCOVERY", "write")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if env::var_os("NEXUS_GATEWAY_BIND").is_none() {
        cmd.env("NEXUS_GATEWAY_BIND", "127.0.0.1");
    }
    if env::var_os("NEXUS_GATEWAY_HOST").is_none() {
        cmd.env("NEXUS_GATEWAY_HOST", "127.0.0.1");
    }
    if env::var_os("HOST").is_none() {
        cmd.env("HOST", "127.0.0.1");
    }
    #[cfg(target_os = "windows")]
    {
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    cmd.spawn()
}

fn record_failure_and_check_loop(
    status: &Arc<RwLock<GatewaySupervisorSnapshot>>,
    crash_timestamps: &mut VecDeque<Instant>,
    threshold: usize,
    window: Duration,
    error_message: String,
) -> bool {
    let now = Instant::now();
    crash_timestamps.push_back(now);
    while let Some(&front) = crash_timestamps.front() {
        if now.saturating_duration_since(front) > window {
            crash_timestamps.pop_front();
        } else {
            break;
        }
    }
    let is_loop = crash_timestamps.len() >= threshold;
    update_status(status, |s| {
        s.pid = None;
        s.consecutive_failures = s.consecutive_failures.saturating_add(1);
        s.last_error = Some(error_message);
        s.state = if is_loop {
            GatewaySupervisorState::CrashLoop
        } else {
            GatewaySupervisorState::Restarting
        };
    });
    is_loop
}

async fn sleep_backoff(
    cancel: &CancellationToken,
    backoff_secs: &[u64],
    backoff_index: &mut usize,
) -> bool {
    let secs = backoff_secs
        .get(*backoff_index)
        .copied()
        .or_else(|| backoff_secs.last().copied())
        .unwrap_or(1);
    *backoff_index = backoff_index.saturating_add(1);
    tokio::select! {
        _ = cancel.cancelled() => false,
        _ = tokio::time::sleep(Duration::from_secs(secs)) => true,
    }
}

async fn terminate_child_with_budget(child: &mut Child, budget: Duration) {
    let _ = child.start_kill();
    let _ = tokio::time::timeout(budget, child.wait()).await;
}

fn read_gateway_url_for_pid(nexus_home: &Path, expected_pid: Option<u32>) -> Option<String> {
    let raw = std::fs::read_to_string(nexus_home.join("gateway.json")).ok()?;
    let val: serde_json::Value = serde_json::from_str(&raw).ok()?;
    if let Some(pid) = expected_pid {
        if cfg!(windows) && val.get("pid").and_then(|v| v.as_u64()) != Some(u64::from(pid)) {
            return None;
        }
        if let Some(file_pid) = val.get("pid").and_then(|v| v.as_u64()) {
            if file_pid != u64::from(pid) {
                return None;
            }
        }
    }
    val.get("url")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|u| !u.is_empty())
        .map(ToString::to_string)
}

fn update_status(
    status: &Arc<RwLock<GatewaySupervisorSnapshot>>,
    f: impl FnOnce(&mut GatewaySupervisorSnapshot),
) {
    if let Ok(mut guard) = status.write() {
        f(&mut guard);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_refused_starting_child_stops_restarts() {
        let status = Arc::new(RwLock::new(GatewaySupervisorSnapshot {
            supervised: true,
            state: GatewaySupervisorState::Starting,
            pid: Some(42),
            ..Default::default()
        }));
        record_storage_refusal(&status, 43);
        assert!(!stop_after_refusal(&status, Some(42)));
        record_storage_refusal(&status, 42);
        assert!(stop_after_refusal(&status, Some(42)));
        let snapshot = status.read().unwrap();
        assert_eq!(snapshot.state, GatewaySupervisorState::Degraded);
        assert!(snapshot.last_error.is_some());
        assert_eq!(snapshot.pid, None);
    }

    #[tokio::test]
    async fn crashing_gateway_enters_crash_loop_without_panicking_or_taking_down_caller() {
        let dir = tempfile::tempdir().unwrap();
        let status = Arc::new(RwLock::new(GatewaySupervisorSnapshot::default()));
        let (exe, args) = if cfg!(target_os = "windows") {
            (
                PathBuf::from("cmd.exe"),
                vec!["/C".into(), "exit 1".into()],
            )
        } else {
            (PathBuf::from("/bin/sh"), vec!["-c".into(), "exit 1".into()])
        };
        let spec = GatewaySpawnSpec {
            executable: exe,
            args,
            working_dir: dir.path().to_path_buf(),
            nexus_home: dir.path().to_path_buf(),
        };
        static ZERO_BACKOFF: &[u64] = &[0];
        let handle = spawn_gateway_supervisor_with_spec(
            spec,
            status.clone(),
            ZERO_BACKOFF,
            3,
            Duration::from_secs(60),
            Duration::from_secs(30),
        );

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let snap = handle.snapshot();
            if snap.state == GatewaySupervisorState::CrashLoop {
                assert_eq!(snap.supervised, true);
                assert_eq!(snap.consecutive_failures, 3);
                assert!(snap.last_error.is_some());
                break;
            }
            assert!(
                Instant::now() < deadline,
                "gateway supervisor did not reach crash_loop: {snap:?}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        handle.shutdown_with_budget(Duration::from_secs(1)).await;
        assert_eq!(
            status.read().unwrap().state,
            GatewaySupervisorState::Stopped
        );
    }
}

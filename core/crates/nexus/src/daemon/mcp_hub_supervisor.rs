//! Supervised MCP Hub child lifecycle owned by `nexus daemon run`.
//!
//! On a fresh home without systemd or Lens, `nexus daemon run` starts and watches the enabled
//! `mcp.hub` plugin binary (`nexus-mcp-hub run`) directly so `<state_dir>/hub.json` and
//! `<state_dir>/hub.sock` are ready before the first agent create or tool list.
//!
//! Whenever `hub.lock` is already held or the plugin's systemd user unit is active, this
//! supervisor steps aside immediately so exactly one Hub runs — never two.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use tokio::process::{Child, Command};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::cli::plugin_registry::{find_enabled_mcp_hub_plugin, McpHubPluginInfo};
use crate::daemon::handle_binding::is_mcp_hub_lock_held;
use crate::daemon::mcp_hub_client::is_live_hub_reachable_for_cutover;

const BACKOFF_STEPS_SECS: &[u64] = &[1, 2, 5, 15, 30];
const CRASH_LOOP_THRESHOLD: usize = 5;
const CRASH_LOOP_WINDOW: Duration = Duration::from_secs(300);
const STABLE_UPTIME_RESET: Duration = Duration::from_secs(30);
const READY_POLL_INTERVAL: Duration = Duration::from_millis(100);
const CHILD_KILL_WAIT_BUDGET: Duration = Duration::from_millis(1_500);

#[cfg(target_os = "windows")]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpHubSupervisorState {
    Starting,
    Healthy,
    Restarting,
    External,
    CrashLoop,
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpHubSupervisorSnapshot {
    pub state: McpHubSupervisorState,
    pub pid: Option<u32>,
    pub restart_count: u32,
    pub last_error: Option<String>,
}

impl Default for McpHubSupervisorSnapshot {
    fn default() -> Self {
        Self {
            state: McpHubSupervisorState::Starting,
            pid: None,
            restart_count: 0,
            last_error: None,
        }
    }
}

pub struct McpHubSupervisorHandle {
    nexus_home: PathBuf,
    status: Arc<RwLock<McpHubSupervisorSnapshot>>,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl McpHubSupervisorHandle {
    pub fn snapshot(&self) -> McpHubSupervisorSnapshot {
        self.status
            .read()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    /// Wait up to `timeout` for the Hub IPC socket and `hub.json` to report ready.
    /// Returns early with a clear error if the supervised child enters `CrashLoop` or stops.
    pub async fn wait_initial_ready(&self, timeout: Duration) -> Result<(), String> {
        let deadline = Instant::now() + timeout;
        loop {
            if is_live_hub_reachable_for_cutover(&self.nexus_home).await {
                return Ok(());
            }
            let snap = self.snapshot();
            match snap.state {
                McpHubSupervisorState::External => {
                    // External/systemd owner took over; give it the remaining budget to answer.
                }
                McpHubSupervisorState::CrashLoop | McpHubSupervisorState::Stopped => {
                    let reason = snap
                        .last_error
                        .unwrap_or_else(|| "MCP Hub process exited before becoming ready".into());
                    return Err(format!("MCP Hub failed to start: {reason}"));
                }
                _ => {}
            }
            if Instant::now() >= deadline {
                let detail = snap
                    .last_error
                    .map(|e| format!(" ({e})"))
                    .unwrap_or_default();
                return Err(format!(
                    "MCP Hub did not become ready within {}s{detail}",
                    timeout.as_secs()
                ));
            }
            tokio::time::sleep(READY_POLL_INTERVAL).await;
        }
    }

    pub async fn shutdown_with_budget(mut self, budget: Duration) {
        self.cancel.cancel();
        // Dropping a JoinHandle detaches its task. Abort on timeout so the
        // supervised Child is dropped even if a readiness probe is still pending.
        if tokio::time::timeout(budget, &mut self.task).await.is_err() {
            self.task.abort();
            tracing::warn!(
                target: "nexus::mcp_hub",
                "MCP Hub supervisor shutdown exceeded remaining budget; aborting"
            );
        }
    }
}

/// Returns `true` when the given systemd user unit is actively running.
/// Returns `false` on non-Unix platforms or when `systemctl` is absent/unavailable.
fn systemd_unit_active(unit: &str) -> bool {
    #[cfg(unix)]
    {
        if unit.trim().is_empty() {
            return false;
        }
        std::process::Command::new("systemctl")
            .args(["--user", "is-active", "--quiet", unit])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
    }
    #[cfg(not(unix))]
    {
        let _ = unit;
        false
    }
}

/// Start supervising the enabled `mcp.hub` plugin binary when no external Hub (`hub.lock`) or
/// systemd user unit already owns it. Returns `None` if no `mcp.hub` plugin is enabled, its
/// binary is missing/unverified, or an external/systemd instance is already running.
pub fn spawn_mcp_hub_supervisor(nexus_home: PathBuf) -> Option<McpHubSupervisorHandle> {
    let info = find_enabled_mcp_hub_plugin(&nexus_home)?;
    spawn_mcp_hub_supervisor_for_plugin(nexus_home, info)
}

pub(crate) fn spawn_mcp_hub_supervisor_for_plugin(
    nexus_home: PathBuf,
    info: McpHubPluginInfo,
) -> Option<McpHubSupervisorHandle> {
    let binary = info.binary?;
    if !binary.is_file() {
        tracing::warn!(
            target: "nexus::mcp_hub",
            plugin_id = %info.plugin_id,
            binary = %binary.display(),
            "enabled mcp.hub plugin binary is missing; skipping daemon supervision"
        );
        return None;
    }
    if is_mcp_hub_lock_held(&info.state_dir) {
        tracing::info!(
            target: "nexus::mcp_hub",
            state_dir = %info.state_dir.display(),
            "external MCP Hub already holds hub.lock; daemon will not start a second instance"
        );
        return None;
    }
    if systemd_unit_active(&info.systemd_unit) {
        tracing::info!(
            target: "nexus::mcp_hub",
            unit = %info.systemd_unit,
            "systemd MCP Hub unit is active; daemon will not start a second instance"
        );
        return None;
    }

    let status = Arc::new(RwLock::new(McpHubSupervisorSnapshot::default()));
    let cancel = CancellationToken::new();
    let task_home = nexus_home.clone();
    let task_status = Arc::clone(&status);
    let task_cancel = cancel.clone();
    let state_dir = info.state_dir;
    let systemd_unit = info.systemd_unit;

    let task = tokio::spawn(async move {
        let mut recent_failures: Vec<Instant> = Vec::new();
        let mut restart_count: u32 = 0;

        loop {
            if task_cancel.is_cancelled() {
                update_status(&task_status, |s| {
                    s.state = McpHubSupervisorState::Stopped;
                    s.pid = None;
                });
                break;
            }
            if is_mcp_hub_lock_held(&state_dir) || systemd_unit_active(&systemd_unit) {
                tracing::info!(
                    target: "nexus::mcp_hub",
                    unit = %systemd_unit,
                    state_dir = %state_dir.display(),
                    "external/systemd MCP Hub owns state dir; supervisor stepping aside"
                );
                update_status(&task_status, |s| {
                    s.state = McpHubSupervisorState::External;
                    s.pid = None;
                });
                break;
            }

            let started_at = Instant::now();
            match spawn_hub_child(&binary, &task_home, &state_dir) {
                Ok(mut child) => {
                    let pid = child.id();
                    update_status(&task_status, |s| {
                        s.state = McpHubSupervisorState::Starting;
                        s.pid = pid;
                        s.restart_count = restart_count;
                    });
                    tracing::info!(
                        target: "nexus::mcp_hub",
                        pid = ?pid,
                        binary = %binary.display(),
                        state_dir = %state_dir.display(),
                        "spawned daemon-supervised MCP Hub"
                    );

                    let mut marked_healthy = false;
                    let exit_status = loop {
                        tokio::select! {
                            _ = task_cancel.cancelled() => {
                                terminate_child_with_budget(&mut child, CHILD_KILL_WAIT_BUDGET).await;
                                update_status(&task_status, |s| {
                                    s.state = McpHubSupervisorState::Stopped;
                                    s.pid = None;
                                });
                                return;
                            }
                            wait = child.wait() => break wait,
                            _ = tokio::time::sleep(READY_POLL_INTERVAL), if !marked_healthy => {
                                if is_live_hub_reachable_for_cutover(&task_home).await {
                                    marked_healthy = true;
                                    update_status(&task_status, |s| {
                                        s.state = McpHubSupervisorState::Healthy;
                                        s.pid = pid;
                                        s.last_error = None;
                                    });
                                }
                            }
                        }
                    };

                    if started_at.elapsed() >= STABLE_UPTIME_RESET {
                        recent_failures.clear();
                    }
                    // If an external/systemd instance took the lock right as our child lost the
                    // race, step aside cleanly instead of counting a crash-loop failure.
                    if is_mcp_hub_lock_held(&state_dir) || systemd_unit_active(&systemd_unit) {
                        update_status(&task_status, |s| {
                            s.state = McpHubSupervisorState::External;
                            s.pid = None;
                        });
                        break;
                    }
                    let err_text = match exit_status {
                        Ok(code) => format!("exited with status {code}"),
                        Err(err) => format!("wait failed: {err}"),
                    };
                    tracing::warn!(
                        target: "nexus::mcp_hub",
                        error = %err_text,
                        "daemon-supervised MCP Hub stopped unexpectedly"
                    );
                    update_status(&task_status, |s| {
                        s.pid = None;
                        s.last_error = Some(err_text);
                    });
                }
                Err(err) => {
                    let msg = format!("failed to spawn {}: {err}", binary.display());
                    tracing::warn!(target: "nexus::mcp_hub", error = %msg);
                    update_status(&task_status, |s| {
                        s.pid = None;
                        s.last_error = Some(msg);
                    });
                }
            }

            let now = Instant::now();
            recent_failures.retain(|t| now.saturating_duration_since(*t) <= CRASH_LOOP_WINDOW);
            recent_failures.push(now);
            if recent_failures.len() >= CRASH_LOOP_THRESHOLD {
                update_status(&task_status, |s| {
                    s.state = McpHubSupervisorState::CrashLoop;
                    s.pid = None;
                });
                break;
            }
            restart_count = restart_count.saturating_add(1);
            let idx = recent_failures
                .len()
                .saturating_sub(1)
                .min(BACKOFF_STEPS_SECS.len() - 1);
            let delay = Duration::from_secs(BACKOFF_STEPS_SECS[idx]);
            update_status(&task_status, |s| {
                s.state = McpHubSupervisorState::Restarting;
                s.restart_count = restart_count;
            });
            tokio::select! {
                _ = task_cancel.cancelled() => {
                    update_status(&task_status, |s| {
                        s.state = McpHubSupervisorState::Stopped;
                        s.pid = None;
                    });
                    break;
                }
                _ = tokio::time::sleep(delay) => {}
            }
        }
    });

    Some(McpHubSupervisorHandle {
        nexus_home,
        status,
        cancel,
        task,
    })
}

fn spawn_hub_child(binary: &Path, nexus_home: &Path, state_dir: &Path) -> std::io::Result<Child> {
    let mut cmd = Command::new(binary);
    cmd.args([
        "--nexus-home",
        &nexus_home.to_string_lossy(),
        "--state-dir",
        &state_dir.to_string_lossy(),
        "run",
    ])
    .env("NEXUS_HOME", nexus_home)
    .env("NEXUS_HUB_CHANNEL", nexus_common::read_packaged_release_channel())
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .kill_on_drop(true);
    #[cfg(target_os = "windows")]
    cmd.creation_flags(CREATE_NO_WINDOW);
    // Stop can arrive before the daemon has armed its shutdown handler. In
    // that case no Rust destructor runs. Only bind our own child, never a
    // service or an existing Hub discovered through the lock.
    #[cfg(target_os = "linux")]
    {
        let parent = std::process::id() as libc::pid_t;
        // SAFETY: only direct kernel calls and errno handling between fork and exec.
        unsafe {
            cmd.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                // The parent may have exited between fork and prctl.
                if libc::getppid() != parent {
                    return Err(std::io::Error::from_raw_os_error(libc::ESRCH));
                }
                Ok(())
            });
        }
    }
    cmd.spawn()
}

async fn terminate_child_with_budget(child: &mut Child, budget: Duration) {
    let _ = child.start_kill();
    let _ = tokio::time::timeout(budget, child.wait()).await;
}

fn update_status(
    status: &Arc<RwLock<McpHubSupervisorSnapshot>>,
    f: impl FnOnce(&mut McpHubSupervisorSnapshot),
) {
    if let Ok(mut guard) = status.write() {
        f(&mut guard);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    #[cfg(unix)]
    use std::os::unix::io::AsRawFd;

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn supervised_hub_exits_if_parent_stops_before_shutdown_is_armed() {
        const FIXTURE: &str = "NEXUS_TEST_HUB_PARENT_DIR";
        if let Some(dir) = std::env::var_os(FIXTURE) {
            let home = PathBuf::from(dir);
            let child = spawn_hub_child(&home.join("hub"), &home, &home).unwrap();
            fs::write(home.join("pid"), child.id().unwrap().to_string()).unwrap();
            // Simulate early daemon termination without dropping the Child.
            std::process::exit(0);
        }
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let hub = dir.path().join("hub");
        fs::write(&hub, "#!/bin/sh\nexec /bin/sleep 30\n").unwrap();
        fs::set_permissions(&hub, fs::Permissions::from_mode(0o700)).unwrap();
        let status = Command::new(std::env::current_exe().unwrap())
            .arg("supervised_hub_exits_if_parent_stops_before_shutdown_is_armed")
            .env(FIXTURE, dir.path())
            .status().await.unwrap();
        assert!(status.success());
        let pid = fs::read_to_string(dir.path().join("pid")).unwrap();
        let exe = PathBuf::from(format!("/proc/{pid}/exe"));
        tokio::time::timeout(Duration::from_secs(2), async {
            while exe.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("Hub outlived its parent");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn exhausted_shutdown_budget_does_not_detach_a_stalled_hub_child() {
        let child = Command::new("/bin/sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        // Hold the child across a stalled readiness probe, outside the cancellation select.
        let task = tokio::spawn(async move {
            let _child = child;
            std::future::pending::<()>().await;
        });
        let handle = McpHubSupervisorHandle {
            nexus_home: PathBuf::new(),
            status: Arc::new(RwLock::new(McpHubSupervisorSnapshot::default())),
            cancel: CancellationToken::new(),
            task,
        };
        handle.shutdown_with_budget(Duration::ZERO).await;
        let exe = PathBuf::from(format!("/proc/{pid}/exe"));
        tokio::time::timeout(Duration::from_secs(2), async {
            while exe.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("supervisor left the Hub child running");
    }

    #[tokio::test]
    async fn supervisor_steps_aside_when_hub_lock_already_held() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("mcp-hub");
        fs::create_dir_all(&state_dir).unwrap();
        let fake_bin = dir.path().join("nexus-mcp-hub");
        fs::write(&fake_bin, b"#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let lock_file = fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(state_dir.join("hub.lock"))
            .unwrap();
        #[cfg(unix)]
        {
            let rc = unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
            assert_eq!(rc, 0, "acquire exclusive hub.lock");
        }
        #[cfg(windows)]
        {
            fs::write(
                state_dir.join("hub.json"),
                serde_json::json!({"pid": std::process::id()}).to_string(),
            )
            .unwrap();
            assert!(!is_mcp_hub_lock_held(&state_dir));
            lock_file.try_lock().unwrap();
        }
        let info = McpHubPluginInfo {
            plugin_id: "mcp-hub".into(),
            state_dir: state_dir.clone(),
            binary: Some(fake_bin),
            discovery_path: state_dir.join("hub.json"),
            ipc_socket_path: state_dir.join("hub.sock"),
            systemd_unit: String::new(),
        };
        let handle = spawn_mcp_hub_supervisor_for_plugin(dir.path().to_path_buf(), info);
        #[cfg(any(unix, windows))]
        assert!(
            handle.is_none(),
            "supervisor must not spawn a second Hub when hub.lock is already held"
        );
        drop(lock_file);
        #[cfg(windows)]
        assert!(!is_mcp_hub_lock_held(&state_dir));
    }
}

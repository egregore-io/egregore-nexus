#![cfg_attr(target_os = "windows", windows_subsystem = "windows")]

//! Native per-user background service and system tray host for Nexus (`nexus-tray`).
//!
//! On Windows this single console-free (`windows_subsystem = "windows"`) process:
//! - enforces single-instance ownership per `NEXUS_HOME` via a named Windows mutex;
//! - supervises sibling `nexus.exe daemon run` (hidden via `CREATE_NO_WINDOW`) with bounded
//!   restart backoff, staying alive with an outline icon if Nexus fails to start so the user can
//!   always restart Nexus or view logs;
//! - subscribes to the daemon's `live.subscribe` event stream (`live.agent_status`,
//!   `live.question`, `live.settled`) and reads `agents.roster` once on connect/reconnect and on
//!   live events (zero polling timers);
//! - renders the approved Icon B (4 states, dark/light taskbar aware via `SystemUsesLightTheme`,
//!   restored on `TaskbarCreated`), Menu B, and Quit B (`Keep Nexus running` / `Quit when they are
//!   done` / `Quit now`);
//! - responds to `--stop` and `--restart` signals from installers and Lens.

use std::collections::VecDeque;
use std::env;
use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::process::{ExitCode, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nexus::daemon::daemon_ipc::{
    call_daemon_ipc, read_daemon_ipc_endpoint, read_daemon_pid, tray_service_caller,
};
use nexus::tray_model::{
    evaluate_quit_request, parse_roster_snapshot, should_complete_deferred_quit, DaemonRunState,
    QuitDecision, TraySnapshot,
};
#[cfg(target_os = "windows")]
use nexus::tray_model::{
    build_menu, tray_mutex_name, tray_restart_event_name, tray_stop_event_name, LensOpenTarget,
    TrayAction, TrayIconState, TrayMenuItem,
};
use nexus_contracts::{DaemonIpcCall, DaemonIpcRequest, DAEMON_IPC_PROTOCOL_VERSION};
use serde_json::json;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, Notify};

const BACKOFF_STEPS_SECS: &[u64] = &[1, 2, 5, 15, 30];
const CRASH_LOOP_THRESHOLD: usize = 5;
const CRASH_LOOP_WINDOW: Duration = Duration::from_secs(300);
const STABLE_UPTIME_RESET: Duration = Duration::from_secs(30);
const GRACEFUL_DRAIN_BUDGET: Duration = Duration::from_secs(5);
const STARTUP_READINESS_TIMEOUT: Duration = Duration::from_secs(30);
const IPC_CALL_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_IPC_FRAME_BYTES: usize = 4 * 1024 * 1024;
const EVENT_COALESCE_DELAY: Duration = Duration::from_millis(50);

#[cfg(target_os = "windows")]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

#[derive(Debug, Clone, PartialEq, Eq)]
enum TrayMode {
    Run,
    SignalStop,
    SignalRestart,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TrayConfig {
    mode: TrayMode,
    nexus_home: PathBuf,
    daemon_bin: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DaemonIdentity {
    path: PathBuf,
    token: String,
    boot_id: String,
}

#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
#[derive(Debug, Clone, PartialEq, Eq)]
struct ConfirmDialogSpec {
    window_title: &'static str,
    title: String,
    body: String,
    agent_lines: Vec<String>,
    overflow_line: Option<String>,
    keep_label: &'static str,
    wait_label: Option<&'static str>,
    confirm_label: &'static str,
}

#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
fn build_quit_confirmation(snapshot: &TraySnapshot) -> ConfirmDialogSpec {
    if !snapshot.daemon_state.is_running() && !snapshot.daemon_state.is_starting() {
        return ConfirmDialogSpec {
            window_title: "Quit Nexus",
            title: "Quit Nexus?".into(),
            body: "Nexus is not running. Close the Nexus background tray?".into(),
            agent_lines: Vec::new(),
            overflow_line: None,
            keep_label: "Keep Nexus running",
            wait_label: None,
            confirm_label: "Quit now",
        };
    }
    match evaluate_quit_request(snapshot) {
        QuitDecision::QuitImmediately => ConfirmDialogSpec {
            window_title: "Quit Nexus",
            title: "Quit Nexus?".into(),
            body: "No agents are working right now. Nexus will stop running in the background until you start it again.".into(),
            agent_lines: Vec::new(),
            overflow_line: None,
            keep_label: "Keep Nexus running",
            wait_label: None,
            confirm_label: "Quit now",
        },
        QuitDecision::Prompt(prompt) => ConfirmDialogSpec {
            window_title: "Quit Nexus",
            title: prompt.title,
            body: prompt.body,
            agent_lines: prompt.agent_lines,
            overflow_line: prompt.overflow_line,
            keep_label: prompt.keep_label,
            wait_label: Some(prompt.wait_label),
            confirm_label: prompt.quit_now_label,
        },
    }
}

#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
fn build_quit_now_confirmation(snapshot: &TraySnapshot) -> ConfirmDialogSpec {
    let mut spec = build_quit_confirmation(snapshot);
    spec.wait_label = None;
    spec
}

#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
fn build_restart_confirmation(snapshot: &TraySnapshot) -> ConfirmDialogSpec {
    if !snapshot.daemon_state.is_running() && !snapshot.daemon_state.is_starting() {
        return ConfirmDialogSpec {
            window_title: "Restart Nexus",
            title: "Restart Nexus?".into(),
            body: "Nexus is not running. Start Nexus in the background now?".into(),
            agent_lines: Vec::new(),
            overflow_line: None,
            keep_label: "Keep Nexus running",
            wait_label: None,
            confirm_label: "Restart Nexus",
        };
    }
    if snapshot.activity_known && snapshot.working_agents.is_empty() {
        return ConfirmDialogSpec {
            window_title: "Restart Nexus",
            title: "Restart Nexus?".into(),
            body: "No agents are working right now. Nexus will stop and start again in the background.".into(),
            agent_lines: Vec::new(),
            overflow_line: None,
            keep_label: "Keep Nexus running",
            wait_label: None,
            confirm_label: "Restart Nexus",
        };
    }
    if !snapshot.activity_known {
        return ConfirmDialogSpec {
            window_title: "Restart Nexus",
            title: "Could not verify whether agents are still working".into(),
            body: "Nexus did not respond in time. If you restart it now, any running agents stop in the middle of their work.".into(),
            agent_lines: Vec::new(),
            overflow_line: None,
            keep_label: "Keep Nexus running",
            wait_label: None,
            confirm_label: "Restart Nexus",
        };
    }
    let count = snapshot.working_agents.len();
    let title = if count == 1 {
        "1 agent is still working".into()
    } else {
        format!("{count} agents are still working")
    };
    let body = if count == 1 {
        "Nexus runs it. If you restart it now, it stops in the middle of its work.".into()
    } else {
        "Nexus runs them. If you restart it now, they stop in the middle of their work.".into()
    };
    let agent_lines: Vec<String> = snapshot
        .working_agents
        .iter()
        .take(nexus::tray_model::MAX_QUIT_DIALOG_AGENTS)
        .map(nexus::tray_model::WorkingAgent::display_line)
        .collect();
    let overflow_line = if count > nexus::tray_model::MAX_QUIT_DIALOG_AGENTS {
        Some(format!(
            "and {} more",
            count - nexus::tray_model::MAX_QUIT_DIALOG_AGENTS
        ))
    } else {
        None
    };
    ConfirmDialogSpec {
        window_title: "Restart Nexus",
        title,
        body,
        agent_lines,
        overflow_line,
        keep_label: "Keep Nexus running",
        wait_label: None,
        confirm_label: "Restart Nexus",
    }
}

#[derive(Debug, Default)]
struct TraySharedState {
    snapshot: TraySnapshot,
    daemon_identity: Option<DaemonIdentity>,
    child_gen: u64,
    child_ready_at: Option<(u64, Instant)>,
    live_event_seq: u64,
    deferred_quit_gen: u64,
    deferred_quit_identity: Option<DaemonIdentity>,
}

fn should_reset_crash_history(ready_at: Option<Instant>, now: Instant) -> bool {
    ready_at.is_some_and(|t| now.saturating_duration_since(t) >= STABLE_UPTIME_RESET)
}

impl TraySharedState {
    fn begin_child_launch(&mut self) -> u64 {
        self.child_gen = self.child_gen.wrapping_add(1);
        self.child_ready_at = None;
        self.snapshot.daemon_state = DaemonRunState::Starting;
        self.on_disconnect_or_restart();
        self.child_gen
    }

    fn take_child_ready_at(&mut self, expected_child_gen: u64) -> Option<Instant> {
        match self.child_ready_at.take() {
            Some((gen, ready_at)) if gen == expected_child_gen => Some(ready_at),
            _ => None,
        }
    }

    fn note_live_event(&mut self) -> u64 {
        self.live_event_seq = self.live_event_seq.wrapping_add(1);
        self.live_event_seq
    }

    fn arm_deferred_quit(
        &mut self,
        expected_identity: &DaemonIdentity,
    ) -> Option<(u64, DaemonIdentity)> {
        if !self.snapshot.daemon_state.is_running() {
            return None;
        }
        if self.daemon_identity.as_ref() != Some(expected_identity) {
            return None;
        }
        self.deferred_quit_gen = self.deferred_quit_gen.wrapping_add(1);
        self.snapshot.quit_when_done = true;
        self.deferred_quit_identity = Some(expected_identity.clone());
        Some((self.deferred_quit_gen, expected_identity.clone()))
    }

    fn cancel_deferred_quit(&mut self) {
        self.deferred_quit_gen = self.deferred_quit_gen.wrapping_add(1);
        self.snapshot.quit_when_done = false;
        self.deferred_quit_identity = None;
    }

    fn on_disconnect_or_restart(&mut self) {
        self.live_event_seq = self.live_event_seq.wrapping_add(1);
        self.snapshot.activity_known = false;
        self.snapshot.working_agents.clear();
        self.snapshot.needs_you.clear();
        self.daemon_identity = None;
        // Preserve `child_ready_at` until the supervisor finishes exit accounting for the current
        // child (`take_child_ready_at` / `begin_child_launch`) so a stream EOF arriving right before
        // `child.wait()` does not erase stable uptime earned by this child.
        self.cancel_deferred_quit();
    }

    fn pending_deferred_quit(&self) -> Option<(u64, DaemonIdentity)> {
        if !self.snapshot.quit_when_done {
            return None;
        }
        let identity = self.deferred_quit_identity.clone()?;
        Some((self.deferred_quit_gen, identity))
    }

    fn apply_roster_if_current(
        &mut self,
        seq_before: u64,
        live_identity: Option<DaemonIdentity>,
        roster: Option<nexus::tray_model::RosterSnapshot>,
    ) -> bool {
        if self.live_event_seq != seq_before {
            return false;
        }
        if let Some(id) = live_identity {
            if self.daemon_identity.as_ref() != Some(&id) {
                self.cancel_deferred_quit();
                self.daemon_identity = Some(id);
            }
        }
        match roster {
            Some(r) => {
                self.snapshot.daemon_state = DaemonRunState::Running;
                self.snapshot.activity_known = true;
                self.snapshot.working_agents = r.working_agents;
                self.snapshot.needs_you = r.needs_you;
                if self.daemon_identity.is_some()
                    && self
                        .child_ready_at
                        .is_none_or(|(gen, _)| gen != self.child_gen)
                {
                    self.child_ready_at = Some((self.child_gen, Instant::now()));
                }
            }
            None => {
                self.snapshot.activity_known = false;
            }
        }
        true
    }

    fn can_execute_deferred_quit(
        &self,
        expected_gen: u64,
        expected_identity: &DaemonIdentity,
        live_identity: Option<&DaemonIdentity>,
        seq_before: u64,
    ) -> bool {
        self.live_event_seq == seq_before
            && self.snapshot.quit_when_done
            && self.deferred_quit_gen == expected_gen
            && self.deferred_quit_identity.as_ref() == Some(expected_identity)
            && live_identity == Some(expected_identity)
            && should_complete_deferred_quit(&self.snapshot)
    }
}

enum SupervisorCmd {
    Start,
    Restart,
    StopAndExit,
    FetchFreshSnapshot(std::sync::mpsc::SyncSender<(TraySnapshot, Option<DaemonIdentity>)>),
    ExecuteDeferredQuit {
        expected_gen: u64,
        expected_identity: DaemonIdentity,
    },
}

fn default_nexus_home() -> PathBuf {
    if let Some(raw) = env::var_os("NEXUS_HOME") {
        if !raw.to_string_lossy().trim().is_empty() {
            return PathBuf::from(raw);
        }
    }
    let home = env::var_os("USERPROFILE")
        .or_else(|| env::var_os("HOME"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    home.join(".nexus")
}

fn sibling_daemon_binary(current_exe: &Path) -> PathBuf {
    let dir = current_exe.parent().unwrap_or_else(|| Path::new("."));
    let name = if cfg!(target_os = "windows") {
        "nexus.exe"
    } else {
        "nexus"
    };
    dir.join(name)
}

fn parse_args<I, S>(args: I, current_exe: &Path) -> Result<TrayConfig, String>
where
    I: IntoIterator<Item = S>,
    S: Into<OsString>,
{
    let mut mode = TrayMode::Run;
    let mut nexus_home: Option<PathBuf> = None;
    let mut daemon_bin: Option<PathBuf> = None;

    let mut iter = args.into_iter().map(Into::into);
    while let Some(arg) = iter.next() {
        let text = arg.to_string_lossy();
        match text.as_ref() {
            "--nexus-home" => {
                let value = iter
                    .next()
                    .ok_or_else(|| "--nexus-home requires a path".to_string())?;
                nexus_home = Some(PathBuf::from(value));
            }
            "--daemon-bin" => {
                let value = iter
                    .next()
                    .ok_or_else(|| "--daemon-bin requires a path".to_string())?;
                daemon_bin = Some(PathBuf::from(value));
            }
            "--stop" => {
                mode = TrayMode::SignalStop;
            }
            "--restart" => {
                mode = TrayMode::SignalRestart;
            }
            other => {
                return Err(format!("unrecognized nexus-tray argument: {other}"));
            }
        }
    }

    Ok(TrayConfig {
        mode,
        nexus_home: nexus_home.unwrap_or_else(default_nexus_home),
        daemon_bin: daemon_bin.unwrap_or_else(|| sibling_daemon_binary(current_exe)),
    })
}

fn build_service_path(daemon_bin: &Path, existing_path: Option<OsString>) -> OsString {
    let mut entries: Vec<PathBuf> = Vec::new();
    if let Some(bin_dir) = daemon_bin.parent() {
        entries.push(bin_dir.to_path_buf());
        if let Some(runtime_root) = bin_dir.parent() {
            for candidate in ["node-runtime", "node"] {
                let sibling_node = runtime_root.join(candidate);
                if sibling_node.is_dir() {
                    entries.push(sibling_node);
                }
            }
        }
    }
    if let Some(existing) = existing_path {
        for dir in env::split_paths(&existing) {
            if !entries.iter().any(|seen| seen == &dir) {
                entries.push(dir);
            }
        }
    }
    env::join_paths(entries).unwrap_or_default()
}

fn open_daemon_log(nexus_home: &Path) -> io::Result<fs::File> {
    fs::create_dir_all(nexus_home)?;
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(nexus_home.join("daemon.log"))
}

#[cfg(target_os = "windows")]
fn installed_lens() -> Option<PathBuf> {
    use std::os::windows::{ffi::OsStringExt, fs::MetadataExt};
    use windows_sys::Win32::{
        Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT,
        UI::Shell::{SHGetFolderPathW, CSIDL_LOCAL_APPDATA},
    };
    let mut local = [0u16; 260];
    // SAFETY: current user, MAX_PATH output buffer, no directory creation.
    if unsafe {
        SHGetFolderPathW(std::ptr::null_mut(), CSIDL_LOCAL_APPDATA as i32,
            std::ptr::null_mut(), 0, local.as_mut_ptr())
    } != 0 {
        return None;
    }
    let end = local.iter().position(|&c| c == 0)?;
    let mut path = PathBuf::from(std::ffi::OsString::from_wide(&local[..end]));
    if !path.is_absolute() {
        return None;
    }
    for component in ["Programs", "Egregore Lens", "egregore-lens.exe"] {
        path.push(component);
        if path.symlink_metadata().ok()?.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return None;
        }
    }
    path.is_file().then_some(path)
}

#[cfg(target_os = "windows")]
fn lens_command(exe: &Path) -> io::Result<std::process::Command> {
    use std::os::windows::{
        ffi::OsStringExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    };
    use windows_sys::Win32::{
        Security::{TOKEN_DUPLICATE, TOKEN_QUERY},
        System::{
            Environment::ExpandEnvironmentStringsForUserW,
            Threading::{GetCurrentProcess, OpenProcessToken},
        },
    };

    // Read the signed-in user's profile. Even an allowlisted variable such as
    // PATH must not be copied from the process that started the tray.
    let mut raw = std::ptr::null_mut();
    // SAFETY: the process pseudo-handle is valid and raw is writable.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY | TOKEN_DUPLICATE, &mut raw) }
        == 0
    {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: OpenProcessToken returned an owned handle.
    let token = unsafe { OwnedHandle::from_raw_handle(raw) };
    let mut cmd = std::process::Command::new(exe);
    cmd.env_clear();
    let mut value = vec![0u16; 32768];
    for key in [
        "SystemRoot",
        "WINDIR",
        "USERPROFILE",
        "APPDATA",
        "LOCALAPPDATA",
        "TEMP",
        "TMP",
        "USERNAME",
        "USERDOMAIN",
        "ProgramData",
        "ProgramFiles",
        "ProgramFiles(x86)",
        "HOMEDRIVE",
        "HOMEPATH",
        "PATH",
        "PATHEXT",
        "ComSpec",
    ] {
        let name: Vec<u16> = format!("%{key}%").encode_utf16().chain([0]).collect();
        // SAFETY: the token remains held, name is terminated and value has
        // the stated capacity in UTF-16 code units.
        if unsafe {
            ExpandEnvironmentStringsForUserW(
                token.as_raw_handle(),
                name.as_ptr(),
                value.as_mut_ptr(),
                value.len() as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        let end = value
            .iter()
            .position(|&c| c == 0)
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidData))?;
        if end != 0 && value[..end] != name[..name.len() - 1] {
            cmd.env(key, OsString::from_wide(&value[..end]));
        }
    }
    cmd.current_dir(exe.parent().expect("installed absolute path"))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    Ok(cmd)
}

fn read_daemon_identity(nexus_home: &Path) -> Option<DaemonIdentity> {
    let ep = read_daemon_ipc_endpoint(nexus_home)?;
    if ep.daemon_boot_id.trim().is_empty() || ep.token.trim().is_empty() {
        return None;
    }
    Some(DaemonIdentity {
        path: ep.path,
        token: ep.token,
        boot_id: ep.daemon_boot_id,
    })
}

async fn fetch_roster_once(nexus_home: &Path) -> Option<nexus::tray_model::RosterSnapshot> {
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: String::new(),
        request_id: format!("tray-roster-{}", uuid::Uuid::new_v4()),
        caller: Some(tray_service_caller()),
        call: DaemonIpcCall::Query {
            method: "agents.roster".into(),
            params: json!({}),
        },
    };
    let resp = call_daemon_ipc(nexus_home, req, IPC_CALL_TIMEOUT)
        .await
        .ok()?;
    if resp.error.is_some() {
        return None;
    }
    let result = resp.result.as_ref()?;
    parse_roster_snapshot(result)
}

async fn request_daemon_shutdown(nexus_home: &Path, pid: Option<u32>) -> bool {
    let Some(resolved_pid) = pid.or_else(|| read_daemon_pid(nexus_home)) else {
        return false;
    };
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: String::new(),
        request_id: format!("tray-stop-{}", uuid::Uuid::new_v4()),
        caller: Some(tray_service_caller()),
        call: DaemonIpcCall::Query {
            method: "local.daemon.shutdown".into(),
            params: json!({ "processId": resolved_pid, "userInitiated": true }),
        },
    };
    call_daemon_ipc(nexus_home, req, IPC_CALL_TIMEOUT)
        .await
        .map(|r| r.error.is_none())
        .unwrap_or(false)
}

async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, payload: &[u8]) -> io::Result<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "frame too large"))?;
    writer.write_all(&len.to_be_bytes()).await?;
    writer.write_all(payload).await?;
    writer.flush().await
}

async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<Vec<u8>> {
    let mut head = [0u8; 4];
    reader.read_exact(&mut head).await?;
    let len = u32::from_be_bytes(head) as usize;
    if len == 0 || len > MAX_IPC_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid IPC frame length",
        ));
    }
    let mut body = vec![0u8; len];
    reader.read_exact(&mut body).await?;
    Ok(body)
}

#[cfg(unix)]
async fn connect_daemon_stream(path: &Path) -> io::Result<tokio::net::UnixStream> {
    tokio::net::UnixStream::connect(path).await
}

#[cfg(windows)]
async fn connect_daemon_stream(
    path: &Path,
) -> io::Result<tokio::net::windows::named_pipe::NamedPipeClient> {
    use tokio::net::windows::named_pipe::ClientOptions;
    let mut attempts = 0u32;
    loop {
        match ClientOptions::new().open(path) {
            Ok(client) => return Ok(client),
            Err(err) if err.raw_os_error() == Some(231) && attempts < 10 => {
                attempts += 1;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(err) => return Err(err),
        }
    }
}

/// Connect to the daemon's `live.subscribe` stream (`live.agent_status`, `live.question`,
/// `live.settled`), read `agents.roster` once right after subscribing, and update `snapshot`
/// purely on incoming events — zero polling timers.
async fn run_live_event_subscriber(
    nexus_home: PathBuf,
    shared: Arc<Mutex<TraySharedState>>,
    daemon_woke: Arc<Notify>,
    ui_notify: Arc<dyn Fn() + Send + Sync>,
    cmd_tx: mpsc::UnboundedSender<SupervisorCmd>,
) {
    loop {
        let Some(endpoint) = read_daemon_ipc_endpoint(&nexus_home) else {
            // Wait until the supervisor wakes us on daemon launch (or a bounded retry on cold boot).
            tokio::select! {
                _ = daemon_woke.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
            continue;
        };

        let Ok(mut stream) = connect_daemon_stream(&endpoint.path).await else {
            tokio::select! {
                _ = daemon_woke.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
            continue;
        };

        let endpoint_path = endpoint.path.clone();
        let endpoint_token = endpoint.token.clone();
        let endpoint_boot_id = endpoint.daemon_boot_id.clone();
        let sub_req = DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: endpoint.token,
            request_id: format!("tray-live-{}", uuid::Uuid::new_v4()),
            caller: Some(tray_service_caller()),
            call: DaemonIpcCall::Query {
                method: "live.subscribe".into(),
                params: json!({
                    "events": ["live.agent_status", "live.question", "live.settled"]
                }),
            },
        };
        let Ok(wire) = serde_json::to_vec(&sub_req) else {
            break;
        };
        if write_frame(&mut stream, &wire).await.is_err() {
            tokio::time::sleep(Duration::from_millis(300)).await;
            continue;
        }
        // Read initial ack + live.snapshot frame.
        let Ok(ack_frame) = read_frame(&mut stream).await else {
            tokio::time::sleep(Duration::from_millis(300)).await;
            continue;
        };
        let _ = read_frame(&mut stream).await;

        let ack_boot_id = serde_json::from_slice::<serde_json::Value>(&ack_frame)
            .ok()
            .and_then(|v| {
                v.get("result")
                    .and_then(|r| r.get("bootId"))
                    .and_then(|b| b.as_str())
                    .map(ToString::to_string)
            })
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(endpoint_boot_id);

        let connected_identity = DaemonIdentity {
            path: endpoint_path,
            token: endpoint_token,
            boot_id: ack_boot_id,
        };
        if let Ok(mut guard) = shared.lock() {
            if guard.daemon_identity.as_ref() != Some(&connected_identity) {
                guard.cancel_deferred_quit();
            }
            guard.daemon_identity = Some(connected_identity);
            guard.note_live_event();
        }

        // Connected cleanly: fetch initial roster once and mark daemon running.
        refresh_roster_and_notify(&nexus_home, &shared, &ui_notify, &cmd_tx).await;

        // Pure event-driven loop: react only when the daemon emits a live event.
        while let Ok(frame) = read_frame(&mut stream).await {
            let is_relevant = serde_json::from_slice::<serde_json::Value>(&frame)
                .ok()
                .and_then(|v| v.get("event").and_then(|e| e.as_str()).map(ToString::to_string))
                .is_some_and(|ev| {
                    matches!(
                        ev.as_str(),
                        "live.agent_status"
                            | "live.question"
                            | "live.settled"
                            | "live.gap"
                            | "live.snapshot"
                    )
                });
            if is_relevant {
                if let Ok(mut guard) = shared.lock() {
                    guard.note_live_event();
                }
                // Brief coalesce so rapid bursts of status events trigger one roster read.
                tokio::time::sleep(EVENT_COALESCE_DELAY).await;
                refresh_roster_and_notify(&nexus_home, &shared, &ui_notify, &cmd_tx).await;
            }
        }

        // Stream closed (daemon stopped or restarted): mark activity unknown and cancel any
        // deferred quit so a replacement daemon is never stopped unexpectedly.
        if let Ok(mut guard) = shared.lock() {
            guard.on_disconnect_or_restart();
        }
        ui_notify();
        tokio::select! {
            _ = daemon_woke.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(400)) => {}
        }
    }
}

async fn refresh_roster_and_notify(
    nexus_home: &Path,
    shared: &Arc<Mutex<TraySharedState>>,
    ui_notify: &Arc<dyn Fn() + Send + Sync>,
    cmd_tx: &mpsc::UnboundedSender<SupervisorCmd>,
) {
    let seq_before = shared.lock().map(|g| g.live_event_seq).unwrap_or(0);
    let live_identity = read_daemon_identity(nexus_home);
    let maybe_roster = fetch_roster_once(nexus_home).await;
    let deferred_check = {
        let mut guard = match shared.lock() {
            Ok(g) => g,
            Err(_) => return,
        };
        if !guard.apply_roster_if_current(seq_before, live_identity, maybe_roster) {
            return;
        }
        if should_complete_deferred_quit(&guard.snapshot) {
            guard.pending_deferred_quit()
        } else {
            None
        }
    };
    ui_notify();
    if let Some((expected_gen, expected_identity)) = deferred_check {
        let _ = cmd_tx.send(SupervisorCmd::ExecuteDeferredQuit {
            expected_gen,
            expected_identity,
        });
    }
}

fn spawn_daemon_child(config: &TrayConfig) -> io::Result<Child> {
    let log_stdout = open_daemon_log(&config.nexus_home)?;
    let log_stderr = log_stdout.try_clone()?;

    let mut cmd = Command::new(&config.daemon_bin);
    cmd.args(["daemon", "run"])
        .env("NEXUS_HOME", &config.nexus_home)
        .env(
            "PATH",
            build_service_path(&config.daemon_bin, env::var_os("PATH")),
        )
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_stdout))
        .stderr(Stdio::from(log_stderr));

    if let Some(bin_dir) = config.daemon_bin.parent() {
        cmd.current_dir(bin_dir);
        if let Some(runtime_root) = bin_dir.parent() {
            if env::var_os("NEXUS_RUNTIME_DIR").is_none() {
                cmd.env("NEXUS_RUNTIME_DIR", runtime_root);
            }
            if env::var_os("LENS_BUNDLED_NEXUS_DIR").is_none() {
                cmd.env("LENS_BUNDLED_NEXUS_DIR", runtime_root);
            }
            let plugins_dir = runtime_root.join("plugins");
            if plugins_dir.is_dir() && env::var_os("NEXUS_BUNDLED_PLUGINS_DIR").is_none() {
                cmd.env("NEXUS_BUNDLED_PLUGINS_DIR", &plugins_dir);
            }
            if config
                .nexus_home
                .join(".lens-default-plugins-installed")
                .is_file()
                && env::var_os("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY").is_none()
            {
                cmd.env("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY", "1");
            }
        }
    }
    if env::var_os("NEXUS_SUPERVISE_GATEWAY").is_none() {
        cmd.env("NEXUS_SUPERVISE_GATEWAY", "1");
    }
    #[cfg(target_os = "windows")]
    {
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    cmd.spawn()
}

async fn drain_daemon_child(nexus_home: &Path, child: &mut Child, user_initiated: bool) {
    if user_initiated {
        let pid = child.id();
        let _ = request_daemon_shutdown(nexus_home, pid).await;
        if tokio::time::timeout(GRACEFUL_DRAIN_BUDGET, child.wait())
            .await
            .is_ok()
        {
            return;
        }
    }
    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
}

/// Supervises `nexus daemon run`. If the daemon crashes repeatedly, `nexus-tray` stays alive in
/// `DaemonRunState::Failed` (outline icon) so the user can restart Nexus or inspect logs.
async fn run_daemon_supervisor(
    config: TrayConfig,
    shared: Arc<Mutex<TraySharedState>>,
    daemon_woke: Arc<Notify>,
    mut cmd_rx: mpsc::UnboundedReceiver<SupervisorCmd>,
    ui_notify: Arc<dyn Fn() + Send + Sync>,
    ui_exit: Arc<dyn Fn() + Send + Sync>,
) {
    let mut crash_timestamps: VecDeque<Instant> = VecDeque::new();
    let mut backoff_idx: usize = 0;
    let mut desired_running = true;

    loop {
        if !desired_running {
            match cmd_rx.recv().await {
                Some(SupervisorCmd::Start) | Some(SupervisorCmd::Restart) => {
                    crash_timestamps.clear();
                    backoff_idx = 0;
                    desired_running = true;
                }
                Some(SupervisorCmd::StopAndExit) | None => {
                    ui_exit();
                    return;
                }
                Some(SupervisorCmd::FetchFreshSnapshot(reply)) => {
                    let payload = shared
                        .lock()
                        .map(|g| (g.snapshot.clone(), g.daemon_identity.clone()))
                        .unwrap_or_else(|_| (TraySnapshot::default(), None));
                    let _ = reply.send(payload);
                    continue;
                }
                Some(SupervisorCmd::ExecuteDeferredQuit { .. }) => {
                    continue;
                }
            }
        }

        let child_gen = shared
            .lock()
            .map(|mut guard| guard.begin_child_launch())
            .unwrap_or(0);
        ui_notify();

        let mut child = match spawn_daemon_child(&config) {
            Ok(child) => child,
            Err(_) => {
                if let Ok(mut guard) = shared.lock() {
                    guard.snapshot.daemon_state = DaemonRunState::Failed;
                    guard.on_disconnect_or_restart();
                }
                ui_notify();
                desired_running = false;
                continue;
            }
        };
        daemon_woke.notify_waiters();

        // Wait for either daemon exit, startup readiness timeout, or a supervisor command.
        let mut restart_immediately = false;
        let mut stop_and_exit = false;
        let readiness_sleep = tokio::time::sleep(STARTUP_READINESS_TIMEOUT);
        tokio::pin!(readiness_sleep);
        let mut readiness_armed = true;
        loop {
            tokio::select! {
                _ = child.wait() => {
                    break;
                }
                _ = &mut readiness_sleep, if readiness_armed => {
                    readiness_armed = false;
                    let is_ready = shared
                        .lock()
                        .map(|g| g.snapshot.daemon_state.is_running() && g.daemon_identity.is_some())
                        .unwrap_or(false);
                    if !is_ready {
                        if let Ok(mut log) = open_daemon_log(&config.nexus_home) {
                            use std::io::Write;
                            let _ = writeln!(
                                log,
                                "nexus-tray: daemon did not become IPC-ready within {}s; restarting",
                                STARTUP_READINESS_TIMEOUT.as_secs()
                            );
                        }
                        drain_daemon_child(&config.nexus_home, &mut child, false).await;
                        break;
                    }
                }
                maybe_cmd = cmd_rx.recv() => {
                    match maybe_cmd {
                        Some(SupervisorCmd::Restart) => {
                            if let Ok(mut guard) = shared.lock() {
                                guard.snapshot.daemon_state = DaemonRunState::Restarting;
                                guard.on_disconnect_or_restart();
                            }
                            ui_notify();
                            drain_daemon_child(&config.nexus_home, &mut child, true).await;
                            crash_timestamps.clear();
                            backoff_idx = 0;
                            restart_immediately = true;
                            break;
                        }
                        Some(SupervisorCmd::StopAndExit) => {
                            drain_daemon_child(&config.nexus_home, &mut child, true).await;
                            stop_and_exit = true;
                            break;
                        }
                        None => {
                            drain_daemon_child(&config.nexus_home, &mut child, false).await;
                            stop_and_exit = true;
                            break;
                        }
                        Some(SupervisorCmd::Start) => {
                            // Already running.
                        }
                        Some(SupervisorCmd::FetchFreshSnapshot(reply)) => {
                            let seq_before = shared.lock().map(|g| g.live_event_seq).unwrap_or(0);
                            let live_identity = read_daemon_identity(&config.nexus_home);
                            let roster = fetch_roster_once(&config.nexus_home).await;
                            let payload = {
                                let mut guard = shared.lock().unwrap();
                                guard.apply_roster_if_current(seq_before, live_identity, roster);
                                (guard.snapshot.clone(), guard.daemon_identity.clone())
                            };
                            ui_notify();
                            let _ = reply.send(payload);
                        }
                        Some(SupervisorCmd::ExecuteDeferredQuit {
                            expected_gen,
                            expected_identity,
                        }) => {
                            // Re-verify live daemon identity, fresh idle roster, non-cancellation,
                            // and absence of newer live events right before draining.
                            let seq_before = shared.lock().map(|g| g.live_event_seq).unwrap_or(0);
                            let live_identity = read_daemon_identity(&config.nexus_home);
                            let roster = fetch_roster_once(&config.nexus_home).await;
                            let should_stop = {
                                let mut guard = shared.lock().unwrap();
                                let applied = guard.apply_roster_if_current(
                                    seq_before,
                                    live_identity.clone(),
                                    roster,
                                );
                                applied
                                    && guard.can_execute_deferred_quit(
                                        expected_gen,
                                        &expected_identity,
                                        live_identity.as_ref(),
                                        seq_before,
                                    )
                            };
                            ui_notify();
                            if should_stop {
                                drain_daemon_child(&config.nexus_home, &mut child, true).await;
                                stop_and_exit = true;
                                break;
                            }
                        }
                    }
                }
            }
        }

        if stop_and_exit {
            if let Ok(mut guard) = shared.lock() {
                guard.snapshot.daemon_state = DaemonRunState::Stopped;
                guard.on_disconnect_or_restart();
            }
            ui_notify();
            ui_exit();
            return;
        }
        if restart_immediately {
            continue;
        }

        // Daemon exited unexpectedly (or failed startup readiness).
        // Count stable uptime strictly after IPC readiness for this child, preserved across an
        // early stream EOF that lands before `child.wait()` returns.
        let now = Instant::now();
        let ready_at = shared
            .lock()
            .ok()
            .and_then(|mut g| g.take_child_ready_at(child_gen));
        if should_reset_crash_history(ready_at, now) {
            crash_timestamps.clear();
            backoff_idx = 0;
        }
        crash_timestamps.push_back(now);
        while let Some(&front) = crash_timestamps.front() {
            if now.saturating_duration_since(front) > CRASH_LOOP_WINDOW {
                crash_timestamps.pop_front();
            } else {
                break;
            }
        }

        if crash_timestamps.len() >= CRASH_LOOP_THRESHOLD {
            if let Ok(mut guard) = shared.lock() {
                guard.snapshot.daemon_state = DaemonRunState::Failed;
                guard.on_disconnect_or_restart();
            }
            ui_notify();
            desired_running = false;
            continue;
        }

        if let Ok(mut guard) = shared.lock() {
            guard.snapshot.daemon_state = DaemonRunState::Restarting;
            guard.on_disconnect_or_restart();
        }
        ui_notify();

        let delay_secs = BACKOFF_STEPS_SECS
            .get(backoff_idx)
            .copied()
            .or_else(|| BACKOFF_STEPS_SECS.last().copied())
            .unwrap_or(5);
        backoff_idx = backoff_idx.saturating_add(1);

        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(delay_secs)) => {}
            maybe_cmd = cmd_rx.recv() => {
                match maybe_cmd {
                    Some(SupervisorCmd::StopAndExit) | None => {
                        ui_exit();
                        return;
                    }
                    Some(SupervisorCmd::Start) | Some(SupervisorCmd::Restart) => {
                        crash_timestamps.clear();
                        backoff_idx = 0;
                    }
                    Some(SupervisorCmd::FetchFreshSnapshot(reply)) => {
                        let payload = shared
                            .lock()
                            .map(|g| (g.snapshot.clone(), g.daemon_identity.clone()))
                            .unwrap_or_else(|_| (TraySnapshot::default(), None));
                        let _ = reply.send(payload);
                    }
                    Some(SupervisorCmd::ExecuteDeferredQuit { .. }) => {}
                }
            }
        }
    }
}

#[cfg(target_os = "windows")]
mod win_ui {
    use super::*;
    use std::cell::RefCell;
    use std::ptr::{null, null_mut};

    use std::io::Write;
    use nexus::tray_model::{embedded_ico_bytes, select_ico_frame};
    use windows_sys::Win32::Foundation::{
        CloseHandle, FreeLibrary, GetLastError, ERROR_ALREADY_EXISTS, HANDLE, HWND, LPARAM,
        LRESULT, POINT, RECT, WAIT_OBJECT_0, WPARAM,
    };
    use windows_sys::Win32::System::LibraryLoader::{
        GetModuleHandleW, GetProcAddress, LoadLibraryW,
    };
    use windows_sys::Win32::System::Registry::{
        RegGetValueW, HKEY_CURRENT_USER, RRF_RT_REG_DWORD,
    };
    use windows_sys::Win32::System::Threading::{
        CreateEventW, CreateMutexW, OpenEventW, OpenMutexW, ReleaseMutex, SetEvent,
        WaitForSingleObject, EVENT_MODIFY_STATE,
    };
    use windows_sys::Win32::UI::Controls::{
        TASKDIALOGCONFIG, TASKDIALOG_BUTTON, TDF_ALLOW_DIALOG_CANCELLATION,
    };
    use windows_sys::Win32::UI::Shell::{
        ShellExecuteW, Shell_NotifyIconGetRect, Shell_NotifyIconW, NIF_ICON, NIF_MESSAGE, NIF_TIP,
        NIM_ADD, NIM_DELETE, NIM_MODIFY, NOTIFYICONDATAW, NOTIFYICONIDENTIFIER,
    };
    use windows_sys::Win32::UI::WindowsAndMessaging::{
        AppendMenuW, CreateIconFromResourceEx, CreatePopupMenu, CreateWindowExW, DefWindowProcW,
        DestroyIcon, DestroyMenu, DestroyWindow, DispatchMessageW, GetCursorPos, GetMessageW,
        GetSystemMetrics, MessageBoxW, PostMessageW, PostQuitMessage, RegisterClassExW,
        RegisterWindowMessageW, SetForegroundWindow, SetMenuDefaultItem, SetMenuInfo,
        TrackPopupMenuEx, TranslateMessage, HICON, HMENU, IDYES, MB_ICONWARNING, MB_YESNO,
        MENUINFO, MF_GRAYED, MF_POPUP, MF_SEPARATOR, MF_STRING, MIM_APPLYTOSUBMENUS, MIM_STYLE,
        MNS_NOCHECK, MSG, SM_CXSMICON, SM_CYSMICON, SW_SHOWNORMAL, TPMPARAMS, TPM_BOTTOMALIGN,
        TPM_LEFTBUTTON, TPM_RIGHTALIGN, TPM_VERTICAL, WM_APP, WM_CONTEXTMENU, WM_DESTROY,
        WM_LBUTTONUP, WM_NULL, WM_RBUTTONUP, WM_SETTINGCHANGE, WNDCLASSEXW,
    };

    const STANDARD_SYNCHRONIZE: u32 = 0x0010_0000;
    const WAIT_ABANDONED: u32 = 0x0000_0080;
    const ERROR_FILE_NOT_FOUND_CODE: u32 = 2;
    const MENU_TPM_RETURNCMD: u32 = 0x0100;

    const WM_TRAY_CALLBACK: u32 = WM_APP + 1;
    const WM_APP_REFRESH: u32 = WM_APP + 2;
    const WM_APP_EXIT: u32 = WM_APP + 3;
    const TRAY_UID: u32 = 1;

    const BTN_KEEP_RUNNING: i32 = 1001;
    const BTN_QUIT_WHEN_DONE: i32 = 1002;
    const BTN_QUIT_NOW: i32 = 1003;

    fn wide_nul(s: &str) -> Vec<u16> {
        s.encode_utf16().chain(std::iter::once(0)).collect()
    }

    pub struct SingleInstanceGuard {
        mutex: HANDLE,
    }

    impl Drop for SingleInstanceGuard {
        fn drop(&mut self) {
            unsafe {
                ReleaseMutex(self.mutex);
                CloseHandle(self.mutex);
            }
        }
    }

    pub fn try_acquire_instance_mutex(nexus_home: &Path) -> Option<SingleInstanceGuard> {
        let name = wide_nul(&tray_mutex_name(nexus_home));
        let handle = unsafe { CreateMutexW(null(), 1, name.as_ptr()) };
        if handle.is_null() {
            return None;
        }
        if unsafe { GetLastError() } == ERROR_ALREADY_EXISTS {
            unsafe { CloseHandle(handle) };
            return None;
        }
        Some(SingleInstanceGuard { mutex: handle })
    }

    pub fn signal_stop_and_wait(nexus_home: &Path) -> bool {
        let stop_name = wide_nul(&tray_stop_event_name(nexus_home));
        let mutex_name = wide_nul(&tray_mutex_name(nexus_home));
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut signaled = false;

        while Instant::now() < deadline {
            if !signaled {
                let ev = unsafe { OpenEventW(EVENT_MODIFY_STATE, 0, stop_name.as_ptr()) };
                if !ev.is_null() {
                    unsafe {
                        SetEvent(ev);
                        CloseHandle(ev);
                    }
                    signaled = true;
                }
            }
            // Always confirm the single-instance tray mutex is truly absent (ERROR_FILE_NOT_FOUND)
            // or released before reporting success. Never treat ACCESS_DENIED or other errors as
            // confirmed exit.
            let m = unsafe { OpenMutexW(STANDARD_SYNCHRONIZE, 0, mutex_name.as_ptr()) };
            if m.is_null() {
                if unsafe { GetLastError() } == ERROR_FILE_NOT_FOUND_CODE {
                    return true;
                }
                std::thread::sleep(Duration::from_millis(100));
                continue;
            }
            let wait_ms = if signaled { 250 } else { 100 };
            let wait = unsafe { WaitForSingleObject(m, wait_ms) };
            if wait == WAIT_OBJECT_0 || wait == WAIT_ABANDONED {
                unsafe {
                    ReleaseMutex(m);
                    CloseHandle(m);
                }
                return true;
            }
            unsafe { CloseHandle(m) };
        }
        false
    }

    pub fn signal_restart(nexus_home: &Path) -> bool {
        let prior_identity = read_daemon_identity(nexus_home);
        let restart_name = wide_nul(&tray_restart_event_name(nexus_home));
        let ev = unsafe { OpenEventW(EVENT_MODIFY_STATE, 0, restart_name.as_ptr()) };
        if ev.is_null() {
            return false;
        }
        unsafe {
            SetEvent(ev);
            CloseHandle(ev);
        }
        // Wait for the replacement daemon to advertise a fresh IPC identity and respond cleanly.
        let rt = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(_) => return false,
        };
        let deadline = Instant::now() + STARTUP_READINESS_TIMEOUT;
        while Instant::now() < deadline {
            if let Some(live) = read_daemon_identity(nexus_home) {
                let is_fresh = prior_identity.as_ref() != Some(&live);
                if is_fresh && rt.block_on(fetch_roster_once(nexus_home)).is_some() {
                    return true;
                }
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        false
    }

    fn is_light_taskbar() -> bool {
        let subkey = wide_nul(r"Software\Microsoft\Windows\CurrentVersion\Themes\Personalize");
        let value_name = wide_nul("SystemUsesLightTheme");
        let mut data: u32 = 0;
        let mut size: u32 = std::mem::size_of::<u32>() as u32;
        let status = unsafe {
            RegGetValueW(
                HKEY_CURRENT_USER,
                subkey.as_ptr(),
                value_name.as_ptr(),
                RRF_RT_REG_DWORD,
                null_mut(),
                (&mut data as *mut u32).cast(),
                &mut size,
            )
        };
        status == 0 && data != 0
    }

    fn enable_per_monitor_dpi_awareness() {
        type SetDpiCtxFn = unsafe extern "system" fn(isize) -> i32;
        let lib = wide_nul("user32.dll");
        let hmod = unsafe { LoadLibraryW(lib.as_ptr()) };
        if !hmod.is_null() {
            if let Some(sym) =
                unsafe { GetProcAddress(hmod, b"SetProcessDpiAwarenessContext\0".as_ptr()) }
            {
                let func: SetDpiCtxFn = unsafe { std::mem::transmute(sym) };
                // Per-monitor DPI awareness context (-4) so tray icons, menus, and dialogs render sharp at any scale.
                let _ = unsafe { func(-4isize) };
            }
            unsafe { FreeLibrary(hmod) };
        }
    }

    fn load_embedded_hicon(state: TrayIconState, light_taskbar: bool) -> HICON {
        let bytes = embedded_ico_bytes(state, light_taskbar);
        let cx = unsafe { GetSystemMetrics(SM_CXSMICON) }.max(16);
        let cy = unsafe { GetSystemMetrics(SM_CYSMICON) }.max(16);
        let target_px = cx.max(cy) as u32;
        let Some(slice) = select_ico_frame(bytes, target_px) else {
            return null_mut();
        };
        unsafe {
            CreateIconFromResourceEx(
                slice.as_ptr(),
                slice.len() as u32,
                1,
                0x0003_0000,
                cx,
                cy,
                0,
            )
        }
    }

    struct UiState {
        hwnd: HWND,
        config: TrayConfig,
        shared: Arc<Mutex<TraySharedState>>,
        cmd_tx: mpsc::UnboundedSender<SupervisorCmd>,
        taskbar_created_msg: u32,
        current_icon: HICON,
        last_icon_key: Option<(TrayIconState, bool)>,
        last_tooltip: String,
        quit_dialog_open: bool,
    }

    thread_local! {
        static UI_STATE: RefCell<Option<UiState>> = const { RefCell::new(None) };
    }

    fn add_or_update_tray_icon(ui: &mut UiState, force_add: bool) {
        let snap = ui
            .shared
            .lock()
            .map(|g| g.snapshot.clone())
            .unwrap_or_default();
        let icon_state = snap.icon_state();
        let light = is_light_taskbar();
        let tooltip = snap.tooltip();

        let key = (icon_state, light);
        let icon_changed = ui.last_icon_key != Some(key) || ui.current_icon.is_null();
        if icon_changed {
            let new_icon = load_embedded_hicon(icon_state, light);
            if !new_icon.is_null() {
                if !ui.current_icon.is_null() {
                    unsafe { DestroyIcon(ui.current_icon) };
                }
                ui.current_icon = new_icon;
                ui.last_icon_key = Some(key);
            }
        }

        if !force_add && !icon_changed && ui.last_tooltip == tooltip {
            return;
        }
        ui.last_tooltip = tooltip.clone();

        let mut nid: NOTIFYICONDATAW = unsafe { std::mem::zeroed() };
        nid.cbSize = std::mem::size_of::<NOTIFYICONDATAW>() as u32;
        nid.hWnd = ui.hwnd;
        nid.uID = TRAY_UID;
        nid.uFlags = NIF_MESSAGE | NIF_ICON | NIF_TIP;
        nid.uCallbackMessage = WM_TRAY_CALLBACK;
        nid.hIcon = ui.current_icon;
        let tip_w: Vec<u16> = tooltip.encode_utf16().take(127).collect();
        for (i, ch) in tip_w.into_iter().enumerate() {
            nid.szTip[i] = ch;
        }

        unsafe {
            let ok = Shell_NotifyIconW(if force_add { NIM_ADD } else { NIM_MODIFY }, &nid);
            if ok == 0 && !force_add {
                Shell_NotifyIconW(NIM_ADD, &nid);
            }
        }
    }

    fn append_menu_items(
        hmenu: HMENU,
        items: &[TrayMenuItem],
        actions: &mut Vec<TrayAction>,
    ) {
        for item in items {
            match item {
                TrayMenuItem::Separator => unsafe {
                    AppendMenuW(hmenu, MF_SEPARATOR, 0, null());
                },
                TrayMenuItem::Label { label } => {
                    let w = wide_nul(label);
                    unsafe {
                        AppendMenuW(hmenu, MF_STRING | MF_GRAYED, 0, w.as_ptr());
                    }
                }
                TrayMenuItem::Action {
                    label,
                    action,
                    default_item,
                } => {
                    let id = actions.len() + 1;
                    actions.push(action.clone());
                    let w = wide_nul(label);
                    unsafe {
                        AppendMenuW(hmenu, MF_STRING, id, w.as_ptr());
                        if *default_item {
                            SetMenuDefaultItem(hmenu, id as u32, 0);
                        }
                    }
                }
                TrayMenuItem::Submenu { label, items: sub } => {
                    let hsub = unsafe { CreatePopupMenu() };
                    if !hsub.is_null() {
                        append_menu_items(hsub, sub, actions);
                        let w = wide_nul(label);
                        unsafe {
                            AppendMenuW(hmenu, MF_POPUP, hsub as usize, w.as_ptr());
                        }
                    }
                }
            }
        }
    }

    #[repr(C)]
    struct ActCtxW {
        cb_size: u32,
        dw_flags: u32,
        lp_source: *const u16,
        w_processor_architecture: u16,
        w_lang_id: u16,
        lp_assembly_directory: *const u16,
        lp_resource_name: *const u16,
        lp_application_name: *const u16,
        h_module: HANDLE,
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn CreateActCtxW(p_act_ctx: *const ActCtxW) -> HANDLE;
        fn ActivateActCtx(h_act_ctx: HANDLE, lp_cookie: *mut usize) -> i32;
        fn DeactivateActCtx(dw_flags: u32, ul_cookie: usize) -> i32;
        fn ReleaseActCtx(h_act_ctx: HANDLE);
    }

    type TaskDialogIndirectFn = unsafe extern "system" fn(
        *const TASKDIALOGCONFIG,
        *mut i32,
        *mut i32,
        *mut i32,
    ) -> i32;

    const COMCTL_MANIFEST_XML: &str = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<assembly xmlns="urn:schemas-microsoft-com:asm.v1" manifestVersion="1.0">
  <dependency>
    <dependentAssembly>
      <assemblyIdentity type="win32" name="Microsoft.Windows.Common-Controls" version="6.0.0.0" processorArchitecture="*" publicKeyToken="6595b64144ccf1df" language="*"/>
    </dependentAssembly>
  </dependency>
</assembly>"#;

    fn open_logs_in_text_editor(nexus_home: &Path) {
        let log_path = nexus_home.join("daemon.log");
        if !log_path.exists() {
            let _ = fs::create_dir_all(nexus_home);
            let _ = OpenOptions::new().create(true).append(true).open(&log_path);
        }
        let open_verb = wide_nul("open");
        let target = wide_nul(&log_path.display().to_string());
        let res = unsafe {
            ShellExecuteW(
                null_mut(),
                open_verb.as_ptr(),
                target.as_ptr(),
                null(),
                null(),
                SW_SHOWNORMAL,
            )
        };
        if (res as isize) <= 32 {
            let _ = std::process::Command::new("notepad.exe")
                .arg(&log_path)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn();
        }
    }

    fn call_task_dialog_indirect(
        nexus_home: &Path,
        cfg: &TASKDIALOGCONFIG,
        pressed: &mut i32,
    ) -> bool {
        // Dynamically activate Common Controls 6 + load TaskDialogIndirect from comctl32.dll
        // so the binary has no static ordinal import on Common Controls 6.
        // Write the temporary manifest exclusively inside the private nexus_home directory.
        let _ = fs::create_dir_all(nexus_home);
        let manifest_path = nexus_home.join(format!(
            ".nexus-tray-comctl-{}.manifest",
            uuid::Uuid::new_v4()
        ));
        let mut act_ctx: HANDLE = null_mut();
        let mut cookie: usize = 0;
        let mut activated = false;
        let wrote_manifest = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&manifest_path)
            .and_then(|mut f| f.write_all(COMCTL_MANIFEST_XML.as_bytes()))
            .is_ok();
        if wrote_manifest {
            let source_w = wide_nul(&manifest_path.display().to_string());
            let ctx = ActCtxW {
                cb_size: std::mem::size_of::<ActCtxW>() as u32,
                dw_flags: 0,
                lp_source: source_w.as_ptr(),
                w_processor_architecture: 0,
                w_lang_id: 0,
                lp_assembly_directory: null(),
                lp_resource_name: null(),
                lp_application_name: null(),
                h_module: null_mut(),
            };
            act_ctx = unsafe { CreateActCtxW(&ctx) };
            let invalid = -1isize as HANDLE;
            if !act_ctx.is_null() && act_ctx != invalid {
                if unsafe { ActivateActCtx(act_ctx, &mut cookie) } != 0 {
                    activated = true;
                }
            } else {
                act_ctx = null_mut();
            }
        }

        let mut ok = false;
        let lib_name = wide_nul("comctl32.dll");
        let hmod = unsafe { LoadLibraryW(lib_name.as_ptr()) };
        if !hmod.is_null() {
            let sym = unsafe { GetProcAddress(hmod, b"TaskDialogIndirect\0".as_ptr()) };
            if let Some(proc_fn) = sym {
                let func: TaskDialogIndirectFn = unsafe { std::mem::transmute(proc_fn) };
                let hr = unsafe { func(cfg, pressed, null_mut(), null_mut()) };
                ok = hr == 0;
            }
            unsafe { FreeLibrary(hmod) };
        }

        if activated {
            unsafe { DeactivateActCtx(0, cookie) };
        }
        if !act_ctx.is_null() {
            unsafe { ReleaseActCtx(act_ctx) };
        }
        let _ = fs::remove_file(&manifest_path);
        ok
    }

    fn show_confirm_dialog(hwnd: HWND, nexus_home: &Path, spec: &ConfirmDialogSpec) -> i32 {
        let mut content = spec.body.clone();
        if !spec.agent_lines.is_empty() {
            content.push_str("\n\n");
            for line in &spec.agent_lines {
                content.push_str("• ");
                content.push_str(line);
                content.push('\n');
            }
            if let Some(overflow) = spec.overflow_line.as_ref() {
                content.push_str(overflow);
            }
        }

        let window_title = wide_nul(spec.window_title);
        let main_instruction = wide_nul(&spec.title);
        let content_w = wide_nul(content.trim_end());
        let keep_w = wide_nul(spec.keep_label);
        let wait_w = spec.wait_label.map(wide_nul);
        let confirm_w = wide_nul(spec.confirm_label);

        let mut buttons = Vec::with_capacity(3);
        buttons.push(TASKDIALOG_BUTTON {
            nButtonID: BTN_KEEP_RUNNING,
            pszButtonText: keep_w.as_ptr(),
        });
        if let Some(ref w) = wait_w {
            buttons.push(TASKDIALOG_BUTTON {
                nButtonID: BTN_QUIT_WHEN_DONE,
                pszButtonText: w.as_ptr(),
            });
        }
        buttons.push(TASKDIALOG_BUTTON {
            nButtonID: BTN_QUIT_NOW,
            pszButtonText: confirm_w.as_ptr(),
        });

        let mut cfg: TASKDIALOGCONFIG = unsafe { std::mem::zeroed() };
        cfg.cbSize = std::mem::size_of::<TASKDIALOGCONFIG>() as u32;
        cfg.hwndParent = hwnd;
        cfg.dwFlags = TDF_ALLOW_DIALOG_CANCELLATION;
        cfg.pszWindowTitle = window_title.as_ptr();
        cfg.pszMainInstruction = main_instruction.as_ptr();
        cfg.pszContent = content_w.as_ptr();
        cfg.cButtons = buttons.len() as u32;
        cfg.pButtons = buttons.as_ptr();
        cfg.nDefaultButton = BTN_KEEP_RUNNING;

        let mut pressed: i32 = BTN_KEEP_RUNNING;
        if call_task_dialog_indirect(nexus_home, &cfg, &mut pressed) {
            return pressed;
        }
        // Fallback if TaskDialogIndirect is unavailable.
        let fallback_text = wide_nul(&format!("{}\n\n{}", spec.title, content.trim_end()));
        let res = unsafe {
            MessageBoxW(
                hwnd,
                fallback_text.as_ptr(),
                window_title.as_ptr(),
                MB_YESNO | MB_ICONWARNING,
            )
        };
        if res == IDYES {
            BTN_QUIT_NOW
        } else {
            BTN_KEEP_RUNNING
        }
    }

    fn fetch_fresh_snapshot_for_dialog(
        shared: &Arc<Mutex<TraySharedState>>,
        cmd_tx: &mpsc::UnboundedSender<SupervisorCmd>,
    ) -> (TraySnapshot, Option<DaemonIdentity>) {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let _ = cmd_tx.send(SupervisorCmd::FetchFreshSnapshot(tx));
        match rx.recv_timeout(Duration::from_secs(2)) {
            Ok(fresh) => fresh,
            Err(_) => {
                let mut fallback = shared
                    .lock()
                    .map(|g| g.snapshot.clone())
                    .unwrap_or_default();
                fallback.activity_known = false;
                (fallback, None)
            }
        }
    }

    fn acquire_dialog_slot() -> bool {
        UI_STATE.with(|cell| {
            let mut borrow = cell.borrow_mut();
            let ui = borrow.as_mut().unwrap();
            if ui.quit_dialog_open {
                false
            } else {
                ui.quit_dialog_open = true;
                true
            }
        })
    }

    fn release_dialog_slot() {
        UI_STATE.with(|cell| {
            if let Some(ui) = cell.borrow_mut().as_mut() {
                ui.quit_dialog_open = false;
            }
        });
    }

    fn dispatch_action(action: TrayAction) {
        let (hwnd, config, shared, cmd_tx) = UI_STATE.with(|cell| {
            let borrow = cell.borrow();
            let ui = borrow.as_ref().unwrap();
            (ui.hwnd, ui.config.clone(), ui.shared.clone(), ui.cmd_tx.clone())
        });

        match action {
            TrayAction::OpenLens(LensOpenTarget::Focus) => {
                // Only the local menu selection reaches here. Never pass a
                // target, executable override or command line to the desktop.
                if let Some(exe) = installed_lens() {
                    if let Err(error) = lens_command(&exe).and_then(|mut cmd| cmd.spawn()) {
                        tracing::warn!(%error, "Could not start the installed desktop");
                    }
                }
            }
            TrayAction::OpenLens(_) => return,
            TrayAction::StartNexus => {
                let _ = cmd_tx.send(SupervisorCmd::Start);
            }
            TrayAction::RestartNexus => {
                if !acquire_dialog_slot() {
                    return;
                }
                let (snap, _pinned_identity) = fetch_fresh_snapshot_for_dialog(&shared, &cmd_tx);
                let spec = build_restart_confirmation(&snap);
                let choice = show_confirm_dialog(hwnd, &config.nexus_home, &spec);
                if choice == BTN_QUIT_NOW {
                    let _ = cmd_tx.send(SupervisorCmd::Restart);
                }
                release_dialog_slot();
            }
            TrayAction::ShowLogs => {
                open_logs_in_text_editor(&config.nexus_home);
            }
            TrayAction::QuitNow => {
                if !acquire_dialog_slot() {
                    return;
                }
                let (snap, _pinned_identity) = fetch_fresh_snapshot_for_dialog(&shared, &cmd_tx);
                let spec = build_quit_now_confirmation(&snap);
                let choice = show_confirm_dialog(hwnd, &config.nexus_home, &spec);
                if choice == BTN_QUIT_NOW {
                    let _ = cmd_tx.send(SupervisorCmd::StopAndExit);
                }
                release_dialog_slot();
            }
            TrayAction::CancelDeferredQuit => {
                if let Ok(mut guard) = shared.lock() {
                    guard.cancel_deferred_quit();
                }
                unsafe { PostMessageW(hwnd, WM_APP_REFRESH, 0, 0) };
            }
            TrayAction::RequestQuit => {
                if !acquire_dialog_slot() {
                    return;
                }
                // Always query a fresh roster snapshot and pin daemon identity BEFORE showing the
                // dialog so a replacement daemon B can never be stopped by confirmation for A.
                let (snap, pinned_identity) = fetch_fresh_snapshot_for_dialog(&shared, &cmd_tx);
                let spec = build_quit_confirmation(&snap);
                let choice = show_confirm_dialog(hwnd, &config.nexus_home, &spec);
                match choice {
                    BTN_QUIT_NOW => {
                        let _ = cmd_tx.send(SupervisorCmd::StopAndExit);
                    }
                    BTN_QUIT_WHEN_DONE => {
                        let armed = pinned_identity.as_ref().and_then(|expected| {
                            shared
                                .lock()
                                .ok()
                                .and_then(|mut guard| guard.arm_deferred_quit(expected))
                        });
                        if let Some((expected_gen, expected_identity)) = armed {
                            // Always trigger a fresh verified check after arming instead
                            // of deciding from pre-dialog snapshot data.
                            let _ = cmd_tx.send(SupervisorCmd::ExecuteDeferredQuit {
                                expected_gen,
                                expected_identity,
                            });
                            unsafe { PostMessageW(hwnd, WM_APP_REFRESH, 0, 0) };
                        }
                    }
                    _ => {
                        // Keep Nexus running (default + Escape/Cancel).
                    }
                }
                release_dialog_slot();
            }
        }
    }

    pub(super) fn desktop_menu(mut snapshot: TraySnapshot) -> Vec<TrayMenuItem> {
        // Only change this menu copy. The icon and quit confirmation still
        // use the complete roster, including work that needs a decision.
        snapshot.working_agents.clear();
        snapshot.needs_you.clear();
        build_menu(&snapshot)
    }

    fn show_context_menu() {
        let (hwnd, menu_items) = UI_STATE.with(|cell| {
            let borrow = cell.borrow();
            let ui = borrow.as_ref().unwrap();
            let snap = ui
                .shared
                .lock()
                .map(|g| g.snapshot.clone())
                .unwrap_or_default();
            (ui.hwnd, desktop_menu(snap))
        });

        let hmenu = unsafe { CreatePopupMenu() };
        if hmenu.is_null() {
            return;
        }
        let mut actions = Vec::new();
        append_menu_items(hmenu, &menu_items, &mut actions);
        let mut mi: MENUINFO = unsafe { std::mem::zeroed() };
        mi.cbSize = std::mem::size_of::<MENUINFO>() as u32;
        mi.fMask = MIM_STYLE | MIM_APPLYTOSUBMENUS;
        mi.dwStyle = MNS_NOCHECK;
        unsafe { SetMenuInfo(hmenu, &mi) };

        let mut ident: NOTIFYICONIDENTIFIER = unsafe { std::mem::zeroed() };
        ident.cbSize = std::mem::size_of::<NOTIFYICONIDENTIFIER>() as u32;
        ident.hWnd = hwnd;
        ident.uID = TRAY_UID;
        let mut icon_rect: RECT = unsafe { std::mem::zeroed() };
        let have_rect = unsafe { Shell_NotifyIconGetRect(&ident, &mut icon_rect) } == 0;

        let mut pt = POINT { x: 0, y: 0 };
        unsafe {
            GetCursorPos(&mut pt);
            SetForegroundWindow(hwnd);
        }
        let chosen = if have_rect {
            let mut tpm: TPMPARAMS = unsafe { std::mem::zeroed() };
            tpm.cbSize = std::mem::size_of::<TPMPARAMS>() as u32;
            tpm.rcExclude = icon_rect;
            unsafe {
                TrackPopupMenuEx(
                    hmenu,
                    TPM_RIGHTALIGN
                        | TPM_BOTTOMALIGN
                        | TPM_VERTICAL
                        | TPM_LEFTBUTTON
                        | MENU_TPM_RETURNCMD,
                    icon_rect.right,
                    icon_rect.top,
                    hwnd,
                    &tpm,
                )
            }
        } else {
            unsafe {
                TrackPopupMenuEx(
                    hmenu,
                    TPM_RIGHTALIGN | TPM_BOTTOMALIGN | TPM_LEFTBUTTON | MENU_TPM_RETURNCMD,
                    pt.x,
                    pt.y,
                    hwnd,
                    null(),
                )
            }
        };
        unsafe {
            PostMessageW(hwnd, WM_NULL, 0, 0);
            DestroyMenu(hmenu);
        }
        if chosen > 0 {
            if let Some(action) = actions.get((chosen - 1) as usize).cloned() {
                dispatch_action(action);
            }
        }
    }

    unsafe extern "system" fn wnd_proc(
        hwnd: HWND,
        msg: u32,
        wparam: WPARAM,
        lparam: LPARAM,
    ) -> LRESULT {
        let taskbar_created = UI_STATE.with(|cell| {
            cell.borrow()
                .as_ref()
                .map(|ui| ui.taskbar_created_msg)
                .unwrap_or(0)
        });
        if taskbar_created != 0 && msg == taskbar_created {
            UI_STATE.with(|cell| {
                if let Some(ui) = cell.borrow_mut().as_mut() {
                    add_or_update_tray_icon(ui, true);
                }
            });
            return 0;
        }
        match msg {
            WM_TRAY_CALLBACK => {
                let ev = (lparam & 0xFFFF) as u32;
                if matches!(ev, WM_LBUTTONUP | WM_RBUTTONUP | WM_CONTEXTMENU) {
                    show_context_menu();
                }
                0
            }
            WM_APP_REFRESH | WM_SETTINGCHANGE => {
                UI_STATE.with(|cell| {
                    if let Some(ui) = cell.borrow_mut().as_mut() {
                        add_or_update_tray_icon(ui, false);
                    }
                });
                0
            }
            WM_APP_EXIT => {
                DestroyWindow(hwnd);
                0
            }
            WM_DESTROY => {
                UI_STATE.with(|cell| {
                    if let Some(mut ui) = cell.borrow_mut().take() {
                        let mut nid: NOTIFYICONDATAW = std::mem::zeroed();
                        nid.cbSize = std::mem::size_of::<NOTIFYICONDATAW>() as u32;
                        nid.hWnd = hwnd;
                        nid.uID = TRAY_UID;
                        Shell_NotifyIconW(NIM_DELETE, &nid);
                        if !ui.current_icon.is_null() {
                            DestroyIcon(ui.current_icon);
                            ui.current_icon = null_mut();
                        }
                    }
                });
                PostQuitMessage(0);
                0
            }
            _ => DefWindowProcW(hwnd, msg, wparam, lparam),
        }
    }

    fn spawn_control_event_watcher(
        nexus_home: PathBuf,
        cmd_tx: mpsc::UnboundedSender<SupervisorCmd>,
    ) {
        std::thread::spawn(move || {
            let stop_name = wide_nul(&tray_stop_event_name(&nexus_home));
            let restart_name = wide_nul(&tray_restart_event_name(&nexus_home));
            let stop_ev = unsafe { CreateEventW(null(), 1, 0, stop_name.as_ptr()) };
            let restart_ev = unsafe { CreateEventW(null(), 0, 0, restart_name.as_ptr()) };
            if stop_ev.is_null() || restart_ev.is_null() {
                if !stop_ev.is_null() {
                    unsafe { CloseHandle(stop_ev) };
                }
                if !restart_ev.is_null() {
                    unsafe { CloseHandle(restart_ev) };
                }
                return;
            }
            loop {
                if unsafe { WaitForSingleObject(stop_ev, 100) } == WAIT_OBJECT_0 {
                    let _ = cmd_tx.send(SupervisorCmd::StopAndExit);
                    break;
                }
                if unsafe { WaitForSingleObject(restart_ev, 0) } == WAIT_OBJECT_0 {
                    let _ = cmd_tx.send(SupervisorCmd::Restart);
                }
            }
            unsafe {
                CloseHandle(stop_ev);
                CloseHandle(restart_ev);
            }
        });
    }

    pub fn run_windows_tray(config: TrayConfig) -> ExitCode {
        enable_per_monitor_dpi_awareness();
        let Some(_mutex_guard) = try_acquire_instance_mutex(&config.nexus_home) else {
            return ExitCode::SUCCESS;
        };

        let class_name = wide_nul("EgregoreNexusTrayWindowClass");
        let hinstance = unsafe { GetModuleHandleW(null()) };
        let wc = WNDCLASSEXW {
            cbSize: std::mem::size_of::<WNDCLASSEXW>() as u32,
            style: 0,
            lpfnWndProc: Some(wnd_proc),
            cbClsExtra: 0,
            cbWndExtra: 0,
            hInstance: hinstance,
            hIcon: null_mut(),
            hCursor: null_mut(),
            hbrBackground: null_mut(),
            lpszMenuName: null(),
            lpszClassName: class_name.as_ptr(),
            hIconSm: null_mut(),
        };
        unsafe { RegisterClassExW(&wc) };

        let title = wide_nul("Egregore Nexus");
        let hwnd = unsafe {
            CreateWindowExW(
                0,
                class_name.as_ptr(),
                title.as_ptr(),
                0,
                0,
                0,
                0,
                0,
                null_mut(),
                null_mut(),
                hinstance,
                null(),
            )
        };
        if hwnd.is_null() {
            return ExitCode::from(1);
        }

        let taskbar_created_msg =
            unsafe { RegisterWindowMessageW(wide_nul("TaskbarCreated").as_ptr()) };

        let shared = Arc::new(Mutex::new(TraySharedState::default()));
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();

        UI_STATE.with(|cell| {
            let mut ui = UiState {
                hwnd,
                config: config.clone(),
                shared: shared.clone(),
                cmd_tx: cmd_tx.clone(),
                taskbar_created_msg,
                current_icon: null_mut(),
                last_icon_key: None,
                last_tooltip: String::new(),
                quit_dialog_open: false,
            };
            add_or_update_tray_icon(&mut ui, true);
            *cell.borrow_mut() = Some(ui);
        });

        spawn_control_event_watcher(config.nexus_home.clone(), cmd_tx.clone());

        let hwnd_raw = hwnd as usize;
        let ui_notify: Arc<dyn Fn() + Send + Sync> = Arc::new(move || unsafe {
            PostMessageW(hwnd_raw as HWND, WM_APP_REFRESH, 0, 0);
        });
        let ui_exit: Arc<dyn Fn() + Send + Sync> = Arc::new(move || unsafe {
            PostMessageW(hwnd_raw as HWND, WM_APP_EXIT, 0, 0);
        });

        let bg_config = config.clone();
        let bg_shared = shared.clone();
        let bg_notify = ui_notify.clone();
        let bg_exit = ui_exit.clone();
        let bg_cmd_tx = cmd_tx.clone();
        std::thread::spawn(move || {
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(_) => {
                    bg_exit();
                    return;
                }
            };
            rt.block_on(async move {
                let daemon_woke = Arc::new(Notify::new());
                let sub_task = tokio::spawn(run_live_event_subscriber(
                    bg_config.nexus_home.clone(),
                    bg_shared.clone(),
                    daemon_woke.clone(),
                    bg_notify.clone(),
                    bg_cmd_tx,
                ));
                run_daemon_supervisor(
                    bg_config,
                    bg_shared,
                    daemon_woke,
                    cmd_rx,
                    bg_notify,
                    bg_exit,
                )
                .await;
                sub_task.abort();
            });
        });

        let mut msg: MSG = unsafe { std::mem::zeroed() };
        unsafe {
            while GetMessageW(&mut msg, null_mut(), 0, 0) > 0 {
                TranslateMessage(&msg);
                DispatchMessageW(&msg);
            }
        }
        ExitCode::SUCCESS
    }
}

#[cfg(any(test, not(target_os = "windows")))]
fn forward_ctrl_c_result(result: io::Result<()>, sig_tx: &mpsc::UnboundedSender<SupervisorCmd>) {
    match result {
        Ok(()) => {
            let _ = sig_tx.send(SupervisorCmd::StopAndExit);
        }
        Err(err) => {
            eprintln!("nexus-tray: failed to listen for ctrl-c signal: {err}");
        }
    }
}

#[cfg(not(target_os = "windows"))]
fn run_non_windows(config: TrayConfig) -> ExitCode {
    match config.mode {
        TrayMode::SignalStop => {
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(_) => return ExitCode::from(1),
            };
            let ok = rt.block_on(request_daemon_shutdown(&config.nexus_home, None));
            if ok {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            }
        }
        TrayMode::SignalRestart => ExitCode::from(2),
        TrayMode::Run => {
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(_) => return ExitCode::from(1),
            };
            rt.block_on(async move {
                let shared = Arc::new(Mutex::new(TraySharedState::default()));
                let daemon_woke = Arc::new(Notify::new());
                let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
                let ui_notify: Arc<dyn Fn() + Send + Sync> = Arc::new(|| {});
                let ui_exit: Arc<dyn Fn() + Send + Sync> = Arc::new(|| {});
                let sub_task = tokio::spawn(run_live_event_subscriber(
                    config.nexus_home.clone(),
                    shared.clone(),
                    daemon_woke.clone(),
                    ui_notify.clone(),
                    cmd_tx.clone(),
                ));
                let sig_tx = cmd_tx.clone();
                tokio::spawn(async move {
                    forward_ctrl_c_result(tokio::signal::ctrl_c().await, &sig_tx);
                });
                run_daemon_supervisor(config, shared, daemon_woke, cmd_rx, ui_notify, ui_exit)
                    .await;
                sub_task.abort();
            });
            ExitCode::SUCCESS
        }
    }
}

fn tray_version_output(args: &[OsString]) -> Option<String> {
    if args.len() != 1 {
        return None;
    }
    match args[0].to_str() {
        Some("--version") => Some(format!(
            "nexus-tray {} ({})",
            env!("CARGO_PKG_VERSION"),
            env!("NEXUS_BUILD_REVISION")
        )),
        Some("-V") => Some(format!("nexus-tray {}", env!("CARGO_PKG_VERSION"))),
        _ => None,
    }
}

fn main() -> ExitCode {
    let raw_args: Vec<OsString> = env::args_os().skip(1).collect();
    if let Some(version_line) = tray_version_output(&raw_args) {
        println!("{version_line}");
        return ExitCode::SUCCESS;
    }
    #[cfg(target_os = "linux")]
    {
        return nexus::linux_tray::run_from_args(raw_args);
    }
    #[cfg(not(target_os = "linux"))]
    {
        let current_exe = env::current_exe().unwrap_or_else(|_| PathBuf::from("nexus-tray"));
        let config = match parse_args(raw_args, &current_exe) {
            Ok(cfg) => cfg,
            Err(err) => {
                eprintln!("nexus-tray: {err}");
                return ExitCode::from(2);
            }
        };

        #[cfg(target_os = "windows")]
        {
            match config.mode {
                TrayMode::SignalStop => {
                    if win_ui::signal_stop_and_wait(&config.nexus_home) {
                        ExitCode::SUCCESS
                    } else {
                        ExitCode::from(1)
                    }
                }
                TrayMode::SignalRestart => {
                    if win_ui::signal_restart(&config.nexus_home) {
                        ExitCode::SUCCESS
                    } else {
                        ExitCode::from(1)
                    }
                }
                TrayMode::Run => win_ui::run_windows_tray(config),
            }
        }
        #[cfg(not(target_os = "windows"))]
        {
            run_non_windows(config)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn menu_omits_targets_without_changing_running_controls() {
        let mut snap = TraySnapshot {
            daemon_state: DaemonRunState::Running,
            ..Default::default()
        };
        let basic = build_menu(&snap);
        snap.working_agents.push(nexus::tray_model::WorkingAgent {
            agent_id: "one".into(), session_id: None, name: "One".into(), current_work: None,
        });
        snap.needs_you.push(nexus::tray_model::NeedsYouItem {
            agent_id: "one".into(), session_id: None, name: "One".into(),
            decision_id: None, title: None, kind: None,
        });
        assert_ne!(build_menu(&snap), basic);
        assert_eq!(win_ui::desktop_menu(snap), basic);
    }

    #[cfg(windows)]
    #[test]
    fn desktop_launch_has_no_arguments_or_runtime_overrides() {
        // Use subprocesses so the test never changes the runner environment.
        const TEST: &str = "tests::desktop_launch_has_no_arguments_or_runtime_overrides";
        fn run_stage(cmd: &mut std::process::Command, stage: &str) {
            let output = cmd
                .args(["--exact", TEST])
                .env("TRAY_LAUNCH_TEST_STAGE", stage)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stage}: {output:?}"
            );
        }
        const OVERRIDES: [&str; 5] = [
            "NODE_OPTIONS",
            "ELECTRON_RUN_AS_NODE",
            "PYTHONPATH",
            "NEXUS_HOME",
            "LENS_DATA_HOME",
        ];
        let exe = env::current_exe().unwrap();
        match env::var("TRAY_LAUNCH_TEST_STAGE").as_deref() {
            Ok("desktop") => {
                for key in OVERRIDES {
                    assert!(env::var_os(key).is_none(), "unexpected {key}");
                }
                assert_ne!(
                    env::var_os("ComSpec"),
                    Some(OsString::from("tray-override"))
                );
                assert!(env::var_os("SystemRoot").is_some());
                return;
            }
            Ok("tray") => {
                assert_eq!(env::var("ComSpec").unwrap(), "tray-override");
                let mut cmd = lens_command(&exe).unwrap();
                assert_eq!(cmd.get_program(), exe.as_os_str());
                assert_eq!(cmd.get_args().count(), 0);
                assert_eq!(cmd.get_current_dir(), exe.parent());
                assert!(parse_args(["--lens-bin", "alternate.exe"], &exe).is_err());
                // Only the test executable needs the harness arguments.
                run_stage(&mut cmd, "desktop");
            }
            _ => {
                let mut cmd = std::process::Command::new(exe);
                for key in OVERRIDES {
                    cmd.env(key, "1");
                }
                cmd.env("ComSpec", "tray-override");
                run_stage(&mut cmd, "tray");
            }
        }
    }

    #[test]
    fn parses_run_stop_and_restart_modes_with_sibling_daemon() {
        let exe = PathBuf::from("/opt/egregore/runtime/versions/0.3.8/bin/nexus-tray");
        let run_cfg = parse_args(["--nexus-home", "/tmp/h1"], &exe).unwrap();
        assert_eq!(run_cfg.mode, TrayMode::Run);
        assert_eq!(run_cfg.nexus_home, PathBuf::from("/tmp/h1"));

        let stop_cfg = parse_args(["--nexus-home", "/tmp/h1", "--stop"], &exe).unwrap();
        assert_eq!(stop_cfg.mode, TrayMode::SignalStop);

        let restart_cfg = parse_args(["--nexus-home", "/tmp/h1", "--restart"], &exe).unwrap();
        assert_eq!(restart_cfg.mode, TrayMode::SignalRestart);
    }

    #[test]
    fn build_service_path_prepends_bin_and_sibling_node() {
        let dir = tempfile::tempdir().unwrap();
        let bin_dir = dir.path().join("bin");
        let node_dir = dir.path().join("node");
        fs::create_dir_all(&bin_dir).unwrap();
        fs::create_dir_all(&node_dir).unwrap();
        let joined = build_service_path(&bin_dir.join("nexus"), Some(OsString::from("/usr/bin")));
        let parts: Vec<PathBuf> = env::split_paths(&joined).collect();
        assert_eq!(parts[0], bin_dir);
        assert_eq!(parts[1], node_dir);
    }

    #[test]
    fn deferred_quit_requires_pinned_pre_dialog_identity_and_is_cleared_on_disconnect_or_cancel() {
        let mut st = TraySharedState::default();
        st.snapshot.daemon_state = DaemonRunState::Running;
        st.snapshot.activity_known = true;

        let id_a = DaemonIdentity {
            path: PathBuf::from(r"\\.\pipe\nexus-a"),
            token: "tok-a".into(),
            boot_id: "boot-a".into(),
        };
        let id_b = DaemonIdentity {
            path: PathBuf::from(r"\\.\pipe\nexus-a"),
            token: "tok-b".into(),
            boot_id: "boot-b".into(),
        };

        // Cannot arm when live daemon identity is absent
        assert!(st.arm_deferred_quit(&id_a).is_none());

        // If daemon A was replaced by daemon B while the Quit dialog was open, confirmation
        // pinned to A must NOT arm deferred quit against replacement daemon B.
        st.daemon_identity = Some(id_b.clone());
        assert!(st.arm_deferred_quit(&id_a).is_none());
        assert!(!st.snapshot.quit_when_done);

        st.daemon_identity = Some(id_a.clone());
        let seq = st.live_event_seq;
        let (gen1, armed_id) = st.arm_deferred_quit(&id_a).expect("should arm with matching identity");
        assert_eq!(armed_id, id_a);
        assert!(st.can_execute_deferred_quit(gen1, &id_a, Some(&id_a), seq));
        // Replacement daemon with different identity is refused
        assert!(!st.can_execute_deferred_quit(gen1, &id_a, Some(&id_b), seq));
        assert!(!st.can_execute_deferred_quit(gen1, &id_a, None, seq));

        // Explicit cancellation invalidates gen1 even if re-armed later
        st.cancel_deferred_quit();
        assert!(!st.snapshot.quit_when_done);
        assert!(!st.can_execute_deferred_quit(gen1, &id_a, Some(&id_a), seq));

        let (gen2, _) = st.arm_deferred_quit(&id_a).expect("re-arm");
        assert_ne!(gen1, gen2);
        // Disconnect clears deferred quit and invalidates gen2
        st.on_disconnect_or_restart();
        assert!(!st.snapshot.quit_when_done);
        assert!(st.daemon_identity.is_none());
        assert!(!st.can_execute_deferred_quit(gen2, &id_a, Some(&id_a), st.live_event_seq));
    }

    #[test]
    fn crash_history_reset_requires_stable_uptime_after_ipc_readiness_and_survives_eof_before_exit() {
        let now = Instant::now();
        // Never became IPC-ready (e.g., 30s startup readiness timeout): must NOT reset crash history
        assert!(!should_reset_crash_history(None, now));
        // Became ready less than STABLE_UPTIME_RESET ago: must NOT reset
        assert!(!should_reset_crash_history(
            Some(now - Duration::from_secs(10)),
            now
        ));
        // Ready for at least STABLE_UPTIME_RESET: resets crash history
        assert!(should_reset_crash_history(
            Some(now - STABLE_UPTIME_RESET),
            now
        ));

        let mut st = TraySharedState::default();
        let child1 = st.begin_child_launch();
        let id_a = DaemonIdentity {
            path: PathBuf::from(r"\\.\pipe\nexus-a"),
            token: "tok-a".into(),
            boot_id: "boot-a".into(),
        };
        let seq = st.live_event_seq;
        // Failed roster probe does not stamp child_ready_at
        assert!(st.apply_roster_if_current(seq, Some(id_a.clone()), None));
        assert!(st.child_ready_at.is_none());
        // Successful roster probe with live identity stamps child_ready_at for child1
        assert!(st.apply_roster_if_current(
            seq,
            Some(id_a),
            Some(nexus::tray_model::RosterSnapshot::default())
        ));
        // Simulate 40s healthy run, then stream EOF (`on_disconnect_or_restart`) BEFORE child.wait()
        let forty_secs_ago = Instant::now() - Duration::from_secs(40);
        st.child_ready_at = Some((child1, forty_secs_ago));
        st.on_disconnect_or_restart();
        // Exit accounting for child1 still sees its earned stable uptime and resets crash history
        let earned = st.take_child_ready_at(child1);
        assert!(should_reset_crash_history(earned, Instant::now()));
        // A new child launch starts with a fresh generation and no inherited ready_at
        let child2 = st.begin_child_launch();
        assert_ne!(child1, child2);
        assert!(st.take_child_ready_at(child2).is_none());
    }

    #[test]
    fn stale_roster_fetch_never_overwrites_newer_live_event_or_triggers_deferred_quit() {
        let mut st = TraySharedState::default();
        let id_a = DaemonIdentity {
            path: PathBuf::from(r"\\.\pipe\nexus-a"),
            token: "tok-a".into(),
            boot_id: "boot-a".into(),
        };
        st.snapshot.daemon_state = DaemonRunState::Running;
        st.snapshot.activity_known = true;
        st.daemon_identity = Some(id_a.clone());
        let (gen1, _) = st.arm_deferred_quit(&id_a).expect("arm");

        // Start a deferred-quit recheck at seq_before
        let seq_before = st.live_event_seq;
        // Meanwhile a live event arrives showing a busy agent
        let seq_busy = st.note_live_event();
        let busy_roster = nexus::tray_model::RosterSnapshot {
            working_agents: vec![nexus::tray_model::WorkingAgent {
                agent_id: "a1".into(),
                session_id: Some("s1".into()),
                name: "builder".into(),
                current_work: Some("compiling".into()),
            }],
            needs_you: Vec::new(),
            online_agents: 1,
        };
        assert!(st.apply_roster_if_current(seq_busy, Some(id_a.clone()), Some(busy_roster)));
        assert_eq!(st.snapshot.working_agents.len(), 1);

        // Stale idle RPC from seq_before arrives late: must NOT overwrite busy state or stop
        let stale_idle = nexus::tray_model::RosterSnapshot::default();
        assert!(!st.apply_roster_if_current(seq_before, Some(id_a.clone()), Some(stale_idle)));
        assert_eq!(st.snapshot.working_agents.len(), 1);
        assert!(!st.can_execute_deferred_quit(gen1, &id_a, Some(&id_a), seq_before));
    }

    #[test]
    fn quit_and_restart_always_require_explicit_confirmation_even_when_idle() {
        let idle = TraySnapshot {
            daemon_state: DaemonRunState::Running,
            activity_known: true,
            working_agents: Vec::new(),
            needs_you: Vec::new(),
            quit_when_done: false,
        };
        let q_idle = build_quit_confirmation(&idle);
        assert_eq!(q_idle.title, "Quit Nexus?");
        assert_eq!(q_idle.keep_label, "Keep Nexus running");
        assert_eq!(q_idle.wait_label, None);
        assert_eq!(q_idle.confirm_label, "Quit now");

        let r_idle = build_restart_confirmation(&idle);
        assert_eq!(r_idle.title, "Restart Nexus?");
        assert_eq!(r_idle.keep_label, "Keep Nexus running");
        assert_eq!(r_idle.wait_label, None);
        assert_eq!(r_idle.confirm_label, "Restart Nexus");

        let busy = TraySnapshot {
            daemon_state: DaemonRunState::Running,
            activity_known: true,
            working_agents: vec![nexus::tray_model::WorkingAgent {
                agent_id: "a1".into(),
                session_id: Some("s1".into()),
                name: "builder".into(),
                current_work: Some("packing".into()),
            }],
            needs_you: Vec::new(),
            quit_when_done: false,
        };
        let q_busy = build_quit_confirmation(&busy);
        assert_eq!(q_busy.title, "1 agent is still working");
        assert_eq!(q_busy.wait_label, Some("Quit when they are done"));
        assert_eq!(q_busy.agent_lines.len(), 1);

        let q_now = build_quit_now_confirmation(&busy);
        assert_eq!(q_now.wait_label, None);
        assert_eq!(q_now.confirm_label, "Quit now");

        let r_busy = build_restart_confirmation(&busy);
        assert_eq!(r_busy.title, "1 agent is still working");
        assert_eq!(r_busy.confirm_label, "Restart Nexus");
        assert_eq!(r_busy.agent_lines.len(), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn drain_daemon_child_sends_user_shutdown_only_when_user_initiated() {
        use tokio::net::UnixListener;

        let dir = tempfile::tempdir().expect("tempdir");
        let sock_path = dir.path().join("daemon.sock");
        let listener = UnixListener::bind(&sock_path).expect("bind unix socket");
        let manifest = json!({
            "version": 1,
            "path": sock_path,
            "token": "tok",
            "daemonBootId": "boot-test",
            "createdAt": 1,
        });
        fs::write(
            dir.path().join("daemon-ipc-endpoint.json"),
            serde_json::to_vec(&manifest).expect("manifest json"),
        )
        .expect("write manifest");

        let received = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
        let recorded = Arc::clone(&received);
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let Ok(frame) = read_frame(&mut stream).await else {
                    continue;
                };
                let req: serde_json::Value = serde_json::from_slice(&frame).expect("decode req");
                let req_id = req["requestId"].as_str().unwrap_or("").to_string();
                recorded.lock().unwrap().push(req);
                let resp = json!({
                    "version": 1,
                    "requestId": req_id,
                    "result": { "ok": true }
                });
                let bytes = serde_json::to_vec(&resp).expect("encode resp");
                let _ = write_frame(&mut stream, &bytes).await;
            }
        });

        // Automatic timeout/cleanup path: must NOT send local.daemon.shutdown with userInitiated:true.
        let mut auto_child = Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn auto sleep child");
        drain_daemon_child(dir.path(), &mut auto_child, false).await;
        assert!(auto_child.try_wait().expect("try_wait auto").is_some());
        assert!(
            received.lock().unwrap().is_empty(),
            "automatic cleanup must not request user-initiated daemon shutdown"
        );

        // Explicit user quit/restart path: sends local.daemon.shutdown with exact pid and userInitiated:true.
        let mut user_child = Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn user sleep child");
        let user_pid = user_child.id().expect("user child pid");
        drain_daemon_child(dir.path(), &mut user_child, true).await;
        assert!(user_child.try_wait().expect("try_wait user").is_some());
        let calls = received.lock().unwrap().clone();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["call"]["method"], json!("local.daemon.shutdown"));
        assert_eq!(calls[0]["call"]["params"]["processId"], json!(user_pid));
        assert_eq!(calls[0]["call"]["params"]["userInitiated"], json!(true));

        server.abort();
    }

    #[test]
    fn tray_version_output_includes_build_revision_on_long_flag() {
        let long = tray_version_output(&[OsString::from("--version")]).expect("--version output");
        assert_eq!(
            long,
            format!(
                "nexus-tray {} ({})",
                env!("CARGO_PKG_VERSION"),
                env!("NEXUS_BUILD_REVISION")
            )
        );
        let short = tray_version_output(&[OsString::from("-V")]).expect("-V output");
        assert_eq!(short, format!("nexus-tray {}", env!("CARGO_PKG_VERSION")));
        assert!(tray_version_output(&[OsString::from("--restart")]).is_none());
    }

    #[test]
    fn forward_ctrl_c_result_stops_only_on_ok_signal() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        forward_ctrl_c_result(
            Err(io::Error::new(io::ErrorKind::Other, "listener failed")),
            &tx,
        );
        assert!(
            rx.try_recv().is_err(),
            "ctrl_c listener error must not send StopAndExit"
        );
        forward_ctrl_c_result(Ok(()), &tx);
        assert!(matches!(rx.try_recv(), Ok(SupervisorCmd::StopAndExit)));
    }
}

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use uuid::Uuid;

use crate::client::{MuxClient, MuxHello, MuxInitialSnapshot, MuxStreamEvent};
use crate::host::MuxHostConfig;
use crate::manifest::{mux_manifest_dir, mux_socket_path, read_manifest, safe_session_id, MuxManifest};
use crate::protocol::ClientRole;
use crate::{
    MuxError, DEFAULT_COLS, DEFAULT_ROWS, DEFAULT_SCROLLBACK_LINES,
    DEFAULT_SNAPSHOT_SCROLLBACK_LINES,
};

const NO_SYSTEMD_SCOPE_ENV: &str = "NEXUS_NO_SYSTEMD_SCOPE";
static SCOPE_NONCE: AtomicU64 = AtomicU64::new(1);

/// Request to spawn a new detached `nexus mux-host` process for one agent session.
#[derive(Debug, Clone)]
pub struct SpawnMuxRequest {
    pub nexus_bin: PathBuf,
    pub session_id: String,
    pub nexus_home: PathBuf,
    pub cols: u16,
    pub rows: u16,
    pub scrollback_lines: usize,
    pub snapshot_scrollback_lines: usize,
    pub cwd: Option<PathBuf>,
    pub program: String,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
    pub env_remove: Vec<String>,
    pub memory_high: Option<String>,
    pub memory_max: Option<String>,
    pub tasks_max: Option<u64>,
    pub ready_timeout: Duration,
}

impl SpawnMuxRequest {
    pub fn new(
        nexus_bin: impl Into<PathBuf>,
        session_id: impl Into<String>,
        nexus_home: impl Into<PathBuf>,
        program: impl Into<String>,
    ) -> Self {
        Self {
            nexus_bin: nexus_bin.into(),
            session_id: session_id.into(),
            nexus_home: nexus_home.into(),
            cols: DEFAULT_COLS,
            rows: DEFAULT_ROWS,
            scrollback_lines: DEFAULT_SCROLLBACK_LINES,
            snapshot_scrollback_lines: DEFAULT_SNAPSHOT_SCROLLBACK_LINES,
            cwd: None,
            program: program.into(),
            args: Vec::new(),
            env: Vec::new(),
            env_remove: Vec::new(),
            memory_high: None,
            memory_max: None,
            tasks_max: None,
            ready_timeout: Duration::from_secs(10),
        }
    }
}

/// Maximum size of a per-session `mux-host` stderr log file before rotation (2 MiB).
pub const MUX_HOST_LOG_MAX_BYTES: u64 = 2 * 1024 * 1024;
/// Number of rotated `mux-host` stderr log backups kept (`.log.1` .. `.log.<N>`).
pub const MUX_HOST_LOG_ROTATIONS: usize = 3;

/// Path to a session's `mux-host` stderr log under `<nexus_home>/logs/`.
pub fn mux_host_log_path(nexus_home: &Path, session_id: &str) -> PathBuf {
    let safe = safe_session_id(session_id);
    nexus_home.join("logs").join(format!("mux-host-{safe}.log"))
}

/// Open a private (0600) per-session `mux-host` stderr log file, rotating `.log` -> `.log.1` ->
/// ... -> `.log.<max_rotations>` whenever the existing file reaches `max_bytes`.
pub fn open_rotating_mux_host_log_with_limits(
    nexus_home: &Path,
    session_id: &str,
    max_bytes: u64,
    max_rotations: usize,
) -> std::io::Result<fs::File> {
    let logs_dir = nexus_home.join("logs");
    fs::create_dir_all(&logs_dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&logs_dir, fs::Permissions::from_mode(0o700));
    }

    let path = mux_host_log_path(nexus_home, session_id);
    if max_bytes > 0 {
        if let Ok(meta) = fs::metadata(&path) {
            if meta.len() >= max_bytes {
                if max_rotations == 0 {
                    let _ = fs::remove_file(&path);
                } else {
                    for idx in (1..=max_rotations).rev() {
                        let dst = path.with_extension(format!("log.{idx}"));
                        if idx == max_rotations {
                            let _ = fs::remove_file(&dst);
                        }
                        let src = if idx == 1 {
                            path.clone()
                        } else {
                            path.with_extension(format!("log.{}", idx - 1))
                        };
                        if src.exists() {
                            let _ = fs::rename(&src, &dst);
                        }
                    }
                }
            }
        }
    }

    let mut opts = fs::OpenOptions::new();
    opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(&path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
    }
    Ok(file)
}

/// Open a private rotating `mux-host` stderr log using the production size/rotation defaults.
pub fn open_rotating_mux_host_log(
    nexus_home: &Path,
    session_id: &str,
) -> std::io::Result<fs::File> {
    open_rotating_mux_host_log_with_limits(
        nexus_home,
        session_id,
        MUX_HOST_LOG_MAX_BYTES,
        MUX_HOST_LOG_ROTATIONS,
    )
}

/// Spawn a detached `nexus mux-host` process that survives daemon restarts and wait
/// until its socket + manifest are ready, returning a connected `Daemon` client.
pub async fn spawn_detached_mux_host(
    req: SpawnMuxRequest,
) -> Result<
    (
        MuxManifest,
        MuxClient,
        MuxHello,
        MuxInitialSnapshot,
        tokio::sync::mpsc::Receiver<MuxStreamEvent>,
    ),
    MuxError,
> {
    let socket_path = mux_socket_path(&req.nexus_home, &req.session_id);
    match crate::transport::probe_socket_owner(&socket_path) {
        crate::transport::SocketOwnerProbe::NoListener => {}
        crate::transport::SocketOwnerProbe::ActiveListener
        | crate::transport::SocketOwnerProbe::Indeterminate(_) => {
            return Err(MuxError::HostAlreadyRunning {
                session_id: req.session_id.clone(),
                socket_path,
            });
        }
    }

    let dir = mux_manifest_dir(&req.nexus_home);
    fs::create_dir_all(&dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&dir, fs::Permissions::from_mode(0o700));
    }

    let token = Uuid::new_v4().to_string();
    let safe = safe_session_id(&req.session_id);
    let nonce = SCOPE_NONCE.fetch_add(1, Ordering::Relaxed);
    let scope_unit = maybe_linux_scope_unit(&safe, nonce).await;

    let config = MuxHostConfig {
        session_id: req.session_id.clone(),
        nexus_home: req.nexus_home.clone(),
        socket_path: socket_path.clone(),
        token: token.clone(),
        scope_unit: scope_unit.clone(),
        cols: req.cols.max(2),
        rows: req.rows.max(1),
        scrollback_lines: req.scrollback_lines,
        snapshot_scrollback_lines: req.snapshot_scrollback_lines,
        cwd: req.cwd.clone(),
        program: req.program.clone(),
        args: req.args.clone(),
        env: req.env.clone(),
        env_remove: req.env_remove.clone(),
        ctrl_c_rule: crate::host::ViewerCtrlCRule::PassThrough,
        clear_input_bytes: None,
    };

    let spec_path = dir.join(format!(".launch-{safe}-{}-{nonce}.json", std::process::id()));
    write_ephemeral_spec(&spec_path, &config)?;

    let scope_limits = nexus_common::ScopeMemoryLimits {
        memory_high: req.memory_high.clone(),
        memory_max: req.memory_max.clone(),
        tasks_max: req.tasks_max,
    };
    let mut host_cmd = build_detached_command(
        &req.nexus_bin,
        &spec_path,
        scope_unit.as_deref(),
        &scope_limits,
    )?;
    let stderr_stdio = match open_rotating_mux_host_log(&req.nexus_home, &req.session_id) {
        Ok(file) => Stdio::from(file),
        Err(err) => {
            tracing::warn!(
                session_id = %req.session_id,
                error = %err,
                "failed to open rotating mux-host stderr log; falling back to /dev/null"
            );
            Stdio::null()
        }
    };
    host_cmd
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr_stdio);

    let child = host_cmd
        .spawn()
        .map_err(|e| MuxError::Spawn(format!("spawn mux-host failed: {e}")))?;

    // Guard guarantees the detached child and ephemeral spec file are cleaned up on timeout,
    // error, OR caller future cancellation unless explicitly disarmed after successful connect.
    let mut guard = SpawnCleanupGuard {
        child: Some(child),
        spec_path: spec_path.clone(),
        nexus_home: req.nexus_home.clone(),
        session_id: req.session_id.clone(),
        token: token.clone(),
        scope_unit,
        disarmed: false,
    };

    let deadline = Instant::now() + req.ready_timeout;
    let mut last_err = String::from("waiting for mux-host manifest");
    while Instant::now() < deadline {
        if let Ok(Some(manifest)) = read_manifest(&req.nexus_home, &req.session_id) {
            if manifest.token == token {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match tokio::time::timeout(
                    remaining,
                    MuxClient::connect(&manifest.socket_path, &manifest.token, ClientRole::Daemon),
                )
                .await
                {
                    Ok(Ok((client, hello, snapshot, events))) => {
                        let mut live_child = guard.child.take().unwrap();
                        guard.disarmed = true;
                        // Reap the direct child handle in a background thread so a mux-host exit
                        // while the parent is still alive never leaves a zombie process.
                        let _ = std::thread::Builder::new()
                            .name("mux-host-reaper".into())
                            .spawn(move || {
                                let _ = live_child.wait();
                            });
                        return Ok((manifest, client, hello, snapshot, events));
                    }
                    Ok(Err(e)) => {
                        last_err = e.to_string();
                    }
                    Err(_) => {
                        last_err = "mux-host connect timed out within readiness budget".into();
                        break;
                    }
                }
            }
        }
        if let Some(c) = guard.child.as_mut() {
            if let Ok(Some(status)) = c.try_wait() {
                guard.child = None;
                return Err(MuxError::Spawn(format!(
                    "mux-host exited before ready (status={status}; last_err={last_err})"
                )));
            }
        }
        let sleep_for = Duration::from_millis(25)
            .min(deadline.saturating_duration_since(Instant::now()));
        if sleep_for.is_zero() {
            break;
        }
        tokio::time::sleep(sleep_for).await;
    }

    Err(MuxError::Spawn(format!(
        "timed out waiting for mux-host readiness after {:?} (last_err={last_err})",
        req.ready_timeout
    )))
}

fn write_ephemeral_spec(path: &PathBuf, config: &MuxHostConfig) -> Result<(), MuxError> {
    let bytes = serde_json::to_vec(config)
        .map_err(|e| MuxError::InvalidManifest(e.to_string()))?;
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(0o600)
            .open(path)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        fs::write(path, &bytes)?;
    }
    Ok(())
}

async fn maybe_linux_scope_unit(safe: &str, nonce: u64) -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        if std::env::var(NO_SYSTEMD_SCOPE_ENV).ok().as_deref() == Some("1") {
            return None;
        }
        if nexus_common::systemd_scope::systemd_user_scope_available_async().await {
            return Some(format!(
                "nexus-mux-{safe}-{}-{nonce}.scope",
                std::process::id()
            ));
        }
    }
    let _ = (safe, nonce);
    None
}

/// Build the `(program, argv)` for spawning `nexus mux-host` (optionally wrapped in a transient
/// `systemd --user --scope` unit with normalized `MemoryHigh`, `MemoryMax`, and `TasksMax`
/// properties).
#[doc(hidden)]
pub fn build_detached_command_args_with_limits(
    nexus_bin: &Path,
    spec_path: &Path,
    scope_unit: Option<&str>,
    limits: &nexus_common::ScopeMemoryLimits,
) -> Result<(String, Vec<String>), MuxError> {
    if let Some(unit) = scope_unit {
        let mut args = nexus_common::systemd_scope::systemd_scope_prefix_args_with_limits(
            unit, true, limits,
        )
        .map_err(MuxError::Spawn)?;
        args.push(nexus_bin.to_string_lossy().into_owned());
        args.push("mux-host".to_string());
        args.push("--spec".to_string());
        args.push(spec_path.to_string_lossy().into_owned());
        return Ok(("systemd-run".to_string(), args));
    }

    if let Some(high) = limits.memory_high.as_deref() {
        nexus_common::format_systemd_memory_property(high).map_err(MuxError::Spawn)?;
    }
    if let Some(max) = limits.memory_max.as_deref() {
        nexus_common::format_systemd_memory_property(max).map_err(MuxError::Spawn)?;
    }
    if let Some(tasks_max) = limits.tasks_max {
        nexus_common::format_systemd_tasks_max_property(tasks_max).map_err(MuxError::Spawn)?;
    }

    Ok((
        nexus_bin.to_string_lossy().into_owned(),
        vec![
            "mux-host".to_string(),
            "--spec".to_string(),
            spec_path.to_string_lossy().into_owned(),
        ],
    ))
}

/// Build the `(program, argv)` for spawning `nexus mux-host` (optionally wrapped in a transient
/// `systemd --user --scope` unit with normalized `MemoryHigh` / `MemoryMax` properties).
#[doc(hidden)]
pub fn build_detached_command_args(
    nexus_bin: &Path,
    spec_path: &Path,
    scope_unit: Option<&str>,
    memory_high: Option<&str>,
    memory_max: Option<&str>,
) -> Result<(String, Vec<String>), MuxError> {
    let limits = nexus_common::ScopeMemoryLimits {
        memory_high: memory_high.map(str::to_string),
        memory_max: memory_max.map(str::to_string),
        tasks_max: None,
    };
    build_detached_command_args_with_limits(nexus_bin, spec_path, scope_unit, &limits)
}

fn build_detached_command(
    nexus_bin: &PathBuf,
    spec_path: &PathBuf,
    scope_unit: Option<&str>,
    limits: &nexus_common::ScopeMemoryLimits,
) -> Result<Command, MuxError> {
    #[cfg(target_os = "linux")]
    if let Some(unit) = scope_unit {
        use std::os::unix::process::CommandExt;
        let prefix_args = nexus_common::systemd_scope::systemd_scope_prefix_args_with_limits(
            unit, true, limits,
        )
        .map_err(MuxError::Spawn)?;
        let mut cmd = Command::new("systemd-run");
        cmd.args(&prefix_args);
        cmd.arg(nexus_bin);
        cmd.arg("mux-host");
        cmd.arg("--spec");
        cmd.arg(spec_path);
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                nexus_common::isolate_child_session_keyring_for_pre_exec()?;
                Ok(())
            });
        }
        return Ok(cmd);
    }

    let _ = scope_unit;
    if let Some(high) = limits.memory_high.as_deref() {
        nexus_common::format_systemd_memory_property(high).map_err(MuxError::Spawn)?;
    }
    if let Some(max) = limits.memory_max.as_deref() {
        nexus_common::format_systemd_memory_property(max).map_err(MuxError::Spawn)?;
    }
    if let Some(tasks_max) = limits.tasks_max {
        nexus_common::format_systemd_tasks_max_property(tasks_max).map_err(MuxError::Spawn)?;
    }
    let mut cmd = Command::new(nexus_bin);
    cmd.arg("mux-host");
    cmd.arg("--spec");
    cmd.arg(spec_path);

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                nexus_common::isolate_child_session_keyring_for_pre_exec()?;
                Ok(())
            });
        }
    }

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        use windows_sys::Win32::System::Threading::{
            CREATE_NEW_PROCESS_GROUP, DETACHED_PROCESS,
        };
        cmd.creation_flags(CREATE_NEW_PROCESS_GROUP | DETACHED_PROCESS);
    }

    Ok(cmd)
}

struct SpawnCleanupGuard {
    child: Option<std::process::Child>,
    spec_path: PathBuf,
    nexus_home: PathBuf,
    session_id: String,
    token: String,
    scope_unit: Option<String>,
    disarmed: bool,
}

impl Drop for SpawnCleanupGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.spec_path);
        if self.disarmed {
            return;
        }
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
            #[cfg(target_os = "linux")]
            if let Some(unit) = &self.scope_unit {
                let _ = Command::new("systemctl")
                    .args(["--user", "stop", unit])
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status();
            }
            #[cfg(not(target_os = "linux"))]
            let _ = &self.scope_unit;
        }
        if let Ok(Some(m)) = read_manifest(&self.nexus_home, &self.session_id) {
            if m.token == self.token {
                let _ = crate::manifest::remove_manifest(&self.nexus_home, &self.session_id);
            }
        }
    }
}

include!("../tests/unit/spawn.rs");

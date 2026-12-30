//! Daemon-owned PACT recorder supervisor (`root-fence` + `hook-runner`).
//!
//! Supervises the verified `nexus-pact-recorder` plugin binary directly from Nexus so PACT
//! recording continues independently of the Gateway, shares the exact kernel record-lock root
//! fence (`.gateway-owner.fence`) across upgrade and rollback, correlates ordered batch writes
//! strictly by `requestId`/`generation`/`result.count`, and routes `nexus.recording.compact/v1`
//! requests and stdout-only `compact.finished` completion reports without polluting stderr.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_contracts::{AgentUpdateKind, SessionId};
use nexus_store::Store;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{broadcast, mpsc, oneshot, Mutex as AsyncMutex};
use tokio_util::sync::CancellationToken;

use crate::cli::plugin_registry::{load_registry, PluginState};
use crate::daemon::core_events::{CoreEventHub, TurnRecordedReceipt};
use crate::daemon::gateway_agent_hook::{resolve_verified_agent_binding, AgentHookBinding};
use crate::daemon::pact_history::{
    check_executable_binary, discover_plugin_recorder_binary, resolve_gateway_origin,
};

pub const DEFAULT_HOOK_GENERATION: &str = "nexus-pact-hook-v1";
pub const SINGLE_PROTOCOL: &str = "nexus.processing/v1";
pub const BATCH_PROTOCOL: &str = "nexus.processing.batch/v1";
pub const COMPACT_PROTOCOL: &str = "nexus.recording.compact/v1";
pub const ROOT_FENCE_LOCK_FILE: &str = ".gateway-owner.fence";
pub const LEGACY_OWNER_LOCK_FILE: &str = ".gateway-owner.lock";
pub const ROOT_MANIFEST_FILE: &str = ".gateway-recording.json";

const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
const MAX_STDERR_TAIL_BYTES: usize = 8 * 1024;
const FENCE_READY_TIMEOUT: Duration = Duration::from_secs(5);
const CHILD_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
const COMPACT_EVENT_CHANNEL_CAPACITY: usize = 64;

const ENV_ALLOWLIST: &[&str] = &[
    "PATH",
    "HOME",
    "USERPROFILE",
    "TMPDIR",
    "TMP",
    "TEMP",
    "SYSTEMROOT",
    "COMSPEC",
    "LOCALAPPDATA",
    "APPDATA",
];

/// Feature gate keeping the daemon recorder cutover inactive by default until the durable
/// pre-send way-station spool is wired.
pub fn daemon_recorder_cutover_enabled() -> bool {
    std::env::var("NEXUS_DAEMON_PACT_RECORDER")
        .ok()
        .is_some_and(|raw| raw.trim() == "1")
}

/// Verified configuration for launching the daemon-owned PACT writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PactWriterConfig {
    pub binary: PathBuf,
    pub nexus_home: PathBuf,
    pub root: PathBuf,
    pub hooks_root: PathBuf,
    pub gateway_origin: String,
    pub generation: String,
    pub max_open_lanes: Option<usize>,
}

/// Errors produced while resolving config, acquiring the root fence, or spawning the runner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecorderSupervisorError {
    SettingsUnreadable(String),
    SettingsInvalid(String),
    BinaryUnavailable(String),
    PathInvalid(String),
    PermissionsInvalid(String),
    RootMissing(String),
    RootOwned(String),
    LegacyLockPresent(String),
    IdentityMismatch(String),
    FenceUnavailable(String),
    SpawnFailed(String),
}

impl std::fmt::Display for RecorderSupervisorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SettingsUnreadable(m) => write!(f, "recording settings unreadable: {m}"),
            Self::SettingsInvalid(m) => write!(f, "recording settings invalid: {m}"),
            Self::BinaryUnavailable(m) => write!(f, "recorder binary unavailable: {m}"),
            Self::PathInvalid(m) => write!(f, "recording path invalid: {m}"),
            Self::PermissionsInvalid(m) => write!(f, "recording permissions invalid: {m}"),
            Self::RootMissing(m) => write!(f, "recording root missing: {m}"),
            Self::RootOwned(m) => write!(f, "recording root already owned: {m}"),
            Self::LegacyLockPresent(m) => write!(f, "legacy recording lock present: {m}"),
            Self::IdentityMismatch(m) => write!(f, "recording root identity mismatch: {m}"),
            Self::FenceUnavailable(m) => write!(f, "recording root fence unavailable: {m}"),
            Self::SpawnFailed(m) => write!(f, "recorder child spawn failed: {m}"),
        }
    }
}

impl std::error::Error for RecorderSupervisorError {}

/// Errors produced while sending a batch write or compaction command to `hook-runner`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecorderWriteError {
    InvalidRequest(String),
    Backpressure(String),
    Unavailable(String),
    FenceLost,
    LostAck(String),
    Timeout,
    ProtocolInvalid(String),
    IdentityMismatch(String),
    BindingMismatch(String),
}

impl std::fmt::Display for RecorderWriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidRequest(m) => write!(f, "invalid recorder request: {m}"),
            Self::Backpressure(m) => write!(f, "recorder backpressure: {m}"),
            Self::Unavailable(m) => write!(f, "recorder unavailable: {m}"),
            Self::FenceLost => write!(f, "recording root fence lost"),
            Self::LostAck(m) => write!(f, "recorder ACK lost (commit outcome unknown): {m}"),
            Self::Timeout => write!(f, "recorder request timed out (commit outcome unknown)"),
            Self::ProtocolInvalid(m) => write!(f, "invalid recorder protocol reply: {m}"),
            Self::IdentityMismatch(m) => write!(f, "recorder generation/identity mismatch: {m}"),
            Self::BindingMismatch(m) => write!(f, "recorder batch binding mismatch: {m}"),
        }
    }
}

impl std::error::Error for RecorderWriteError {}

/// One stamped agent event sent inside a `nexus.processing.batch/v1` request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecorderBatchEvent {
    pub invocation_id: String,
    pub binding: AgentHookBinding,
    pub kind: AgentUpdateKind,
    pub data: Value,
}

/// Verified acknowledgement for an ordered `nexus.processing.batch/v1` commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchWriteAck {
    pub request_id: String,
    pub generation: String,
    pub count: usize,
}

/// Immediate reply to a `nexus.recording.compact/v1` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactAck {
    pub request_id: String,
    pub generation: String,
    pub status: String,
    pub agent_id: String,
    pub recording_id: Option<String>,
    pub reason: Option<String>,
}

/// Out-of-band stdout-only completion report emitted by `hook-runner` for compaction jobs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactFinishedEvent {
    pub request_id: String,
    pub generation: String,
    pub agent_id: String,
    pub recording_id: Option<String>,
    pub status: String,
    pub aborted: bool,
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub duration_ms: u64,
    pub cpu_ms: u64,
    pub cancel_wait_ms: Option<u64>,
    pub error: Option<String>,
    pub reason: Option<String>,
}

struct RecordingTomlSettings {
    enabled: bool,
    root: Option<PathBuf>,
}

fn read_recording_toml_settings(
    nexus_home: &Path,
) -> Result<RecordingTomlSettings, RecorderSupervisorError> {
    let file = nexus_home.join("nexus.toml");
    let text = match std::fs::read_to_string(&file) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(RecordingTomlSettings {
                enabled: true,
                root: None,
            });
        }
        Err(err) => {
            return Err(RecorderSupervisorError::SettingsUnreadable(format!(
                "{}: {err}",
                file.display()
            )));
        }
    };
    let config: toml::Value = toml::from_str(&text)
        .map_err(|err| RecorderSupervisorError::SettingsInvalid(err.to_string()))?;
    let Some(section) = config.get("recording") else {
        return Ok(RecordingTomlSettings {
            enabled: true,
            root: None,
        });
    };
    let table = section.as_table().ok_or_else(|| {
        RecorderSupervisorError::SettingsInvalid("[recording] must be a table".into())
    })?;
    let enabled = match table.get("enabled") {
        None => true,
        Some(v) => v.as_bool().ok_or_else(|| {
            RecorderSupervisorError::SettingsInvalid("[recording].enabled must be a boolean".into())
        })?,
    };
    let root = match table.get("root") {
        None => None,
        Some(v) => {
            let raw = v.as_str().ok_or_else(|| {
                RecorderSupervisorError::SettingsInvalid("[recording].root must be a string".into())
            })?;
            let path = PathBuf::from(raw);
            if !path.is_absolute()
                || path.components().any(|c| matches!(c, Component::ParentDir))
            {
                return Err(RecorderSupervisorError::PathInvalid(format!(
                    "[recording].root must be a normalized absolute path: {raw}"
                )));
            }
            Some(path)
        }
    };
    Ok(RecordingTomlSettings { enabled, root })
}

fn validate_private_dir(path: &Path) -> Result<(), RecorderSupervisorError> {
    if !path.is_absolute() || path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(RecorderSupervisorError::PathInvalid(
            path.display().to_string(),
        ));
    }
    let meta = std::fs::symlink_metadata(path)
        .map_err(|err| RecorderSupervisorError::PathInvalid(format!("{}: {err}", path.display())))?;
    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
        return Err(RecorderSupervisorError::PermissionsInvalid(format!(
            "refusing non-directory or symlink path {}",
            path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let uid = unsafe { libc::geteuid() };
        if meta.uid() != uid || (meta.permissions().mode() & 0o077) != 0 {
            return Err(RecorderSupervisorError::PermissionsInvalid(format!(
                "private recording directory {} must be owned by current user with 0700 perms",
                path.display()
            )));
        }
    }
    Ok(())
}

fn ensure_private_dir(
    path: &Path,
    allow_create: bool,
) -> Result<(), RecorderSupervisorError> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => validate_private_dir(path),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            if !allow_create {
                return Err(RecorderSupervisorError::RootMissing(
                    path.display().to_string(),
                ));
            }
            std::fs::create_dir(path).map_err(|e| {
                RecorderSupervisorError::PathInvalid(format!("mkdir {}: {e}", path.display()))
            })?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).map_err(
                    |e| {
                        RecorderSupervisorError::PermissionsInvalid(format!(
                            "chmod {}: {e}",
                            path.display()
                        ))
                    },
                )?;
            }
            validate_private_dir(path)
        }
        Err(err) => Err(RecorderSupervisorError::PathInvalid(format!(
            "stat {}: {err}",
            path.display()
        ))),
    }
}

/// Resolve verified PACT writer configuration from `$NEXUS_HOME/nexus.toml` and plugin registry.
///
/// Returns `Ok(None)` when recording is explicitly disabled (`[recording].enabled = false` or
/// `NEXUS_RECORDING_ENABLED=0` without an explicit binary) or when no `recording.pact` plugin is
/// installed and no explicit recording root/binary is configured.
pub fn resolve_pact_writer_config(
    nexus_home: &Path,
) -> Result<Option<PactWriterConfig>, RecorderSupervisorError> {
    resolve_pact_writer_config_with_explicit_binary(
        nexus_home,
        std::env::var_os("NEXUS_RECORDING_BINARY").map(PathBuf::from),
        std::env::var("NEXUS_RECORDING_ENABLED").ok().as_deref(),
    )
}

pub fn resolve_pact_writer_config_with_explicit_binary(
    nexus_home: &Path,
    explicit_binary: Option<PathBuf>,
    recording_enabled_env: Option<&str>,
) -> Result<Option<PactWriterConfig>, RecorderSupervisorError> {
    let settings = read_recording_toml_settings(nexus_home)?;
    if !settings.enabled {
        return Ok(None);
    }
    if recording_enabled_env.is_some_and(|v| v.trim() == "0") && explicit_binary.is_none() {
        return Ok(None);
    }

    let registry = load_registry(nexus_home).map_err(|err| {
        RecorderSupervisorError::SettingsUnreadable(format!("plugin registry: {err}"))
    })?;
    let installed = registry.plugins.values().any(|p| {
        p.state == PluginState::Enabled
            && p.manifest
                .capabilities
                .iter()
                .any(|c| c == "recording.pact")
    });
    if !installed && settings.root.is_none() && explicit_binary.is_none() {
        return Ok(None);
    }

    let explicit_root = settings.root.is_some();
    let root = settings
        .root
        .unwrap_or_else(|| nexus_home.join("recordings"));
    let hooks_root = root.join("hooks");
    ensure_private_dir(&root, !explicit_root)?;
    ensure_private_dir(&hooks_root, true)?;

    let binary = match explicit_binary {
        Some(path) => {
            if !check_executable_binary(&path) {
                return Err(RecorderSupervisorError::BinaryUnavailable(format!(
                    "explicit recorder binary failed verification: {}",
                    path.display()
                )));
            }
            path
        }
        None => discover_plugin_recorder_binary(nexus_home, &registry).ok_or_else(|| {
            RecorderSupervisorError::BinaryUnavailable(
                "recording.pact plugin binary is disabled, missing, or failed SHA-256 verification"
                    .into(),
            )
        })?,
    };

    let gateway_origin = resolve_gateway_origin(&hooks_root);
    Ok(Some(PactWriterConfig {
        binary,
        nexus_home: nexus_home.to_path_buf(),
        root,
        hooks_root,
        gateway_origin,
        generation: DEFAULT_HOOK_GENERATION.to_string(),
        max_open_lanes: None,
    }))
}

fn configure_clean_child_env(cmd: &mut Command, nexus_home: &Path, include_daemon_ipc: bool) {
    cmd.env_clear();
    for key in ENV_ALLOWLIST {
        if let Ok(val) = std::env::var(key) {
            cmd.env(key, val);
        }
    }
    cmd.env("NEXUS_HOME", nexus_home);
    if include_daemon_ipc {
        cmd.env(
            "NEXUS_DAEMON_IPC_ENDPOINT",
            nexus_home.join("daemon-ipc-endpoint.json"),
        );
    }
}

fn read_manifest_gateway(manifest_path: &Path) -> Result<Option<String>, RecorderSupervisorError> {
    match std::fs::symlink_metadata(manifest_path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(RecorderSupervisorError::PathInvalid(format!(
                "stat {}: {err}",
                manifest_path.display()
            )));
        }
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(RecorderSupervisorError::PermissionsInvalid(format!(
                    "invalid manifest file {}",
                    manifest_path.display()
                )));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::{MetadataExt, PermissionsExt};
                let uid = unsafe { libc::geteuid() };
                if meta.uid() != uid || (meta.permissions().mode() & 0o077) != 0 {
                    return Err(RecorderSupervisorError::PermissionsInvalid(format!(
                        "manifest {} must be private to current user",
                        manifest_path.display()
                    )));
                }
            }
        }
    }
    let bytes = std::fs::read(manifest_path).map_err(|err| {
        RecorderSupervisorError::SettingsUnreadable(format!("{}: {err}", manifest_path.display()))
    })?;
    let val: Value = serde_json::from_slice(&bytes).map_err(|err| {
        RecorderSupervisorError::IdentityMismatch(format!("invalid manifest JSON: {err}"))
    })?;
    let version = val.get("version").and_then(Value::as_u64);
    let gateway = val
        .get("gateway")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if version != Some(1) {
        return Err(RecorderSupervisorError::IdentityMismatch(
            "recording manifest version must be 1".into(),
        ));
    }
    let Some(gw) = gateway else {
        return Err(RecorderSupervisorError::IdentityMismatch(
            "recording manifest missing gateway origin".into(),
        ));
    };
    Ok(Some(gw.to_string()))
}

fn write_manifest_atomic(
    hooks_root: &Path,
    gateway_origin: &str,
) -> Result<(), RecorderSupervisorError> {
    let manifest_path = hooks_root.join(ROOT_MANIFEST_FILE);
    let tmp_path = hooks_root.join(format!(
        ".gateway-recording.{}.tmp",
        uuid::Uuid::new_v4().simple()
    ));
    let payload = format!(
        "{}\n",
        json!({ "version": 1, "gateway": gateway_origin })
    );
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&tmp_path)
            .map_err(|err| {
                RecorderSupervisorError::PathInvalid(format!("create {}: {err}", tmp_path.display()))
            })?;
        f.write_all(payload.as_bytes()).map_err(|err| {
            let _ = std::fs::remove_file(&tmp_path);
            RecorderSupervisorError::PathInvalid(format!("write {}: {err}", tmp_path.display()))
        })?;
        f.sync_all().map_err(|err| {
            let _ = std::fs::remove_file(&tmp_path);
            RecorderSupervisorError::PathInvalid(format!("fsync {}: {err}", tmp_path.display()))
        })?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(&tmp_path, payload.as_bytes()).map_err(|err| {
            RecorderSupervisorError::PathInvalid(format!("write {}: {err}", tmp_path.display()))
        })?;
    }
    std::fs::rename(&tmp_path, &manifest_path).map_err(|err| {
        let _ = std::fs::remove_file(&tmp_path);
        RecorderSupervisorError::PathInvalid(format!("rename {}: {err}", manifest_path.display()))
    })?;
    Ok(())
}

/// Process-lifetime kernel record-lock fence held via `nexus-pact-recorder root-fence`.
///
/// Uses the exact same `.gateway-owner.fence` file and POSIX `fcntl(F_SETLK)` / Windows
/// `LockFileEx` record locks as Gateway's `ownership.ts`, ensuring single-writer contention
/// across upgrades, rollbacks, and stray older Gateways.
pub struct RootFenceHandle {
    stdin: Option<ChildStdin>,
    releasing: Arc<AtomicBool>,
    lost: CancellationToken,
    wait_task: Option<tokio::task::JoinHandle<()>>,
    stderr_tail: Arc<Mutex<Vec<u8>>>,
}

impl RootFenceHandle {
    pub async fn acquire(
        binary: &Path,
        hooks_root: &Path,
        gateway_origin: &str,
        nexus_home: &Path,
    ) -> Result<Self, RecorderSupervisorError> {
        validate_private_dir(hooks_root)?;
        check_no_legacy_lock(hooks_root)?;

        let mut cmd = Command::new(binary);
        cmd.arg("root-fence")
            .arg("--root")
            .arg(hooks_root)
            .arg("--lock-file")
            .arg(ROOT_FENCE_LOCK_FILE)
            .current_dir(hooks_root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        configure_clean_child_env(&mut cmd, nexus_home, false);

        let mut child = cmd
            .spawn()
            .map_err(|err| RecorderSupervisorError::SpawnFailed(err.to_string()))?;
        let stdin = child.stdin.take().ok_or_else(|| {
            RecorderSupervisorError::SpawnFailed("root-fence stdin unavailable".into())
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            RecorderSupervisorError::SpawnFailed("root-fence stdout unavailable".into())
        })?;
        let stderr = child.stderr.take();

        let stderr_tail = Arc::new(Mutex::new(Vec::new()));
        if let Some(stderr) = stderr {
            let tail = stderr_tail.clone();
            tokio::spawn(async move {
                drain_stderr_ring(stderr, tail).await;
            });
        }

        let mut reader = BufReader::new(stdout);
        let mut ready_buf = Vec::new();
        let ready_res = tokio::time::timeout(
            FENCE_READY_TIMEOUT,
            read_bounded_line(&mut reader, &mut ready_buf, 1024),
        )
        .await;
        match ready_res {
            Ok(Ok(n)) if n > 0 => {
                let code = String::from_utf8_lossy(&ready_buf);
                let code = code.trim();
                if code != "ready" {
                    let _ = child.start_kill();
                    let _ = child.wait().await;
                    return Err(map_fence_error(code));
                }
            }
            Ok(Ok(_)) => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                return Err(RecorderSupervisorError::FenceUnavailable(
                    "root-fence exited before signaling ready".into(),
                ));
            }
            Ok(Err(err)) => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                return Err(RecorderSupervisorError::FenceUnavailable(err));
            }
            Err(_) => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                return Err(RecorderSupervisorError::FenceUnavailable(
                    "root-fence ready timed out".into(),
                ));
            }
        }

        // Re-verify legacy lock absence and validate/write manifest strictly under the held fence.
        let manifest_path = hooks_root.join(ROOT_MANIFEST_FILE);
        let manifest_result = check_no_legacy_lock(hooks_root).and_then(|()| {
            match read_manifest_gateway(&manifest_path) {
                Ok(Some(existing)) if existing != gateway_origin => {
                    Err(RecorderSupervisorError::IdentityMismatch(format!(
                        "expected {gateway_origin}, found {existing}"
                    )))
                }
                Ok(Some(_)) => Ok(()),
                Ok(None) => write_manifest_atomic(hooks_root, gateway_origin),
                Err(err) => Err(err),
            }
        });
        if let Err(err) = manifest_result {
            drop(stdin);
            let _ = tokio::time::timeout(CHILD_CLOSE_TIMEOUT, child.wait()).await;
            let _ = child.start_kill();
            let _ = child.wait().await;
            return Err(err);
        }

        let releasing = Arc::new(AtomicBool::new(false));
        let lost = CancellationToken::new();
        let releasing_watch = releasing.clone();
        let lost_watch = lost.clone();
        let wait_task = tokio::spawn(async move {
            // Keep stdout reader alive until child exits so root-fence never gets SIGPIPE.
            let _stdout_keep = reader;
            let _ = child.wait().await;
            if !releasing_watch.load(Ordering::Acquire) {
                lost_watch.cancel();
            }
        });

        Ok(Self {
            stdin: Some(stdin),
            releasing,
            lost,
            wait_task: Some(wait_task),
            stderr_tail,
        })
    }

    pub fn lost_token(&self) -> CancellationToken {
        self.lost.clone()
    }

    pub fn is_held(&self) -> bool {
        !self.lost.is_cancelled() && !self.releasing.load(Ordering::Acquire)
    }

    pub fn stderr_tail(&self) -> String {
        let guard = self
            .stderr_tail
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        String::from_utf8_lossy(&guard).into_owned()
    }

    pub async fn release(mut self) {
        self.releasing.store(true, Ordering::Release);
        drop(self.stdin.take());
        if let Some(mut task) = self.wait_task.take() {
            if tokio::time::timeout(CHILD_CLOSE_TIMEOUT, &mut task)
                .await
                .is_err()
            {
                task.abort();
                let _ = task.await;
            }
        }
    }
}

impl Drop for RootFenceHandle {
    fn drop(&mut self) {
        self.releasing.store(true, Ordering::Release);
        self.stdin.take();
        if let Some(task) = self.wait_task.take() {
            task.abort();
        }
    }
}

fn check_no_legacy_lock(hooks_root: &Path) -> Result<(), RecorderSupervisorError> {
    let legacy_lock = hooks_root.join(LEGACY_OWNER_LOCK_FILE);
    match std::fs::symlink_metadata(&legacy_lock) {
        Ok(_) => Err(RecorderSupervisorError::LegacyLockPresent(
            "legacy .gateway-owner.lock present; explicit migration required".into(),
        )),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(RecorderSupervisorError::PathInvalid(format!(
            "stat {}: {err}",
            legacy_lock.display()
        ))),
    }
}

fn map_fence_error(code: &str) -> RecorderSupervisorError {
    match code {
        "recording_root_owned_or_abandoned" => {
            RecorderSupervisorError::RootOwned(code.to_string())
        }
        "recording_permissions_invalid" => {
            RecorderSupervisorError::PermissionsInvalid(code.to_string())
        }
        "recording_root_owner_changed" | "recording_root_lock_invalid" => {
            RecorderSupervisorError::FenceUnavailable(code.to_string())
        }
        other => RecorderSupervisorError::FenceUnavailable(format!("unexpected code: {other}")),
    }
}

struct PendingRpcMap {
    waiters: HashMap<String, oneshot::Sender<Result<Value, RecorderWriteError>>>,
    closed_reason: Option<String>,
}

/// Persistent `nexus-pact-recorder hook-runner` child process with strict stdout RPC correlation
/// and out-of-band `compact.finished` demultiplexing.
pub struct HookRunnerProcess {
    generation: String,
    stdin: Arc<AsyncMutex<Option<ChildStdin>>>,
    pending: Arc<Mutex<PendingRpcMap>>,
    compact_finished_tx: broadcast::Sender<CompactFinishedEvent>,
    exited: Arc<AtomicBool>,
    stderr_tail: Arc<Mutex<Vec<u8>>>,
    child: Arc<AsyncMutex<Option<Child>>>,
    stdout_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl HookRunnerProcess {
    pub fn spawn(config: &PactWriterConfig) -> Result<Self, RecorderSupervisorError> {
        let mut cmd = Command::new(&config.binary);
        cmd.arg("hook-runner")
            .arg("--root")
            .arg(&config.hooks_root)
            .arg("--gateway")
            .arg(&config.gateway_origin)
            .arg("--generation")
            .arg(&config.generation);
        if let Some(max_lanes) = config.max_open_lanes {
            cmd.arg("--max-open-lanes").arg(max_lanes.to_string());
        }
        cmd.current_dir(&config.hooks_root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        configure_clean_child_env(&mut cmd, &config.nexus_home, true);

        let mut child = cmd
            .spawn()
            .map_err(|err| RecorderSupervisorError::SpawnFailed(err.to_string()))?;
        let stdin = child.stdin.take().ok_or_else(|| {
            RecorderSupervisorError::SpawnFailed("hook-runner stdin unavailable".into())
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            RecorderSupervisorError::SpawnFailed("hook-runner stdout unavailable".into())
        })?;
        let stderr = child.stderr.take();

        let stderr_tail = Arc::new(Mutex::new(Vec::new()));
        if let Some(stderr) = stderr {
            let tail = stderr_tail.clone();
            tokio::spawn(async move {
                drain_stderr_ring(stderr, tail).await;
            });
        }

        let pending = Arc::new(Mutex::new(PendingRpcMap {
            waiters: HashMap::new(),
            closed_reason: None,
        }));
        let (compact_finished_tx, _) = broadcast::channel(COMPACT_EVENT_CHANNEL_CAPACITY);
        let exited = Arc::new(AtomicBool::new(false));

        let pending_reader = pending.clone();
        let compact_tx = compact_finished_tx.clone();
        let exited_reader = exited.clone();
        let expected_gen = config.generation.clone();
        let stdout_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            let mut buf = Vec::new();
            let close_reason = loop {
                buf.clear();
                match read_bounded_line(&mut reader, &mut buf, MAX_FRAME_BYTES).await {
                    Ok(0) => break "hook-runner stdout closed".to_string(),
                    Ok(_) => {
                        let parsed: Value = match serde_json::from_slice(&buf) {
                            Ok(v) => v,
                            Err(err) => {
                                break format!("hook-runner emitted invalid JSON: {err}");
                            }
                        };
                        if parsed.get("event").and_then(Value::as_str) == Some("compact.finished") {
                            match parse_compact_finished(&parsed, &expected_gen) {
                                Some(finished) => {
                                    let _ = compact_tx.send(finished);
                                    continue;
                                }
                                None => {
                                    break "hook-runner emitted invalid compact.finished frame"
                                        .to_string();
                                }
                            }
                        }
                        let Some(req_id) = parsed.get("requestId").and_then(Value::as_str) else {
                            break "hook-runner reply missing requestId".to_string();
                        };
                        let waiter = {
                            let mut guard = pending_reader
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            guard.waiters.remove(req_id)
                        };
                        if let Some(tx) = waiter {
                            let _ = tx.send(Ok(parsed));
                        } else {
                            break format!("hook-runner reply for unknown requestId '{req_id}'");
                        }
                    }
                    Err(err) => break err,
                }
            };
            exited_reader.store(true, Ordering::Release);
            fail_all_pending(&pending_reader, &close_reason);
        });

        Ok(Self {
            generation: config.generation.clone(),
            stdin: Arc::new(AsyncMutex::new(Some(stdin))),
            pending,
            compact_finished_tx,
            exited,
            stderr_tail,
            child: Arc::new(AsyncMutex::new(Some(child))),
            stdout_task: Mutex::new(Some(stdout_task)),
        })
    }

    pub fn is_alive(&self) -> bool {
        !self.exited.load(Ordering::Acquire)
    }

    pub fn subscribe_compact_finished(&self) -> broadcast::Receiver<CompactFinishedEvent> {
        self.compact_finished_tx.subscribe()
    }

    pub fn stderr_tail(&self) -> String {
        let guard = self
            .stderr_tail
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        String::from_utf8_lossy(&guard).into_owned()
    }

    /// Send an ordered `nexus.processing.batch/v1` request and verify `requestId`, `generation`,
    /// `result.action == "continue"`, and `result.count == events.len()`.
    pub async fn write_batch(
        &self,
        request_id: &str,
        events: &[RecorderBatchEvent],
        checkpoint: Option<&str>,
        timeout: Duration,
    ) -> Result<BatchWriteAck, RecorderWriteError> {
        if request_id.trim().is_empty() || events.is_empty() {
            return Err(RecorderWriteError::InvalidRequest(
                "batch request requires non-empty requestId and events".into(),
            ));
        }
        let first_binding = &events[0].binding;
        if events.iter().any(|ev| {
            ev.binding.agent_id != first_binding.agent_id
                || ev.binding.session_id != first_binding.session_id
        }) {
            return Err(RecorderWriteError::BindingMismatch(
                "nexus.processing.batch/v1 requires a single (agentId, sessionId) binding per batch"
                    .into(),
            ));
        }
        let encoded_events: Vec<Value> = events
            .iter()
            .enumerate()
            .map(|(idx, ev)| {
                json!({
                    "protocol": SINGLE_PROTOCOL,
                    "event": "agent.output",
                    "requestId": format!("{request_id}_{idx}"),
                    "invocationId": ev.invocation_id,
                    "generation": self.generation,
                    "binding": {
                        "agentId": ev.binding.agent_id,
                        "runtimeId": ev.binding.runtime_id,
                        "sessionId": ev.binding.session_id,
                    },
                    "document": {
                        "kind": ev.kind,
                        "data": ev.data,
                    },
                })
            })
            .collect();
        let mut req = json!({
            "protocol": BATCH_PROTOCOL,
            "requestId": request_id,
            "generation": self.generation,
            "events": encoded_events,
        });
        if let Some(cp) = checkpoint {
            req["checkpoint"] = Value::String(cp.to_string());
        }

        let reply = self.send_rpc(request_id, &req, timeout).await?;
        validate_common_reply(&reply, BATCH_PROTOCOL, request_id, &self.generation)?;
        if let Some(code) = reply
            .get("error")
            .and_then(|e| e.get("code"))
            .and_then(Value::as_str)
        {
            return Err(map_worker_error_code(code));
        }
        let result = reply.get("result").and_then(Value::as_object).ok_or_else(|| {
            RecorderWriteError::ProtocolInvalid("batch reply missing result object".into())
        })?;
        let action = result.get("action").and_then(Value::as_str);
        let count = result
            .get("count")
            .and_then(Value::as_u64)
            .and_then(|n| usize::try_from(n).ok());
        if action != Some("continue") || count != Some(events.len()) {
            return Err(RecorderWriteError::ProtocolInvalid(format!(
                "batch reply mismatch: action={action:?} count={count:?} expected={}",
                events.len()
            )));
        }
        Ok(BatchWriteAck {
            request_id: request_id.to_string(),
            generation: self.generation.clone(),
            count: events.len(),
        })
    }

    /// Send a `nexus.recording.compact/v1` request for `agent_id`.
    ///
    /// Immediate replies carry `status: "accepted" | "busy"` (or `"nothing_to_do"` defensively);
    /// asynchronous completion reports arrive via [`Self::subscribe_compact_finished`].
    pub async fn request_compact(
        &self,
        request_id: &str,
        agent_id: &str,
        timeout: Duration,
    ) -> Result<CompactAck, RecorderWriteError> {
        if request_id.trim().is_empty() || agent_id.trim().is_empty() {
            return Err(RecorderWriteError::InvalidRequest(
                "compact request requires non-empty requestId and agentId".into(),
            ));
        }
        let req = json!({
            "protocol": COMPACT_PROTOCOL,
            "requestId": request_id,
            "generation": self.generation,
            "binding": { "agentId": agent_id },
        });
        let reply = self.send_rpc(request_id, &req, timeout).await?;
        validate_common_reply(&reply, COMPACT_PROTOCOL, request_id, &self.generation)?;
        if let Some(code) = reply
            .get("error")
            .and_then(|e| e.get("code"))
            .and_then(Value::as_str)
        {
            return Err(map_worker_error_code(code));
        }
        let result = reply.get("result").and_then(Value::as_object).ok_or_else(|| {
            RecorderWriteError::ProtocolInvalid("compact reply missing result object".into())
        })?;
        if result.get("action").and_then(Value::as_str) != Some("continue") {
            return Err(RecorderWriteError::ProtocolInvalid(
                "compact reply action must be 'continue'".into(),
            ));
        }
        let status = result
            .get("status")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                RecorderWriteError::ProtocolInvalid("compact reply missing status".into())
            })?;
        if !matches!(status, "accepted" | "busy" | "nothing_to_do") {
            return Err(RecorderWriteError::ProtocolInvalid(format!(
                "unexpected compact reply status '{status}'"
            )));
        }
        let reply_agent = result
            .get("agentId")
            .and_then(Value::as_str)
            .unwrap_or(agent_id)
            .to_string();
        Ok(CompactAck {
            request_id: request_id.to_string(),
            generation: self.generation.clone(),
            status: status.to_string(),
            agent_id: reply_agent,
            recording_id: result
                .get("recordingId")
                .and_then(Value::as_str)
                .map(str::to_string),
            reason: result
                .get("reason")
                .and_then(Value::as_str)
                .map(str::to_string),
        })
    }

    async fn send_rpc(
        &self,
        request_id: &str,
        payload: &Value,
        timeout: Duration,
    ) -> Result<Value, RecorderWriteError> {
        let mut line = serde_json::to_vec(payload)
            .map_err(|err| RecorderWriteError::InvalidRequest(err.to_string()))?;
        line.push(b'\n');
        if line.len() > MAX_FRAME_BYTES {
            return Err(RecorderWriteError::InvalidRequest(format!(
                "frame size {} exceeds {} byte limit",
                line.len(),
                MAX_FRAME_BYTES
            )));
        }

        let deadline = tokio::time::Instant::now() + timeout;
        let (tx, rx) = oneshot::channel();
        {
            let mut guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(reason) = &guard.closed_reason {
                return Err(RecorderWriteError::Unavailable(reason.clone()));
            }
            if guard.waiters.contains_key(request_id) {
                return Err(RecorderWriteError::InvalidRequest(format!(
                    "duplicate in-flight requestId '{request_id}'"
                )));
            }
            guard.waiters.insert(request_id.to_string(), tx);
        }

        let write_future = async {
            let mut stdin_guard = self.stdin.lock().await;
            match stdin_guard.as_mut() {
                Some(stdin) => {
                    let res = stdin.write_all(&line).await;
                    if res.is_ok() {
                        stdin.flush().await
                    } else {
                        res
                    }
                }
                None => Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "hook-runner stdin closed",
                )),
            }
        };
        match tokio::time::timeout_at(deadline, write_future).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                self.exited.store(true, Ordering::Release);
                let reason = format!("write to hook-runner failed: {err}");
                {
                    let mut guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                    guard.waiters.remove(request_id);
                }
                fail_all_pending(&self.pending, &reason);
                if let Ok(mut stdin_guard) = self.stdin.try_lock() {
                    stdin_guard.take();
                }
                return Err(RecorderWriteError::LostAck(reason));
            }
            Err(_) => {
                // Bound the entire RPC including stdin lock/write/flush: a non-reading child with
                // a frame larger than the OS pipe buffer must time out and be killed immediately.
                self.exited.store(true, Ordering::Release);
                {
                    let mut guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                    guard.waiters.remove(request_id);
                }
                fail_all_pending(&self.pending, "hook-runner request write timed out");
                self.kill_child_now().await;
                return Err(RecorderWriteError::Timeout);
            }
        }

        match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(RecorderWriteError::LostAck(
                "hook-runner waiter dropped before reply".into(),
            )),
            Err(_) => {
                // Taint the runner on timeout and close stdin (without blocking on a wedged pipe)
                // so hook-runner cannot deliver a late reply into a subsequent call.
                self.exited.store(true, Ordering::Release);
                {
                    let mut guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                    guard.waiters.remove(request_id);
                }
                fail_all_pending(&self.pending, "hook-runner request timed out");
                if let Ok(mut stdin_guard) = self.stdin.try_lock() {
                    stdin_guard.take();
                } else {
                    self.kill_child_now().await;
                }
                Err(RecorderWriteError::Timeout)
            }
        }
    }

    async fn kill_child_now(&self) {
        if let Some(mut child) = self.child.lock().await.take() {
            let _ = child.start_kill();
            let _ = tokio::time::timeout(CHILD_CLOSE_TIMEOUT, child.wait()).await;
        }
        if let Ok(mut stdin_guard) = self.stdin.try_lock() {
            stdin_guard.take();
        }
    }

    fn kill_now_sync(&self) {
        self.exited.store(true, Ordering::Release);
        fail_all_pending(&self.pending, "hook-runner dropped");
        if let Ok(mut stdin_guard) = self.stdin.try_lock() {
            stdin_guard.take();
        }
        if let Ok(mut child_guard) = self.child.try_lock() {
            if let Some(child) = child_guard.as_mut() {
                let _ = child.start_kill();
            }
        }
        if let Some(task) = self
            .stdout_task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            task.abort();
        }
    }

    /// Immediate termination used when the root fence is lost: never waits on `self.stdin.lock()`,
    /// so a blocked pipe write cannot stall child teardown.
    pub async fn force_shutdown(&self) {
        self.exited.store(true, Ordering::Release);
        fail_all_pending(&self.pending, "recording root fence lost");
        self.kill_child_now().await;
        let task = self
            .stdout_task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(mut task) = task {
            if tokio::time::timeout(Duration::from_secs(2), &mut task)
                .await
                .is_err()
            {
                task.abort();
                let _ = task.await;
            }
        }
    }

    pub async fn shutdown(&self) {
        let never = CancellationToken::new();
        self.shutdown_or_force_on(&never).await;
    }

    /// Graceful stdin-EOF shutdown that races both stdin-lock acquisition and `child.wait()`
    /// against `fence_lost` on the exact same `Child` handle. If the root fence is lost during
    /// teardown or runner respawn, `hook-runner` is killed immediately before any late flush.
    pub async fn shutdown_or_force_on(&self, fence_lost: &CancellationToken) {
        if fence_lost.is_cancelled() {
            self.force_shutdown().await;
            return;
        }
        self.exited.store(true, Ordering::Release);
        let stdin_closed_cleanly = tokio::select! {
            biased;
            _ = fence_lost.cancelled() => false,
            res = tokio::time::timeout(Duration::from_millis(250), self.stdin.lock()) => {
                match res {
                    Ok(mut stdin_guard) => {
                        stdin_guard.take();
                        true
                    }
                    Err(_) => false,
                }
            }
        };
        if let Some(mut child) = self.child.lock().await.take() {
            let exited_cleanly = if !stdin_closed_cleanly || fence_lost.is_cancelled() {
                false
            } else {
                tokio::select! {
                    biased;
                    _ = fence_lost.cancelled() => false,
                    wait_res = tokio::time::timeout(CHILD_CLOSE_TIMEOUT, child.wait()) => {
                        wait_res.is_ok()
                    }
                }
            };
            if !exited_cleanly {
                let _ = child.start_kill();
                let _ = tokio::time::timeout(CHILD_CLOSE_TIMEOUT, child.wait()).await;
            }
        }
        if let Ok(mut stdin_guard) = self.stdin.try_lock() {
            stdin_guard.take();
        }
        fail_all_pending(&self.pending, "hook-runner shut down");
        let task = self
            .stdout_task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(mut task) = task {
            if tokio::time::timeout(Duration::from_secs(2), &mut task)
                .await
                .is_err()
            {
                task.abort();
                let _ = task.await;
            }
        }
    }
}

impl Drop for HookRunnerProcess {
    fn drop(&mut self) {
        self.kill_now_sync();
    }
}

fn validate_common_reply(
    reply: &Value,
    expected_protocol: &str,
    expected_request_id: &str,
    expected_generation: &str,
) -> Result<(), RecorderWriteError> {
    let proto = reply.get("protocol").and_then(Value::as_str);
    let req_id = reply.get("requestId").and_then(Value::as_str);
    let gen_val = reply.get("generation").and_then(Value::as_str);
    if proto != Some(expected_protocol)
        || req_id != Some(expected_request_id)
        || gen_val != Some(expected_generation)
    {
        return Err(RecorderWriteError::ProtocolInvalid(format!(
            "reply envelope mismatch: protocol={proto:?} requestId={req_id:?} generation={gen_val:?}"
        )));
    }
    Ok(())
}

fn map_worker_error_code(code: &str) -> RecorderWriteError {
    match code {
        "backpressure" => RecorderWriteError::Backpressure(code.to_string()),
        "unavailable" => RecorderWriteError::Unavailable(code.to_string()),
        "identity_mismatch" => RecorderWriteError::IdentityMismatch(code.to_string()),
        "binding_mismatch" => RecorderWriteError::BindingMismatch(code.to_string()),
        "invalid_request" => RecorderWriteError::InvalidRequest(code.to_string()),
        other => RecorderWriteError::Unavailable(other.to_string()),
    }
}

fn parse_compact_finished(val: &Value, expected_generation: &str) -> Option<CompactFinishedEvent> {
    if val.get("protocol").and_then(Value::as_str) != Some(COMPACT_PROTOCOL) {
        return None;
    }
    if val.get("event").and_then(Value::as_str) != Some("compact.finished") {
        return None;
    }
    let gen_val = val.get("generation").and_then(Value::as_str)?;
    if gen_val != expected_generation {
        return None;
    }
    let request_id = val.get("requestId").and_then(Value::as_str)?.to_string();
    let agent_id = val.get("agentId").and_then(Value::as_str)?.to_string();
    let recording_id = val
        .get("recordingId")
        .and_then(Value::as_str)
        .map(str::to_string);
    let result = val.get("result")?.as_object()?;
    let status = result.get("status").and_then(Value::as_str)?.to_string();
    let aborted = result
        .get("aborted")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let bytes_before = result
        .get("bytesBefore")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let bytes_after = result
        .get("bytesAfter")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let duration_ms = result
        .get("durationMs")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cpu_ms = result.get("cpuMs").and_then(Value::as_u64).unwrap_or(0);
    let cancel_wait_ms = result.get("cancelWaitMs").and_then(Value::as_u64);
    let error = result
        .get("error")
        .and_then(Value::as_str)
        .map(str::to_string);
    let reason = result
        .get("reason")
        .and_then(Value::as_str)
        .map(str::to_string);
    Some(CompactFinishedEvent {
        request_id,
        generation: gen_val.to_string(),
        agent_id,
        recording_id,
        status,
        aborted,
        bytes_before,
        bytes_after,
        duration_ms,
        cpu_ms,
        cancel_wait_ms,
        error,
        reason,
    })
}

fn fail_all_pending(pending: &Mutex<PendingRpcMap>, reason: &str) {
    let waiters: Vec<_> = {
        let mut guard = pending.lock().unwrap_or_else(|e| e.into_inner());
        if guard.closed_reason.is_none() {
            guard.closed_reason = Some(reason.to_string());
        }
        guard.waiters.drain().collect()
    };
    for (_, tx) in waiters {
        let _ = tx.send(Err(RecorderWriteError::LostAck(reason.to_string())));
    }
}

async fn read_bounded_line<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    out: &mut Vec<u8>,
    max_bytes: usize,
) -> Result<usize, String> {
    let mut total = 0usize;
    loop {
        let available = reader
            .fill_buf()
            .await
            .map_err(|err| format!("stdout read error: {err}"))?;
        if available.is_empty() {
            return Ok(total);
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            let chunk = &available[..=pos];
            if total.saturating_add(chunk.len()) > max_bytes {
                return Err(format!("stdout frame exceeded {max_bytes} bytes"));
            }
            out.extend_from_slice(&available[..pos]);
            let consumed = chunk.len();
            reader.consume(consumed);
            total += consumed;
            return Ok(total);
        }
        let len = available.len();
        if total.saturating_add(len) > max_bytes {
            return Err(format!("stdout frame exceeded {max_bytes} bytes"));
        }
        out.extend_from_slice(available);
        reader.consume(len);
        total += len;
    }
}

async fn drain_stderr_ring<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    ring: Arc<Mutex<Vec<u8>>>,
) {
    let mut chunk = [0u8; 4096];
    loop {
        match reader.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let mut guard = ring.lock().unwrap_or_else(|e| e.into_inner());
                guard.extend_from_slice(&chunk[..n]);
                if guard.len() > MAX_STDERR_TAIL_BYTES {
                    let excess = guard.len() - MAX_STDERR_TAIL_BYTES;
                    guard.drain(..excess);
                }
            }
        }
    }
}

/// Daemon-owned PACT recorder supervisor pairing one [`RootFenceHandle`] with one
/// [`HookRunnerProcess`] in strict lock order (acquire fence -> spawn runner; shutdown runner ->
/// release fence).
///
/// Field declaration order mirrors shutdown order so even an abrupt `Drop` stops `fence_watcher`
/// and tears down `runner` before dropping `fence`.
pub struct PactRecorderSupervisor {
    config: PactWriterConfig,
    fence_watcher: Mutex<Option<tokio::task::JoinHandle<()>>>,
    runner_lifecycle: Arc<AsyncMutex<()>>,
    runner: Arc<Mutex<Option<Arc<HookRunnerProcess>>>>,
    compact_tx: broadcast::Sender<CompactFinishedEvent>,
    compact_forwarder: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    stopped: AtomicBool,
    fence_lost: CancellationToken,
    fence: Mutex<Option<RootFenceHandle>>,
}

fn spawn_compact_relay(
    runner: &HookRunnerProcess,
    compact_tx: broadcast::Sender<CompactFinishedEvent>,
) -> tokio::task::JoinHandle<()> {
    let mut rx = runner.subscribe_compact_finished();
    tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(ev) => {
                    let _ = compact_tx.send(ev);
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    })
}

impl PactRecorderSupervisor {
    pub async fn start(config: PactWriterConfig) -> Result<Self, RecorderSupervisorError> {
        let fence = RootFenceHandle::acquire(
            &config.binary,
            &config.hooks_root,
            &config.gateway_origin,
            &config.nexus_home,
        )
        .await?;
        let runner = match HookRunnerProcess::spawn(&config) {
            Ok(runner) => Arc::new(runner),
            Err(err) => {
                fence.release().await;
                return Err(err);
            }
        };
        let (compact_tx, _) = broadcast::channel(COMPACT_EVENT_CHANNEL_CAPACITY);
        let relay = spawn_compact_relay(&runner, compact_tx.clone());
        let compact_forwarder = Arc::new(Mutex::new(Some(relay)));
        let fence_lost = fence.lost_token();
        let runner_lifecycle = Arc::new(AsyncMutex::new(()));
        let runner_slot = Arc::new(Mutex::new(Some(runner)));

        // If the root fence ever exits unexpectedly, tear down hook-runner immediately so we
        // never continue writing under a lost fence.
        let watcher_lost = fence_lost.clone();
        let watcher_lifecycle = runner_lifecycle.clone();
        let watcher_runner = runner_slot.clone();
        let watcher_relay = compact_forwarder.clone();
        let fence_watcher = tokio::spawn(async move {
            watcher_lost.cancelled().await;
            let _lifecycle = watcher_lifecycle.lock().await;
            if let Some(relay) = watcher_relay
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
            {
                relay.abort();
            }
            let runner = watcher_runner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(runner) = runner {
                tracing::warn!(
                    target: "nexus::pact_recorder",
                    "recording root fence lost unexpectedly; force-stopping hook-runner"
                );
                runner.force_shutdown().await;
            }
        });

        Ok(Self {
            config,
            fence_watcher: Mutex::new(Some(fence_watcher)),
            runner_lifecycle,
            runner: runner_slot,
            compact_tx,
            compact_forwarder,
            stopped: AtomicBool::new(false),
            fence_lost,
            fence: Mutex::new(Some(fence)),
        })
    }

    pub fn config(&self) -> &PactWriterConfig {
        &self.config
    }

    fn terminal_error(&self) -> Option<RecorderWriteError> {
        if self.fence_lost.is_cancelled() {
            Some(RecorderWriteError::FenceLost)
        } else if self.stopped.load(Ordering::Acquire) {
            Some(RecorderWriteError::Unavailable(
                "recorder supervisor shut down".into(),
            ))
        } else {
            None
        }
    }

    pub fn is_healthy(&self) -> bool {
        if self.terminal_error().is_some() {
            return false;
        }
        self.runner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .is_some_and(|r| r.is_alive())
    }

    pub fn subscribe_compact_finished(&self) -> broadcast::Receiver<CompactFinishedEvent> {
        self.compact_tx.subscribe()
    }

    async fn ensure_runner(&self) -> Result<Arc<HookRunnerProcess>, RecorderWriteError> {
        if let Some(err) = self.terminal_error() {
            return Err(err);
        }
        if let Some(existing) = self
            .runner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            if existing.is_alive() {
                return Ok(existing);
            }
        }
        let _lifecycle = self.runner_lifecycle.lock().await;
        if let Some(err) = self.terminal_error() {
            return Err(err);
        }
        let previous = {
            let mut guard = self.runner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = guard.as_ref() {
                if existing.is_alive() {
                    return Ok(existing.clone());
                }
            }
            guard.take()
        };
        if let Some(relay) = self
            .compact_forwarder
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            relay.abort();
        }
        // Join the exited/tainted child completely before spawning a replacement so per-agent
        // writer locks are released cleanly first, racing against fence loss on the same handle.
        if let Some(old_runner) = previous {
            old_runner.shutdown_or_force_on(&self.fence_lost).await;
        }
        if let Some(err) = self.terminal_error() {
            return Err(err);
        }
        let fresh = Arc::new(
            HookRunnerProcess::spawn(&self.config)
                .map_err(|err| RecorderWriteError::Unavailable(err.to_string()))?,
        );
        if let Some(err) = self.terminal_error() {
            fresh.force_shutdown().await;
            return Err(err);
        }
        let relay = spawn_compact_relay(&fresh, self.compact_tx.clone());
        *self
            .compact_forwarder
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(relay);
        *self.runner.lock().unwrap_or_else(|e| e.into_inner()) = Some(fresh.clone());
        Ok(fresh)
    }

    pub async fn write_batch(
        &self,
        request_id: &str,
        events: &[RecorderBatchEvent],
        checkpoint: Option<&str>,
        timeout: Duration,
    ) -> Result<BatchWriteAck, RecorderWriteError> {
        let runner = self.ensure_runner().await?;
        let res = runner
            .write_batch(request_id, events, checkpoint, timeout)
            .await;
        if let Some(err) = self.terminal_error() {
            return Err(err);
        }
        res
    }

    pub async fn request_compact(
        &self,
        request_id: &str,
        agent_id: &str,
        timeout: Duration,
    ) -> Result<CompactAck, RecorderWriteError> {
        let runner = self.ensure_runner().await?;
        let res = runner.request_compact(request_id, agent_id, timeout).await;
        if let Some(err) = self.terminal_error() {
            return Err(err);
        }
        res
    }

    /// Clean shutdown in strict lock order: mark terminal first so retained handles can never
    /// spawn an unfenced runner, then join `hook-runner` (racing graceful wait against root-fence
    /// loss on the same child handle), then release `root-fence`.
    pub async fn shutdown(&self) {
        self.stopped.store(true, Ordering::Release);
        let _lifecycle = self.runner_lifecycle.lock().await;
        let relay = self
            .compact_forwarder
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(relay) = relay {
            relay.abort();
            let _ = relay.await;
        }
        let runner = self
            .runner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(runner) = runner {
            runner.shutdown_or_force_on(&self.fence_lost).await;
        }
        let watcher = self
            .fence_watcher
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(watcher) = watcher {
            watcher.abort();
            let _ = watcher.await;
        }
        let fence = self
            .fence
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(fence) = fence {
            fence.release().await;
        }
    }
}

impl Drop for PactRecorderSupervisor {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
        if let Some(watcher) = self
            .fence_watcher
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            watcher.abort();
        }
        if let Some(relay) = self
            .compact_forwarder
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            relay.abort();
        }
        if let Some(runner) = self
            .runner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            runner.kill_now_sync();
        }
        // `self.fence` drops last so `hook-runner` is always signalled first.
        let _ = self
            .fence
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
    }
}

const FEEDER_QUEUE_CAPACITY: usize = 2_048;
const FEEDER_MAX_BATCH_EVENTS: usize = 32;
/// Coalescing byte budget for multi-event batches. A single event between `FEEDER_MAX_BATCH_BYTES`
/// (4 MiB) and `MAX_SINGLE_EVENT_BYTES` (~8 MiB) is sent alone as a singleton batch without
/// coalescing any additional events onto it.
const FEEDER_MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;
const MAX_SINGLE_EVENT_BYTES: usize = MAX_FRAME_BYTES - 4096;
/// Aggregate in-memory byte ceiling across all buffered events in the feeder channel so a stall or
/// handoff can never retain unbounded RAM even with 2,048 channel slots.
pub const FEEDER_MAX_QUEUED_BYTES: usize = 32 * 1024 * 1024;
const FEEDER_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const FEEDER_SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_FENCE_REACQUIRE_TIMEOUT: Duration = Duration::from_secs(60);
const FENCE_REACQUIRE_INITIAL_DELAY: Duration = Duration::from_millis(50);
const FENCE_REACQUIRE_MAX_DELAY: Duration = Duration::from_secs(1);
pub const MAX_TRACKED_OPEN_TURNS: usize = 1_024;

struct QueuedBytesLease {
    counter: Arc<AtomicUsize>,
    bytes: usize,
}

impl Drop for QueuedBytesLease {
    fn drop(&mut self) {
        self.counter.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

fn try_acquire_queued_bytes(
    counter: &Arc<AtomicUsize>,
    limit: usize,
    bytes: usize,
) -> Option<QueuedBytesLease> {
    let mut current = counter.load(Ordering::Acquire);
    loop {
        let next = current.checked_add(bytes)?;
        if next > limit {
            return None;
        }
        match counter.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => {
                return Some(QueuedBytesLease {
                    counter: counter.clone(),
                    bytes,
                });
            }
            Err(observed) => current = observed,
        }
    }
}

struct QueuedRecorderEvent {
    event: RecorderBatchEvent,
    approx_bytes: usize,
    _bytes_lease: QueuedBytesLease,
    turn_id: Option<String>,
    helper_id: Option<String>,
    client_message_id: Option<String>,
    piece_seq: Option<u64>,
    piece_count: Option<u64>,
    late_after_end: bool,
}

#[derive(Default)]
struct TurnCoverage {
    recorded_seqs: BTreeSet<u64>,
    dropped: bool,
}

type TurnCoverageKey = (String, String, String);

/// Bounded tracker for in-flight turn piece coverage across both acknowledged and failed writes.
struct TurnCoverageTracker {
    max_entries: usize,
    entries: HashMap<TurnCoverageKey, TurnCoverage>,
    order: VecDeque<TurnCoverageKey>,
}

impl TurnCoverageTracker {
    fn new(max_entries: usize) -> Self {
        Self {
            max_entries: max_entries.max(1),
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn entry_bounded(&mut self, key: TurnCoverageKey) -> &mut TurnCoverage {
        if !self.entries.contains_key(&key) {
            while self.entries.len() >= self.max_entries {
                match self.order.pop_front() {
                    Some(oldest) => {
                        if self.entries.remove(&oldest).is_some() {
                            break;
                        }
                    }
                    None => break,
                }
            }
            self.order.push_back(key.clone());
            self.entries.insert(key.clone(), TurnCoverage::default());
        }
        self.entries
            .get_mut(&key)
            .expect("coverage key inserted above")
    }

    fn remove(&mut self, key: &TurnCoverageKey) -> Option<TurnCoverage> {
        let removed = self.entries.remove(key);
        if self.order.len() > self.max_entries.saturating_mul(2) {
            self.order.retain(|k| self.entries.contains_key(k));
        }
        removed
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn record_ack(&mut self, item: QueuedRecorderEvent) -> Option<TurnRecordedReceipt> {
        let turn_id = item.turn_id?;
        let helper_key = item.helper_id.clone().unwrap_or_default();
        let key = (
            item.event.binding.session_id.clone(),
            helper_key,
            turn_id.clone(),
        );
        let entry = self.entry_bounded(key.clone());
        if !item.late_after_end {
            if let Some(piece_seq) = item.piece_seq {
                entry.recorded_seqs.insert(piece_seq);
            }
        }
        if item.event.kind == AgentUpdateKind::TurnEnd && !item.late_after_end {
            let finished = self.remove(&key).unwrap_or_default();
            let expected_pieces = item.piece_count.or(item.piece_seq);
            let missing_pieces: Vec<u64> = match expected_pieces {
                Some(expected) if expected >= 1 => (1..=expected)
                    .filter(|n| !finished.recorded_seqs.contains(n))
                    .collect(),
                _ => Vec::new(),
            };
            let recorded_pieces = Some(finished.recorded_seqs.len() as u64);
            let complete = !finished.dropped
                && expected_pieces.is_some_and(|n| n >= 1)
                && missing_pieces.is_empty()
                && recorded_pieces == expected_pieces;
            return Some(TurnRecordedReceipt {
                agent_id: Some(item.event.binding.agent_id),
                session_id: item.event.binding.session_id,
                helper_id: item.helper_id,
                step: None,
                step_id: None,
                turn_id: Some(turn_id),
                client_message_id: item.client_message_id,
                complete,
                expected_pieces,
                recorded_pieces,
                missing_pieces,
                dropped: finished.dropped,
                reason: if complete {
                    "complete".to_string()
                } else if finished.dropped {
                    "recorder_write_failed".to_string()
                } else {
                    "incomplete".to_string()
                },
                occurred_at: nexus_common::now(),
            });
        }
        None
    }

    fn record_failure(&mut self, item: &QueuedRecorderEvent) {
        let Some(turn_id) = item.turn_id.as_ref() else {
            return;
        };
        let helper_key = item.helper_id.clone().unwrap_or_default();
        let key = (
            item.event.binding.session_id.clone(),
            helper_key,
            turn_id.clone(),
        );
        if item.event.kind == AgentUpdateKind::TurnEnd && !item.late_after_end {
            // Retire terminal failed turns so repeated failures never leak open coverage entries.
            self.remove(&key);
        } else {
            self.entry_bounded(key).dropped = true;
        }
    }
}

fn extract_trimmed_str(data: &Value, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        data.get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    })
}

fn extract_positive_u64(data: &Value, keys: &[&str]) -> Option<u64> {
    keys.iter().find_map(|key| {
        data.get(*key)
            .and_then(Value::as_u64)
            .filter(|n| *n >= 1)
    })
}

/// Non-blocking daemon-owned PACT event feeder backed by [`PactRecorderSupervisor`].
///
/// Streams verified agent output batches directly to `hook-runner` without any Gateway process
/// and emits `live.turn_recorded` receipts only after every piece of a turn through `TurnEnd`
/// has been acknowledged. When started via [`Self::start_or_reacquire`] while an outgoing
/// Gateway still holds `.gateway-owner.fence`, the feeder buffers incoming events and runs a
/// bounded reacquisition loop until the fence is released, then drains and saves queued turns.
#[derive(Clone)]
pub struct PactRecorderFeeder {
    config: PactWriterConfig,
    supervisor: Arc<Mutex<Option<Arc<PactRecorderSupervisor>>>>,
    compact_tx: broadcast::Sender<CompactFinishedEvent>,
    compact_relay: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    shutdown_token: CancellationToken,
    tx: Arc<Mutex<Option<mpsc::Sender<QueuedRecorderEvent>>>>,
    queued_bytes: Arc<AtomicUsize>,
    max_queued_bytes: usize,
    core_events: Arc<Mutex<Option<Arc<CoreEventHub>>>>,
    coverage: Arc<Mutex<TurnCoverageTracker>>,
    worker: Arc<AsyncMutex<Option<tokio::task::JoinHandle<()>>>>,
}

fn spawn_supervisor_compact_relay(
    supervisor: &PactRecorderSupervisor,
    compact_tx: broadcast::Sender<CompactFinishedEvent>,
) -> tokio::task::JoinHandle<()> {
    let mut rx = supervisor.subscribe_compact_finished();
    tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(ev) => {
                    let _ = compact_tx.send(ev);
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    })
}

impl PactRecorderFeeder {
    /// Strict immediate start: fails immediately if `.gateway-owner.fence` is currently held.
    pub async fn start(config: PactWriterConfig) -> Result<Self, RecorderSupervisorError> {
        let supervisor = Arc::new(PactRecorderSupervisor::start(config.clone()).await?);
        Ok(Self::from_initial_state(
            config,
            Some(supervisor),
            Duration::ZERO,
            FEEDER_MAX_QUEUED_BYTES,
        ))
    }

    /// Start immediately or, when an outgoing writer currently holds `.gateway-owner.fence`
    /// (`RecorderSupervisorError::RootOwned`), enter bounded reacquisition so events are buffered
    /// while the prior writer yields and releases the fence.
    ///
    /// Configuration, permission, identity, binary, and legacy `.gateway-owner.lock` errors fail
    /// immediately rather than retrying.
    pub async fn start_or_reacquire(
        config: PactWriterConfig,
    ) -> Result<Self, RecorderSupervisorError> {
        Self::start_or_reacquire_with_limits(
            config,
            DEFAULT_FENCE_REACQUIRE_TIMEOUT,
            FEEDER_MAX_QUEUED_BYTES,
        )
        .await
    }

    pub async fn start_or_reacquire_with_timeout(
        config: PactWriterConfig,
        reacquire_timeout: Duration,
    ) -> Result<Self, RecorderSupervisorError> {
        Self::start_or_reacquire_with_limits(config, reacquire_timeout, FEEDER_MAX_QUEUED_BYTES)
            .await
    }

    pub async fn start_or_reacquire_with_limits(
        config: PactWriterConfig,
        reacquire_timeout: Duration,
        max_queued_bytes: usize,
    ) -> Result<Self, RecorderSupervisorError> {
        match PactRecorderSupervisor::start(config.clone()).await {
            Ok(supervisor) => Ok(Self::from_initial_state(
                config,
                Some(Arc::new(supervisor)),
                reacquire_timeout,
                max_queued_bytes,
            )),
            Err(RecorderSupervisorError::RootOwned(reason)) => {
                tracing::info!(
                    target: "nexus::pact_recorder",
                    root = %config.root.display(),
                    %reason,
                    timeout_ms = reacquire_timeout.as_millis() as u64,
                    "recording root fence currently held by outgoing writer; starting bounded reacquisition"
                );
                Ok(Self::from_initial_state(
                    config,
                    None,
                    reacquire_timeout,
                    max_queued_bytes,
                ))
            }
            Err(err) => Err(err),
        }
    }

    fn from_initial_state(
        config: PactWriterConfig,
        initial_supervisor: Option<Arc<PactRecorderSupervisor>>,
        reacquire_timeout: Duration,
        max_queued_bytes: usize,
    ) -> Self {
        let (compact_tx, _) = broadcast::channel(COMPACT_EVENT_CHANNEL_CAPACITY);
        let initial_relay = initial_supervisor
            .as_ref()
            .map(|sup| spawn_supervisor_compact_relay(sup, compact_tx.clone()));
        let supervisor_slot = Arc::new(Mutex::new(initial_supervisor));
        let compact_relay = Arc::new(Mutex::new(initial_relay));
        let shutdown_token = CancellationToken::new();
        let queued_bytes = Arc::new(AtomicUsize::new(0));
        let core_events: Arc<Mutex<Option<Arc<CoreEventHub>>>> = Arc::new(Mutex::new(None));
        let coverage = Arc::new(Mutex::new(TurnCoverageTracker::new(MAX_TRACKED_OPEN_TURNS)));
        let (tx, rx) = mpsc::channel(FEEDER_QUEUE_CAPACITY);
        let worker = tokio::spawn(run_feeder_loop(
            config.clone(),
            supervisor_slot.clone(),
            compact_tx.clone(),
            compact_relay.clone(),
            shutdown_token.clone(),
            reacquire_timeout,
            core_events.clone(),
            coverage.clone(),
            rx,
        ));
        Self {
            config,
            supervisor: supervisor_slot,
            compact_tx,
            compact_relay,
            shutdown_token,
            tx: Arc::new(Mutex::new(Some(tx))),
            queued_bytes,
            max_queued_bytes: max_queued_bytes.max(1024),
            core_events,
            coverage,
            worker: Arc::new(AsyncMutex::new(Some(worker))),
        }
    }

    pub fn queued_bytes(&self) -> usize {
        self.queued_bytes.load(Ordering::Acquire)
    }

    pub fn tracked_open_turn_count(&self) -> usize {
        self.coverage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn config(&self) -> &PactWriterConfig {
        &self.config
    }

    pub fn supervisor(&self) -> Option<Arc<PactRecorderSupervisor>> {
        self.supervisor
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn is_healthy(&self) -> bool {
        if self.shutdown_token.is_cancelled() {
            return false;
        }
        self.supervisor
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .is_some_and(|s| s.is_healthy())
    }

    pub fn attach_core_events(&self, hub: Arc<CoreEventHub>) {
        *self
            .core_events
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(hub);
    }

    pub fn subscribe_compact_finished(&self) -> broadcast::Receiver<CompactFinishedEvent> {
        self.compact_tx.subscribe()
    }

    pub async fn request_compact(
        &self,
        request_id: &str,
        agent_id: &str,
        timeout: Duration,
    ) -> Result<CompactAck, RecorderWriteError> {
        let Some(supervisor) = self.supervisor() else {
            return Err(RecorderWriteError::Unavailable(
                "daemon PACT recorder supervisor not yet acquired".into(),
            ));
        };
        supervisor
            .request_compact(request_id, agent_id, timeout)
            .await
    }

    /// Observe one agent output event without ever blocking live emission.
    pub async fn observe(
        &self,
        store: &Store,
        session_id: &SessionId,
        kind: AgentUpdateKind,
        data: &Value,
    ) {
        let turn_id = extract_trimmed_str(data, &["turnId", "turn_id"]);
        let helper_id = extract_trimmed_str(data, &["helperId", "helper_id"]);
        let client_message_id =
            extract_trimmed_str(data, &["clientMessageId", "client_message_id"]);
        let piece_seq = extract_positive_u64(data, &["pieceSeq", "piece_seq"]);
        let piece_count = extract_positive_u64(data, &["pieceCount", "piece_count"]);
        let late_after_end =
            data.get("lateAfterEnd") == Some(&Value::Bool(true))
                || data.get("scopedAfterEnd") == Some(&Value::Bool(true));

        let binding = match resolve_verified_agent_binding(store, session_id).await {
            Ok(binding) => binding,
            Err(reason) => {
                self.notify_turn_dropped(
                    extract_trimmed_str(data, &["agentId", "agent_id"]),
                    &session_id.0,
                    helper_id,
                    turn_id,
                    reason,
                );
                return;
            }
        };
        let agent_id = binding.agent_id.clone();
        let approx_bytes = data.to_string().len().saturating_add(512);
        if approx_bytes > MAX_SINGLE_EVENT_BYTES {
            self.notify_turn_dropped(
                Some(agent_id),
                &session_id.0,
                helper_id,
                turn_id,
                "frame_too_large",
            );
            tracing::warn!(
                target: "nexus::pact_recorder",
                session = %session_id,
                approx_bytes,
                limit = MAX_SINGLE_EVENT_BYTES,
                "daemon PACT feeder rejected oversized event exceeding singleton frame limit"
            );
            return;
        }
        let Some(bytes_lease) =
            try_acquire_queued_bytes(&self.queued_bytes, self.max_queued_bytes, approx_bytes)
        else {
            self.notify_turn_dropped(
                Some(agent_id),
                &session_id.0,
                helper_id,
                turn_id,
                "queue_bytes_full",
            );
            tracing::warn!(
                target: "nexus::pact_recorder",
                session = %session_id,
                approx_bytes,
                queued_bytes = self.queued_bytes.load(Ordering::Acquire),
                max_queued_bytes = self.max_queued_bytes,
                "daemon PACT feeder rejected event exceeding queued byte budget"
            );
            return;
        };
        let queued = QueuedRecorderEvent {
            event: RecorderBatchEvent {
                invocation_id: uuid::Uuid::new_v4().to_string(),
                binding,
                kind,
                data: data.clone(),
            },
            approx_bytes,
            _bytes_lease: bytes_lease,
            turn_id: turn_id.clone(),
            helper_id: helper_id.clone(),
            client_message_id,
            piece_seq,
            piece_count,
            late_after_end,
        };

        let sender = self
            .tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let send_err = match sender {
            Some(tx) => tx.try_send(queued).err().map(|err| match err {
                mpsc::error::TrySendError::Full(_) => "queue_full",
                mpsc::error::TrySendError::Closed(_) => "feeder_closed",
            }),
            None => Some("feeder_shutting_down"),
        };
        if let Some(reason) = send_err {
            self.notify_turn_dropped(Some(agent_id), &session_id.0, helper_id, turn_id, reason);
            tracing::warn!(
                target: "nexus::pact_recorder",
                session = %session_id,
                reason,
                "daemon PACT feeder could not enqueue event"
            );
        }
    }

    fn notify_turn_dropped(
        &self,
        agent_id: Option<String>,
        session_id: &str,
        helper_id: Option<String>,
        turn_id: Option<String>,
        reason: &'static str,
    ) {
        let Some(turn_id) = turn_id else {
            return;
        };
        let hub = self
            .core_events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(hub) = hub {
            hub.mark_turn_dropped(
                agent_id,
                session_id,
                helper_id,
                turn_id,
                reason,
                nexus_common::now(),
            );
        }
    }

    /// Drain all enqueued batches into `hook-runner`, cancel any pending reacquisition, then shut
    /// down `hook-runner` BEFORE releasing `root-fence`.
    pub async fn shutdown(&self) {
        self.shutdown_token.cancel();
        let _ = self.tx.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(mut worker) = self.worker.lock().await.take() {
            if tokio::time::timeout(FEEDER_SHUTDOWN_DRAIN_TIMEOUT, &mut worker)
                .await
                .is_err()
            {
                worker.abort();
                let _ = worker.await;
            }
        }
        if let Some(relay) = self
            .compact_relay
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            relay.abort();
            let _ = relay.await;
        }
        let supervisor = self
            .supervisor
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(supervisor) = supervisor {
            supervisor.shutdown().await;
        }
    }
}

async fn reacquire_supervisor_bounded(
    config: &PactWriterConfig,
    supervisor_slot: &Arc<Mutex<Option<Arc<PactRecorderSupervisor>>>>,
    compact_tx: &broadcast::Sender<CompactFinishedEvent>,
    compact_relay: &Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    shutdown_token: &CancellationToken,
    reacquire_timeout: Duration,
) -> Result<Arc<PactRecorderSupervisor>, &'static str> {
    if let Some(existing) = supervisor_slot
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
    {
        return Ok(existing);
    }
    let deadline = tokio::time::Instant::now() + reacquire_timeout;
    let mut delay = FENCE_REACQUIRE_INITIAL_DELAY;
    loop {
        if shutdown_token.is_cancelled() {
            return Err("feeder_shutting_down");
        }
        match PactRecorderSupervisor::start(config.clone()).await {
            Ok(sup) => {
                let sup = Arc::new(sup);
                if shutdown_token.is_cancelled() {
                    sup.shutdown().await;
                    return Err("feeder_shutting_down");
                }
                let relay = spawn_supervisor_compact_relay(&sup, compact_tx.clone());
                *compact_relay.lock().unwrap_or_else(|e| e.into_inner()) = Some(relay);
                *supervisor_slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(sup.clone());
                tracing::info!(
                    target: "nexus::pact_recorder",
                    root = %config.root.display(),
                    "daemon-owned PACT recorder acquired root fence after outgoing writer released"
                );
                return Ok(sup);
            }
            Err(RecorderSupervisorError::RootOwned(_)) => {
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    tracing::error!(
                        target: "nexus::pact_recorder",
                        root = %config.root.display(),
                        "daemon-owned PACT recorder failed to acquire root fence within bounded timeout"
                    );
                    return Err("fence_reacquire_timeout");
                }
                let wait = delay.min(deadline.saturating_duration_since(now));
                tokio::select! {
                    biased;
                    _ = shutdown_token.cancelled() => return Err("feeder_shutting_down"),
                    _ = tokio::time::sleep(wait) => {}
                }
                delay = (delay * 2).min(FENCE_REACQUIRE_MAX_DELAY);
            }
            Err(err) => {
                tracing::error!(
                    target: "nexus::pact_recorder",
                    root = %config.root.display(),
                    %err,
                    "daemon-owned PACT recorder reacquisition aborted on terminal error"
                );
                return Err("recorder_start_failed");
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_feeder_loop(
    config: PactWriterConfig,
    supervisor_slot: Arc<Mutex<Option<Arc<PactRecorderSupervisor>>>>,
    compact_tx: broadcast::Sender<CompactFinishedEvent>,
    compact_relay: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    shutdown_token: CancellationToken,
    reacquire_timeout: Duration,
    core_events: Arc<Mutex<Option<Arc<CoreEventHub>>>>,
    coverage: Arc<Mutex<TurnCoverageTracker>>,
    mut rx: mpsc::Receiver<QueuedRecorderEvent>,
) {
    let mut seq: u64 = 0;
    let mut pending_next: Option<QueuedRecorderEvent> = None;
    let mut reacquire_terminal_reason: Option<&'static str> = None;

    // If started while an outgoing Gateway still holds `.gateway-owner.fence`, acquire proactively
    // before waiting for the first turn so health becomes true immediately upon fence release.
    // A transient `fence_reacquire_timeout` is NOT latched permanently: subsequent turns keep
    // retrying acquisition so releasing the fence later restores daemon recording cleanly.
    let has_initial = supervisor_slot
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .is_some();
    if !has_initial {
        match reacquire_supervisor_bounded(
            &config,
            &supervisor_slot,
            &compact_tx,
            &compact_relay,
            &shutdown_token,
            reacquire_timeout,
        )
        .await
        {
            Ok(_) => {}
            Err("fence_reacquire_timeout") => {}
            Err(terminal) => {
                reacquire_terminal_reason = Some(terminal);
            }
        }
    }

    loop {
        let first = match pending_next.take() {
            Some(item) => item,
            None => match rx.recv().await {
                Some(item) => item,
                None => break,
            },
        };
        if first.approx_bytes > MAX_SINGLE_EVENT_BYTES {
            coverage
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .record_failure(&first);
            if let (Some(hub), Some(turn_id)) = (
                core_events
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone(),
                first.turn_id,
            ) {
                hub.mark_turn_dropped(
                    Some(first.event.binding.agent_id),
                    &first.event.binding.session_id,
                    first.helper_id,
                    turn_id,
                    "frame_too_large",
                    nexus_common::now(),
                );
            }
            continue;
        }
        let batch_agent_id = first.event.binding.agent_id.clone();
        let batch_session_id = first.event.binding.session_id.clone();
        let mut batch_bytes = first.approx_bytes;
        let mut batch = Vec::with_capacity(FEEDER_MAX_BATCH_EVENTS);
        batch.push(first);
        // `hook-runner` requires every event in one `nexus.processing.batch/v1` request to share
        // the exact same `(agentId, sessionId)` binding. Coalesce additional same-binding events
        // only while below `FEEDER_MAX_BATCH_BYTES` (4 MiB); a single event between 4 MiB and
        // `MAX_SINGLE_EVENT_BYTES` (~8 MiB) is sent alone as a singleton batch.
        while batch.len() < FEEDER_MAX_BATCH_EVENTS && batch_bytes < FEEDER_MAX_BATCH_BYTES {
            match rx.try_recv() {
                Ok(next) => {
                    let same_binding = next.event.binding.agent_id == batch_agent_id
                        && next.event.binding.session_id == batch_session_id;
                    if !same_binding
                        || batch_bytes.saturating_add(next.approx_bytes) > FEEDER_MAX_BATCH_BYTES
                    {
                        pending_next = Some(next);
                        break;
                    }
                    batch_bytes = batch_bytes.saturating_add(next.approx_bytes);
                    batch.push(next);
                }
                Err(_) => break,
            }
        }

        let supervisor = if let Some(reason) = reacquire_terminal_reason {
            Err(reason)
        } else {
            let current = supervisor_slot
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            match current {
                Some(sup) => Ok(sup),
                None => match reacquire_supervisor_bounded(
                    &config,
                    &supervisor_slot,
                    &compact_tx,
                    &compact_relay,
                    &shutdown_token,
                    reacquire_timeout,
                )
                .await
                {
                    Ok(sup) => Ok(sup),
                    Err("fence_reacquire_timeout") => Err("fence_reacquire_timeout"),
                    Err(terminal) => {
                        reacquire_terminal_reason = Some(terminal);
                        Err(terminal)
                    }
                },
            }
        };
        let supervisor = match supervisor {
            Ok(sup) => sup,
            Err(drop_reason) => {
                let hub = core_events
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let now_ms = nexus_common::now();
                {
                    let mut tracker = coverage.lock().unwrap_or_else(|e| e.into_inner());
                    for item in &batch {
                        tracker.record_failure(item);
                    }
                }
                if let Some(hub) = hub.as_ref() {
                    for item in batch {
                        if let Some(turn_id) = item.turn_id {
                            hub.mark_turn_dropped(
                                Some(item.event.binding.agent_id),
                                &item.event.binding.session_id,
                                item.helper_id,
                                turn_id,
                                drop_reason,
                                now_ms,
                            );
                        }
                    }
                }
                continue;
            }
        };

        seq = seq.saturating_add(1);
        let request_id = format!("req_{}", uuid::Uuid::new_v4().simple());
        let checkpoint = format!("daemon_ckpt_{seq}");
        let wire_events: Vec<RecorderBatchEvent> = batch.iter().map(|q| q.event.clone()).collect();
        match supervisor
            .write_batch(&request_id, &wire_events, Some(&checkpoint), FEEDER_WRITE_TIMEOUT)
            .await
        {
            Ok(_) => {
                let hub = core_events
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let mut receipts = Vec::new();
                {
                    let mut tracker = coverage.lock().unwrap_or_else(|e| e.into_inner());
                    for item in batch {
                        if let Some(receipt) = tracker.record_ack(item) {
                            receipts.push(receipt);
                        }
                    }
                }
                if let Some(hub) = hub.as_ref() {
                    for receipt in receipts {
                        hub.publish_turn_recorded_receipt(receipt);
                    }
                }
            }
            Err(err) => {
                tracing::warn!(
                    target: "nexus::pact_recorder",
                    request_id = %request_id,
                    error = %err,
                    batch_len = batch.len(),
                    "daemon PACT batch write failed"
                );
                let hub = core_events
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let now_ms = nexus_common::now();
                {
                    let mut tracker = coverage.lock().unwrap_or_else(|e| e.into_inner());
                    for item in &batch {
                        tracker.record_failure(item);
                    }
                }
                if let Some(hub) = hub.as_ref() {
                    for item in batch {
                        if let Some(turn_id) = item.turn_id {
                            hub.mark_turn_dropped(
                                Some(item.event.binding.agent_id),
                                &item.event.binding.session_id,
                                item.helper_id,
                                turn_id,
                                "recorder_write_failed",
                                now_ms,
                            );
                        }
                    }
                }
            }
        }
    }
}

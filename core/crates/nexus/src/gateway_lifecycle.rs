//! Lifecycle ownership for the independently installed Nexus REST/WebSocket gateway.

use std::env;
use std::ffi::{OsStr, OsString};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::cli::plugin_registry::{self, GatewayCheckoutLauncher};
use crate::daemon::lifecycle::{self, DaemonPaths};
use crate::lifecycle_process;

pub const GATEWAY_INSTALL_HINT: &str = "Install it with npm install -g @egregore/nexus-gateway";
const GATEWAY_READY_TIMEOUT: Duration = Duration::from_secs(60);
const GATEWAY_HEALTH_IO_TIMEOUT: Duration = Duration::from_secs(3);
#[cfg(windows)]
const OS_HELPER_TIMEOUT: Duration = Duration::from_secs(5);
#[cfg(windows)]
const HELPER_OUTPUT_LIMIT: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayInstallation {
    pub executable: PathBuf,
    pub args: Vec<OsString>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum GatewayRuntimeStatus {
    Live {
        pid: u32,
        url: String,
    },
    Degraded {
        reason: String,
    },
    Stale {
        pid: Option<u32>,
        url: Option<String>,
    },
    Down,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct GatewayLifecycleError {
    code: &'static str,
    message: String,
    hint: Option<String>,
    exit_code: u8,
}

impl GatewayLifecycleError {
    pub fn not_installed() -> Self {
        Self {
            code: "GATEWAY_NOT_INSTALLED",
            message: "Nexus Gateway is not installed".into(),
            hint: Some(GATEWAY_INSTALL_HINT.into()),
            exit_code: 3,
        }
    }

    pub(crate) fn not_installed_searched(searched: &[String]) -> Self {
        Self {
            code: "GATEWAY_NOT_INSTALLED",
            message: format!(
                "Nexus Gateway is not installed (searched: {})",
                searched.join("; ")
            ),
            hint: Some(GATEWAY_INSTALL_HINT.into()),
            exit_code: 3,
        }
    }

    pub(crate) fn lifecycle(message: impl Into<String>) -> Self {
        Self {
            code: "GATEWAY_LIFECYCLE_FAILED",
            message: message.into(),
            hint: None,
            exit_code: 1,
        }
    }

    pub fn code(&self) -> &'static str {
        self.code
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    pub fn hint(&self) -> Option<&str> {
        self.hint.as_deref()
    }

    pub fn exit_code(&self) -> u8 {
        self.exit_code
    }

    pub fn envelope(&self) -> GatewayErrorEnvelope<'_> {
        GatewayErrorEnvelope {
            error: GatewayErrorBody {
                code: self.code,
                message: &self.message,
                hint: self.hint.as_deref(),
            },
        }
    }
}

impl From<io::Error> for GatewayLifecycleError {
    fn from(error: io::Error) -> Self {
        Self::lifecycle(error.to_string())
    }
}

impl From<lifecycle::LifecycleError> for GatewayLifecycleError {
    fn from(error: lifecycle::LifecycleError) -> Self {
        Self::lifecycle(error.to_string())
    }
}

#[derive(Debug, Serialize)]
pub struct GatewayErrorEnvelope<'a> {
    error: GatewayErrorBody<'a>,
}

#[derive(Debug, Serialize)]
struct GatewayErrorBody<'a> {
    code: &'a str,
    message: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    hint: Option<&'a str>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GatewayStorageDiagnostics {
    pub db_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub freelist_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_vacuum: Option<String>,
    #[serde(default)]
    pub reclaim_needs_vacuum: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GatewayRetentionDiagnostics {
    pub oldest_event_at: Option<i64>,
    pub retention_days: u64,
    pub max_rows: u64,
    pub max_bytes: u64,
    pub last_pruned_at: Option<i64>,
    pub pruned_rows_total: u64,
    pub reclaimed_pages_total: u64,
    pub last_prune_error: Option<String>,
}

/// Daemon-to-Gateway projection health from `/api/v1/health`. A stalled projection means new
/// agents, threads and messages are not reaching the Gateway store (T-1004).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GatewayProjectionHealth {
    pub status: String,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub since: Option<i64>,
    #[serde(default)]
    pub through_seq: Option<i64>,
    #[serde(default)]
    pub daemon_epoch: Option<String>,
}

impl GatewayProjectionHealth {
    pub fn is_stalled(&self) -> bool {
        self.last_error.as_deref() == Some("projection_stalled")
    }
}

/// One plain status line. A stall names its consequence so an operator can act on it.
pub fn format_projection_line(projection: &GatewayProjectionHealth) -> String {
    let through = projection
        .through_seq
        .map_or_else(|| "n/a".to_string(), |seq| seq.to_string());
    if projection.is_stalled() {
        return format!(
            "projection: STALLED at seq {through}: daemon updates (agents, threads, messages) are not reaching the Gateway"
        );
    }
    if projection.status == "degraded" {
        return format!(
            "projection: degraded ({}) at seq {through}",
            projection.last_error.as_deref().unwrap_or("unknown")
        );
    }
    format!("projection: ok at seq {through}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GatewayStatusReport {
    pub installed: bool,
    pub daemon_running: bool,
    pub runtime: GatewayRuntimeStatus,
    pub log_path: PathBuf,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage: Option<GatewayStorageDiagnostics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retention: Option<GatewayRetentionDiagnostics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub projection: Option<GatewayProjectionHealth>,
}

impl GatewayStatusReport {
    pub fn exit_code(&self) -> u8 {
        match self.runtime {
            GatewayRuntimeStatus::Live { .. } if self.daemon_running => 0,
            GatewayRuntimeStatus::Live { .. }
            | GatewayRuntimeStatus::Degraded { .. }
            | GatewayRuntimeStatus::Stale { .. } => 1,
            GatewayRuntimeStatus::Down => 2,
        }
    }
}

#[derive(Debug, Clone)]
pub struct GatewayPaths {
    pub home: PathBuf,
    pub discovery: PathBuf,
    pub log: PathBuf,
}

impl GatewayPaths {
    pub fn resolve() -> Self {
        let home = DaemonPaths::resolve().home;
        Self {
            discovery: plugin_registry::gateway_discovery_path(&home),
            log: home.join("gateway.log"),
            home,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GatewayDiscovery {
    pid: u32,
    url: String,
}

#[async_trait::async_trait(?Send)]
trait GatewayBackend: Send + Sync {
    fn resolve(&self) -> Result<GatewayInstallation, GatewayLifecycleError>;
    async fn ensure_daemon(&self) -> Result<(), GatewayLifecycleError>;
    fn status(&self) -> GatewayRuntimeStatus;
    fn clear_stale(&self) -> Result<(), GatewayLifecycleError>;
    fn spawn(&self, installation: &GatewayInstallation) -> Result<(), GatewayLifecycleError>;
    async fn wait_ready(&self) -> Result<GatewayRuntimeStatus, GatewayLifecycleError>;
    fn stop(&self, force: bool) -> Result<(), GatewayLifecycleError>;
}

async fn start_with<B: GatewayBackend>(
    backend: &B,
) -> Result<GatewayRuntimeStatus, GatewayLifecycleError> {
    let installation = backend.resolve()?;
    backend.ensure_daemon().await?;
    match backend.status() {
        live @ GatewayRuntimeStatus::Live { .. } => return Ok(live),
        // A stale discovery PID can be reused after an OS/container restart. An unhealthy
        // endpoint does not prove that the live PID still belongs to Nexus, so ordinary start
        // must never signal it. Clear the stale locator and let the new gateway bind or fail
        // safely on its configured port.
        GatewayRuntimeStatus::Degraded { .. } => backend.clear_stale()?,
        GatewayRuntimeStatus::Stale { .. } => backend.clear_stale()?,
        GatewayRuntimeStatus::Down => {}
    }
    backend.spawn(&installation)?;
    backend.wait_ready().await
}

async fn restart_with<B: GatewayBackend>(
    backend: &B,
    force: bool,
) -> Result<GatewayRuntimeStatus, GatewayLifecycleError> {
    let installation = backend.resolve()?;
    backend.ensure_daemon().await?;
    match backend.status() {
        GatewayRuntimeStatus::Live { .. } => backend.stop(force)?,
        GatewayRuntimeStatus::Degraded { reason } => {
            if !force {
                return Err(degraded_signal_requires_force("restart", &reason));
            }
            backend.stop(true)?;
        }
        GatewayRuntimeStatus::Stale { .. } => backend.clear_stale()?,
        GatewayRuntimeStatus::Down => {}
    }
    backend.spawn(&installation)?;
    backend.wait_ready().await
}

fn stop_with<B: GatewayBackend>(
    backend: &B,
    force: bool,
) -> Result<GatewayRuntimeStatus, GatewayLifecycleError> {
    backend.resolve()?;
    match backend.status() {
        GatewayRuntimeStatus::Live { .. } => backend.stop(force)?,
        GatewayRuntimeStatus::Degraded { reason } => {
            if !force {
                return Err(degraded_signal_requires_force("stop", &reason));
            }
            backend.stop(true)?;
        }
        GatewayRuntimeStatus::Stale { .. } => backend.clear_stale()?,
        GatewayRuntimeStatus::Down => {}
    }
    Ok(GatewayRuntimeStatus::Down)
}

fn degraded_signal_requires_force(action: &str, reason: &str) -> GatewayLifecycleError {
    GatewayLifecycleError::lifecycle(format!(
        "gateway is degraded ({reason}); refusing to {action} an unverified discovery PID; retry with --force"
    ))
}

struct SystemGatewayBackend {
    paths: GatewayPaths,
}

impl SystemGatewayBackend {
    fn new() -> Self {
        Self {
            paths: GatewayPaths::resolve(),
        }
    }
}

#[async_trait::async_trait(?Send)]
impl GatewayBackend for SystemGatewayBackend {
    fn resolve(&self) -> Result<GatewayInstallation, GatewayLifecycleError> {
        resolve_installed_gateway()
    }

    async fn ensure_daemon(&self) -> Result<(), GatewayLifecycleError> {
        lifecycle::ensure_running().await.map_err(Into::into)
    }

    fn status(&self) -> GatewayRuntimeStatus {
        runtime_status(&self.paths)
    }

    fn clear_stale(&self) -> Result<(), GatewayLifecycleError> {
        if !matches!(
            runtime_status(&self.paths),
            GatewayRuntimeStatus::Live { .. }
        ) {
            match fs::remove_file(&self.paths.discovery) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    fn spawn(&self, installation: &GatewayInstallation) -> Result<(), GatewayLifecycleError> {
        fs::create_dir_all(&self.paths.home)?;
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.paths.log)?;
        let stderr = log.try_clone()?;
        let budget_mb = gateway_memory_budget_mb(&self.paths.home);
        let mut command = gateway_command_with_budget(installation, budget_mb);
        command
            .env("NEXUS_HOME", &self.paths.home)
            .env("NEXUS_GATEWAY_DISCOVERY", "write")
            .stdin(Stdio::null())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(stderr));
        if allow_talk_links_configured(&self.paths.home) {
            command.env("NEXUS_ALLOW_TALK_LINKS", "1");
        } else {
            command.env_remove("NEXUS_ALLOW_TALK_LINKS");
        }
        command.env("NEXUS_GATEWAY_MEMORY_BUDGET_MB", budget_mb.to_string());
        if env::var_os("MALLOC_ARENA_MAX").is_none() {
            command.env("MALLOC_ARENA_MAX", "2");
        }
        let existing_node_opts = env::var("NODE_OPTIONS").unwrap_or_default();
        if !existing_node_opts.contains("--max-old-space-size") {
            let budget_opts = gateway_node_options_for_budget(budget_mb);
            let merged = if existing_node_opts.trim().is_empty() {
                budget_opts
            } else {
                format!("{} {}", existing_node_opts.trim(), budget_opts)
            };
            command.env("NODE_OPTIONS", merged);
        }
        lifecycle_process::spawn_detached(&mut command)
            .map(|_| ())
            .map_err(Into::into)
    }

    async fn wait_ready(&self) -> Result<GatewayRuntimeStatus, GatewayLifecycleError> {
        let deadline = Instant::now() + GATEWAY_READY_TIMEOUT;
        while Instant::now() < deadline {
            let status = runtime_status(&self.paths);
            if matches!(status, GatewayRuntimeStatus::Live { .. }) {
                return Ok(status);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let registration_hint =
            if let Err(tried) = crate::cli::plugin_registry::resolve_installed_gateway_package_dir_detailed() {
                let paths = if tried.is_empty() {
                    "no candidate paths found".to_string()
                } else {
                    tried
                        .iter()
                        .map(|p| p.display().to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                format!(
                    "; Gateway package could not be located for plugin registration (tried: {paths})"
                )
            } else {
                String::new()
            };
        Err(GatewayLifecycleError::lifecycle(format!(
            "gateway did not become healthy{registration_hint}; inspect {}",
            self.paths.log.display()
        )))
    }

    fn stop(&self, force: bool) -> Result<(), GatewayLifecycleError> {
        let discovery = read_discovery(&self.paths.discovery).map_err(|error| {
            GatewayLifecycleError::lifecycle(format!("invalid gateway discovery: {error}"))
        })?;
        if !process_alive(discovery.pid) {
            return self.clear_stale();
        }
        signal_process(discovery.pid, false)?;
        if wait_pid_down(discovery.pid, Duration::from_secs(8)) {
            return self.clear_stale();
        }
        if !force {
            return Err(GatewayLifecycleError::lifecycle(format!(
                "gateway pid {} did not stop within 8s; retry with --force",
                discovery.pid
            )));
        }
        signal_process(discovery.pid, true)?;
        if !wait_pid_down(discovery.pid, Duration::from_secs(3)) {
            return Err(GatewayLifecycleError::lifecycle(format!(
                "gateway pid {} remained alive after forced stop",
                discovery.pid
            )));
        }
        self.clear_stale()
    }
}

pub async fn start_gateway() -> Result<GatewayStatusReport, GatewayLifecycleError> {
    lifecycle::ensure_operator_supervision()?;
    if crate::gateway_service::gateway_service_installed() {
        crate::gateway_service::start_registered_gateway(false).await?;
        return gateway_status();
    }
    let backend = SystemGatewayBackend::new();
    let runtime = start_with(&backend).await?;
    Ok(report(&backend, runtime))
}

#[cfg(target_os = "linux")]
pub(crate) async fn ensure_unmanaged_gateway_ready() -> Result<(), GatewayLifecycleError> {
    lifecycle::ensure_operator_supervision()?;
    let backend = SystemGatewayBackend::new();
    if !matches!(backend.status(), GatewayRuntimeStatus::Live { .. }) {
        start_with(&backend).await?;
    }
    Ok(())
}

pub fn stop_gateway(force: bool) -> Result<GatewayStatusReport, GatewayLifecycleError> {
    lifecycle::ensure_operator_supervision()?;
    if crate::gateway_service::gateway_service_installed() {
        crate::gateway_service::stop_registered_gateway()?;
        return gateway_status();
    }
    let backend = SystemGatewayBackend::new();
    let runtime = stop_with(&backend, force)?;
    Ok(report(&backend, runtime))
}

pub async fn restart_gateway(force: bool) -> Result<GatewayStatusReport, GatewayLifecycleError> {
    lifecycle::ensure_operator_supervision()?;
    if crate::gateway_service::gateway_service_installed() {
        crate::gateway_service::start_registered_gateway(true).await?;
        return gateway_status();
    }
    let backend = SystemGatewayBackend::new();
    let runtime = restart_with(&backend, force).await?;
    Ok(report(&backend, runtime))
}

pub fn gateway_status() -> Result<GatewayStatusReport, GatewayLifecycleError> {
    let backend = SystemGatewayBackend::new();
    backend.resolve()?;
    let (runtime, probe) = runtime_status_with_probe(&backend.paths);
    Ok(report_with_probe(&backend, runtime, probe))
}

pub fn gateway_logs(lines: usize, follow: bool) -> Result<(), GatewayLifecycleError> {
    let backend = SystemGatewayBackend::new();
    backend.resolve()?;
    if follow {
        follow_file_tail(&backend.paths.log, lines)?;
    } else {
        print_file_tail(&backend.paths.log, lines)?;
    }
    Ok(())
}

fn report(backend: &SystemGatewayBackend, runtime: GatewayRuntimeStatus) -> GatewayStatusReport {
    let probe = match &runtime {
        GatewayRuntimeStatus::Live { url, .. } => probe_health(url),
        _ => None,
    };
    report_with_probe(backend, runtime, probe)
}

fn report_with_probe(
    backend: &SystemGatewayBackend,
    runtime: GatewayRuntimeStatus,
    probe: Option<GatewayHealthProbe>,
) -> GatewayStatusReport {
    let projection = match &runtime {
        GatewayRuntimeStatus::Live { .. } => probe.as_ref().and_then(|p| p.projection.clone()),
        _ => None,
    };
    let (storage, retention) = match &runtime {
        GatewayRuntimeStatus::Live { .. } => merge_gateway_storage(&backend.paths.home, probe),
        _ => read_offline_gateway_storage(&backend.paths.home),
    };
    GatewayStatusReport {
        installed: true,
        daemon_running: lifecycle::dependency_running(),
        runtime,
        log_path: backend.paths.log.clone(),
        storage,
        retention,
        projection,
    }
}

fn runtime_status(paths: &GatewayPaths) -> GatewayRuntimeStatus {
    runtime_status_with_probe(paths).0
}

fn runtime_status_with_probe(
    paths: &GatewayPaths,
) -> (GatewayRuntimeStatus, Option<GatewayHealthProbe>) {
    let discovery = match read_discovery(&paths.discovery) {
        Ok(discovery) => discovery,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return (GatewayRuntimeStatus::Down, None);
        }
        Err(error) => {
            return (
                GatewayRuntimeStatus::Degraded {
                    reason: format!("invalid discovery: {error}"),
                },
                None,
            );
        }
    };
    if !process_alive(discovery.pid) {
        return (
            GatewayRuntimeStatus::Stale {
                pid: Some(discovery.pid),
                url: Some(discovery.url),
            },
            None,
        );
    }
    if let Some(probe) = probe_health(&discovery.url) {
        (
            GatewayRuntimeStatus::Live {
                pid: discovery.pid,
                url: discovery.url,
            },
            Some(probe),
        )
    } else {
        (
            GatewayRuntimeStatus::Degraded {
                reason: format!(
                    "gateway pid {} is alive but {} is unhealthy",
                    discovery.pid, discovery.url
                ),
            },
            None,
        )
    }
}

fn read_discovery(path: &Path) -> io::Result<GatewayDiscovery> {
    let body = fs::read_to_string(path)?;
    serde_json::from_str(&body).map_err(io::Error::other)
}

#[cfg(test)]
fn gateway_command(installation: &GatewayInstallation) -> Command {
    let mut command = Command::new(&installation.executable);
    command.args(&installation.args);
    command
}

fn gateway_command_with_budget(installation: &GatewayInstallation, budget_mb: u32) -> Command {
    // Name the installed executable directly, including Windows `.cmd`/`.bat` npm shims. The
    // standard library recognises a batch program and builds the `cmd.exe` command line itself.
    // Hand-rolling that wrapper is what broke Windows: `Command::arg` escapes every `"` it is
    // given, so a manually quoted path reached `cmd.exe` as a literal `\"C:\...\nexus-gateway.cmd\"`
    // and was reported as an unrecognised command.
    let mut command = Command::new(&installation.executable);
    command.args(gateway_exec_args_for_budget(
        &installation.executable,
        &installation.args,
        budget_mb,
    ));
    command
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct GatewayHealthProbe {
    storage: Option<GatewayStorageDiagnostics>,
    retention: Option<GatewayRetentionDiagnostics>,
    projection: Option<GatewayProjectionHealth>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GatewayHealthPayload {
    #[serde(default)]
    storage: Option<GatewayStorageDiagnostics>,
    #[serde(default)]
    retention: Option<GatewayRetentionDiagnostics>,
    #[serde(default)]
    projection: Option<GatewayProjectionHealth>,
}

/// Core never reads Gateway-owned database or WAL files directly (T-1866).
/// Storage diagnostics are reported by Gateway itself over `/api/v1/health` while live.
pub(crate) fn read_offline_gateway_storage(
    _home: &Path,
) -> (
    Option<GatewayStorageDiagnostics>,
    Option<GatewayRetentionDiagnostics>,
) {
    (None, None)
}

pub(crate) fn probe_gateway_health_storage(
    home: &Path,
    base_url: &str,
) -> (
    Option<GatewayStorageDiagnostics>,
    Option<GatewayRetentionDiagnostics>,
) {
    merge_gateway_storage(home, probe_health(base_url))
}

/// Projection health of a live Gateway, if its health endpoint reports one. Test-only: `nexus
/// gateway status` reads it from the same probe through `GatewayStatusReport::projection`.
#[cfg(test)]
pub(crate) fn probe_gateway_health_projection(base_url: &str) -> Option<GatewayProjectionHealth> {
    probe_health(base_url).and_then(|probe| probe.projection)
}

fn merge_gateway_storage(
    _home: &Path,
    probe: Option<GatewayHealthProbe>,
) -> (
    Option<GatewayStorageDiagnostics>,
    Option<GatewayRetentionDiagnostics>,
) {
    match probe {
        Some(GatewayHealthProbe {
            storage, retention, ..
        }) => (storage, retention),
        None => (None, None),
    }
}

#[allow(dead_code)]
fn health_ok(base_url: &str) -> bool {
    probe_health(base_url).is_some()
}

fn remaining_probe_timeout(deadline: Instant) -> Option<Duration> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        None
    } else {
        // Avoid sub-millisecond durations rounding to zero in SO_RCVTIMEO / SO_SNDTIMEO.
        Some(remaining.max(Duration::from_millis(1)))
    }
}

fn probe_health(base_url: &str) -> Option<GatewayHealthProbe> {
    probe_health_with_timeout(base_url, GATEWAY_HEALTH_IO_TIMEOUT)
}

fn probe_health_with_timeout(
    base_url: &str,
    total_timeout: Duration,
) -> Option<GatewayHealthProbe> {
    const HEALTH_RESPONSE_LIMIT: usize = 16 * 1024;
    let deadline = Instant::now() + total_timeout;
    let authority = base_url.strip_prefix("http://")?;
    let authority = authority.split('/').next().unwrap_or(authority);
    let address = if authority.starts_with("localhost:") {
        authority.replacen("localhost", "127.0.0.1", 1)
    } else {
        authority.to_string()
    };
    let address = address.parse::<SocketAddr>().ok()?;
    let connect_timeout = remaining_probe_timeout(deadline)?.min(Duration::from_millis(500));
    let mut stream = TcpStream::connect_timeout(&address, connect_timeout).ok()?;
    // Gateway status is an operator diagnostic, not a request-path latency metric. Under the
    // deliberately constrained twelve-harness gate, Node can remain healthy while its event loop
    // is unavailable for longer than the former 750 ms probe. Keep the check bounded by a single
    // monotonic deadline across connect, write, and every read so trickling peers cannot stretch
    // probes past `total_timeout`.
    let write_timeout = remaining_probe_timeout(deadline)?;
    let _ = stream.set_write_timeout(Some(write_timeout));
    let request =
        format!("GET /api/v1/health HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n");
    if stream.write_all(request.as_bytes()).is_err() {
        return None;
    }

    let mut response = Vec::with_capacity(1024);
    let mut chunk = [0_u8; 1024];
    let mut header_end: Option<usize> = None;
    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;
    let mut status_ok = false;

    loop {
        if response.len() >= HEALTH_RESPONSE_LIMIT {
            break;
        }
        let Some(read_timeout) = remaining_probe_timeout(deadline) else {
            return None;
        };
        let _ = stream.set_read_timeout(Some(read_timeout));
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                let remaining = HEALTH_RESPONSE_LIMIT - response.len();
                response.extend_from_slice(&chunk[..n.min(remaining)]);
                if header_end.is_none() {
                    if let Some(pos) = find_header_end(&response) {
                        header_end = Some(pos);
                        let headers = String::from_utf8_lossy(&response[..pos]);
                        status_ok = headers.starts_with("HTTP/1.1 200")
                            || headers.starts_with("HTTP/1.0 200");
                        if !status_ok {
                            return None;
                        }
                        content_length = parse_content_length(&headers);
                        is_chunked = headers_indicate_chunked(&headers);
                    }
                }
                if let Some(end) = header_end {
                    if is_chunked {
                        if decode_chunked_body(&response[end..]).is_some() {
                            break;
                        }
                    } else if let Some(len) = content_length {
                        if response.len() >= end.saturating_add(len) {
                            break;
                        }
                    }
                }
            }
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                ) =>
            {
                return None;
            }
            Err(_) => break,
        }
    }

    let Some(end) = header_end else {
        let head = String::from_utf8_lossy(&response);
        if head.starts_with("HTTP/1.1 200") || head.starts_with("HTTP/1.0 200") {
            return Some(GatewayHealthProbe {
                storage: None,
                retention: None,
                projection: None,
            });
        }
        return None;
    };
    if !status_ok {
        return None;
    }

    let raw_body = &response[end..];
    let decoded_chunked;
    let body = if is_chunked {
        match decode_chunked_body(raw_body) {
            Some(decoded) => {
                decoded_chunked = decoded;
                decoded_chunked.as_slice()
            }
            None => raw_body,
        }
    } else if let Some(len) = content_length {
        &raw_body[..raw_body.len().min(len)]
    } else {
        raw_body
    };

    let payload = serde_json::from_slice::<GatewayHealthPayload>(body).ok();
    Some(GatewayHealthProbe {
        storage: payload.as_ref().and_then(|p| p.storage.clone()),
        projection: payload.as_ref().and_then(|p| p.projection.clone()),
        retention: payload.and_then(|p| p.retention),
    })
}

fn find_header_end(bytes: &[u8]) -> Option<usize> {
    bytes
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|idx| idx + 4)
}

fn parse_content_length(headers: &str) -> Option<usize> {
    headers.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        if name.trim().eq_ignore_ascii_case("content-length") {
            value.trim().parse::<usize>().ok()
        } else {
            None
        }
    })
}

fn headers_indicate_chunked(headers: &str) -> bool {
    headers.lines().any(|line| {
        line.split_once(':').is_some_and(|(name, value)| {
            name.trim().eq_ignore_ascii_case("transfer-encoding")
                && value.to_ascii_lowercase().contains("chunked")
        })
    })
}

fn decode_chunked_body(raw: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut pos = 0;
    while pos < raw.len() {
        let rel_end = raw[pos..].windows(2).position(|window| window == b"\r\n")?;
        let line = std::str::from_utf8(&raw[pos..pos + rel_end]).ok()?;
        let size_hex = line.split(';').next()?.trim();
        let size = usize::from_str_radix(size_hex, 16).ok()?;
        pos += rel_end + 2;
        if size == 0 {
            return Some(out);
        }
        let Some(needed) = size.checked_add(2) else {
            return None;
        };
        if raw.len().saturating_sub(pos) < needed {
            return None;
        }
        let Some(chunk_end) = pos.checked_add(size) else {
            return None;
        };
        out.extend_from_slice(&raw[pos..chunk_end]);
        pos = chunk_end + 2;
    }
    None
}

fn process_alive(pid: u32) -> bool {
    nexus_common::process_ids::is_pid_alive(pid)
}

fn signal_process(pid: u32, force: bool) -> io::Result<()> {
    #[cfg(unix)]
    {
        let signal = if force { libc::SIGKILL } else { libc::SIGTERM };
        let result = unsafe { libc::kill(pid as libc::pid_t, signal) };
        return if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        };
    }
    #[cfg(windows)]
    {
        let mut command = Command::new("taskkill.exe");
        // Detached console processes (node.exe running Gateway) have no window
        // to handle WM_CLOSE, so `taskkill` without `/F` always exits 255.
        let _ = force;
        command.arg("/PID").arg(pid.to_string()).arg("/T").arg("/F");
        return lifecycle_process::run_bounded(
            &mut command,
            "Gateway process termination",
            OS_HELPER_TIMEOUT,
            HELPER_OUTPUT_LIMIT,
        )
        .map(|_| ())
        .map_err(io::Error::other);
    }
}

fn wait_pid_down(pid: u32, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if !process_alive(pid) {
            return true;
        }
        thread::sleep(Duration::from_millis(100));
    }
    false
}

fn print_file_tail(path: &Path, lines: usize) -> io::Result<()> {
    let body = fs::read_to_string(path)?;
    let selected = body.lines().rev().take(lines).collect::<Vec<_>>();
    for line in selected.into_iter().rev() {
        println!("{line}");
    }
    Ok(())
}

fn follow_file_tail(path: &Path, lines: usize) -> io::Result<()> {
    print_file_tail(path, lines)?;
    let mut printed = fs::metadata(path)
        .map(|metadata| metadata.len())
        .unwrap_or(0);
    loop {
        thread::sleep(Duration::from_millis(250));
        let len = fs::metadata(path)?.len();
        if len < printed {
            printed = 0;
        }
        if len == printed {
            continue;
        }
        use std::io::{Seek, SeekFrom};
        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(printed))?;
        let mut chunk = String::new();
        file.read_to_string(&mut chunk)?;
        print!("{chunk}");
        io::stdout().flush()?;
        printed = len;
    }
}

pub const DEFAULT_GATEWAY_MEMORY_BUDGET_MB: u32 = 192;
pub const MIN_GATEWAY_MEMORY_BUDGET_MB: u32 = 128;
pub const MAX_GATEWAY_MEMORY_BUDGET_MB: u32 = 4096;

fn parse_gateway_memory_budget_mb(raw: i64) -> Option<u32> {
    if raw <= 0 {
        return None;
    }
    let clamped = (raw as u64).clamp(
        MIN_GATEWAY_MEMORY_BUDGET_MB as u64,
        MAX_GATEWAY_MEMORY_BUDGET_MB as u64,
    );
    Some(clamped as u32)
}

/// Resolve the configured Gateway V8 heap budget in MiB (default `192`, clamped `[128, 4096]`).
///
/// Precedence: `[gateway].memoryBudgetMb` / `[gateway].memory_budget_mb` in `<home>/nexus.toml`
/// -> `NEXUS_GATEWAY_MEMORY_BUDGET_MB` env -> `DEFAULT_GATEWAY_MEMORY_BUDGET_MB` (`192`).
pub fn gateway_memory_budget_mb(home: &Path) -> u32 {
    let config_path = home.join("nexus.toml");
    if let Ok(raw) = fs::read_to_string(&config_path) {
        if let Ok(table) = raw.parse::<toml::Table>() {
            if let Some(gateway) = table.get("gateway").and_then(|value| value.as_table()) {
                if let Some(mb) = gateway
                    .get("memoryBudgetMb")
                    .or_else(|| gateway.get("memory_budget_mb"))
                    .and_then(|value| value.as_integer())
                    .and_then(parse_gateway_memory_budget_mb)
                {
                    return mb;
                }
            }
        }
    }
    if let Ok(raw) = env::var("NEXUS_GATEWAY_MEMORY_BUDGET_MB") {
        if let Ok(parsed) = raw.trim().parse::<i64>() {
            if let Some(mb) = parse_gateway_memory_budget_mb(parsed) {
                return mb;
            }
        }
    }
    DEFAULT_GATEWAY_MEMORY_BUDGET_MB
}

/// Build `NODE_OPTIONS` flags enforcing `budget_mb` on Node's V8 heap (and capping semi-space
/// at 4 MiB for budgets `<= 256` MiB to prevent default 32 MiB `new_space` inflation).
pub fn gateway_node_options_for_budget(budget_mb: u32) -> String {
    let clamped = budget_mb.clamp(MIN_GATEWAY_MEMORY_BUDGET_MB, MAX_GATEWAY_MEMORY_BUDGET_MB);
    if clamped <= 256 {
        format!("--max-old-space-size={clamped} --max-semi-space-size=4")
    } else {
        format!("--max-old-space-size={clamped}")
    }
}

/// True when `executable` points directly to a `node` interpreter (`node`, `node.exe`, etc.),
/// where Node CLI flags like `--optimize-for-size` (disallowed in `NODE_OPTIONS`) may be passed
/// before the script argument.
pub fn is_node_executable(executable: &Path) -> bool {
    // The packaged launcher execs Electron. Its verified Gateway entrypoint
    // must be the first argument, just as when the daemon launches it.
    #[cfg(target_os = "linux")]
    if executable.ends_with("resources/nexus/node-runtime/node") {
        return false;
    }
    executable
        .file_stem()
        .and_then(OsStr::to_str)
        .is_some_and(|stem| stem.eq_ignore_ascii_case("node"))
}

/// Prepend `--optimize-for-size` to Node CLI args when launching `node` under a tight memory
/// budget (`<= 256` MiB). Node rejects `--optimize-for-size` in `NODE_OPTIONS`, so it must be
/// passed on argv directly to the Node binary (never to non-Node wrapper shims).
pub fn gateway_exec_args_for_budget(
    executable: &Path,
    args: &[OsString],
    budget_mb: u32,
) -> Vec<OsString> {
    let clamped = budget_mb.clamp(MIN_GATEWAY_MEMORY_BUDGET_MB, MAX_GATEWAY_MEMORY_BUDGET_MB);
    if is_node_executable(executable)
        && clamped <= 256
        && !args.iter().any(|arg| arg == "--optimize-for-size")
    {
        let mut out = Vec::with_capacity(args.len() + 1);
        out.push(OsString::from("--optimize-for-size"));
        out.extend(args.iter().cloned());
        return out;
    }
    args.to_vec()
}

/// Return whether Talk-only peer links are enabled for `home`.
///
/// An explicit `[peer].allow_talk_links` boolean in `<home>/nexus.toml` takes precedence over
/// `NEXUS_ALLOW_TALK_LINKS` in the environment so persisted link-bootstrap choices win over
/// inherited process defaults.
pub fn allow_talk_links_configured(home: &Path) -> bool {
    let config_path = home.join("nexus.toml");
    if let Ok(raw) = fs::read_to_string(&config_path) {
        if let Ok(table) = raw.parse::<toml::Table>() {
            if let Some(enabled) = table
                .get("peer")
                .and_then(|value| value.as_table())
                .and_then(|peer| peer.get("allow_talk_links"))
                .and_then(|value| value.as_bool())
            {
                return enabled;
            }
        }
    }
    env::var("NEXUS_ALLOW_TALK_LINKS")
        .ok()
        .map(|val| {
            let trimmed = val.trim();
            trimmed == "1" || trimmed.eq_ignore_ascii_case("true")
        })
        .unwrap_or(false)
}

pub fn persist_allow_talk_links(home: &Path, enabled: bool) -> Result<(), GatewayLifecycleError> {
    persist_allow_talk_links_with_replace(home, enabled, nexus_common::replace_file_atomically)
}

fn persist_allow_talk_links_with_replace<F>(
    home: &Path,
    enabled: bool,
    replace: F,
) -> Result<(), GatewayLifecycleError>
where
    F: FnOnce(&Path, &Path) -> io::Result<()>,
{
    fs::create_dir_all(home)?;
    let config_path = home.join("nexus.toml");
    let existing_raw = match fs::read_to_string(&config_path) {
        Ok(raw) => raw,
        Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(error.into()),
    };
    let rendered = render_nexus_toml_with_allow_talk_links(&existing_raw, &config_path, enabled)?;
    nexus_common::write_private_file_atomic_with_replace(&config_path, &rendered, replace)?;
    Ok(())
}

fn render_nexus_toml_with_allow_talk_links(
    existing_raw: &str,
    config_path: &Path,
    enabled: bool,
) -> Result<String, GatewayLifecycleError> {
    if existing_raw.trim().is_empty() {
        return Ok(format!("[peer]\nallow_talk_links = {enabled}\n"));
    }
    let mut table = existing_raw.parse::<toml::Table>().map_err(|error| {
        GatewayLifecycleError::lifecycle(format!("cannot parse {}: {error}", config_path.display()))
    })?;
    let peer_entry = table
        .entry("peer")
        .or_insert_with(|| toml::Value::Table(toml::Table::new()));
    let peer_table = peer_entry.as_table_mut().ok_or_else(|| {
        GatewayLifecycleError::lifecycle(format!(
            "{}: [peer] must be a TOML table",
            config_path.display()
        ))
    })?;
    peer_table.insert("allow_talk_links".into(), toml::Value::Boolean(enabled));
    let fallback = toml::to_string_pretty(&table).map_err(|error| {
        GatewayLifecycleError::lifecycle(format!(
            "cannot serialize {}: {error}",
            config_path.display()
        ))
    })?;

    if let Some(preserved) = try_preserve_comments_allow_talk_links(existing_raw, enabled) {
        if let Ok(parsed) = preserved.parse::<toml::Table>() {
            if parsed == table {
                return Ok(preserved);
            }
        }
    }
    Ok(fallback)
}

fn strip_toml_inline_comment(line: &str) -> (&str, &str) {
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    for (idx, ch) in line.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_double && ch == '\\' {
            escaped = true;
            continue;
        }
        if !in_single && ch == '"' {
            in_double = !in_double;
        } else if !in_double && ch == '\'' {
            in_single = !in_single;
        } else if !in_single && !in_double && ch == '#' {
            return (&line[..idx], &line[idx..]);
        }
    }
    (line, "")
}

fn try_preserve_comments_allow_talk_links(raw: &str, enabled: bool) -> Option<String> {
    if raw.contains("\"\"\"") || raw.contains("'''") {
        return None;
    }
    let mut lines: Vec<String> = raw
        .lines()
        .map(|l| l.strip_suffix('\r').unwrap_or(l).to_owned())
        .collect();
    let mut peer_header_idx: Option<usize> = None;
    let mut peer_end_idx: Option<usize> = None;
    let mut in_peer = false;
    for (idx, line) in lines.iter().enumerate() {
        let (code, _) = strip_toml_inline_comment(line);
        let trimmed = code.trim();
        if trimmed.starts_with('[') && trimmed.ends_with(']') {
            if trimmed == "[peer]" {
                if peer_header_idx.is_some() {
                    return None;
                }
                peer_header_idx = Some(idx);
                in_peer = true;
            } else if in_peer {
                peer_end_idx = Some(idx);
                in_peer = false;
            }
        }
    }
    if let Some(header_idx) = peer_header_idx {
        let end_idx = peer_end_idx.unwrap_or(lines.len());
        let mut updated_key = false;
        for line in &mut lines[header_idx + 1..end_idx] {
            let (code, comment) = strip_toml_inline_comment(line);
            let trimmed = code.trim();
            if let Some(rest) = trimmed.strip_prefix("allow_talk_links") {
                if rest.trim_start().starts_with('=') {
                    let indent_len = line.len() - line.trim_start().len();
                    let indent = &line[..indent_len];
                    let suffix = if comment.is_empty() {
                        String::new()
                    } else {
                        format!(" {comment}")
                    };
                    *line = format!("{indent}allow_talk_links = {enabled}{suffix}");
                    updated_key = true;
                    break;
                }
            }
        }
        if !updated_key {
            lines.insert(header_idx + 1, format!("allow_talk_links = {enabled}"));
        }
        let mut out = lines.join("\n");
        out.push('\n');
        Some(out)
    } else {
        let mut out = raw.trim_end_matches(['\r', '\n']).to_owned();
        if !out.is_empty() {
            out.push_str("\n\n");
        }
        out.push_str(&format!("[peer]\nallow_talk_links = {enabled}\n"));
        Some(out)
    }
}

pub fn resolve_installed_gateway() -> Result<GatewayInstallation, GatewayLifecycleError> {
    resolve_gateway_installation_with_exe(
        env::var_os("NEXUS_GATEWAY_BIN"),
        env::var_os("PATH"),
        env::current_exe().ok().as_deref(),
        cfg!(windows),
    )
}

pub fn resolve_gateway_installation(
    explicit: Option<OsString>,
    path: Option<OsString>,
    windows: bool,
) -> Result<GatewayInstallation, GatewayLifecycleError> {
    resolve_gateway_installation_with_exe(explicit, path, None, windows)
}

pub fn resolve_gateway_installation_with_exe(
    explicit: Option<OsString>,
    path: Option<OsString>,
    current_exe: Option<&Path>,
    windows: bool,
) -> Result<GatewayInstallation, GatewayLifecycleError> {
    let mut searched = Vec::new();
    if let Some(explicit) = explicit.filter(|value| !value.is_empty()) {
        let executable = PathBuf::from(explicit);
        if is_runnable_file(&executable, windows) {
            return installation_for(executable, path.as_deref(), windows);
        }
        searched.push(format!("NEXUS_GATEWAY_BIN={}", executable.display()));
        return Err(GatewayLifecycleError::not_installed_searched(&searched));
    }
    searched.push("NEXUS_GATEWAY_BIN (unset)".into());

    let gateway_names: &[&str] = if windows {
        &[
            "nexus-gateway.exe",
            "nexus-gateway.cmd",
            "nexus-gateway.bat",
            "nexus-gateway",
        ]
    } else {
        &["nexus-gateway"]
    };
    if let Some(candidate) = find_in_path(gateway_names, path.as_deref(), windows) {
        return installation_for(candidate, path.as_deref(), windows);
    }
    searched.push(describe_path_search("nexus-gateway", path.as_deref()));

    match plugin_registry::resolve_gateway_checkout_launcher(current_exe) {
        GatewayCheckoutLauncher::Found(script) => {
            let node_names: &[&str] = if windows {
                &["node.exe", "node.cmd", "node.bat", "node"]
            } else {
                &["node"]
            };
            if let Some(node) = find_in_path(node_names, path.as_deref(), windows) {
                return Ok(GatewayInstallation {
                    executable: absolutize_path(node),
                    args: vec![script.into_os_string()],
                });
            }
            searched.push(format!(
                "repo checkout {} with {}",
                script.display(),
                describe_path_search("node", path.as_deref())
            ));
        }
        GatewayCheckoutLauncher::MissingScript(expected_script) => {
            searched.push(format!("repo checkout {}", expected_script.display()));
        }
        GatewayCheckoutLauncher::NotInCheckout => {
            let exe_desc = current_exe
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| "unknown".into());
            searched.push(format!("repo checkout fallback from {exe_desc}"));
        }
    }

    Err(GatewayLifecycleError::not_installed_searched(&searched))
}

fn find_in_path(names: &[&str], path: Option<&OsStr>, windows: bool) -> Option<PathBuf> {
    let path = path?;
    for directory in env::split_paths(path) {
        if directory.as_os_str().is_empty() {
            continue;
        }
        for name in names {
            let candidate = directory.join(name);
            if is_runnable_file(&candidate, windows) {
                return Some(candidate);
            }
        }
    }
    None
}

fn describe_path_search(binary: &str, path: Option<&OsStr>) -> String {
    let dirs = path
        .map(env::split_paths)
        .into_iter()
        .flatten()
        .filter(|dir| !dir.as_os_str().is_empty())
        .map(|dir| dir.display().to_string())
        .collect::<Vec<_>>();
    if dirs.is_empty() {
        format!("{binary} on PATH (empty)")
    } else {
        format!("{binary} on PATH [{}]", dirs.join(", "))
    }
}

fn absolutize_path(path: PathBuf) -> PathBuf {
    if path.is_absolute() {
        path
    } else {
        env::current_dir()
            .map(|cwd| cwd.join(&path))
            .unwrap_or(path)
    }
}

fn installation_for(
    executable: PathBuf,
    path: Option<&OsStr>,
    windows: bool,
) -> Result<GatewayInstallation, GatewayLifecycleError> {
    let executable = absolutize_path(executable);
    if windows {
        let env_pairs: Vec<(String, String)> = path
            .and_then(|p| p.to_str())
            .map(|p| vec![("PATH".to_string(), p.to_string())])
            .unwrap_or_default();
        if let Ok(nexus_harness_core::native_executable::WindowsCommandLaunch::Direct {
            program,
            args,
        }) = nexus_harness_core::native_executable::resolve_windows_cmd_launch_spec(
            &executable.to_string_lossy(),
            &[],
            None,
            &env_pairs,
            true,
        ) {
            let resolved_exe = PathBuf::from(program);
            if resolved_exe != executable || !args.is_empty() {
                return Ok(GatewayInstallation {
                    executable: absolutize_path(resolved_exe),
                    args: args.into_iter().map(OsString::from).collect(),
                });
            }
        }
        if is_js_script_path(&executable) {
            let node = find_in_path(&["node.exe", "node.cmd", "node.bat", "node"], path, true)
                .ok_or_else(|| {
                    GatewayLifecycleError::lifecycle(format!(
                        "Gateway launcher {} requires Node.js on the current PATH",
                        executable.display(),
                    ))
                })?;
            return Ok(GatewayInstallation {
                executable: absolutize_path(node),
                args: vec![executable.into_os_string()],
            });
        }
        return Ok(GatewayInstallation {
            executable,
            args: Vec::new(),
        });
    }
    if is_node_launcher(&executable) {
        if let Some(node) = pinned_node_for_launcher(&executable)? {
            return Ok(GatewayInstallation {
                executable: node,
                args: vec![executable.into_os_string()],
            });
        }
        let node = find_in_path(&["node"], path, false).ok_or_else(|| {
            GatewayLifecycleError::lifecycle(format!(
                "Gateway launcher {} requires Node.js on the current PATH",
                executable.display(),
            ))
        })?;
        return Ok(GatewayInstallation {
            executable: absolutize_path(node),
            args: vec![executable.into_os_string()],
        });
    }
    Ok(GatewayInstallation {
        executable,
        args: Vec::new(),
    })
}

// Decode only the exact shell-word encoding produced by the npm postinstall hook. Never
// execute shell text or use a manager's edited PATH in place of its pinned Node interpreter.
fn pinned_node_for_launcher(path: &Path) -> Result<Option<PathBuf>, GatewayLifecycleError> {
    const PREFIX: &str = "#!/bin/sh\n':' //; exec ";
    let file = File::open(path)?;
    let mut bytes = Vec::new();
    file.take(65_537).read_to_end(&mut bytes)?;
    if !bytes.starts_with(PREFIX.as_bytes()) {
        return Ok(None);
    }
    let invalid = || {
        GatewayLifecycleError::lifecycle(
            "Installed Gateway Node pin is invalid; reinstall @egregore/nexus",
        )
    };
    let header = bytes[PREFIX.len()..]
        .split(|byte| *byte == b'\n')
        .next()
        .ok_or_else(invalid)?;
    if header.len() > 65_536 {
        return Err(invalid());
    }
    let header = std::str::from_utf8(header).map_err(|_| invalid())?;
    let word = header.strip_suffix(" \"$0\" \"$@\"").ok_or_else(invalid)?;
    let encoded = word
        .strip_prefix('\'')
        .and_then(|word| word.strip_suffix('\''))
        .ok_or_else(invalid)?;
    let decoded = encoded.replace("'\\''", "'");
    if format!("'{}'", decoded.replace('\'', "'\\''")) != word
        || decoded.contains(['\n', '\r', '\0'])
    {
        return Err(invalid());
    }
    let node = PathBuf::from(decoded);
    if !node.is_absolute() || !is_runnable_file(&node, false) {
        return Err(GatewayLifecycleError::lifecycle(
            "Installed Gateway Node interpreter is unavailable; reinstall @egregore/nexus",
        ));
    }
    Ok(Some(node))
}

pub(crate) fn is_node_launcher(path: &Path) -> bool {
    const ENV_NODE: &[u8] = b"#!/usr/bin/env node\n";
    const PINNED_NODE: &[u8] = b"#!/bin/sh\n':' //; exec ";
    let Ok(file) = File::open(path) else {
        return false;
    };
    let mut header = Vec::with_capacity(PINNED_NODE.len());
    file.take(PINNED_NODE.len() as u64)
        .read_to_end(&mut header)
        .is_ok()
        && (header.starts_with(ENV_NODE) || header.starts_with(PINNED_NODE))
}

/// True when `path` is a Node.js script (`.mjs`/`.cjs`/`.js` extension or Node launcher shebang)
/// that must be invoked through a resolved `node` interpreter on Windows rather than executed
/// directly via `CreateProcess`.
pub(crate) fn is_js_script_path(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| matches!(e.to_ascii_lowercase().as_str(), "mjs" | "cjs" | "js"))
        || is_node_launcher(path)
}

fn resolve_bundled_node_near_exe(current_exe: Option<&Path>, windows: bool) -> Option<PathBuf> {
    let exe_dir = current_exe?.parent()?;
    let candidates: Vec<PathBuf> = if windows {
        vec![
            exe_dir.join("node.exe"),
            exe_dir.join("..").join("node").join("node.exe"),
            exe_dir.join("..").join("node.exe"),
        ]
    } else {
        vec![
            exe_dir.join("node"),
            exe_dir.join("..").join("node").join("bin").join("node"),
            exe_dir.join("..").join("node").join("node"),
        ]
    };
    candidates
        .into_iter()
        .find(|cand| is_runnable_file(cand, windows))
        .map(absolutize_path)
}

/// Resolve the Node.js interpreter for executing a Gateway/plugin `.mjs` launcher, worker,
/// CLI command, or lifecycle hook. Honors explicit `NEXUS_GATEWAY_NODE` / `NEXUS_PROXY_NODE_BIN`,
/// then a bundled `node` beside the Nexus executable (for standalone Lens bundles without system
/// Node.js), then any Unix pinned interpreter header, before falling back to `PATH`.
pub(crate) fn resolve_node_for_launcher(script: &Path) -> Result<PathBuf, GatewayLifecycleError> {
    for env_key in ["NEXUS_GATEWAY_NODE", "NEXUS_PROXY_NODE_BIN"] {
        if let Some(val) = env::var_os(env_key).filter(|v| !v.is_empty()) {
            let cand = PathBuf::from(val);
            if is_runnable_file(&cand, cfg!(windows)) {
                return Ok(absolutize_path(cand));
            }
        }
    }
    if let Some(bundled) =
        resolve_bundled_node_near_exe(env::current_exe().ok().as_deref(), cfg!(windows))
    {
        return Ok(bundled);
    }
    #[cfg(not(windows))]
    if let Some(pinned) = pinned_node_for_launcher(script)? {
        return Ok(pinned);
    }
    let node_names: &[&str] = if cfg!(windows) {
        &["node.exe", "node.cmd", "node.bat", "node"]
    } else {
        &["node"]
    };
    let node = find_in_path(node_names, env::var_os("PATH").as_deref(), cfg!(windows)).ok_or_else(
        || {
            GatewayLifecycleError::lifecycle(format!(
                "Gateway launcher {} requires Node.js on the current PATH",
                script.display(),
            ))
        },
    )?;
    Ok(absolutize_path(node))
}

fn is_runnable_file(path: &Path, windows: bool) -> bool {
    let Ok(metadata) = fs::metadata(path) else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    if windows {
        return true;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

#[path = "../tests/unit/gateway_lifecycle.rs"]
mod gateway_lifecycle_contracts;

//! Zero-config `@egregore/nexus-proxy` auto-provisioning, process supervision, crash recovery,
//! and automatic live route rebinding (`T-1602`).
//!
//! When enabled (default auto mode; disabled via `NEXUS_PROXY_ENABLED=0`), the daemon discovers
//! the `@egregore/nexus-proxy` package, stages a clean owner-private runtime copy, provisions
//! `control.key`, `manifest.json`, `proxy.json`, and the `ProxyState` grant idempotently, spawns
//! `<pkg>/bin/nexus-proxy --config <proxy.json>` (a JavaScript entry through `node`), verifies Control v1 `health`, restarts
//! on unexpected exit with bounded backoff (`1s -> 2s -> 5s -> 15s`) while rebinding all active
//! agent routes, and terminates cleanly on daemon shutdown.

use std::collections::BTreeMap;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use nexus_common::{
    join_proxy_package_rel_path, new_proxy_opaque_id, normalize_proxy_package_rel_path,
    normalize_proxy_package_rel_str, now, sha256_hex, strip_windows_verbatim_path, ProxyCapability,
};
use nexus_contracts::{ProxyProtocol, RegisterPlugin, SessionId};
use nexus_store::repos::proxy_state::{ProxyGrantStatus, ProxyState};
use nexus_store::repos::DaemonState;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};

use super::discovery::{self, resolve_ready_control_for, SharedReadyProxyControl};
use super::hmac_signing::{ControlEndpoint, ControlManifest, ModelListenerEndpoint};
use super::lifecycle::ProxySlot;
use crate::daemon::AppState;

const PACKAGE_NAME: &str = "@egregore/nexus-proxy";
const GENERIC_PACKAGE_NAME: &str = "@egregore/nexus-proxy-generic";
const RUNTIME_SUBDIRS: &[&str] = &["bin", "src", "schemas"];
const HEALTHY_RESET_SECS: u64 = 30;
const STARTUP_READY_TIMEOUT_SECS: u64 = 10;
const FIRST_STARTUP_READY_TIMEOUT_SECS: u64 = 60;
const UNSAFE_ANCESTOR_RECHECK_SECS: u64 = 30;
const PROXY_LEASE_FILENAME: &str = "proxy-pid.json";

fn is_expected_package_name_for_slot(name: &str, slot: ProxySlot) -> bool {
    match slot {
        ProxySlot::Legacy => name == PACKAGE_NAME,
        ProxySlot::Generic => name == GENERIC_PACKAGE_NAME || name == PACKAGE_NAME,
    }
}

fn native_proxy_bin_rel() -> &'static str {
    if cfg!(windows) {
        "bin/nexus-proxy.exe"
    } else {
        "bin/nexus-proxy"
    }
}

fn slot_dir_names(slot: ProxySlot) -> (&'static str, &'static str, &'static str) {
    match slot {
        ProxySlot::Legacy => ("proxy-supervisor", "proxy-state", "proxy-package"),
        ProxySlot::Generic => (
            "proxy-generic-supervisor",
            "proxy-generic-state",
            "proxy-generic-package",
        ),
    }
}

fn slot_port_env_vars(slot: ProxySlot) -> (&'static str, &'static str) {
    match slot {
        ProxySlot::Legacy => ("NEXUS_PROXY_CONTROL_PORT", "NEXUS_PROXY_MODEL_PORT"),
        ProxySlot::Generic => (
            "NEXUS_GENERIC_PROXY_CONTROL_PORT",
            "NEXUS_GENERIC_PROXY_MODEL_PORT",
        ),
    }
}

/// Actionable, secret-free diagnostic for a POSIX path/ancestor permission problem that causes
/// `@egregore/nexus-proxy`'s `ownerPath()` / `control-store` checks to refuse startup with an
/// opaque `proxy_unavailable` error (`T-1704`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyPathPermissionDiagnostic {
    pub code: &'static str,
    pub path: PathBuf,
    pub mode_octal: String,
    pub remediation: String,
}

impl ProxyPathPermissionDiagnostic {
    pub fn summary(&self) -> String {
        format!(
            "{}: {} has mode {} — @egregore/nexus-proxy refuses non-sticky group/world-writable, foreign-owned, or symlinked ancestors and non-private leaf dirs; {}",
            self.code,
            self.path.display(),
            self.mode_octal,
            self.remediation
        )
    }
}

/// Mirror `@egregore/nexus-proxy`'s `ownerPath()` / `control-store` POSIX safety checks so the
/// supervisor and `proxy.status` can report an exact, actionable remediation instead of
/// crash-looping on opaque `proxy_unavailable` errors.
#[cfg(unix)]
pub fn diagnose_proxy_path_permissions(
    target_path: &Path,
    require_private_leaf_dir: bool,
) -> Option<ProxyPathPermissionDiagnostic> {
    use std::os::unix::fs::MetadataExt;

    if !target_path.is_absolute() {
        return Some(ProxyPathPermissionDiagnostic {
            code: "proxy_parent_permissions_unsafe",
            path: target_path.to_path_buf(),
            mode_octal: "unknown".to_string(),
            remediation: "configure NEXUS_HOME as an absolute path under a 0700 or 0755 directory"
                .to_string(),
        });
    }

    let euid = unsafe { libc::geteuid() };
    let leaf_dir = if require_private_leaf_dir {
        target_path
    } else {
        target_path.parent()?
    };

    let mut ancestors: Vec<PathBuf> = leaf_dir.ancestors().map(Path::to_path_buf).collect();
    ancestors.reverse();

    for (idx, current) in ancestors.iter().enumerate() {
        let is_leaf = idx + 1 == ancestors.len();
        let meta = match std::fs::symlink_metadata(current) {
            Ok(m) => m,
            Err(_) => continue,
        };
        let mode = meta.mode() & 0o7777;
        let mode_octal = format!("{mode:04o}");
        if meta.file_type().is_symlink() {
            return Some(ProxyPathPermissionDiagnostic {
                code: "proxy_parent_symlink_refused",
                path: current.clone(),
                mode_octal,
                remediation: format!(
                    "resolve symlink \"{}\" or move NEXUS_HOME to a real non-symlinked path",
                    current.display()
                ),
            });
        }
        if !meta.is_dir() {
            return Some(ProxyPathPermissionDiagnostic {
                code: "proxy_parent_permissions_unsafe",
                path: current.clone(),
                mode_octal,
                remediation: format!("ensure \"{}\" is a regular directory", current.display()),
            });
        }
        let owner = meta.uid();
        if is_leaf {
            if owner != euid {
                return Some(ProxyPathPermissionDiagnostic {
                    code: "proxy_parent_owner_invalid",
                    path: current.clone(),
                    mode_octal,
                    remediation: format!(
                        "ensure \"{}\" is owned by the current user (uid {})",
                        current.display(),
                        euid
                    ),
                });
            }
            if (mode & 0o077) != 0 {
                return Some(ProxyPathPermissionDiagnostic {
                    code: "proxy_leaf_permissions_unsafe",
                    path: current.clone(),
                    mode_octal,
                    remediation: format!("run `chmod 0700 \"{}\"`", current.display()),
                });
            }
        } else {
            if owner != 0 && owner != euid {
                return Some(ProxyPathPermissionDiagnostic {
                    code: "proxy_parent_owner_invalid",
                    path: current.clone(),
                    mode_octal,
                    remediation: format!(
                        "move NEXUS_HOME under a directory owned by root or uid {}",
                        euid
                    ),
                });
            }
            if (mode & 0o022) != 0 && (mode & 0o1000) == 0 {
                let remediation = if owner == euid {
                    format!(
                        "run `chmod go-w \"{}\"` (or move NEXUS_HOME under a 0700/0755 directory)",
                        current.display()
                    )
                } else {
                    format!(
                        "move NEXUS_HOME under a non-group/world-writable (0700/0755) directory (or have its owner run `chmod go-w \"{}\"`)",
                        current.display()
                    )
                };
                return Some(ProxyPathPermissionDiagnostic {
                    code: "proxy_parent_permissions_unsafe",
                    path: current.clone(),
                    mode_octal,
                    remediation,
                });
            }
        }
    }

    None
}

#[cfg(not(unix))]
pub fn diagnose_proxy_path_permissions(
    _target_path: &Path,
    _require_private_leaf_dir: bool,
) -> Option<ProxyPathPermissionDiagnostic> {
    None
}

/// Check the ancestor chains of `NEXUS_HOME`'s managed proxy directories and optional
/// `proxy.json` path, returning the first actionable permission diagnostic if any.
pub fn diagnose_proxy_supervisor_paths(
    nexus_home: &Path,
    proxy_config_path: Option<&Path>,
) -> Option<ProxyPathPermissionDiagnostic> {
    if let Some(cfg) = proxy_config_path {
        if let Some(diag) = diagnose_proxy_path_permissions(cfg, false) {
            return Some(diag);
        }
    }
    let runtime_dir = nexus_home.join("runtime");
    let mut checked_any = false;
    for leaf in [
        runtime_dir.join("proxy-supervisor"),
        runtime_dir.join("proxy-state"),
        runtime_dir.join("proxy-generic-supervisor"),
        runtime_dir.join("proxy-generic-state"),
    ] {
        if leaf.exists() {
            checked_any = true;
            if let Some(diag) = diagnose_proxy_path_permissions(&leaf, true) {
                return Some(diag);
            }
        }
    }
    if !checked_any {
        if let Some(diag) = diagnose_proxy_path_permissions(&runtime_dir, false) {
            return Some(diag);
        }
    }
    None
}

fn preflight_recheck_duration() -> Duration {
    std::env::var("NEXUS_PROXY_PREFLIGHT_RECHECK_MS")
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .filter(|ms| *ms >= 50 && *ms <= 60_000)
        .map(Duration::from_millis)
        .unwrap_or_else(|| Duration::from_secs(UNSAFE_ANCESTOR_RECHECK_SECS))
}

/// Metadata marker recording a daemon-managed `egregore.proxy` installation so upgrades and warm
/// restarts can distinguish managed grants from operator-registered external grants.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ManagedProxyMarker {
    schema_version: u32,
    grant_id: String,
    source_digest: String,
    staged_package_root: String,
    manifest_path: String,
    proxy_config_path: String,
    control_port: u16,
    model_port: u16,
}

/// Durable process identity record for the currently supervised proxy child of a slot.
/// Used on daemon restart after an ungraceful crash (`kill -9` / power cut / Windows crash) to
/// recognize and terminate ONLY the exact proxy process previously spawned by this `NEXUS_HOME`,
/// verified by PID + OS process start time + program/config path (never by name or port alone).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ManagedProxyLease {
    schema_version: u32,
    slot: String,
    pid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    start_ticks: Option<u64>,
    program: String,
    bin_entry: String,
    proxy_config_path: String,
    control_port: u16,
    model_port: u16,
    recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum StaleProxyCheck {
    Gone,
    MatchesOwned,
    Mismatch(String),
}

fn proxy_lease_path(nexus_home: &Path, slot: ProxySlot) -> PathBuf {
    let (sup_name, _, _) = slot_dir_names(slot);
    nexus_home.join("runtime").join(sup_name).join(PROXY_LEASE_FILENAME)
}

fn read_managed_proxy_lease(nexus_home: &Path, slot: ProxySlot) -> Option<ManagedProxyLease> {
    let path = proxy_lease_path(nexus_home, slot);
    let bytes = std::fs::read(&path).ok()?;
    serde_json::from_slice::<ManagedProxyLease>(&bytes).ok()
}

fn write_managed_proxy_lease(
    nexus_home: &Path,
    slot: ProxySlot,
    pid: u32,
    program: &str,
    provisioned: &ProvisionedProxy,
) {
    use crate::operator_provenance::{OsProcessProvenanceProbe, ProcessProvenanceProbe};

    let start_ticks = OsProcessProvenanceProbe.process_start_ticks(pid);
    let lease = ManagedProxyLease {
        schema_version: 1,
        slot: slot.as_str().to_string(),
        pid,
        start_ticks,
        program: program.to_string(),
        bin_entry: provisioned.bin_entry.to_string_lossy().into_owned(),
        proxy_config_path: provisioned.proxy_config_path.to_string_lossy().into_owned(),
        control_port: provisioned.control_port,
        model_port: provisioned.model_port,
        recorded_at_ms: now(),
    };
    let path = proxy_lease_path(nexus_home, slot);
    if let Ok(bytes) = serde_json::to_vec_pretty(&lease) {
        if let Err(err) = write_file_atomic_mode(&path, &bytes, 0o600) {
            tracing::warn!(
                target: "nexus::proxy",
                event = "proxy.supervisor.lease_write_failed",
                proxy_slot = slot.as_str(),
                pid,
                error = %err,
                "failed to persist managed proxy process lease"
            );
        }
    }
}

fn clear_managed_proxy_lease_if_pid(nexus_home: &Path, slot: ProxySlot, expected_pid: Option<u32>) {
    let path = proxy_lease_path(nexus_home, slot);
    if let Some(pid) = expected_pid {
        if let Some(current) = read_managed_proxy_lease(nexus_home, slot) {
            if current.pid != pid {
                return;
            }
        }
    }
    // SAFE-IGNORE: lease file may already have been removed.
    let _ = std::fs::remove_file(&path);
}

fn normalized_exe_stem(raw: &str) -> String {
    let file_name = raw.rsplit(['/', '\\']).next().unwrap_or(raw);
    file_name
        .trim()
        .to_ascii_lowercase()
        .trim_end_matches(".exe")
        .to_string()
}

fn lease_matches_live_process(
    lease: &ManagedProxyLease,
    probe: &dyn crate::operator_provenance::ProcessProvenanceProbe,
) -> StaleProxyCheck {
    lease_matches_live_process_inner(lease, probe, cfg!(windows))
}

fn lease_matches_live_process_inner(
    lease: &ManagedProxyLease,
    probe: &dyn crate::operator_provenance::ProcessProvenanceProbe,
    exe_only_cmdline_platform: bool,
) -> StaleProxyCheck {
    if lease.pid <= 1 || lease.pid == std::process::id() {
        return StaleProxyCheck::Mismatch("invalid_or_self_pid".into());
    }
    let Ok(snapshot) = probe.inspect_process(lease.pid) else {
        return StaleProxyCheck::Gone;
    };

    // Start-time check defeats OS PID reuse. Required on Linux and Windows where the kernel
    // always exposes a monotonic process creation timestamp.
    let live_start_ticks = probe.process_start_ticks(lease.pid);
    match (lease.start_ticks, live_start_ticks) {
        (Some(recorded), Some(live)) if recorded != live => {
            return StaleProxyCheck::Mismatch(format!(
                "start_ticks_mismatch(recorded={recorded},live={live})"
            ));
        }
        (Some(_), Some(_)) => {}
        _ => {
            #[cfg(any(target_os = "linux", windows))]
            {
                return StaleProxyCheck::Mismatch("missing_process_start_ticks".into());
            }
        }
    }

    let expected_program = normalized_exe_stem(&lease.program);
    let expected_bin = normalized_exe_stem(&lease.bin_entry);
    let live_exe = probe
        .process_exe(lease.pid)
        .map(|p| normalized_exe_stem(&p.to_string_lossy()));
    let live_arg0 = snapshot.cmdline.first().map(|a| normalized_exe_stem(a));
    let live_comm = snapshot.comm.as_deref().map(normalized_exe_stem);

    let program_matches = [live_exe.as_deref(), live_arg0.as_deref(), live_comm.as_deref()]
        .into_iter()
        .flatten()
        .any(|cand| {
            !cand.is_empty()
                && (cand == expected_program || (!expected_bin.is_empty() && cand == expected_bin))
        });
    if !program_matches {
        return StaleProxyCheck::Mismatch(format!(
            "program_mismatch(expected={expected_program},live_exe={live_exe:?},live_comm={live_comm:?})"
        ));
    }

    // When the OS exposes full argv (Linux/macOS, or any platform with cmdline.len() > 1),
    // require the exact per-slot proxy config path so another process running the same
    // interpreter (e.g. an unrelated `node`) is never touched.
    // On Windows, `ProcessProvenanceProbe` returns `[exe_name]` (length 1, basename only, no
    // CLI args), so `start_ticks` + exe/program match is the authoritative ownership proof.
    if snapshot.cmdline.len() > 1 {
        let has_config_arg = snapshot
            .cmdline
            .iter()
            .any(|arg| arg == &lease.proxy_config_path);
        if !has_config_arg {
            return StaleProxyCheck::Mismatch("config_path_mismatch".into());
        }
    } else if !exe_only_cmdline_platform {
        if !snapshot.cmdline.is_empty() {
            let has_config_arg = snapshot
                .cmdline
                .iter()
                .any(|arg| arg == &lease.proxy_config_path);
            if !has_config_arg {
                return StaleProxyCheck::Mismatch("config_path_mismatch".into());
            }
        } else {
            return StaleProxyCheck::Mismatch("empty_cmdline".into());
        }
    }

    StaleProxyCheck::MatchesOwned
}

#[cfg(unix)]
fn is_unix_pid_gone_or_zombie(pid: u32) -> bool {
    #[cfg(target_os = "linux")]
    {
        match nexus_common::process_ids::probe_process_identity(pid) {
            nexus_common::process_ids::ProcessIdentityProbe::NotFound => return true,
            nexus_common::process_ids::ProcessIdentityProbe::Found(ident) if !ident.is_live => {
                return true;
            }
            _ => {}
        }
    }
    let pid_t = pid as libc::pid_t;
    // SAFETY: signal 0 checks process liveness without delivering a signal.
    let rc = unsafe { libc::kill(pid_t, 0) };
    rc != 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

#[cfg(unix)]
async fn terminate_pid_gracefully(pid: u32, grace: Duration) -> bool {
    let pid_t = pid as libc::pid_t;
    // SAFETY: sending SIGTERM to a verified stale proxy PID owned by this NEXUS_HOME.
    let rc = unsafe { libc::kill(pid_t, libc::SIGTERM) };
    if rc != 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ESRCH) {
            return true;
        }
    }
    let deadline = Instant::now() + grace;
    while Instant::now() < deadline {
        if is_unix_pid_gone_or_zombie(pid) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    // SAFETY: force-terminating verified stale proxy after graceful SIGTERM timeout.
    let _ = unsafe { libc::kill(pid_t, libc::SIGKILL) };
    let kill_deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < kill_deadline {
        if is_unix_pid_gone_or_zombie(pid) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    false
}

#[cfg(windows)]
async fn terminate_pid_gracefully(pid: u32, grace: Duration) -> bool {
    use windows_sys::Win32::Foundation::{CloseHandle, WAIT_OBJECT_0};
    use windows_sys::Win32::System::Threading::{
        OpenProcess, TerminateProcess, WaitForSingleObject, PROCESS_SYNCHRONIZE, PROCESS_TERMINATE,
    };

    let wait_ms = grace.as_millis().min(u32::MAX as u128) as u32;
    tokio::task::spawn_blocking(move || {
        // SAFETY: OpenProcess on a verified PID+start_ticks+program stale proxy; closed once.
        let handle = unsafe { OpenProcess(PROCESS_TERMINATE | PROCESS_SYNCHRONIZE, 0, pid) };
        if handle.is_null() {
            return true;
        }
        let _ = unsafe { TerminateProcess(handle, 1) };
        let waited = unsafe { WaitForSingleObject(handle, wait_ms) };
        unsafe {
            CloseHandle(handle);
        }
        waited == WAIT_OBJECT_0
    })
    .await
    .unwrap_or(false)
}

#[cfg(not(any(unix, windows)))]
async fn terminate_pid_gracefully(_pid: u32, _grace: Duration) -> bool {
    false
}

/// Inspect the persisted proxy lease for `slot` and terminate the stale proxy process if and only
/// if its PID, OS start time, and program/config path still match our recorded lease.
async fn reap_stale_managed_proxy_for(nexus_home: &Path, slot: ProxySlot) -> bool {
    use crate::operator_provenance::OsProcessProvenanceProbe;

    let Some(lease) = read_managed_proxy_lease(nexus_home, slot) else {
        return false;
    };
    let lease_file = proxy_lease_path(nexus_home, slot);
    match lease_matches_live_process(&lease, &OsProcessProvenanceProbe) {
        StaleProxyCheck::Gone => {
            let _ = std::fs::remove_file(&lease_file);
            false
        }
        StaleProxyCheck::Mismatch(reason) => {
            tracing::warn!(
                target: "nexus::proxy",
                event = "proxy.supervisor.stale_lease_mismatch",
                proxy_slot = slot.as_str(),
                pid = lease.pid,
                reason = %reason,
                "stale proxy lease PID no longer matches recorded proxy identity; leaving process untouched"
            );
            let _ = std::fs::remove_file(&lease_file);
            false
        }
        StaleProxyCheck::MatchesOwned => {
            tracing::warn!(
                target: "nexus::proxy",
                event = "proxy.supervisor.reaping_stale_proxy",
                proxy_slot = slot.as_str(),
                pid = lease.pid,
                control_port = lease.control_port,
                model_port = lease.model_port,
                "detected orphaned managed proxy from a prior daemon run; terminating before restart"
            );
            let exited = terminate_pid_gracefully(lease.pid, Duration::from_secs(2)).await;
            tracing::info!(
                target: "nexus::proxy",
                event = "proxy.supervisor.reaped_stale_proxy",
                proxy_slot = slot.as_str(),
                pid = lease.pid,
                exited,
                control_port = lease.control_port,
                model_port = lease.model_port,
                "finished cleaning up orphaned managed proxy"
            );
            let _ = std::fs::remove_file(&lease_file);
            exited
        }
    }
}

/// Probe both loopback ports before spawning a managed proxy so a foreign process holding a
/// port produces one clear diagnostic instead of an endless spawn/health failure loop.
fn check_proxy_ports_available(control_port: u16, model_port: u16) -> Result<(), (u16, &'static str, String)> {
    for (listener, port) in [("model", model_port), ("control", control_port)] {
        match TcpListener::bind(("127.0.0.1", port)) {
            Ok(sock) => drop(sock),
            Err(err) => {
                let msg = if err.kind() == std::io::ErrorKind::AddrInUse {
                    format!(
                        "proxy {listener} port 127.0.0.1:{port} is held by another process; stop that process or configure a different port"
                    )
                } else {
                    format!("cannot bind proxy {listener} port 127.0.0.1:{port}: {err}")
                };
                return Err((port, listener, msg));
            }
        }
    }
    Ok(())
}

/// Prepared local runtime configuration for spawning one supervised proxy child.
#[derive(Debug, Clone)]
pub struct ProvisionedProxy {
    pub slot: ProxySlot,
    pub grant_id: String,
    pub package_root: PathBuf,
    pub bin_entry: PathBuf,
    pub proxy_config_path: PathBuf,
    pub control_port: u16,
    pub model_port: u16,
}

/// Live handle to the supervised side-by-side proxy child tasks (`Legacy` and `Generic`).
pub struct ProxySupervisorHandle {
    boot_slots: Vec<ProxySlot>,
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
    ready_rx: Option<oneshot::Receiver<Result<(), String>>>,
    generic_ready_rx: Option<oneshot::Receiver<Result<(), String>>>,
    provisioned: std::sync::Arc<std::sync::Mutex<Option<ProvisionedProxy>>>,
    generic_provisioned: std::sync::Arc<std::sync::Mutex<Option<ProvisionedProxy>>>,
}

impl ProxySupervisorHandle {
    /// Provisioned legacy proxy metadata (ports, paths, grant ID), or `None` while parked before
    /// first activation after booting with the proxy turned off.
    pub fn provisioned(&self) -> Option<ProvisionedProxy> {
        self.provisioned_for(ProxySlot::Legacy)
    }

    /// Provisioned proxy metadata for a specific side-by-side slot (`Legacy` or `Generic`).
    pub fn provisioned_for(&self, slot: ProxySlot) -> Option<ProvisionedProxy> {
        let lock = match slot {
            ProxySlot::Legacy => &self.provisioned,
            ProxySlot::Generic => &self.generic_provisioned,
        };
        lock.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn primary_slot(&self) -> ProxySlot {
        self.boot_slots[0]
    }

    /// Wait up to `timeout` for the initial proxy child (or children) to report ready and pass
    /// Control v1 health.
    pub async fn wait_initial_ready(&mut self, timeout: Duration) -> Result<(), String> {
        let deadline = Instant::now() + timeout;
        for slot in self.boot_slots.clone() {
            self.wait_slot_ready(slot, deadline.saturating_duration_since(Instant::now())).await?;
        }
        Ok(())
    }

    /// Wait up to `timeout` for a specific side-by-side slot to report initial readiness.
    pub async fn wait_slot_ready(
        &mut self,
        slot: ProxySlot,
        timeout: Duration,
    ) -> Result<(), String> {
        let rx_slot = match slot {
            ProxySlot::Legacy => &mut self.ready_rx,
            ProxySlot::Generic => &mut self.generic_ready_rx,
        };
        let Some(rx) = rx_slot.take() else {
            return Ok(());
        };
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err("proxy supervisor exited before reporting readiness".into()),
            Err(_) => Err(format!(
                "timed out after {}ms waiting for proxy readiness",
                timeout.as_millis()
            )),
        }
    }

    /// Request graceful `SIGTERM` shutdown of all supervised proxy children within `budget`.
    pub async fn shutdown_with_budget(mut self, budget: Duration) {
        // SAFE-IGNORE: shutdown receiver may already have exited.
        let _ = self.shutdown_tx.send(true);
        let deadline = Instant::now() + budget;
        for mut task in self.tasks.drain(..) {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() || tokio::time::timeout(rem, &mut task).await.is_err() {
                tracing::warn!(
                    target: "nexus::proxy",
                    budget_ms = budget.as_millis(),
                    "proxy supervisor shutdown exceeded budget; aborting"
                );
                task.abort();
                // SAFE-IGNORE: awaiting an aborted task is expected to return JoinError::Cancelled.
                let _ = task.await;
            }
        }
    }
}

impl Drop for ProxySupervisorHandle {
    fn drop(&mut self) {
        // SAFE-IGNORE: shutdown receiver may already have exited before handle drop.
        let _ = self.shutdown_tx.send(true);
        for task in self.tasks.drain(..) {
            task.abort();
        }
    }
}

/// Discover a candidate legacy `@egregore/nexus-proxy` package directory on disk.
pub fn discover_proxy_package_dir(nexus_home: &Path) -> Option<PathBuf> {
    discover_proxy_package_dir_for(nexus_home, ProxySlot::Legacy)
}

/// Discover a candidate proxy package directory for `slot` (`Legacy` or `Generic`).
///
/// Discovery order for `Legacy`:
/// 1. `NEXUS_PROXY_PACKAGE_DIR`
/// 2. `<nexus_home>/plugins/egregore.proxy/package`
/// 3. `<current_exe_dir>/../plugins/proxy`
/// 4. `<current_exe_dir>/../nexus-proxy`
/// 5. `<current_exe_dir>/../share/nexus-proxy`
/// 6. `<current_exe_dir>/share/nexus-proxy`
///
/// Discovery order for `Generic`:
/// 1. `NEXUS_GENERIC_PROXY_PACKAGE_DIR`
/// 2. `<nexus_home>/plugins/egregore.proxy.generic/package`
/// 3. `<current_exe_dir>/../plugins/proxy-generic`
/// 4. `<current_exe_dir>/../nexus-proxy-generic`
/// 5. `<current_exe_dir>/../share/nexus-proxy-generic`
/// 6. `<current_exe_dir>/share/nexus-proxy-generic`
/// 7. Unified `@egregore/nexus-proxy` package locations (only when a native binary exists):
///    `<nexus_home>/plugins/egregore.proxy/package`, `<current_exe_dir>/../plugins/proxy`,
///    `<current_exe_dir>/../nexus-proxy`, `<current_exe_dir>/../share/nexus-proxy`,
///    `<current_exe_dir>/share/nexus-proxy`.
pub fn discover_proxy_package_dir_for(nexus_home: &Path, slot: ProxySlot) -> Option<PathBuf> {
    discover_proxy_package_dir_with_report(nexus_home, slot).0
}

/// Same single discovery path as [`discover_proxy_package_dir_for`], returning both the
/// winning package directory (if any) and every candidate path checked with the exact reason
/// it was skipped so absence/misconfiguration logs are actionable.
pub fn discover_proxy_package_dir_with_report(
    nexus_home: &Path,
    slot: ProxySlot,
) -> (Option<PathBuf>, Vec<(PathBuf, String)>) {
    let exe_dir = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(Path::to_path_buf));
    let impl_override = std::env::var("NEXUS_PROXY_IMPL").ok();
    discover_proxy_package_dir_from_exe_with_report(
        nexus_home,
        exe_dir.as_deref(),
        slot,
        impl_override.as_deref(),
    )
}

fn discover_proxy_package_dir_from_exe_with_report(
    nexus_home: &Path,
    exe_dir: Option<&Path>,
    slot: ProxySlot,
    impl_override: Option<&str>,
) -> (Option<PathBuf>, Vec<(PathBuf, String)>) {
    let mut candidates = Vec::new();
    let (env_var, plugin_parts, rel_dir_parts): (&str, &[&str], Vec<&[&str]>) = match slot {
        ProxySlot::Legacy => (
            "NEXUS_PROXY_PACKAGE_DIR",
            &["plugins", "egregore.proxy", "package"],
            vec![
                &["..", "plugins", "proxy"],
                &["..", "nexus-proxy"],
                &["..", "share", "nexus-proxy"],
                &["share", "nexus-proxy"],
            ],
        ),
        ProxySlot::Generic => (
            "NEXUS_GENERIC_PROXY_PACKAGE_DIR",
            &["plugins", "egregore.proxy.generic", "package"],
            vec![
                &["..", "plugins", "proxy-generic"],
                &["..", "nexus-proxy-generic"],
                &["..", "share", "nexus-proxy-generic"],
                &["share", "nexus-proxy-generic"],
                &["..", "plugins", "proxy"],
                &["..", "nexus-proxy"],
                &["..", "share", "nexus-proxy"],
                &["share", "nexus-proxy"],
            ],
        ),
    };
    if let Ok(raw) = std::env::var(env_var) {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            candidates.push(PathBuf::from(trimmed));
        }
    }
    candidates.push(
        plugin_parts
            .iter()
            .fold(nexus_home.to_path_buf(), |acc, part| acc.join(part)),
    );
    if slot == ProxySlot::Generic {
        candidates.push(
            nexus_home
                .join("plugins")
                .join("egregore.proxy")
                .join("package"),
        );
    }
    if let Some(bin_dir) = exe_dir {
        for parts in rel_dir_parts {
            candidates.push(
                parts
                    .iter()
                    .fold(bin_dir.to_path_buf(), |acc, part| acc.join(part)),
            );
        }
    }
    let mut searched = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        match validate_source_package_dir_with_impl(&candidate, slot, impl_override) {
            Ok(()) => return (Some(candidate), searched),
            Err(reason) => searched.push((candidate, reason)),
        }
    }
    (None, searched)
}

fn format_searched_proxy_candidates(searched: &[(PathBuf, String)]) -> String {
    searched
        .iter()
        .map(|(path, reason)| format!("{} ({reason})", path.display()))
        .collect::<Vec<_>>()
        .join("; ")
}

fn validate_source_package_dir_with_impl(
    dir: &Path,
    slot: ProxySlot,
    impl_override: Option<&str>,
) -> Result<(), String> {
    if !dir.exists() {
        return Err("directory absent".to_string());
    }
    let pkg_json_path = dir.join("package.json");
    let bytes = std::fs::read(&pkg_json_path).map_err(|e| format!("missing package.json: {e}"))?;
    let val = serde_json::from_slice::<serde_json::Value>(&bytes)
        .map_err(|e| format!("invalid package.json: {e}"))?;
    let pkg_name = val
        .get("name")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "missing package.json name".to_string())?;
    if !is_expected_package_name_for_slot(pkg_name, slot) {
        return Err(format!("unexpected package name '{pkg_name}'"));
    }
    let version = val
        .get("version")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "missing package.json version".to_string())?;
    if version.len() > 128 || semver::Version::parse(version).is_err() {
        return Err(format!("invalid package.json version '{version}'"));
    }
    let bin_rel = val
        .get("bin")
        .and_then(|b| b.get("nexus-proxy"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| "missing package.json bin.nexus-proxy".to_string())?;
    if slot == ProxySlot::Generic && pkg_name == PACKAGE_NAME {
        select_proxy_bin_entry_for_slot(dir, bin_rel, slot, impl_override).map(|_| ())
    } else {
        let bin_path = join_proxy_package_rel_path(dir, bin_rel).map_err(|e| e.to_string())?;
        if bin_path.is_file() {
            Ok(())
        } else {
            Err(format!("missing executable '{bin_rel}'"))
        }
    }
}

#[cfg(test)]
fn is_valid_source_package_dir(dir: &Path, slot: ProxySlot) -> bool {
    validate_source_package_dir_with_impl(dir, slot, None).is_ok()
}

fn read_package_meta(dir: &Path, slot: ProxySlot) -> Result<(String, String, String), String> {
    let bytes = std::fs::read(dir.join("package.json"))
        .map_err(|e| format!("read package.json: {e}"))?;
    let val: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|e| format!("parse package.json: {e}"))?;
    let pkg_name = val
        .get("name")
        .and_then(|v| v.as_str())
        .filter(|n| is_expected_package_name_for_slot(n, slot))
        .ok_or_else(|| format!("unexpected package name for proxy slot {}", slot.as_str()))?
        .to_string();
    let version = val
        .get("version")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "missing package version".to_string())?
        .to_string();
    let bin_rel_raw = val
        .get("bin")
        .and_then(|b| b.get("nexus-proxy"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| "missing bin.nexus-proxy".to_string())?;
    let bin_rel = select_proxy_bin_entry_for_slot(
        dir,
        bin_rel_raw,
        slot,
        std::env::var("NEXUS_PROXY_IMPL").ok().as_deref(),
    )?;
    Ok((pkg_name, version, bin_rel))
}

fn select_proxy_bin_entry_for_slot(
    dir: &Path,
    default_bin_raw: &str,
    slot: ProxySlot,
    impl_override: Option<&str>,
) -> Result<String, String> {
    if impl_override.is_some_and(|v| v.trim().eq_ignore_ascii_case("js")) {
        return select_proxy_bin_entry(dir, default_bin_raw, impl_override);
    }
    match slot {
        ProxySlot::Legacy => {
            let js_entry = "bin/nexus-proxy.mjs";
            if join_proxy_package_rel_path(dir, js_entry).is_ok_and(|p| p.is_file()) {
                return Ok(js_entry.to_string());
            }
            select_proxy_bin_entry(dir, default_bin_raw, impl_override)
        }
        ProxySlot::Generic => {
            if let Ok(normalized) = normalize_proxy_package_rel_str(default_bin_raw) {
                if !normalized.ends_with(".mjs")
                    && join_proxy_package_rel_path(dir, &normalized).is_ok_and(|p| p.is_file())
                {
                    return Ok(normalized);
                }
            }
            let native_rel = native_proxy_bin_rel();
            if join_proxy_package_rel_path(dir, native_rel).is_ok_and(|p| p.is_file()) {
                return Ok(native_rel.to_string());
            }
            Err(format!(
                "generic proxy slot requires native binary '{native_rel}'"
            ))
        }
    }
}

fn select_proxy_bin_entry(
    dir: &Path,
    default_bin_raw: &str,
    impl_override: Option<&str>,
) -> Result<String, String> {
    if impl_override.is_some_and(|v| v.trim().eq_ignore_ascii_case("js")) {
        let js_fallback = "bin/nexus-proxy.mjs";
        if join_proxy_package_rel_path(dir, js_fallback).is_ok_and(|p| p.is_file()) {
            return Ok(js_fallback.to_string());
        }
        return Err("NEXUS_PROXY_IMPL=js requested, but bin/nexus-proxy.mjs is missing".to_string());
    }
    normalize_proxy_package_rel_str(default_bin_raw)
        .map_err(|e| format!("invalid bin.nexus-proxy: {e}"))
}

fn collect_source_runtime_files(
    source_dir: &Path,
) -> Result<BTreeMap<String, Vec<u8>>, String> {
    let mut files = BTreeMap::new();
    let pkg_bytes = std::fs::read(source_dir.join("package.json"))
        .map_err(|e| format!("read package.json: {e}"))?;
    files.insert("package.json".to_string(), pkg_bytes);

    for subdir in RUNTIME_SUBDIRS {
        let root = source_dir.join(subdir);
        if root.is_dir() {
            collect_dir_recursive(source_dir, &root, 0, &mut files)?;
        }
    }
    Ok(files)
}

fn collect_dir_recursive(
    base: &Path,
    dir: &Path,
    depth: usize,
    out: &mut BTreeMap<String, Vec<u8>>,
) -> Result<(), String> {
    if depth > 8 {
        return Err("proxy package directory nesting exceeds limit".into());
    }
    for entry in std::fs::read_dir(dir).map_err(|e| format!("read_dir {}: {e}", dir.display()))? {
        let entry = entry.map_err(|e| format!("dir entry: {e}"))?;
        let name = entry.file_name();
        if name.to_string_lossy().starts_with('.') {
            continue;
        }
        let path = entry.path();
        let meta =
            std::fs::symlink_metadata(&path).map_err(|e| format!("lstat {}: {e}", path.display()))?;
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            collect_dir_recursive(base, &path, depth + 1, out)?;
        } else if meta.is_file() {
            let rel = normalize_proxy_package_rel_path(
                path.strip_prefix(base)
                    .map_err(|e| format!("strip prefix: {e}"))?,
            )
            .map_err(|e| format!("invalid relative path in proxy package: {e}"))?;
            let bytes = std::fs::read(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
            out.insert(rel, bytes);
        }
    }
    Ok(())
}

fn compute_files_digest(files: &BTreeMap<String, Vec<u8>>) -> String {
    let mut material = Vec::new();
    for (rel, bytes) in files {
        material.extend_from_slice(rel.as_bytes());
        material.push(0);
        material.extend_from_slice(sha256_hex(bytes).as_bytes());
        material.push(b'\n');
    }
    sha256_hex(&material)
}

#[cfg(unix)]
fn ensure_dir_mode(path: &Path, mode: u32) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir_all(path).map_err(|e| format!("create_dir_all {}: {e}", path.display()))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
        .map_err(|e| format!("chmod {}: {e}", path.display()))?;
    Ok(())
}

#[cfg(windows)]
fn ensure_dir_mode(path: &Path, _mode: u32) -> Result<(), String> {
    crate::daemon::win_pipe_security::ensure_private_dir_win32(path)
        .map_err(|e| format!("ensure private dir {}: {e}", path.display()))
}

#[cfg(not(any(unix, windows)))]
fn ensure_dir_mode(path: &Path, _mode: u32) -> Result<(), String> {
    std::fs::create_dir_all(path).map_err(|e| format!("create_dir_all {}: {e}", path.display()))
}

#[cfg(unix)]
fn ensure_home_private_dir(home: &Path) -> Result<(), String> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    std::fs::create_dir_all(home).map_err(|e| format!("create nexus_home {}: {e}", home.display()))?;
    if let Ok(meta) = std::fs::symlink_metadata(home) {
        if meta.is_dir() && meta.uid() == unsafe { libc::geteuid() } && (meta.mode() & 0o022) != 0 {
            let clean = (meta.mode() & 0o7777) & !0o022;
            // SAFE-IGNORE: best-effort tightening of group/world write bits on existing NEXUS_HOME.
            let _ = std::fs::set_permissions(home, std::fs::Permissions::from_mode(clean));
        }
    }
    Ok(())
}

#[cfg(windows)]
fn ensure_home_private_dir(home: &Path) -> Result<(), String> {
    crate::daemon::win_pipe_security::ensure_private_dir_win32(home)
        .map_err(|e| format!("secure nexus directory {}: {e}", home.display()))
}

#[cfg(not(any(unix, windows)))]
fn ensure_home_private_dir(home: &Path) -> Result<(), String> {
    std::fs::create_dir_all(home).map_err(|e| format!("create nexus_home {}: {e}", home.display()))
}

fn write_file_atomic_mode(path: &Path, bytes: &[u8], mode: u32) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| format!("missing parent for {}", path.display()))?;
    let tmp = parent.join(format!(
        ".{}.{}.tmp",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("file"),
        new_proxy_opaque_id()
    ));
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(mode)
            .open(&tmp)
            .map_err(|e| format!("open tmp {}: {e}", tmp.display()))?;
        f.write_all(bytes)
            .map_err(|e| format!("write tmp {}: {e}", tmp.display()))?;
        // SAFE-IGNORE: best-effort fsync before atomic rename; rename failure below is propagated.
        let _ = f.sync_all();
    }
    #[cfg(not(unix))]
    {
        // SAFE-IGNORE: Unix permission mode bitmask is unused on non-Unix platforms.
        let _ = mode;
        std::fs::write(&tmp, bytes).map_err(|e| format!("write tmp {}: {e}", tmp.display()))?;
    }
    std::fs::rename(&tmp, path).map_err(|e| {
        // SAFE-IGNORE: best-effort cleanup of temp file while already propagating the rename error.
        let _ = std::fs::remove_file(&tmp);
        format!("rename {} -> {}: {e}", tmp.display(), path.display())
    })?;
    Ok(())
}

fn stage_runtime_package(
    stage_dir: &Path,
    files: &BTreeMap<String, Vec<u8>>,
    bin_rel: &str,
) -> Result<(), String> {
    let normalized_bin = normalize_proxy_package_rel_str(bin_rel)
        .map_err(|e| format!("invalid bin.nexus-proxy: {e}"))?;
    if stage_dir.exists() {
        std::fs::remove_dir_all(stage_dir)
            .map_err(|e| format!("remove old stage dir {}: {e}", stage_dir.display()))?;
    }
    ensure_dir_mode(stage_dir, 0o755)?;
    for (rel, bytes) in files {
        let normalized_rel = normalize_proxy_package_rel_str(rel)
            .map_err(|e| format!("invalid proxy package file path: {e}"))?;
        let dest = join_proxy_package_rel_path(stage_dir, &normalized_rel)
            .map_err(|e| format!("join proxy package file path: {e}"))?;
        if let Some(parent) = dest.parent() {
            let mut cur = stage_dir.to_path_buf();
            if let Ok(rel_parent) = parent.strip_prefix(stage_dir) {
                for comp in rel_parent.components() {
                    cur.push(comp);
                    ensure_dir_mode(&cur, 0o755)?;
                }
            }
        }
        let mode = if is_proxy_executable_entry(&normalized_rel, &normalized_bin) {
            0o755
        } else {
            0o644
        };
        write_file_atomic_mode(&dest, bytes, mode)?;
    }
    Ok(())
}

fn is_proxy_executable_entry(normalized_rel: &str, normalized_bin: &str) -> bool {
    normalized_rel == normalized_bin
        || matches!(
            normalized_rel,
            "bin/nexus-proxy" | "bin/nexus-proxy.exe" | "bin/nexus-proxy.mjs"
        )
}

fn ensure_staged_bin_executable(bin_entry: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let meta = std::fs::metadata(bin_entry)
            .map_err(|e| format!("stat staged proxy binary {}: {e}", bin_entry.display()))?;
        let mut perms = meta.permissions();
        if perms.mode() & 0o111 == 0 {
            perms.set_mode(perms.mode() | 0o755);
            std::fs::set_permissions(bin_entry, perms)
                .map_err(|e| format!("chmod staged proxy binary {}: {e}", bin_entry.display()))?;
        }
    }
    #[cfg(not(unix))]
    {
        let _ = bin_entry;
    }
    Ok(())
}

fn bind_preferred_or_ephemeral(preferred: Option<u16>) -> Result<(TcpListener, u16), String> {
    if let Some(port) = preferred.filter(|&p| p > 0) {
        if let Ok(listener) = TcpListener::bind(("127.0.0.1", port)) {
            let actual = listener
                .local_addr()
                .map_err(|e| format!("preferred local_addr: {e}"))?
                .port();
            return Ok((listener, actual));
        }
    }
    let listener =
        TcpListener::bind(("127.0.0.1", 0)).map_err(|e| format!("bind loopback port: {e}"))?;
    let actual = listener
        .local_addr()
        .map_err(|e| format!("ephemeral local_addr: {e}"))?
        .port();
    Ok((listener, actual))
}

fn allocate_or_reuse_loopback_ports_for(
    slot: ProxySlot,
    prev_control: Option<u16>,
    prev_model: Option<u16>,
) -> Result<(u16, u16), String> {
    let parse_override = |var: &str| -> Option<u16> {
        std::env::var(var)
            .ok()
            .and_then(|s| s.trim().parse::<u16>().ok())
            .filter(|&p| p > 0)
    };
    let (control_var, model_var) = slot_port_env_vars(slot);
    let control_override = parse_override(control_var);
    let model_override = parse_override(model_var);
    if let (Some(c), Some(m)) = (control_override, model_override) {
        if c != m {
            return Ok((c, m));
        }
    }
    // Bind model listener first so upgrades preserve the model port baked into live headed agents.
    let (l_model, m_port) = if let Some(explicit) = model_override {
        let l = TcpListener::bind(("127.0.0.1", explicit))
            .map_err(|e| format!("bind loopback model port: {e}"))?;
        let p = l
            .local_addr()
            .map_err(|e| format!("model local_addr: {e}"))?
            .port();
        (l, p)
    } else {
        bind_preferred_or_ephemeral(prev_model)?
    };
    let (l_control, c_port) = if let Some(explicit) = control_override {
        let l = TcpListener::bind(("127.0.0.1", explicit))
            .map_err(|e| format!("bind loopback control port: {e}"))?;
        let p = l
            .local_addr()
            .map_err(|e| format!("control local_addr: {e}"))?
            .port();
        (l, p)
    } else {
        bind_preferred_or_ephemeral(prev_control.filter(|&p| p != m_port))?
    };
    drop(l_control);
    drop(l_model);
    if c_port == m_port {
        return Err("allocated identical loopback ports for control and model listeners".into());
    }
    Ok((c_port, m_port))
}

const FALLBACK_GOOGLE_CLOUDCODE_ORIGIN: &str = "https://daily-cloudcode-pa.googleapis.com";

fn is_valid_non_loopback_https_origin(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let rest = trimmed.strip_prefix("https://")?;
    let host_port = rest.split('/').next()?;
    let host = host_port.split(':').next()?.to_ascii_lowercase();
    if host.is_empty()
        || host == "localhost"
        || host == "127.0.0.1"
        || host == "::1"
        || host == "[::1]"
    {
        return None;
    }
    Some(format!("https://{host_port}"))
}

fn parse_antigravity_origin_from_package(package_dir: &Path) -> Option<String> {
    let candidate = package_dir.join("src").join("antigravity-executor.mjs");
    let content = std::fs::read_to_string(candidate).ok()?;
    for line in content.lines() {
        let trimmed = line.trim();
        if let Some(after) = trimmed.strip_prefix("export const DEFAULT_ANTIGRAVITY_ORIGIN") {
            let value = after.split('=').nth(1)?.trim().trim_end_matches(';').trim();
            let unquoted = value
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .or_else(|| value.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')))?;
            if let Some(origin) = is_valid_non_loopback_https_origin(unquoted) {
                return Some(origin);
            }
        }
    }
    None
}

/// Derive the upstream Google Cloud Code origin for `agy` without hardcoding the wrong
/// production endpoint (`cloudcode-pa.googleapis.com`).
///
/// Precedence:
/// 1. Explicit `NEXUS_PROXY_GOOGLE_CLOUDCODE_ORIGIN` override (HTTPS, non-loopback).
/// 2. Ambient `CLOUD_CODE_URL` if it points to a real non-loopback HTTPS endpoint.
/// 3. `DEFAULT_ANTIGRAVITY_ORIGIN` declared by the staged `@egregore/nexus-proxy` package.
/// 4. Fallback `https://daily-cloudcode-pa.googleapis.com`.
fn resolve_google_cloudcode_origin(package_dir: &Path) -> String {
    if let Ok(raw) = std::env::var("NEXUS_PROXY_GOOGLE_CLOUDCODE_ORIGIN") {
        if let Some(origin) = is_valid_non_loopback_https_origin(&raw) {
            return origin;
        }
    }
    if let Ok(raw) = std::env::var("CLOUD_CODE_URL") {
        if let Some(origin) = is_valid_non_loopback_https_origin(&raw) {
            return origin;
        }
    }
    if let Some(origin) = parse_antigravity_origin_from_package(package_dir) {
        return origin;
    }
    FALLBACK_GOOGLE_CLOUDCODE_ORIGIN.to_string()
}

fn has_legacy_flat_state_files(base_state_dir: &Path) -> bool {
    std::fs::read_dir(base_state_dir).is_ok_and(|entries| {
        entries
            .flatten()
            .any(|entry| entry.file_type().is_ok_and(|ft| ft.is_file()))
    })
}

fn resolve_grant_state_dir(base_state_dir: &Path, grant_id: &str, reuse_legacy: bool) -> PathBuf {
    let scoped = base_state_dir.join(grant_id);
    if reuse_legacy && !scoped.exists() && has_legacy_flat_state_files(base_state_dir) {
        return base_state_dir.to_path_buf();
    }
    scoped
}

fn default_upstreams_json(package_dir: &Path) -> serde_json::Value {
    let google_origin = resolve_google_cloudcode_origin(package_dir);
    json!({
        "anthropic.messages": {
            "origin": "https://api.anthropic.com",
            "basePath": ""
        },
        "openai.responses": {
            "origin": "https://api.openai.com",
            "basePath": "/v1"
        },
        "google.cloudcode": {
            "origin": google_origin,
            "basePath": ""
        },
        "openai.chat": {
            "origin": "https://api.openai.com",
            "basePath": "/v1"
        }
    })
}

fn all_supported_protocols() -> Vec<ProxyProtocol> {
    vec![
        ProxyProtocol::AnthropicMessages,
        ProxyProtocol::OpenaiResponses,
        ProxyProtocol::GoogleCloudcode,
        ProxyProtocol::OpenaiChat,
    ]
}

const MAX_PROXY_CONCURRENCY_CAP: u64 = 256;
const PROXY_RATE_LIMIT_OVERRIDE_FILENAME: &str = "proxy-rate-limit.json";
const MAX_PROXY_RATE_LIMIT_FILE_BYTES: u64 = 16 * 1024;
const MAX_EXISTING_PROXY_CONFIG_BYTES: u64 = 64 * 1024;

fn sanitize_positive_concurrency(value: &serde_json::Value) -> Option<u64> {
    let n = value.as_u64()?;
    if (1..=MAX_PROXY_CONCURRENCY_CAP).contains(&n) {
        Some(n)
    } else {
        None
    }
}

fn sanitize_proxy_rate_limit_value(raw: &serde_json::Value) -> Option<serde_json::Value> {
    let obj = raw.as_object()?;
    let source = if !obj.contains_key("maxConcurrencyPerAccount")
        && !obj.contains_key("maxConcurrencyByProvider")
    {
        obj.get("rateLimit")?.as_object()?
    } else {
        obj
    };
    let mut out = serde_json::Map::new();
    if let Some(global_cap) = source
        .get("maxConcurrencyPerAccount")
        .and_then(sanitize_positive_concurrency)
    {
        out.insert("maxConcurrencyPerAccount".to_string(), json!(global_cap));
    }
    if let Some(by_provider_raw) = source
        .get("maxConcurrencyByProvider")
        .and_then(|v| v.as_object())
    {
        let mut by_provider = serde_json::Map::new();
        for (k, v) in by_provider_raw {
            let trimmed = k.trim();
            if trimmed.is_empty() || trimmed.len() > 64 {
                continue;
            }
            if let Some(cap) = sanitize_positive_concurrency(v) {
                by_provider.insert(trimmed.to_ascii_lowercase(), json!(cap));
            }
        }
        if !by_provider.is_empty() {
            out.insert(
                "maxConcurrencyByProvider".to_string(),
                serde_json::Value::Object(by_provider),
            );
        }
    }
    if out.is_empty() {
        None
    } else {
        Some(serde_json::Value::Object(out))
    }
}

fn read_bounded_regular_json(path: &Path, max_bytes: u64) -> Option<serde_json::Value> {
    let meta = std::fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > max_bytes {
        return None;
    }
    let bytes = std::fs::read(path).ok()?;
    if bytes.len() as u64 > max_bytes {
        return None;
    }
    serde_json::from_slice(&bytes).ok()
}

/// Load optional operator-configured proxy `rateLimit` concurrency settings without requiring a
/// rebuild. Prefers `$NEXUS_HOME/proxy-rate-limit.json`, falling back to any valid `rateLimit`
/// section already present in the existing `supervisor-config.json` so daemon restarts and
/// in-place upgrades preserve operator settings. Invalid or zero values are discarded so the
/// proxy falls back to built-in per-provider defaults and never becomes unlimited.
fn load_configured_proxy_rate_limit(
    nexus_home: &Path,
    existing_proxy_config_path: &Path,
) -> Option<serde_json::Value> {
    let override_path = nexus_home.join(PROXY_RATE_LIMIT_OVERRIDE_FILENAME);
    if override_path.symlink_metadata().is_ok() {
        if let Some(parsed) = read_bounded_regular_json(&override_path, MAX_PROXY_RATE_LIMIT_FILE_BYTES) {
            if let Some(sanitized) = sanitize_proxy_rate_limit_value(&parsed) {
                return Some(sanitized);
            }
        }
        tracing::warn!(
            target: "nexus::proxy",
            event = "proxy.supervisor.rate_limit_override_ignored",
            path = %override_path.display(),
            "ignoring invalid or symlinked proxy-rate-limit.json; falling back to existing config or proxy defaults"
        );
    }

    let existing = read_bounded_regular_json(existing_proxy_config_path, MAX_EXISTING_PROXY_CONFIG_BYTES)?;
    let existing_rate_limit = existing.get("rateLimit")?;
    sanitize_proxy_rate_limit_value(existing_rate_limit)
}

fn provision_generic_recorder_feed(
    nexus_home: &Path,
    runtime_dir: &Path,
    sup_dir: &Path,
) -> Result<serde_json::Value, String> {
    use super::recorder_feed::{RecorderFeedEndpoint, RECORDER_FEED_ENDPOINT_FILENAME};

    ensure_dir_mode(runtime_dir, 0o700)?;
    ensure_dir_mode(sup_dir, 0o700)?;
    let token_path = sup_dir.join("recorder-feed.token");
    let reuse_existing_token = std::fs::symlink_metadata(&token_path)
        .ok()
        .is_some_and(|m| !m.file_type().is_symlink() && m.is_file() && m.len() >= 32 && m.len() <= 256);
    if !reuse_existing_token {
        let mut raw = [0u8; 32];
        crate::daemon::daemon_ipc::fill_csprng_bytes(&mut raw);
        let token_hex = hex::encode(raw);
        raw.fill(0);
        write_file_atomic_mode(&token_path, token_hex.as_bytes(), 0o600)?;
    }

    #[cfg(unix)]
    let (transport, address) = (
        "unix".to_string(),
        runtime_dir
            .join("proxy-recorder-feed.sock")
            .to_string_lossy()
            .into_owned(),
    );
    #[cfg(windows)]
    let (transport, address) = {
        let home_hash = sha256_hex(nexus_home.to_string_lossy().as_bytes());
        (
            "pipe".to_string(),
            format!(r"\\.\pipe\nexus-proxy-recorder-feed-{}", &home_hash[..16]),
        )
    };
    #[cfg(not(windows))]
    let _ = nexus_home;

    let endpoint = RecorderFeedEndpoint {
        version: 1,
        transport: transport.clone(),
        address: address.clone(),
        token_path: token_path.to_string_lossy().into_owned(),
    };
    let ep_bytes = serde_json::to_vec_pretty(&endpoint)
        .map_err(|e| format!("serialize recorder feed endpoint: {e}"))?;
    write_file_atomic_mode(
        &runtime_dir.join(RECORDER_FEED_ENDPOINT_FILENAME),
        &ep_bytes,
        0o600,
    )?;

    let mut cfg = json!({
        "transport": transport,
        "address": address,
        "tokenPath": token_path.to_string_lossy(),
    });
    if let Some(max_spool) = std::env::var("NEXUS_PROXY_RECORDER_SPOOL_MAX_BYTES")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
    {
        if let Some(obj) = cfg.as_object_mut() {
            obj.insert("maxSpoolBytes".to_string(), json!(max_spool));
        }
    }
    Ok(cfg)
}

#[allow(clippy::too_many_arguments)]
fn write_proxy_config_json(
    proxy_config_path: &Path,
    grant_id: &str,
    manifest_digest: &str,
    manifest_path: &Path,
    control_key_path: &Path,
    state_dir: &Path,
    daemon_endpoint_path: &Path,
    package_dir: &Path,
    rate_limit: Option<&serde_json::Value>,
    recorder_feed: Option<&serde_json::Value>,
) -> Result<(), String> {
    let mut payload = json!({
        "pluginInterface": 1,
        "grantId": grant_id,
        "manifestDigest": manifest_digest,
        "manifestPath": manifest_path.to_string_lossy(),
        "controlKeyPath": control_key_path.to_string_lossy(),
        "stateDirectory": state_dir.to_string_lossy(),
        "daemonEndpointPath": daemon_endpoint_path.to_string_lossy(),
        "upstreams": default_upstreams_json(package_dir),
    });
    if let Some(rl) = rate_limit {
        if let Some(obj) = payload.as_object_mut() {
            obj.insert("rateLimit".to_string(), rl.clone());
        }
    }
    if let Some(feed) = recorder_feed {
        if let Some(obj) = payload.as_object_mut() {
            obj.insert("recorderFeed".to_string(), feed.clone());
        }
    }
    let bytes = serde_json::to_vec_pretty(&payload)
        .map_err(|e| format!("serialize proxy supervisor config: {e}"))?;
    write_file_atomic_mode(proxy_config_path, &bytes, 0o600)
}

/// Idempotently provision a daemon-managed legacy `@egregore/nexus-proxy` installation.
pub async fn ensure_managed_proxy_provisioned(
    state: &AppState,
) -> Result<Option<ProvisionedProxy>, String> {
    ensure_managed_proxy_provisioned_for(state, ProxySlot::Legacy).await
}

/// Idempotently provision a daemon-managed proxy installation for `slot` (`Legacy` or `Generic`)
/// when no external operator registration owns `slot.plugin_id()`.
///
/// Returns `Ok(None)` when proxy auto-mode is disabled for `slot`, no package is discovered on
/// disk, or an external operator registration/revocation exists.
pub async fn ensure_managed_proxy_provisioned_for(
    state: &AppState,
    slot: ProxySlot,
) -> Result<Option<ProvisionedProxy>, String> {
    let plugin_id = slot.plugin_id();
    if !state.proxy_lifecycle_for(slot).is_global_enabled() {
        return Ok(None);
    }
    let nexus_home_raw = state.nexus_home_path().to_path_buf();
    let (discovered, searched) = discover_proxy_package_dir_with_report(&nexus_home_raw, slot);
    let Some(source_pkg) = discovered else {
        let searched_summary = format_searched_proxy_candidates(&searched);
        if slot == ProxySlot::Generic {
            tracing::warn!(
                target: "nexus::proxy",
                event = "proxy.supervisor.package_absent",
                proxy_slot = slot.as_str(),
                plugin_id,
                searched = %searched_summary,
                "no native proxy package discovered for slot 'generic'; never falling back silently to legacy (to use the JS proxy temporarily, restart with NEXUS_PROXY_IMPL=js or set the agent's proxy choice to legacy)"
            );
        } else {
            tracing::info!(
                target: "nexus::proxy",
                event = "proxy.supervisor.package_absent",
                proxy_slot = slot.as_str(),
                plugin_id,
                searched = %searched_summary,
                "no proxy package discovered for slot; skipping zero-config proxy startup"
            );
        }
        return Ok(None);
    };

    // Protect the raw path before any creation, canonicalization, or writes so a
    // reparse-point swap fails closed without following or modifying its target.
    ensure_home_private_dir(&nexus_home_raw)?;
    let nexus_home = strip_windows_verbatim_path(
        &std::fs::canonicalize(&nexus_home_raw)
            .map_err(|e| format!("canonicalize nexus_home: {e}"))?,
    );

    // Ensure core_epoch is initialized (>= 1) so Control v1 signing always has a valid epoch.
    let epoch = DaemonState::new(&state.store)
        .current_core_epoch()
        .await
        .map_err(|e| format!("read core_epoch: {e}"))?;
    if epoch == 0 {
        let boot = format!("boot_proxy_{}", new_proxy_opaque_id());
        DaemonState::new(&state.store)
            .set_boot_epoch(&boot, now())
            .await
            .map_err(|e| format!("initialize core_epoch: {e}"))?;
    }

    let runtime_dir = nexus_home.join("runtime");
    ensure_home_private_dir(&nexus_home)?;
    ensure_home_private_dir(&runtime_dir)?;
    let (sup_name, state_name, stage_name) = slot_dir_names(slot);
    let sup_dir = runtime_dir.join(sup_name);
    let state_dir = runtime_dir.join(state_name);
    let stage_dir = runtime_dir.join(stage_name);
    let marker_path = sup_dir.join("managed.json");
    let manifest_path = sup_dir.join("manifest.json");
    let daemon_endpoint_path = nexus_home.join("daemon-ipc-endpoint.json");

    let (pkg_name, pkg_version, bin_rel) = read_package_meta(&source_pkg, slot)?;
    let source_files = collect_source_runtime_files(&source_pkg)?;
    let source_digest = compute_files_digest(&source_files);

    let existing_marker: Option<ManagedProxyMarker> = std::fs::read(&marker_path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok());

    // Reap any orphaned managed proxy left behind by an ungraceful daemon exit BEFORE checking
    // or allocating loopback ports, so the new proxy keeps the exact same ports for live agents.
    reap_stale_managed_proxy_for(&nexus_home, slot).await;

    let proxy_config_path = existing_marker
        .as_ref()
        .map(|m| PathBuf::from(&m.proxy_config_path))
        .filter(|p| p.parent() == Some(sup_dir.as_path()) && p.is_file())
        .unwrap_or_else(|| sup_dir.join("supervisor-config.json"));
    let configured_rate_limit = load_configured_proxy_rate_limit(&nexus_home, &proxy_config_path);

    let grants = ProxyState::new(&state.store)
        .list_grants()
        .await
        .map_err(|e| format!("list proxy grants: {e}"))?;
    let proxy_grants: Vec<_> = grants
        .into_iter()
        .filter(|g| g.plugin_id == plugin_id)
        .collect();
    let active_grant = proxy_grants
        .iter()
        .find(|g| matches!(g.status, ProxyGrantStatus::Active {}))
        .cloned();

    // Respect external operator grants or explicit non-managed revocations.
    if let Some(ref active) = active_grant {
        if !crate::daemon::home_isolation::grant_belongs_to_nexus_home(active, &nexus_home) {
            tracing::error!(
                target: "nexus::proxy",
                event = "proxy.supervisor.foreign_grant_refused",
                grant_id = %active.grant_id,
                plugin_id,
                nexus_home = %nexus_home.display(),
                "refusing to adopt or contact proxy grant pointing outside this NEXUS_HOME"
            );
            return Err(format!(
                "active proxy grant '{}' points outside NEXUS_HOME '{}'",
                active.grant_id,
                nexus_home.display()
            ));
        }
        let is_ours = existing_marker
            .as_ref()
            .is_some_and(|m| m.grant_id == active.grant_id);
        if !is_ours {
            tracing::info!(
                target: "nexus::proxy",
                grant_id = %active.grant_id,
                plugin_id,
                "existing operator-registered proxy grant detected; supervisor will not overwrite it"
            );
            return Ok(None);
        }
        let marker = existing_marker.as_ref().unwrap();
        if marker.source_digest == source_digest
            && discovery::verify_installation(active).is_ok()
            && proxy_config_path.is_file()
        {
            let grant_state_dir = resolve_grant_state_dir(&state_dir, &active.grant_id, true);
            ensure_dir_mode(&grant_state_dir, 0o700)?;
            let recorder_feed_cfg = if slot == ProxySlot::Generic {
                Some(provision_generic_recorder_feed(
                    &nexus_home,
                    &runtime_dir,
                    &sup_dir,
                )?)
            } else {
                None
            };
            // Refresh daemonEndpointPath and recorderFeed inside proxy.json in case layout changed.
            write_proxy_config_json(
                &proxy_config_path,
                &active.grant_id,
                &active.manifest_digest,
                Path::new(&marker.manifest_path),
                Path::new(&active.control_secret_path),
                &grant_state_dir,
                &daemon_endpoint_path,
                Path::new(&marker.staged_package_root),
                configured_rate_limit.as_ref(),
                recorder_feed_cfg.as_ref(),
            )?;
            let bin_entry =
                join_proxy_package_rel_path(Path::new(&marker.staged_package_root), &bin_rel)
                    .map_err(|e| format!("invalid bin.nexus-proxy: {e}"))?;
            ensure_staged_bin_executable(&bin_entry)?;
            return Ok(Some(ProvisionedProxy {
                slot,
                grant_id: active.grant_id.clone(),
                package_root: PathBuf::from(&marker.staged_package_root),
                bin_entry,
                proxy_config_path,
                control_port: marker.control_port,
                model_port: marker.model_port,
            }));
        }
    } else if !proxy_grants.is_empty() {
        let operator_revoked = proxy_grants.iter().any(|g| {
            matches!(
                &g.status,
                ProxyGrantStatus::Revoked { reason, .. }
                    if reason != "managed_proxy_refresh"
            )
        });
        if existing_marker.is_none() || operator_revoked {
            tracing::info!(
                target: "nexus::proxy",
                plugin_id,
                "proxy registration was revoked by operator; skipping auto-provisioning"
            );
            return Ok(None);
        }
    }

    ensure_dir_mode(&runtime_dir, 0o700)?;
    ensure_dir_mode(&sup_dir, 0o700)?;
    ensure_dir_mode(&state_dir, 0o700)?;
    ensure_dir_mode(&nexus_home.join("plugins"), 0o700)?;
    let plugin_grants_parent = nexus_home.join("plugins").join(plugin_id);
    ensure_dir_mode(&plugin_grants_parent, 0o700)?;
    ensure_dir_mode(&plugin_grants_parent.join("grants"), 0o700)?;

    stage_runtime_package(&stage_dir, &source_files, &bin_rel)?;
    let prev_ports = existing_marker
        .as_ref()
        .map(|m| (Some(m.control_port), Some(m.model_port)))
        .unwrap_or((None, None));
    let (control_port, model_port) =
        allocate_or_reuse_loopback_ports_for(slot, prev_ports.0, prev_ports.1)?;

    let protocols = all_supported_protocols();
    let manifest = ControlManifest {
        plugin_interface: 1,
        id: plugin_id.to_string(),
        package: pkg_name,
        version: pkg_version.clone(),
        control_endpoint: ControlEndpoint::Http {
            host: "127.0.0.1".to_string(),
            port: control_port,
        },
        model_listener: ModelListenerEndpoint {
            scheme: "http".to_string(),
            host: "127.0.0.1".to_string(),
            port: model_port,
        },
        capabilities: vec!["health".to_string(), "model.proxy".to_string()],
        protocols,
    };
    let manifest_bytes =
        serde_json::to_vec_pretty(&manifest).map_err(|e| format!("serialize manifest: {e}"))?;
    let manifest_digest = sha256_hex(&manifest_bytes);

    // T-1751: In-place managed proxy upgrade preserves grant_id, control_secret_path,
    // model_port, control_port, and control.sqlite3 routes whenever the manifest digest and ports
    // are unchanged, so live headed agents adopted across a Nexus upgrade keep working on their
    // existing loopback URL without hitting a dead port or 409 proxy_route_unknown.
    if let (Some(active), Some(prev_marker)) = (active_grant.as_ref(), existing_marker.as_ref()) {
        if prev_marker.grant_id == active.grant_id
            && active.manifest_digest == manifest_digest
            && prev_marker.control_port == control_port
            && prev_marker.model_port == model_port
            && Path::new(&active.control_secret_path).is_file()
        {
            write_file_atomic_mode(&manifest_path, &manifest_bytes, 0o600)?;
            let refresh_req = RegisterPlugin {
                schema_version: 1,
                kind: "plugin.register".to_string(),
                package_root: stage_dir.to_string_lossy().into_owned(),
                manifest_path: manifest_path.to_string_lossy().into_owned(),
                manifest_sha256: manifest_digest.clone(),
                expected_registry_revision: 0,
                grant: vec![ProxyCapability::Health, ProxyCapability::ModelProxy],
            };
            if let Ok(mut refreshed) = discovery::prepare_registration(&refresh_req) {
                refreshed.grant_id = active.grant_id.clone();
                refreshed.control_secret_path = active.control_secret_path.clone();
                refreshed.created_at_ms = active.created_at_ms;
                refreshed.updated_at_ms = now();
                if discovery::verify_installation(&refreshed).is_ok() {
                    if let Some(installation) = refreshed.installation.clone() {
                        let tx = state
                            .store
                            .begin_identity_write_txn("managed_proxy_refresh")
                            .await
                            .map_err(|e| format!("begin managed proxy refresh txn: {e}"))?;
                        if let Err(err) = ProxyState::new(&state.store)
                            .refresh_managed_grant_installation_in_txn(
                                &tx,
                                &active.grant_id,
                                installation,
                            )
                            .await
                        {
                            if let Err(rb_err) = tx.rollback(&err).await {
                                tracing::warn!(
                                    target: "nexus::proxy",
                                    event = "proxy.supervisor.rollback_failed",
                                    error = %rb_err,
                                    "failed to roll back managed proxy refresh transaction"
                                );
                            }
                            return Err(format!("refresh managed proxy installation: {err}"));
                        }
                        tx.commit()
                            .await
                            .map_err(|e| format!("commit managed proxy refresh txn: {e}"))?;
                        let grant_state_dir =
                            resolve_grant_state_dir(&state_dir, &active.grant_id, true);
                        ensure_dir_mode(&grant_state_dir, 0o700)?;
                        let recorder_feed_cfg = if slot == ProxySlot::Generic {
                            Some(provision_generic_recorder_feed(
                                &nexus_home,
                                &runtime_dir,
                                &sup_dir,
                            )?)
                        } else {
                            None
                        };
                        write_proxy_config_json(
                            &proxy_config_path,
                            &active.grant_id,
                            &active.manifest_digest,
                            &manifest_path,
                            Path::new(&active.control_secret_path),
                            &grant_state_dir,
                            &daemon_endpoint_path,
                            &stage_dir,
                            configured_rate_limit.as_ref(),
                            recorder_feed_cfg.as_ref(),
                        )?;
                        let updated_marker = ManagedProxyMarker {
                            schema_version: 1,
                            grant_id: active.grant_id.clone(),
                            source_digest,
                            staged_package_root: stage_dir.to_string_lossy().into_owned(),
                            manifest_path: manifest_path.to_string_lossy().into_owned(),
                            proxy_config_path: proxy_config_path.to_string_lossy().into_owned(),
                            control_port,
                            model_port,
                        };
                        let marker_bytes = serde_json::to_vec_pretty(&updated_marker)
                            .map_err(|e| format!("serialize marker: {e}"))?;
                        write_file_atomic_mode(&marker_path, &marker_bytes, 0o600)?;
                        let bin_entry = join_proxy_package_rel_path(&stage_dir, &bin_rel)
                            .map_err(|e| format!("invalid bin.nexus-proxy: {e}"))?;
                        tracing::info!(
                            target: "nexus::proxy",
                            event = "proxy.supervisor.upgraded_in_place",
                            grant_id = %active.grant_id,
                            control_port,
                            model_port,
                            "upgraded managed @egregore/nexus-proxy in place preserving grant, model port, and route state"
                        );
                        return Ok(Some(ProvisionedProxy {
                            slot,
                            grant_id: active.grant_id.clone(),
                            package_root: stage_dir,
                            bin_entry,
                            proxy_config_path,
                            control_port,
                            model_port,
                        }));
                    }
                }
            }
        }
    }

    let grant_id = new_proxy_opaque_id();
    let grant_dir = plugin_grants_parent.join("grants").join(&grant_id);
    ensure_dir_mode(&grant_dir, 0o700)?;
    let control_key_path = grant_dir.join("control.key");
    let mut key_bytes = [0u8; 32];
    crate::daemon::daemon_ipc::fill_csprng_bytes(&mut key_bytes);
    let key_write = write_file_atomic_mode(&control_key_path, &key_bytes, 0o600);
    key_bytes.fill(0);
    key_write?;

    write_file_atomic_mode(&manifest_path, &manifest_bytes, 0o600)?;

    let reg_req = RegisterPlugin {
        schema_version: 1,
        kind: "plugin.register".to_string(),
        package_root: stage_dir.to_string_lossy().into_owned(),
        manifest_path: manifest_path.to_string_lossy().into_owned(),
        manifest_sha256: manifest_digest.clone(),
        expected_registry_revision: 0,
        grant: vec![ProxyCapability::Health, ProxyCapability::ModelProxy],
    };
    let mut grant = discovery::prepare_registration(&reg_req)
        .map_err(|_| "staged proxy package failed discovery verification".to_string())?;
    grant.grant_id = grant_id.clone();
    grant.control_secret_path = control_key_path.to_string_lossy().into_owned();
    let ts = now();
    grant.created_at_ms = ts;
    grant.updated_at_ms = ts;
    discovery::verify_installation(&grant)
        .map_err(|_| "provisioned proxy installation failed verification".to_string())?;

    let grant_state_dir = resolve_grant_state_dir(&state_dir, &grant_id, false);
    ensure_dir_mode(&grant_state_dir, 0o700)?;
    let recorder_feed_cfg = if slot == ProxySlot::Generic {
        Some(provision_generic_recorder_feed(
            &nexus_home,
            &runtime_dir,
            &sup_dir,
        )?)
    } else {
        None
    };
    write_proxy_config_json(
        &proxy_config_path,
        &grant_id,
        &manifest_digest,
        &manifest_path,
        &control_key_path,
        &grant_state_dir,
        &daemon_endpoint_path,
        &stage_dir,
        configured_rate_limit.as_ref(),
        recorder_feed_cfg.as_ref(),
    )?;

    let replace_id = active_grant.as_ref().map(|g| g.grant_id.as_str());
    let tx = state
        .store
        .begin_identity_write_txn("proxy_supervisor_provision")
        .await
        .map_err(|e| format!("begin proxy provision txn: {e}"))?;
    let res = ProxyState::new(&state.store)
        .upsert_managed_grant_in_txn(&tx, replace_id, grant)
        .await;
    match res {
        Ok(_) => {
            tx.commit()
                .await
                .map_err(|e| format!("commit proxy provision txn: {e}"))?;
        }
        Err(err) => {
            if let Err(rb_err) = tx.rollback(&err).await {
                tracing::warn!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.rollback_failed",
                    error = %rb_err,
                    "failed to roll back managed proxy provision transaction"
                );
            }
            return Err(format!("persist managed proxy grant: {err}"));
        }
    }

    let marker = ManagedProxyMarker {
        schema_version: 1,
        grant_id: grant_id.clone(),
        source_digest,
        staged_package_root: stage_dir.to_string_lossy().into_owned(),
        manifest_path: manifest_path.to_string_lossy().into_owned(),
        proxy_config_path: proxy_config_path.to_string_lossy().into_owned(),
        control_port,
        model_port,
    };
    let marker_bytes =
        serde_json::to_vec_pretty(&marker).map_err(|e| format!("serialize marker: {e}"))?;
    write_file_atomic_mode(&marker_path, &marker_bytes, 0o600)?;

    let bin_entry = join_proxy_package_rel_path(&stage_dir, &bin_rel)
        .map_err(|e| format!("invalid bin.nexus-proxy: {e}"))?;
    tracing::info!(
        target: "nexus::proxy",
        event = "proxy.supervisor.provisioned",
        grant_id = %grant_id,
        control_port,
        model_port,
        package_root = %stage_dir.display(),
        "auto-provisioned zero-config @egregore/nexus-proxy"
    );

    Ok(Some(ProvisionedProxy {
        slot,
        grant_id,
        package_root: stage_dir,
        bin_entry,
        proxy_config_path,
        control_port,
        model_port,
    }))
}

fn resolve_node_binary() -> String {
    for env_key in ["NEXUS_PROXY_NODE_BIN", "NEXUS_GATEWAY_NODE"] {
        if let Ok(val) = std::env::var(env_key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            let bundled = if cfg!(windows) {
                [
                    dir.join("node.exe"),
                    dir.join("..").join("node").join("node.exe"),
                ]
            } else {
                [
                    dir.join("node"),
                    dir.join("..").join("node").join("bin").join("node"),
                ]
            };
            if let Some(found) = bundled.into_iter().find(|p| p.is_file()) {
                return found.to_string_lossy().into_owned();
            }
        }
    }
    "node".to_string()
}

/// Command that starts the proxy package's `bin` entry: a native program directly, a JavaScript
/// file through Node.js.
fn proxy_child_command(bin_entry: &Path) -> Command {
    if crate::gateway_lifecycle::is_js_script_path(bin_entry) {
        let mut cmd = Command::new(resolve_node_binary());
        cmd.arg(bin_entry);
        cmd
    } else {
        Command::new(bin_entry)
    }
}

// After managed provisioning returns no child, a separately registered operator
// grant can still own this slot. Publish it on deferred activation just as at boot.
async fn restore_external_listener(state: &AppState, slot: ProxySlot) -> bool {
    let Ok(grants) = ProxyState::new(&state.store).list_grants().await else {
        return false;
    };
    let Some(grant) = grants.into_iter().find(|g| {
        g.plugin_id == slot.plugin_id()
            && matches!(g.status, ProxyGrantStatus::Active { .. })
            && crate::daemon::home_isolation::grant_belongs_to_nexus_home(g, state.nexus_home_path())
    }) else {
        return false;
    };
    let lifecycle = state.proxy_lifecycle_for(slot);
    if !lifecycle.is_global_enabled() {
        return false;
    }
    state.plugin_runtime.set_proxy_routing_endpoint_for(slot, Some(grant.model_listener));
    lifecycle.mark_healthy();
    true
}

// An external proxy has no child loop to observe later toggles. Keep its
// subscription alive and re-read the grant instead of caching an old endpoint.
async fn watch_external_listener(
    state: AppState,
    slot: ProxySlot,
    mut enabled: watch::Receiver<bool>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = shutdown.changed() => return,
            changed = enabled.changed() => if changed.is_err() { return; },
        }
        let on = *enabled.borrow_and_update();
        if on && restore_external_listener(&state, slot).await {
            continue;
        }
        state.plugin_runtime.set_proxy_routing_endpoint_for(slot, None);
        let lifecycle = state.proxy_lifecycle_for(slot);
        if on && lifecycle.is_global_enabled() {
            lifecycle.set_global_enabled(false, Some("managed_proxy_unavailable".into()));
        } else if !on {
            super::lifecycle::stop_active_proxy_routed_turns_for_reason(
                &state, slot, super::lifecycle::ProxyTurnStopReason::SwitchedOff,
            ).await;
        }
    }
}

/// Spawn the daemon-owned side-by-side `ProxySupervisor` (`Legacy` and `Generic` slots).
///
/// When booted with the proxy turned off (`NEXUS_PROXY_ENABLED=0`), spawns parked slot loops
/// that resolve initial readiness immediately with `"proxy is off"` and provision/start each
/// available managed proxy on demand if `proxy.mode.set { enabled: true }` is called later.
///
/// Native is the default for an empty store. An unused Legacy package stays parked until
/// an agent explicitly selects it. A mixed installation waits for both selected slots.
pub async fn spawn_proxy_supervisor(
    state: AppState,
) -> Result<Option<ProxySupervisorHandle>, String> {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let legacy_provisioned_slot = std::sync::Arc::new(std::sync::Mutex::new(None));
    let generic_provisioned_slot = std::sync::Arc::new(std::sync::Mutex::new(None));
    let mut tasks: Vec<JoinHandle<()>> = Vec::new();
    let mut legacy_ready_rx: Option<oneshot::Receiver<Result<(), String>>> = None;
    let mut generic_ready_rx: Option<oneshot::Receiver<Result<(), String>>> = None;

    let agents = nexus_store::repos::Agents::new(&state.store)
        .list(None, false)
        .await
        .map_err(|err| format!("cannot determine startup proxy choices: {err}"))?;
    let mut boot_slots = Vec::new();
    for agent in agents {
        let choice = nexus_store::repos::resolve_agent_proxy_choice(agent.metadata_json.as_deref());
        let slot = ProxySlot::parse(choice).unwrap_or(ProxySlot::Generic);
        if !boot_slots.contains(&slot) {
            boot_slots.push(slot);
        }
    }
    // An active route keeps its original slot even if the stored preference has changed.
    for &slot in state.session_proxy_slots_handle()
        .lock().unwrap_or_else(|e| e.into_inner()).values()
    {
        if !boot_slots.contains(&slot) {
            boot_slots.push(slot);
        }
    }
    if boot_slots.is_empty() {
        boot_slots.push(ProxySlot::Generic);
    }
    boot_slots.sort_by_key(|slot| *slot == ProxySlot::Legacy);

    for slot in ProxySlot::ALL {
        let lifecycle = state.proxy_lifecycle_for(slot);
        lifecycle.mark_supervised();
        let slot_box = match slot {
            ProxySlot::Legacy => std::sync::Arc::clone(&legacy_provisioned_slot),
            ProxySlot::Generic => std::sync::Arc::clone(&generic_provisioned_slot),
        };
        let enabled = lifecycle.subscribe_global_enabled();
        if slot == ProxySlot::Legacy && !boot_slots.contains(&slot) {
            if discover_proxy_package_dir(state.nexus_home_path()).is_none()
                && restore_external_listener(&state, slot).await
            {
                tasks.push(tokio::spawn(watch_external_listener(
                    state.clone(), slot, enabled, shutdown_rx.clone(),
                )));
                continue;
            }
            let mut demand = lifecycle.park_until_requested();
            let st = state.clone();
            let mut rx = shutdown_rx.clone();
            tasks.push(tokio::spawn(async move {
                tokio::select! {
                    _ = rx.changed() => return,
                    result = demand.wait_for(|v| *v == super::lifecycle::SlotDemand::Requested) => {
                        if result.is_err() { return; }
                    }
                }
                run_deferred_supervisor_loop(st, slot, slot_box, rx).await;
            }));
            continue;
        }
        lifecycle.request_start();
        let (ready_tx, ready_rx) = oneshot::channel();
        if !lifecycle.is_global_enabled() {
            // SAFE-IGNORE: receiver is held inside the returned handle right below.
            let _ = ready_tx.send(Err("proxy is off".into()));
            let st = state.clone();
            let rx = shutdown_rx.clone();
            tasks.push(tokio::spawn(async move {
                run_deferred_supervisor_loop(st, slot, slot_box, rx).await;
            }));
            match slot {
                ProxySlot::Legacy => legacy_ready_rx = Some(ready_rx),
                ProxySlot::Generic => generic_ready_rx = Some(ready_rx),
            }
            continue;
        }
        match ensure_managed_proxy_provisioned_for(&state, slot).await {
            Ok(Some(provisioned)) => {
                *slot_box.lock().unwrap_or_else(|e| e.into_inner()) = Some(provisioned.clone());
                let st = state.clone();
                let rx = shutdown_rx.clone();
                tasks.push(tokio::spawn(async move {
                    run_supervisor_loop(st, slot, provisioned, rx, Some(ready_tx)).await;
                }));
                match slot {
                    ProxySlot::Legacy => legacy_ready_rx = Some(ready_rx),
                    ProxySlot::Generic => generic_ready_rx = Some(ready_rx),
                }
            }
            Ok(None) => {
                let lifecycle = state.proxy_lifecycle_for(slot);
                if restore_external_listener(&state, slot).await {
                    tasks.push(tokio::spawn(watch_external_listener(
                        state.clone(), slot, enabled, shutdown_rx.clone(),
                    )));
                } else if lifecycle.is_global_enabled() {
                    let reason = if slot == ProxySlot::Generic {
                        let (_, searched) =
                            discover_proxy_package_dir_with_report(state.nexus_home_path(), slot);
                        let searched_summary = format_searched_proxy_candidates(&searched);
                        format!(
                            "managed_proxy_unavailable: no native proxy package found for slot 'generic' (searched: {searched_summary}); never falling back silently to legacy — restart with NEXUS_PROXY_IMPL=js or set proxyChoice to legacy to proceed"
                        )
                    } else {
                        "managed_proxy_unavailable".into()
                    };
                    if boot_slots.contains(&slot) {
                        let _ = ready_tx.send(Err(reason.clone()));
                        match slot {
                            ProxySlot::Legacy => legacy_ready_rx = Some(ready_rx),
                            ProxySlot::Generic => generic_ready_rx = Some(ready_rx),
                        }
                    }
                    lifecycle.set_global_enabled(false, Some(reason));
                }
            }
            Err(error) => {
                // Signal and join every slot task already spawned (e.g. Legacy) before
                // returning so no task detaches or spins on a closed watch channel.
                let _ = shutdown_tx.send(true);
                for task in tasks {
                    let _ = task.await;
                }
                if slot == ProxySlot::Legacy {
                    return Err(error);
                }
                tracing::error!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.generic_provision_failed",
                    proxy_slot = slot.as_str(),
                    %error,
                    "failed to provision generic proxy slot; refusing silent fallback to legacy proxy slot (agents pinned to generic will fail closed or report unavailable until restarted)"
                );
                let lifecycle = state.proxy_lifecycle_for(slot);
                if lifecycle.is_global_enabled() {
                    lifecycle.set_global_enabled(
                        false,
                        Some(format!("proxy_provision_failed: {error}")),
                    );
                }
                return Err(format!(
                    "generic proxy slot unavailable (no silent fallback to legacy proxy slot): {error}"
                ));
            }
        }
    }

    if tasks.is_empty() {
        return Ok(None);
    }

    // Spawn the shared local raw-stream endpoint once for any stream-capable proxy slot.
    let runtime_dir = state.nexus_home_path().join("runtime");
    match super::raw_stream::spawn_raw_stream_socket(
        state.clone(),
        runtime_dir,
        shutdown_rx.clone(),
    ) {
        Ok(handle) => tasks.push(handle),
        Err(err) => {
            tracing::warn!(
                target: "nexus::proxy",
                event = "proxy.raw_stream.socket_failed",
                error = %err,
                "could not bind local proxy raw-stream endpoint"
            );
        }
    }

    if legacy_provisioned_slot
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .is_some()
        || generic_provisioned_slot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    {
        state.mark_proxy_boot_spawned();
    }

    Ok(Some(ProxySupervisorHandle {
        boot_slots,
        shutdown_tx,
        tasks,
        ready_rx: legacy_ready_rx,
        generic_ready_rx,
        provisioned: legacy_provisioned_slot,
        generic_provisioned: generic_provisioned_slot,
    }))
}

async fn run_deferred_supervisor_loop(
    state: AppState,
    slot: ProxySlot,
    provisioned_slot: std::sync::Arc<std::sync::Mutex<Option<ProvisionedProxy>>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut global_enabled_rx = state.proxy_lifecycle_for(slot).subscribe_global_enabled();
    loop {
        if *shutdown_rx.borrow() {
            return;
        }
        if !*global_enabled_rx.borrow_and_update() {
            tokio::select! {
                changed = global_enabled_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    continue;
                }
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        return;
                    }
                    continue;
                }
            }
        }
        match ensure_managed_proxy_provisioned_for(&state, slot).await {
            Ok(Some(provisioned)) => {
                *provisioned_slot.lock().unwrap_or_else(|e| e.into_inner()) =
                    Some(provisioned.clone());
                state.mark_proxy_boot_spawned();
                run_supervisor_loop(state, slot, provisioned, shutdown_rx, None).await;
                return;
            }
            Ok(None) => {
                if restore_external_listener(&state, slot).await {
                    watch_external_listener(state, slot, global_enabled_rx, shutdown_rx).await;
                    return;
                }
                tracing::warn!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.deferred_unavailable",
                    proxy_slot = slot.as_str(),
                    "proxy enabled after booting off, but no managed proxy package is available"
                );
                let lifecycle = state.proxy_lifecycle_for(slot);
                if lifecycle.is_global_enabled() {
                    lifecycle.set_global_enabled(false, Some("managed_proxy_unavailable".into()));
                }
            }
            Err(error) => {
                tracing::warn!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.deferred_provision_failed",
                    proxy_slot = slot.as_str(),
                    %error,
                    "failed to provision managed proxy after enabling"
                );
                let lifecycle = state.proxy_lifecycle_for(slot);
                if lifecycle.is_global_enabled() {
                    lifecycle.set_global_enabled(
                        false,
                        Some(format!("proxy_provision_failed: {error}")),
                    );
                }
            }
        }
    }
}

/// Configure the managed proxy child process environment with `NEXUS_HOME` and
/// the live boot-scoped `NEXUS_PLUGIN_DB_TOKEN` for the active `proxy.routing` plugin (or remove
/// any inherited `NEXUS_PLUGIN_DB_TOKEN` when absent so a stale token is never handed down).
fn configure_proxy_child_env(
    cmd: &mut Command,
    nexus_home: &Path,
    plugin_token: Option<&str>,
) {
    cmd.env("NEXUS_HOME", nexus_home);
    match plugin_token.filter(|t| !t.is_empty()) {
        Some(tok) => {
            cmd.env("NEXUS_PLUGIN_DB_TOKEN", tok);
        }
        None => {
            cmd.env_remove("NEXUS_PLUGIN_DB_TOKEN");
        }
    }
}

async fn run_supervisor_loop(
    state: AppState,
    slot: ProxySlot,
    provisioned: ProvisionedProxy,
    mut shutdown_rx: watch::Receiver<bool>,
    mut initial_ready_tx: Option<oneshot::Sender<Result<(), String>>>,
) {
    struct ProxyReadyClearGuard<'a>(&'a AppState, ProxySlot);
    impl Drop for ProxyReadyClearGuard<'_> {
        fn drop(&mut self) {
            self.0
                .plugin_runtime
                .set_proxy_routing_endpoint_for(self.1, None);
        }
    }
    let _clear_proxy_ready_on_exit = ProxyReadyClearGuard(&state, slot);
    state
        .plugin_runtime
        .set_proxy_routing_endpoint_for(slot, None);

    // Only connect the raw-stream consumer to a proxy that offers `/nexus/v1/stream`
    // (the generic native proxy, never today's JS proxy), start it only once healthy, and
    // always stop/abort it on toggle-off, restart, or supervisor exit.
    let offers_raw_stream = slot == ProxySlot::Generic
        || !crate::gateway_lifecycle::is_js_script_path(&provisioned.bin_entry);
    struct RawStreamConsumerGuard {
        shutdown_tx: Option<watch::Sender<bool>>,
        task: Option<JoinHandle<()>>,
    }
    impl RawStreamConsumerGuard {
        fn new() -> Self {
            Self {
                shutdown_tx: None,
                task: None,
            }
        }
        fn start(&mut self, state: AppState, control_port: u16, config_path: PathBuf) {
            if self.task.is_some() {
                return;
            }
            let (tx, rx) = watch::channel(false);
            let handle = super::raw_stream::spawn_proxy_stream_consumer(
                state,
                control_port,
                config_path,
                rx,
            );
            self.shutdown_tx = Some(tx);
            self.task = Some(handle);
        }
        fn stop(&mut self) {
            if let Some(tx) = self.shutdown_tx.take() {
                let _ = tx.send(true);
            }
            if let Some(handle) = self.task.take() {
                handle.abort();
            }
        }
    }
    impl Drop for RawStreamConsumerGuard {
        fn drop(&mut self) {
            self.stop();
        }
    }
    let mut raw_stream_consumer = RawStreamConsumerGuard::new();

    let mut lifecycle_gen_rx = state.plugin_manager.subscribe_lifecycle_generation();
    let mut proxy_token_rx = state.plugin_manager.subscribe_proxy_routing_token_ready();
    let mut boot_migrations_rx = state.plugin_manager.subscribe_boot_migrations_ready();
    let mut global_enabled_rx = state.proxy_lifecycle_for(slot).subscribe_global_enabled();
    let mut is_restart = false;
    let mut has_ever_been_ready = false;
    let mut logged_waiting_for_token = false;
    let mut stopped_turns_for_off = false;
    let mut last_preflight_diag: Option<String> = None;
    let mut last_port_conflict: Option<String> = None;

    loop {
        if *shutdown_rx.borrow() {
            state
                .plugin_runtime
                .set_proxy_routing_endpoint_for(slot, None);
            if let Some(tx) = initial_ready_tx.take() {
                // SAFE-IGNORE: caller may have dropped wait_initial_ready receiver after timeout.
                let _ = tx.send(Err("proxy supervisor shutting down".into()));
            }
            return;
        }
        // Park only when the operator explicitly toggled the proxy off.
        if !*global_enabled_rx.borrow_and_update() {
            raw_stream_consumer.stop();
            state
                .plugin_runtime
                .set_proxy_routing_endpoint_for(slot, None);
            if !stopped_turns_for_off {
                let _ = super::lifecycle::stop_active_proxy_routed_turns_for_reason(
                    &state,
                    slot,
                    super::lifecycle::ProxyTurnStopReason::SwitchedOff,
                )
                .await;
                stopped_turns_for_off = true;
            }
            if let Some(tx) = initial_ready_tx.take() {
                // SAFE-IGNORE: caller may have dropped wait_initial_ready receiver.
                let _ = tx.send(Err("proxy is off".into()));
            }
            tokio::select! {
                changed = global_enabled_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    continue;
                }
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        return;
                    }
                    continue;
                }
            }
        }
        stopped_turns_for_off = false;

        // Pre-flight check ancestor & leaf directory permissions before spawning so an unsafe
        // parent dir surfaces an exact remediation once instead of crash-looping.
        if let Some(diag) = diagnose_proxy_supervisor_paths(
            state.nexus_home_path(),
            Some(&provisioned.proxy_config_path),
        ) {
            state
                .proxy_lifecycle_for(slot)
                .mark_degraded(Some(diag.code.to_string()));
            state
                .plugin_runtime
                .set_proxy_routing_endpoint_for(slot, None);
            let summary = diag.summary();
            if last_preflight_diag.as_deref() != Some(summary.as_str()) {
                tracing::error!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.unsafe_ancestor",
                    proxy_slot = slot.as_str(),
                    code = diag.code,
                    ancestor = %diag.path.display(),
                    mode = %diag.mode_octal,
                    remediation = %diag.remediation,
                    "{summary}"
                );
                last_preflight_diag = Some(summary.clone());
            }
            if let Some(tx) = initial_ready_tx.take() {
                // SAFE-IGNORE: caller may have dropped wait_initial_ready receiver after timeout.
                let _ = tx.send(Err(summary));
            }
            if !sleep_or_shutdown_or_disabled(
                &mut shutdown_rx,
                &mut global_enabled_rx,
                preflight_recheck_duration(),
            )
            .await
            {
                return;
            }
            continue;
        }
        if last_preflight_diag.take().is_some() {
            tracing::info!(
                target: "nexus::proxy",
                event = "proxy.supervisor.ancestor_remediated",
                proxy_slot = slot.as_str(),
                "proxy ancestor directory permissions are now safe; resuming proxy startup"
            );
            state.proxy_lifecycle_for(slot).reset_backoff();
        }

        // Reap any leftover managed proxy owned by this slot, then verify that nothing foreign
        // is holding the configured loopback ports before spawning.
        reap_stale_managed_proxy_for(state.nexus_home_path(), slot).await;
        if let Err((port, listener, msg)) =
            check_proxy_ports_available(provisioned.control_port, provisioned.model_port)
        {
            state
                .plugin_runtime
                .set_proxy_routing_endpoint_for(slot, None);
            state.proxy_lifecycle_for(slot).mark_degraded(msg.clone());
            if last_port_conflict.as_deref() != Some(msg.as_str()) {
                tracing::error!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.port_in_use",
                    proxy_slot = slot.as_str(),
                    listener,
                    port,
                    "{msg}"
                );
                last_port_conflict = Some(msg.clone());
            }
            if let Some(tx) = initial_ready_tx.take() {
                // SAFE-IGNORE: caller may have dropped wait_initial_ready receiver after timeout.
                let _ = tx.send(Err(msg));
            }
            if !sleep_or_shutdown_or_disabled(
                &mut shutdown_rx,
                &mut global_enabled_rx,
                preflight_recheck_duration(),
            )
            .await
            {
                return;
            }
            continue;
        }
        if last_port_conflict.take().is_some() {
            tracing::info!(
                target: "nexus::proxy",
                event = "proxy.supervisor.port_available",
                proxy_slot = slot.as_str(),
                control_port = provisioned.control_port,
                model_port = provisioned.model_port,
                "proxy loopback ports are now available; resuming proxy startup"
            );
            state.proxy_lifecycle_for(slot).reset_backoff();
        }

        let _ = lifecycle_gen_rx.borrow_and_update();
        let (boot_settled, spawned_plugin_token) =
            sample_boot_proxy_token_state(&state.plugin_manager);
        if spawned_plugin_token.is_none() && !boot_settled {
            if !logged_waiting_for_token {
                tracing::info!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.waiting_plugin_token",
                    proxy_slot = slot.as_str(),
                    "waiting for proxy.routing plugin migration before starting managed proxy"
                );
                logged_waiting_for_token = true;
            }
            let _ = proxy_token_rx.borrow_and_update();
            let _ = boot_migrations_rx.borrow_and_update();
            let (recheck_settled, recheck_token) =
                sample_boot_proxy_token_state(&state.plugin_manager);
            if recheck_token.is_none() && !recheck_settled {
                tokio::select! {
                    _ = proxy_token_rx.changed() => {}
                    _ = boot_migrations_rx.changed() => {}
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            return;
                        }
                    }
                    changed = global_enabled_rx.changed() => {
                        if changed.is_err() {
                            return;
                        }
                    }
                }
            }
            continue;
        }
        // A failed storage migration settles the barrier without a token.
        // Never launch the registered routing plugin as an operator fallback.
        if spawned_plugin_token.is_none()
            && state.plugin_manager.plugin_has_capability("proxy", "proxy.routing")
        {
            if !logged_waiting_for_token {
                tracing::warn!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.waiting_plugin_token",
                    proxy_slot = slot.as_str(),
                    "proxy routing credential unavailable after migration; waiting for activation"
                );
                logged_waiting_for_token = true;
            }
            if !sleep_or_shutdown_or_disabled(
                &mut shutdown_rx, &mut global_enabled_rx, preflight_recheck_duration(),
            ).await {
                return;
            }
            continue;
        }

        let started_at = Instant::now();
        let mut cmd = proxy_child_command(&provisioned.bin_entry);
        let program = cmd.as_std().get_program().to_string_lossy().into_owned();
        cmd.arg("--config")
            .arg(&provisioned.proxy_config_path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(windows)]
        {
            cmd.creation_flags(0x0800_0000);
        }
        configure_proxy_child_env(
            &mut cmd,
            state.nexus_home_path(),
            spawned_plugin_token.as_deref(),
        );
        cmd.env("NEXUS_PROXY_PARENT_WATCH_STDIN", "1");
        cmd.env("NEXUS_PROXY_DEFER_MODEL_LISTENER", "1");
        cmd.env("NEXUS_DAEMON_PID", std::process::id().to_string());
        let request_hooks_fail_closed = state.plugin_runtime.has_fail_closed_bindings(
            crate::cli::plugin_registry::ExtensionPointKind::ProxyRequest,
        );
        let response_hooks_fail_closed = state.plugin_runtime.has_fail_closed_bindings(
            crate::cli::plugin_registry::ExtensionPointKind::ProxyResponse,
        );
        let (request_hooks_include_body, request_hooks_max_body_bytes) =
            state.plugin_runtime.request_body_hook_policy();
        cmd.env(
            "NEXUS_PROXY_REQUEST_HOOKS_FAIL_CLOSED",
            if request_hooks_fail_closed { "1" } else { "0" },
        );
        cmd.env(
            "NEXUS_PROXY_RESPONSE_HOOKS_FAIL_CLOSED",
            if response_hooks_fail_closed { "1" } else { "0" },
        );
        cmd.env(
            "NEXUS_PROXY_REQUEST_HOOKS_INCLUDE_BODY",
            if request_hooks_include_body { "1" } else { "0" },
        );
        cmd.env(
            "NEXUS_PROXY_REQUEST_HOOKS_MAX_BODY_BYTES",
            request_hooks_max_body_bytes.to_string(),
        );

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(error) => {
                state
                    .plugin_runtime
                    .set_proxy_routing_endpoint_for(slot, None);
                let msg = format!("failed to spawn {program}: {error}");
                tracing::warn!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.spawn_failed",
                    proxy_slot = slot.as_str(),
                    %error,
                    program = %program,
                    "failed to spawn managed proxy child"
                );
                if let Some(tx) = initial_ready_tx.take() {
                    // SAFE-IGNORE: caller may have dropped wait_initial_ready receiver after timeout.
                    let _ = tx.send(Err(msg));
                }
                let Some(delay) = advance_recovery_or_interrupt_on_degraded(&state, slot).await else {
                    continue;
                };
                if !sleep_or_shutdown_or_disabled(&mut shutdown_rx, &mut global_enabled_rx, delay)
                    .await
                {
                    return;
                }
                continue;
            }
        };

        let child_pid = child.id();
        // The supervisor launches a staged copy. Pin its bytes to the registered
        // native program, never to a hash supplied by the child or its directory.
        let _program = child_pid.and_then(|pid| {
            let manager = &state.plugin_manager;
            let relative = if crate::gateway_lifecycle::is_js_script_path(&provisioned.bin_entry) {
                "bin/nexus-proxy.mjs"
            } else {
                native_proxy_bin_rel()
            };
            let digest = manager.registered_proxy_digest(relative)?;
            Some(manager.worker_pool().track_pinned(pid, "proxy", &provisioned.bin_entry, digest))
        });
        // Hold the write end of stdin open for the child's entire lifetime so an ungraceful
        // daemon crash (`kill -9` / Windows crash) immediately delivers EOF to the proxy child,
        // and so the supervisor can signal `open_model_listener` once active routes are rebound.
        let mut child_stdin = child.stdin.take();
        if let Some(pid) = child_pid {
            write_managed_proxy_lease(
                state.nexus_home_path(),
                slot,
                pid,
                &program,
                &provisioned,
            );
        }
        let last_stderr = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        if let Some(stderr) = child.stderr.take() {
            let captured = std::sync::Arc::clone(&last_stderr);
            tokio::spawn(async move {
                let mut reader = BufReader::new(stderr).lines();
                while let Ok(Some(line)) = reader.next_line().await {
                    if !line.trim().is_empty() {
                        if let Ok(mut buf) = captured.lock() {
                            if buf.len() < 1024 {
                                if !buf.is_empty() {
                                    buf.push_str(" | ");
                                }
                                buf.push_str(line.trim());
                            }
                        }
                        tracing::warn!(
                            target: "nexus::proxy",
                            event = "proxy.child.stderr",
                            line = %line,
                            "nexus-proxy stderr"
                        );
                    }
                }
            });
        }

        let ready_timeout = ready_timeout_for_attempt(has_ever_been_ready);
        let ready_res = match child.stdout.take() {
            Some(stdout) => {
                wait_for_child_ready_and_health(&state, slot, stdout, ready_timeout).await
            }
            None => Err("proxy child stdout not piped".into()),
        };

        let startup_res = match ready_res {
            Ok(mut ready_child) => {
                if !state.proxy_lifecycle_for(slot).is_global_enabled() {
                    raw_stream_consumer.stop();
                    state
                        .plugin_runtime
                        .set_proxy_routing_endpoint_for(slot, None);
                    drop(child_stdin);
                    terminate_child_gracefully(&mut child, Duration::from_secs(2)).await;
                    clear_managed_proxy_lease_if_pid(state.nexus_home_path(), slot, child_pid);
                    is_restart = true;
                    continue;
                }
                if is_restart {
                    rebind_active_routes_after_proxy_restart_with_control(
                        &state,
                        slot,
                        &ready_child.ready,
                    )
                    .await;
                }
                let open_res = if ready_child.model_deferred {
                    open_deferred_model_listener(&mut child_stdin, &mut ready_child.stdout_lines)
                        .await
                } else {
                    Ok(())
                };
                match open_res {
                    Ok(()) => {
                        let mut stdout_lines = ready_child.stdout_lines;
                        tokio::spawn(async move {
                            while let Ok(Some(_)) = stdout_lines.next_line().await {}
                        });
                        Ok(())
                    }
                    Err(err) => Err(err),
                }
            }
            Err(err) => Err(err),
        };

        if startup_res.is_ok() {
            if !state.proxy_lifecycle_for(slot).is_global_enabled() {
                raw_stream_consumer.stop();
                state
                    .plugin_runtime
                    .set_proxy_routing_endpoint_for(slot, None);
                drop(child_stdin);
                terminate_child_gracefully(&mut child, Duration::from_secs(2)).await;
                clear_managed_proxy_lease_if_pid(state.nexus_home_path(), slot, child_pid);
                is_restart = true;
                continue;
            }
            tracing::info!(
                target: "nexus::proxy",
                event = "proxy.supervisor.ready",
                proxy_slot = slot.as_str(),
                pid = ?child_pid,
                control_port = provisioned.control_port,
                model_port = provisioned.model_port,
                is_restart,
                "managed proxy is ready and authenticated"
            );
            if offers_raw_stream {
                raw_stream_consumer.start(
                    state.clone(),
                    provisioned.control_port,
                    provisioned.proxy_config_path.clone(),
                );
            }
            // Publish the routing endpoint BEFORE marking the slot healthy so launches woken
            // from `wait_until_settled` immediately observe `is_proxy_routing_ready_for(slot)`.
            state
                .plugin_runtime
                .set_proxy_routing_endpoint_for(
                    slot,
                    Some(format!("http://127.0.0.1:{}", provisioned.model_port)),
                );
            state.proxy_lifecycle_for(slot).mark_healthy();
            has_ever_been_ready = true;
            if let Some(tx) = initial_ready_tx.take() {
                // SAFE-IGNORE: caller may have dropped wait_initial_ready receiver.
                let _ = tx.send(Ok(()));
            }
        } else {
            state
                .plugin_runtime
                .set_proxy_routing_endpoint_for(slot, None);
            let err_reason = startup_res.unwrap_err();
            tokio::time::sleep(Duration::from_millis(50)).await;
            let stderr_note = last_stderr
                .lock()
                .ok()
                .map(|s| s.clone())
                .unwrap_or_default();
            let mut detail = if stderr_note.is_empty() {
                err_reason
            } else {
                format!("{err_reason} (stderr: {stderr_note})")
            };
            if let Some(diag) = diagnose_proxy_supervisor_paths(
                state.nexus_home_path(),
                Some(&provisioned.proxy_config_path),
            ) {
                detail = format!("{detail}; {}", diag.summary());
            }
            tracing::warn!(
                target: "nexus::proxy",
                event = "proxy.supervisor.start_unhealthy",
                proxy_slot = slot.as_str(),
                pid = ?child_pid,
                reason = %detail,
                "managed proxy failed startup readiness or health check; terminating child"
            );
            drop(child_stdin);
            terminate_child_gracefully(&mut child, Duration::from_secs(2)).await;
            clear_managed_proxy_lease_if_pid(state.nexus_home_path(), slot, child_pid);
            // Compatibility fallback: older generic proxy builds (both JS and pre-feed Rust
            // binaries that report only a generic startup error such as `UNAVAILABLE`) reject
            // unknown `"recorderFeed"` config keys on startup. Whenever initial startup with
            // `"recorderFeed"` in `proxy.json` fails, strip `"recorderFeed"` and remove the stale
            // feed endpoint descriptor once so the proxy starts cleanly and native `"reported"`
            // hooks remain the single PACT owner until a feed-capable proxy is installed.
            if slot == ProxySlot::Generic {
                if let Ok(raw) = std::fs::read_to_string(&provisioned.proxy_config_path) {
                    if let Ok(mut doc) = serde_json::from_str::<serde_json::Value>(&raw) {
                        if let Some(obj) = doc.as_object_mut() {
                            if obj.remove("recorderFeed").is_some() {
                                if let Ok(updated) = serde_json::to_vec_pretty(&doc) {
                                    let _ = std::fs::write(&provisioned.proxy_config_path, updated);
                                }
                                let _ = std::fs::remove_file(
                                    state
                                        .nexus_home_path()
                                        .join("runtime")
                                        .join(super::recorder_feed::RECORDER_FEED_ENDPOINT_FILENAME),
                                );
                                tracing::warn!(
                                    target: "nexus::proxy",
                                    event = "proxy.supervisor.recorder_feed_unsupported",
                                    proxy_slot = slot.as_str(),
                                    startup_error = %detail,
                                    "installed generic proxy failed startup with recorderFeed config; retrying without recorderFeed so native hooks stay authoritative"
                                );
                                state.core_events.publish_recording_fallback_notice(
                                    "system",
                                    "proxy_recorder_feed_unsupported",
                                    "Installed proxy does not support the recorder feed; recording continues from harness hooks (\"reported\").",
                                    nexus_common::now(),
                                );
                                is_restart = true;
                                continue;
                            }
                        }
                    }
                }
            }
            if let Some(tx) = initial_ready_tx.take() {
                // SAFE-IGNORE: caller may have dropped wait_initial_ready receiver after timeout.
                let _ = tx.send(Err(detail));
            }
            is_restart = true;
            let Some(delay) = advance_recovery_or_interrupt_on_degraded(&state, slot).await else {
                continue;
            };
            if !sleep_or_shutdown_or_disabled(&mut shutdown_rx, &mut global_enabled_rx, delay).await
            {
                return;
            }
            continue;
        }

        let mut watch_lifecycle = true;
        let mut pending_token_recycle = false;
        loop {
            tokio::select! {
                status = child.wait() => {
                    drop(child_stdin);
                    clear_managed_proxy_lease_if_pid(state.nexus_home_path(), slot, child_pid);
                    raw_stream_consumer.stop();
                    if *shutdown_rx.borrow() {
                        state
                            .plugin_runtime
                            .set_proxy_routing_endpoint_for(slot, None);
                        return;
                    }
                    // Transition out of `On` into `Recovering` BEFORE clearing the routing
                    // endpoint so concurrent launches wait on recovery rather than observing
                    // `On` with a missing endpoint.
                    state.proxy_lifecycle_for(slot).mark_recovering();
                    state
                        .plugin_runtime
                        .set_proxy_routing_endpoint_for(slot, None);
                    let ran_secs = started_at.elapsed().as_secs();
                    if ran_secs >= HEALTHY_RESET_SECS {
                        state.proxy_lifecycle_for(slot).reset_backoff();
                    }
                    // Leave active turns running during rapid recovery: the proxy returns on
                    // the same port in ~0.3s and harnesses retry their broken request. Only
                    // interrupt if recovery exhausts into `Degraded` (proxy truly stays away).
                    tracing::warn!(
                        target: "nexus::proxy",
                        event = "proxy.supervisor.exited",
                        proxy_slot = slot.as_str(),
                        pid = ?child_pid,
                        status = ?status,
                        ran_secs,
                        "managed proxy exited unexpectedly; scheduling recovery without interrupting active turns"
                    );
                    is_restart = true;
                    let Some(delay) = advance_recovery_or_interrupt_on_degraded(&state, slot).await else {
                        break;
                    };
                    if !sleep_or_shutdown_or_disabled(
                        &mut shutdown_rx,
                        &mut global_enabled_rx,
                        delay,
                    )
                    .await
                    {
                        return;
                    }
                    break;
                }
                changed = global_enabled_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    if !*global_enabled_rx.borrow_and_update() {
                        raw_stream_consumer.stop();
                        state
                            .plugin_runtime
                            .set_proxy_routing_endpoint_for(slot, None);
                        let stopped_turns =
                            super::lifecycle::stop_active_proxy_routed_turns_for_reason(
                                &state,
                                slot,
                                super::lifecycle::ProxyTurnStopReason::SwitchedOff,
                            )
                            .await;
                        stopped_turns_for_off = true;
                        tracing::info!(
                            target: "nexus::proxy",
                            event = "proxy.supervisor.toggled_off",
                            proxy_slot = slot.as_str(),
                            pid = ?child_pid,
                            stopped_turns,
                            "proxy toggled off; terminating child without restarting daemon"
                        );
                        drop(child_stdin);
                        terminate_child_gracefully(&mut child, Duration::from_secs(2)).await;
                        clear_managed_proxy_lease_if_pid(state.nexus_home_path(), slot, child_pid);
                        is_restart = true;
                        break;
                    }
                }
                changed = lifecycle_gen_rx.changed(), if watch_lifecycle => {
                    if changed.is_err() {
                        watch_lifecycle = false;
                        continue;
                    }
                    let current_token = state
                        .plugin_manager
                        .db_token_for_capability("proxy.routing");
                    if current_token != spawned_plugin_token {
                        if super::lifecycle::has_active_proxy_routed_turns_for(&state, slot) {
                            if !pending_token_recycle {
                                tracing::info!(
                                    target: "nexus::proxy",
                                    event = "proxy.supervisor.token_rotation_deferred",
                                    proxy_slot = slot.as_str(),
                                    pid = ?child_pid,
                                    has_new_token = current_token.is_some(),
                                    "proxy.routing plugin DB token changed during active turn; waiting for turn end before recycling managed proxy child"
                                );
                            }
                            pending_token_recycle = true;
                            continue;
                        }
                        raw_stream_consumer.stop();
                        state.proxy_lifecycle_for(slot).mark_recovering();
                        state
                            .plugin_runtime
                            .set_proxy_routing_endpoint_for(slot, None);
                        tracing::info!(
                            target: "nexus::proxy",
                            event = "proxy.supervisor.token_rotated",
                            proxy_slot = slot.as_str(),
                            pid = ?child_pid,
                            has_new_token = current_token.is_some(),
                            "proxy.routing plugin DB token changed; recycling managed proxy child"
                        );
                        drop(child_stdin);
                        terminate_child_gracefully(&mut child, Duration::from_secs(2)).await;
                        clear_managed_proxy_lease_if_pid(state.nexus_home_path(), slot, child_pid);
                        state.proxy_lifecycle_for(slot).reset_backoff();
                        is_restart = true;
                        break;
                    } else {
                        pending_token_recycle = false;
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(100)), if pending_token_recycle => {
                    if super::lifecycle::has_active_proxy_routed_turns_for(&state, slot) {
                        continue;
                    }
                    let current_token = state
                        .plugin_manager
                        .db_token_for_capability("proxy.routing");
                    if current_token != spawned_plugin_token {
                        raw_stream_consumer.stop();
                        state.proxy_lifecycle_for(slot).mark_recovering();
                        state
                            .plugin_runtime
                            .set_proxy_routing_endpoint_for(slot, None);
                        tracing::info!(
                            target: "nexus::proxy",
                            event = "proxy.supervisor.token_rotated",
                            proxy_slot = slot.as_str(),
                            pid = ?child_pid,
                            has_new_token = current_token.is_some(),
                            "active proxy turns finished; recycling managed proxy child for rotated plugin DB token"
                        );
                        terminate_child_gracefully(&mut child, Duration::from_secs(2)).await;
                        state.proxy_lifecycle_for(slot).reset_backoff();
                        is_restart = true;
                        break;
                    }
                    pending_token_recycle = false;
                }
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        state
                            .plugin_runtime
                            .set_proxy_routing_endpoint_for(slot, None);
                        tracing::info!(
                            target: "nexus::proxy",
                            event = "proxy.supervisor.stopping",
                            proxy_slot = slot.as_str(),
                            pid = ?child_pid,
                            "stopping supervised proxy child"
                        );
                        drop(child_stdin);
                        terminate_child_gracefully(&mut child, Duration::from_secs(2)).await;
                        clear_managed_proxy_lease_if_pid(state.nexus_home_path(), slot, child_pid);
                        return;
                    }
                }
            }
        }
    }
}

/// Advance the recovery schedule on an unexpected proxy failure and interrupt active turns on
/// `slot` (with a plain chat notice) ONLY when recovery exhausts into [`ProxyMode::Degraded`].
pub async fn advance_recovery_or_interrupt_on_degraded(
    state: &AppState,
    slot: ProxySlot,
) -> Option<Duration> {
    let lifecycle = state.proxy_lifecycle_for(slot);
    let prev_mode = lifecycle.mode();
    let delay = lifecycle.next_recovery_delay()?;
    if prev_mode != super::lifecycle::ProxyMode::Degraded
        && lifecycle.mode() == super::lifecycle::ProxyMode::Degraded
    {
        let stopped_turns = super::lifecycle::stop_active_proxy_routed_turns_for_reason(
            state,
            slot,
            super::lifecycle::ProxyTurnStopReason::StayedAway,
        )
        .await;
        tracing::warn!(
            target: "nexus::proxy",
            event = "proxy.supervisor.degraded_stop_turns",
            proxy_slot = slot.as_str(),
            stopped_turns,
            "managed proxy stayed away after recovery attempts; interrupted active proxy-routed turns"
        );
    }
    Some(delay)
}

async fn sleep_or_shutdown_or_disabled(
    shutdown_rx: &mut watch::Receiver<bool>,
    global_enabled_rx: &mut watch::Receiver<bool>,
    delay: Duration,
) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(delay) => !*shutdown_rx.borrow(),
        changed = shutdown_rx.changed() => changed.is_ok() && !*shutdown_rx.borrow(),
        changed = global_enabled_rx.changed() => {
            if changed.is_err() {
                false
            } else {
                !*shutdown_rx.borrow()
            }
        }
    }
}

struct ReadyChildControl {
    ready: SharedReadyProxyControl,
    model_deferred: bool,
    stdout_lines: tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
}

fn sample_boot_proxy_token_state_with(
    manager: &crate::daemon::plugin_manager::PluginManager,
    between_reads: impl FnOnce(),
) -> (bool, Option<String>) {
    // Always read settlement BEFORE token: once settlement is observed as true,
    // `publish_snapshot` has already installed the final active snapshot (and cleared
    // `early_proxy_routing_token` under the same write lock), so reading the token
    // afterwards can never return a stale pre-snapshot None.
    let boot_settled = manager.is_boot_migrations_settled();
    between_reads();
    let token = manager.db_token_for_capability("proxy.routing");
    (boot_settled, token)
}

fn sample_boot_proxy_token_state(
    manager: &crate::daemon::plugin_manager::PluginManager,
) -> (bool, Option<String>) {
    sample_boot_proxy_token_state_with(manager, || {})
}

fn ready_timeout_for_attempt(has_ever_been_ready: bool) -> Duration {
    if has_ever_been_ready {
        Duration::from_secs(STARTUP_READY_TIMEOUT_SECS)
    } else {
        Duration::from_secs(FIRST_STARTUP_READY_TIMEOUT_SECS)
    }
}

async fn read_stdout_ready_status(
    stdout: tokio::process::ChildStdout,
    ready_timeout: Duration,
) -> Result<(bool, tokio::io::Lines<BufReader<tokio::process::ChildStdout>>), String> {
    let mut lines = BufReader::new(stdout).lines();
    let read_res = tokio::time::timeout(ready_timeout, async {
        while let Ok(Some(line)) = lines.next_line().await {
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(&line) {
                if val.get("status").and_then(|v| v.as_str()) == Some("ready") {
                    let model_deferred = val
                        .get("modelDeferred")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    return Ok(model_deferred);
                }
            }
        }
        Err("proxy child exited stdout before printing ready status".to_string())
    })
    .await;

    let model_deferred = match read_res {
        Ok(Ok(deferred)) => deferred,
        Ok(Err(e)) => return Err(e),
        Err(_) => return Err("timed out waiting for proxy stdout ready line".to_string()),
    };
    Ok((model_deferred, lines))
}

async fn wait_for_child_ready_and_health(
    state: &AppState,
    slot: ProxySlot,
    stdout: tokio::process::ChildStdout,
    ready_timeout: Duration,
) -> Result<ReadyChildControl, String> {
    let (model_deferred, lines) = read_stdout_ready_status(stdout, ready_timeout).await?;

    let ready: SharedReadyProxyControl = resolve_ready_control_for(state, slot)
        .await
        .map(Into::into)
        .map_err(|e| format!("resolve_ready_control failed: {:?}: {}", e.code, e.message))?;

    Ok(ReadyChildControl {
        ready,
        model_deferred,
        stdout_lines: lines,
    })
}

async fn open_deferred_model_listener(
    child_stdin: &mut Option<tokio::process::ChildStdin>,
    stdout_lines: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
) -> Result<(), String> {
    let Some(stdin) = child_stdin.as_mut() else {
        return Err("proxy child stdin not piped for open_model_listener".to_string());
    };
    stdin
        .write_all(b"open_model_listener\n")
        .await
        .map_err(|e| format!("failed to write open_model_listener to proxy stdin: {e}"))?;
    stdin
        .flush()
        .await
        .map_err(|e| format!("failed to flush open_model_listener to proxy stdin: {e}"))?;

    let deadline = Duration::from_secs(STARTUP_READY_TIMEOUT_SECS);
    let read_res = tokio::time::timeout(deadline, async {
        while let Ok(Some(line)) = stdout_lines.next_line().await {
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(&line) {
                match val.get("status").and_then(|v| v.as_str()) {
                    Some("model_ready") => return Ok(()),
                    Some("model_error") => {
                        let code = val
                            .get("code")
                            .and_then(|v| v.as_str())
                            .unwrap_or("proxy_unavailable");
                        return Err(format!("proxy failed to open model listener: {code}"));
                    }
                    _ => {}
                }
            }
        }
        Err("proxy child exited stdout before printing model_ready status".to_string())
    })
    .await;

    match read_res {
        Ok(res) => res,
        Err(_) => Err("timed out waiting for proxy stdout model_ready line".to_string()),
    }
}

async fn terminate_child_gracefully(child: &mut tokio::process::Child, grace: Duration) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // SAFETY: sending SIGTERM to our own child PID.
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGTERM);
        }
    }
    #[cfg(not(unix))]
    {
        // SAFE-IGNORE: child may already have exited before termination request.
        let _ = child.kill().await;
    }
    if tokio::time::timeout(grace, child.wait()).await.is_err() {
        // SAFE-IGNORE: child may have exited between grace timeout and SIGKILL.
        let _ = child.kill().await;
        // SAFE-IGNORE: best-effort reap after SIGKILL during shutdown.
        let _ = child.wait().await;
    }
}

/// Rebind active agent proxy routes owned by the legacy proxy after restart.
pub async fn rebind_active_routes_after_proxy_restart(state: &AppState) -> usize {
    rebind_active_routes_after_proxy_restart_for(state, ProxySlot::Legacy).await
}

/// Rebind every currently active agent proxy route routed through `slot` after that proxy
/// restarts, leaving routes owned by the sibling proxy slot untouched.
pub async fn rebind_active_routes_after_proxy_restart_for(
    state: &AppState,
    slot: ProxySlot,
) -> usize {
    let ready: SharedReadyProxyControl = match resolve_ready_control_for(state, slot).await {
        Ok(ready) => ready.into(),
        Err(error) => {
            tracing::warn!(
                target: "nexus::proxy",
                event = "proxy.supervisor.rebind_control_unavailable",
                proxy_slot = slot.as_str(),
                reason = %error.message,
                "failed to resolve ready proxy control before rebinding active routes"
            );
            return 0;
        }
    };
    rebind_active_routes_after_proxy_restart_with_control(state, slot, &ready).await
}

/// Rebind every currently active agent proxy route routed through `slot` concurrently, reusing an
/// already-verified [`SharedReadyProxyControl`] so N active agents do not repeat package hashing
/// or `/health` probes before the model listener opens.
pub async fn rebind_active_routes_after_proxy_restart_with_control(
    state: &AppState,
    slot: ProxySlot,
    ready: &SharedReadyProxyControl,
) -> usize {
    let Some(supervisor) = state.pty_supervisor() else {
        return 0;
    };
    let owns = |sid: &SessionId| state.session_proxy_slot(sid).unwrap_or(ProxySlot::Generic) == slot;
    let mut set: JoinSet<bool> = JoinSet::new();

    for sid in supervisor.active_claude_proxy_sessions() {
        if !owns(&sid) {
            continue;
        }
        let st = state.clone();
        let sup = supervisor.clone();
        let ready = ready.clone();
        set.spawn(async move {
            match super::claude_route::rebind_claude_proxy_route_with_ready(&st, &sid.0, &ready)
                .await
            {
                Ok(route) => {
                    sup.attach_claude_proxy_route(sid, route);
                    true
                }
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::proxy",
                        event = "proxy.supervisor.rebind_failed",
                        proxy_slot = slot.as_str(),
                        harness = "claude",
                        session_id = %sid.0,
                        reason = %error.message,
                        "failed to rebind active Claude proxy route after proxy restart"
                    );
                    false
                }
            }
        });
    }

    for sid in supervisor.active_codex_proxy_sessions() {
        if !owns(&sid) {
            continue;
        }
        let st = state.clone();
        let sup = supervisor.clone();
        let ready = ready.clone();
        set.spawn(async move {
            match super::codex_route::rebind_codex_proxy_route_with_ready(&st, &sid.0, &ready)
                .await
            {
                Ok(route) => {
                    sup.attach_codex_proxy_route(sid, route);
                    true
                }
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::proxy",
                        event = "proxy.supervisor.rebind_failed",
                        proxy_slot = slot.as_str(),
                        harness = "codex",
                        session_id = %sid.0,
                        reason = %error.message,
                        "failed to rebind active Codex proxy route after proxy restart"
                    );
                    false
                }
            }
        });
    }

    for sid in supervisor.active_agy_proxy_sessions() {
        if !owns(&sid) {
            continue;
        }
        let st = state.clone();
        let sup = supervisor.clone();
        let ready = ready.clone();
        set.spawn(async move {
            match super::agy_route::rebind_agy_proxy_route_with_ready(&st, &sid.0, &ready).await {
                Ok(route) => {
                    sup.attach_agy_proxy_route(sid, route);
                    true
                }
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::proxy",
                        event = "proxy.supervisor.rebind_failed",
                        proxy_slot = slot.as_str(),
                        harness = "agy",
                        session_id = %sid.0,
                        reason = %error.message,
                        "failed to rebind active Antigravity proxy route after proxy restart"
                    );
                    false
                }
            }
        });
    }

    for sid in supervisor.active_opencode_proxy_sessions() {
        if !owns(&sid) {
            continue;
        }
        let st = state.clone();
        let sup = supervisor.clone();
        let ready = ready.clone();
        set.spawn(async move {
            match super::opencode_route::rebind_opencode_proxy_route_with_ready(
                &st, &sid.0, &ready,
            )
            .await
            {
                Ok(route) => {
                    sup.attach_opencode_proxy_route(sid, route);
                    true
                }
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::proxy",
                        event = "proxy.supervisor.rebind_failed",
                        proxy_slot = slot.as_str(),
                        harness = "opencode",
                        session_id = %sid.0,
                        reason = %error.message,
                        "failed to rebind active OpenCode proxy route after proxy restart"
                    );
                    false
                }
            }
        });
    }

    for sid in supervisor.active_hermes_proxy_sessions() {
        if !owns(&sid) {
            continue;
        }
        let st = state.clone();
        let sup = supervisor.clone();
        let ready = ready.clone();
        set.spawn(async move {
            match super::hermes_route::rebind_hermes_proxy_route_with_ready(&st, &sid.0, &ready)
                .await
            {
                Ok(route) => {
                    sup.attach_hermes_proxy_route(sid, route);
                    true
                }
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::proxy",
                        event = "proxy.supervisor.rebind_failed",
                        proxy_slot = slot.as_str(),
                        harness = "hermes",
                        session_id = %sid.0,
                        reason = %error.message,
                        "failed to rebind active Hermes proxy route after proxy restart"
                    );
                    false
                }
            }
        });
    }

    for sid in supervisor.active_pi_proxy_sessions() {
        if !owns(&sid) {
            continue;
        }
        let st = state.clone();
        let sup = supervisor.clone();
        let ready = ready.clone();
        set.spawn(async move {
            match super::pi_route::rebind_pi_proxy_route_with_ready(&st, &sid.0, &ready).await {
                Ok(route) => {
                    sup.attach_pi_proxy_route(sid, route);
                    true
                }
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::proxy",
                        event = "proxy.supervisor.rebind_failed",
                        proxy_slot = slot.as_str(),
                        harness = "pi",
                        session_id = %sid.0,
                        reason = %error.message,
                        "failed to rebind active Pi proxy route after proxy restart"
                    );
                    false
                }
            }
        });
    }

    let mut rebound = 0usize;
    while let Some(joined) = set.join_next().await {
        if matches!(joined, Ok(true)) {
            rebound += 1;
        }
    }

    if rebound > 0 {
        tracing::info!(
            target: "nexus::proxy",
            event = "proxy.supervisor.rebound_routes",
            proxy_slot = slot.as_str(),
            rebound,
            "rebound active agent proxy routes after proxy restart"
        );
    }
    rebound
}

/// Keep unused import lint clean if `SessionId` is only referenced indirectly via supervisor methods.
#[allow(dead_code)]
fn _session_id_type_check(_: &SessionId) {}

#[cfg(test)]
mod proxy_supervisor_tests {
    use super::*;

    mod fixture {
        include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/support/legacy_proxy_choice.rs"));
    }

    #[cfg(unix)]
    #[tokio::test]
    #[ignore = "requires NEXUS_TEST_NATIVE_PROXY pointing to the staged executable"]
    async fn native_boot_without_node_skips_unused_legacy() {
        use std::os::unix::fs::PermissionsExt;
        use tokio::io::AsyncReadExt;
        let home = tempfile::tempdir_in("/tmp").unwrap();
        let root = home.path();
        std::fs::set_permissions(root, std::fs::Permissions::from_mode(0o700)).unwrap();
        let package = root.join("plugins/egregore.proxy/package");
        std::fs::create_dir_all(package.join("bin")).unwrap();
        std::fs::write(
            package.join("package.json"),
            json!({
                "name": PACKAGE_NAME, "version":"0.1.0", "bin":{"nexus-proxy":"bin/nexus-proxy"}
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(package.join("bin/nexus-proxy.mjs"), "throw Error('unused')").unwrap();
        std::fs::copy(
            std::env::var_os("NEXUS_TEST_NATIVE_PROXY").unwrap(),
            package.join("bin/nexus-proxy"),
        )
        .unwrap();
        assert!(discover_proxy_package_dir(root).is_some());
        let socket = root.join("fixture.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        std::fs::write(
            root.join("daemon-ipc-endpoint.json"),
            json!({"version":1, "path":socket, "token":"fixture"}).to_string(),
        )
        .unwrap();
        let daemon = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let len = stream.read_u32().await.unwrap();
            assert!(len < 4096);
            let mut frame = vec![0; len as usize];
            stream.read_exact(&mut frame).await.unwrap();
            let req: serde_json::Value = serde_json::from_slice(&frame).unwrap();
            assert_eq!(req["call"]["method"], "whoami");
            let response = json!({"version":1,"requestId":req["requestId"],"result":{
                "sessionId":"plugin:proxy","tier":"system","name":"plugin proxy","role":"system"
            }})
            .to_string();
            stream.write_u32(response.len() as u32).await.unwrap();
            stream.write_all(response.as_bytes()).await.unwrap();
        });
        let store = std::sync::Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &nexus_common::Config::default())
            .with_nexus_home(root.to_string_lossy().into_owned());
        let mut handle = spawn_proxy_supervisor(state.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(handle.primary_slot(), ProxySlot::Generic);
        handle
            .wait_initial_ready(Duration::from_secs(10))
            .await
            .unwrap();
        daemon.await.unwrap();
        assert!(handle.provisioned_for(ProxySlot::Generic).is_some());
        assert!(handle.provisioned_for(ProxySlot::Legacy).is_none());
        assert!(!root.join("runtime/proxy-supervisor/managed.json").exists());
        assert_eq!(state.proxy_lifecycle.recovery_attempt(), 0);
        assert!(state.proxy_lifecycle.last_reason().is_none());
        assert_eq!(
            state.proxy_lifecycle.mode(),
            crate::daemon::proxy_control::lifecycle::ProxyMode::Off
        );
        handle.shutdown_with_budget(Duration::from_secs(2)).await;
    }

    #[tokio::test]
    async fn later_legacy_selection_wakes_the_parked_slot_only_after_enable() {
        use crate::daemon::proxy_control::lifecycle::{handle_mode_set_rpc, ProxyModeSetRequest};
        use nexus_contracts::{Caller, Locality, Tier};
        let home = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(home.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let package = home.path().join("plugins/egregore.proxy/package");
        std::fs::create_dir_all(package.join("bin")).unwrap();
        std::fs::write(package.join("package.json"), json!({
            "name": PACKAGE_NAME, "version":"0.1.0", "bin":{"nexus-proxy":"bin/nexus-proxy.mjs"}
        }).to_string()).unwrap();
        std::fs::write(package.join("bin/nexus-proxy.mjs"), "// fixture").unwrap();
        let store = std::sync::Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &nexus_common::Config::default())
            .with_nexus_home(home.path().to_string_lossy().into_owned());
        state.proxy_lifecycle.set_global_enabled(false, None);
        let handle = spawn_proxy_supervisor(state.clone()).await.unwrap().unwrap();
        assert!(handle.provisioned().is_none());
        fixture::select_legacy(&state.store).await;
        let caller = Caller {
            agent_id: None, session: SessionId(crate::local_operator::LOCAL_OPERATOR_SESSION_ID.into()),
            name: "Operator".into(), project: "default".into(), tier: Tier::Admin,
            locality: Locality::Local, access: Some("local-operator".into()), principal_id: None,
        };
        handle_mode_set_rpc(&state, &caller, ProxyModeSetRequest {
            agent_id: Some("legacy_proxy_fixture".into()), proxy_choice: Some("legacy".into()),
            enabled: None, reason: None,
        }).await.unwrap();
        assert!(handle.provisioned().is_none());
        state.proxy_lifecycle.set_global_enabled(true, None);
        tokio::time::timeout(Duration::from_secs(3), async {
            while handle.provisioned().is_none() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.unwrap();
        handle.shutdown_with_budget(Duration::from_secs(2)).await;
    }

    fn command_line(cmd: &Command) -> Vec<PathBuf> {
        let std = cmd.as_std();
        std::iter::once(std.get_program())
            .chain(std.get_args())
            .map(PathBuf::from)
            .collect()
    }

    #[test]
    fn native_proxy_entry_starts_directly() {
        let dir = tempfile::tempdir().expect("tempdir");
        for name in ["nexus-proxy", "nexus-proxy.exe"] {
            let entry = dir.path().join(name);
            std::fs::write(&entry, b"\x7fELF native program").expect("write entry");
            assert_eq!(command_line(&proxy_child_command(&entry)), [entry]);
        }
    }

    #[test]
    fn javascript_proxy_entry_starts_through_node() {
        let dir = tempfile::tempdir().expect("tempdir");
        for name in ["nexus-proxy.mjs", "nexus-proxy"] {
            let entry = dir.path().join(name);
            std::fs::write(&entry, b"#!/usr/bin/env node\n").expect("write entry");
            assert_eq!(
                command_line(&proxy_child_command(&entry)),
                [PathBuf::from(resolve_node_binary()), entry]
            );
        }
    }

    #[test]
    fn parses_default_antigravity_origin_from_proxy_package() {
        let dir = tempfile::tempdir().expect("tempdir");
        let src = dir.path().join("src");
        std::fs::create_dir_all(&src).expect("mkdir src");
        std::fs::write(
            src.join("antigravity-executor.mjs"),
            "export const DEFAULT_ANTIGRAVITY_ORIGIN = \"https://daily-cloudcode-pa.googleapis.com\";\n",
        )
        .expect("write executor");
        assert_eq!(
            parse_antigravity_origin_from_package(dir.path()).as_deref(),
            Some("https://daily-cloudcode-pa.googleapis.com")
        );
    }

    #[test]
    fn rejects_loopback_and_cleartext_origins() {
        assert_eq!(
            is_valid_non_loopback_https_origin("http://127.0.0.1:4321/a/tok/antigravity"),
            None
        );
        assert_eq!(
            is_valid_non_loopback_https_origin("https://127.0.0.1:4321"),
            None
        );
        assert_eq!(
            is_valid_non_loopback_https_origin("https://localhost:4321"),
            None
        );
        assert_eq!(
            is_valid_non_loopback_https_origin("https://daily-cloudcode-pa.googleapis.com/v1internal"),
            Some("https://daily-cloudcode-pa.googleapis.com".to_string())
        );
    }

    #[test]
    fn default_upstreams_uses_daily_cloudcode_origin() {
        let dir = tempfile::tempdir().expect("tempdir");
        let upstreams = default_upstreams_json(dir.path());
        assert_eq!(
            upstreams["google.cloudcode"]["origin"].as_str(),
            Some("https://daily-cloudcode-pa.googleapis.com")
        );
    }

    #[test]
    fn scopes_new_grant_state_dir_and_preserves_legacy_on_reuse() {
        let dir = tempfile::tempdir().expect("tempdir");
        let base = dir.path().join("proxy-state");
        std::fs::create_dir_all(&base).expect("mkdir");
        std::fs::write(base.join("control.sqlite3"), b"legacy").expect("write legacy");

        // Fresh provisioning always isolates by grant_id so rotated grants never collide.
        assert_eq!(
            resolve_grant_state_dir(&base, "grant_new", false),
            base.join("grant_new")
        );
        // Same-grant fast-path reuse keeps legacy base dir if scoped dir doesn't exist yet.
        assert_eq!(
            resolve_grant_state_dir(&base, "grant_old", true),
            base
        );
        // Once a scoped dir exists, reuse keeps using it.
        std::fs::create_dir_all(base.join("grant_new")).expect("mkdir scoped");
        assert_eq!(
            resolve_grant_state_dir(&base, "grant_new", true),
            base.join("grant_new")
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn configure_proxy_child_env_injects_and_clears_plugin_db_token() {
        let dir = tempfile::tempdir().expect("tempdir");

        // When a scoped token is present, child receives NEXUS_HOME and NEXUS_PLUGIN_DB_TOKEN.
        let mut cmd_with = Command::new("/bin/sh");
        cmd_with.args([
            "-c",
            "printf '%s|%s' \"$NEXUS_HOME\" \"${NEXUS_PLUGIN_DB_TOKEN:-NONE}\"",
        ]);
        configure_proxy_child_env(&mut cmd_with, dir.path(), Some("nx_plg_live_tok_1"));
        let out_with = cmd_with.output().await.expect("spawn sh with token");
        assert!(out_with.status.success());
        assert_eq!(
            String::from_utf8_lossy(&out_with.stdout),
            format!("{}|nx_plg_live_tok_1", dir.path().display())
        );

        // When token is absent, any inherited NEXUS_PLUGIN_DB_TOKEN is explicitly stripped.
        let mut cmd_none = Command::new("/bin/sh");
        cmd_none
            .env("NEXUS_PLUGIN_DB_TOKEN", "stale_inherited_tok")
            .args([
                "-c",
                "printf '%s|%s' \"$NEXUS_HOME\" \"${NEXUS_PLUGIN_DB_TOKEN:-NONE}\"",
            ]);
        configure_proxy_child_env(&mut cmd_none, dir.path(), None);
        let out_none = cmd_none.output().await.expect("spawn sh without token");
        assert!(out_none.status.success());
        assert_eq!(
            String::from_utf8_lossy(&out_none.stdout),
            format!("{}|NONE", dir.path().display())
        );
    }

    #[test]
    fn proxy_rate_limit_pass_through_preserves_existing_and_honors_override_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path();
        let sup_dir = nexus_home.join("runtime/proxy-supervisor");
        let state_dir = nexus_home.join("runtime/proxy-state");
        let pkg_dir = nexus_home.join("runtime/proxy-package");
        std::fs::create_dir_all(&sup_dir).expect("mkdir sup");
        std::fs::create_dir_all(&state_dir).expect("mkdir state");
        std::fs::create_dir_all(&pkg_dir).expect("mkdir pkg");
        let cfg_path = sup_dir.join("supervisor-config.json");
        let manifest_path = sup_dir.join("manifest.json");
        let key_path = sup_dir.join("control.key");
        let endpoint_path = nexus_home.join("daemon-ipc-endpoint.json");

        // 1. Existing supervisor-config.json rateLimit is preserved and sanitized (invalid/zero dropped).
        std::fs::write(
            &cfg_path,
            serde_json::to_vec_pretty(&json!({
                "rateLimit": {
                    "maxConcurrencyPerAccount": 8,
                    "maxConcurrencyByProvider": {
                        "Anthropic": 10,
                        "google": 0,
                        "openai": -2,
                        "bad": 999
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let preserved = load_configured_proxy_rate_limit(nexus_home, &cfg_path)
            .expect("should preserve sanitized rateLimit from supervisor-config.json");
        assert_eq!(
            preserved,
            json!({
                "maxConcurrencyPerAccount": 8,
                "maxConcurrencyByProvider": { "anthropic": 10 }
            })
        );
        write_proxy_config_json(
            &cfg_path,
            "0123456789abcdef0123456789abcdef",
            &"a".repeat(64),
            &manifest_path,
            &key_path,
            &state_dir,
            &endpoint_path,
            &pkg_dir,
            Some(&preserved),
            None,
        )
        .expect("write_proxy_config_json");
        let written: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&cfg_path).unwrap()).unwrap();
        assert_eq!(written["rateLimit"], preserved);

        // 2. $NEXUS_HOME/proxy-rate-limit.json takes precedence over existing supervisor-config.json.
        let override_path = nexus_home.join(PROXY_RATE_LIMIT_OVERRIDE_FILENAME);
        std::fs::write(
            &override_path,
            serde_json::to_vec_pretty(&json!({
                "maxConcurrencyByProvider": { "google": 5, "anthropic": 7 }
            }))
            .unwrap(),
        )
        .unwrap();
        let from_override = load_configured_proxy_rate_limit(nexus_home, &cfg_path)
            .expect("should load proxy-rate-limit.json");
        assert_eq!(
            from_override,
            json!({
                "maxConcurrencyByProvider": { "anthropic": 7, "google": 5 }
            })
        );

        // 3. Invalid-only override (e.g. zero) is ignored rather than writing unlimited.
        std::fs::write(
            &override_path,
            serde_json::to_vec_pretty(&json!({ "maxConcurrencyPerAccount": 0 })).unwrap(),
        )
        .unwrap();
        let fallback_after_invalid = load_configured_proxy_rate_limit(nexus_home, &cfg_path)
            .expect("should fall back to existing supervisor-config.json when override is invalid");
        assert_eq!(fallback_after_invalid, preserved);

        // 4. Symlinked override file is refused on Unix.
        #[cfg(unix)]
        {
            let target = nexus_home.join("real-rate-limit.json");
            std::fs::write(
                &target,
                serde_json::to_vec_pretty(&json!({ "maxConcurrencyPerAccount": 12 })).unwrap(),
            )
            .unwrap();
            std::fs::remove_file(&override_path).unwrap();
            std::os::unix::fs::symlink(&target, &override_path).unwrap();
            let after_symlink = load_configured_proxy_rate_limit(nexus_home, &cfg_path)
                .expect("symlinked override should be ignored and fall back");
            assert_eq!(after_symlink, preserved);
        }
    }

    #[tokio::test]
    async fn supervisor_booted_off_wakes_and_provisions_when_enabled_later() {
        let temp_home = tempfile::tempdir().expect("tempdir");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(
                temp_home.path(),
                std::fs::Permissions::from_mode(0o700),
            );
        }

        let pkg_dir = temp_home.path().join("plugins/egregore.proxy/package");
        let bin_dir = pkg_dir.join("bin");
        std::fs::create_dir_all(&bin_dir).expect("mkdir package bin");
        std::fs::write(
            pkg_dir.join("package.json"),
            serde_json::to_vec_pretty(&json!({
                "name": PACKAGE_NAME,
                "version": "0.1.0",
                "bin": { "nexus-proxy": "bin/nexus-proxy.mjs" }
            }))
            .unwrap(),
        )
        .expect("write package.json");
        std::fs::write(bin_dir.join("nexus-proxy.mjs"), b"// test proxy stub\n")
            .expect("write proxy stub");

        let store = std::sync::Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &nexus_common::Config::default())
            .with_nexus_home(temp_home.path().to_string_lossy().to_string());
        state
            .proxy_lifecycle
            .set_global_enabled(false, Some("boot_off".into()));

        fixture::select_legacy(&state.store).await;
        let mut handle = spawn_proxy_supervisor(state.clone())
            .await
            .expect("spawn_proxy_supervisor")
            .expect("booted-off daemon must still spawn a parked supervisor handle");

        let initial_ready = handle.wait_initial_ready(Duration::from_secs(1)).await;
        assert_eq!(initial_ready.as_ref().map_err(String::as_str), Err("proxy is off"));
        assert!(handle.provisioned().is_none());
        assert_eq!(
            state.proxy_lifecycle.mode(),
            crate::daemon::proxy_control::lifecycle::ProxyMode::Off
        );

        // Enabling later must wake the parked supervisor and provision the managed proxy.
        state.proxy_lifecycle.set_global_enabled(true, None);
        let deadline = Instant::now() + Duration::from_secs(3);
        let provisioned = loop {
            if let Some(found) = handle.provisioned() {
                break found;
            }
            assert!(
                Instant::now() < deadline,
                "parked supervisor did not provision proxy after enabling (mode={:?})",
                state.proxy_lifecycle.mode()
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        };

        assert!(provisioned.control_port > 0);
        assert!(provisioned.model_port > 0);
        assert!(
            temp_home
                .path()
                .join("runtime/proxy-supervisor/managed.json")
                .is_file(),
            "managed.json should be materialized after enabling"
        );

        handle.shutdown_with_budget(Duration::from_secs(2)).await;
    }

    #[tokio::test]
    async fn supervisor_booted_off_without_package_settles_off_instead_of_recovering() {
        let temp_home = tempfile::tempdir().expect("tempdir");
        if discover_proxy_package_dir(temp_home.path()).is_some() {
            return;
        }

        let store = std::sync::Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &nexus_common::Config::default())
            .with_nexus_home(temp_home.path().to_string_lossy().to_string());
        state
            .proxy_lifecycle
            .set_global_enabled(false, Some("boot_off".into()));

        fixture::select_legacy(&state.store).await;
        let mut handle = spawn_proxy_supervisor(state.clone())
            .await
            .expect("spawn_proxy_supervisor")
            .expect("booted-off daemon must spawn parked supervisor handle");
        assert_eq!(
            handle
                .wait_initial_ready(Duration::from_secs(1))
                .await
                .as_ref()
                .map_err(String::as_str),
            Err("proxy is off")
        );

        state.proxy_lifecycle.set_global_enabled(true, None);
        let settled_mode = state
            .proxy_lifecycle
            .wait_until_settled(Duration::from_secs(2))
            .await;
        assert_eq!(
            settled_mode,
            crate::daemon::proxy_control::lifecycle::ProxyMode::Off
        );
        assert_eq!(
            state.proxy_lifecycle.last_reason().as_deref(),
            Some("managed_proxy_unavailable")
        );

        handle.shutdown_with_budget(Duration::from_secs(2)).await;
    }

    #[tokio::test]
    async fn side_by_side_legacy_and_generic_packages_provision_on_distinct_grants_and_ports() {
        let temp_home = tempfile::tempdir().expect("tempdir");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(
                temp_home.path(),
                std::fs::Permissions::from_mode(0o700),
            );
        }

        // Install legacy JS proxy under plugins/egregore.proxy/package
        let legacy_pkg = temp_home.path().join("plugins/egregore.proxy/package");
        std::fs::create_dir_all(legacy_pkg.join("bin")).unwrap();
        std::fs::write(
            legacy_pkg.join("package.json"),
            serde_json::to_vec_pretty(&json!({
                "name": PACKAGE_NAME,
                "version": "0.1.0",
                "bin": { "nexus-proxy": "bin/nexus-proxy.mjs" }
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(legacy_pkg.join("bin/nexus-proxy.mjs"), b"#!/usr/bin/env node\n").unwrap();

        // Install generic native proxy under plugins/egregore.proxy.generic/package
        let generic_pkg = temp_home
            .path()
            .join("plugins/egregore.proxy.generic/package");
        std::fs::create_dir_all(generic_pkg.join("bin")).unwrap();
        std::fs::write(
            generic_pkg.join("package.json"),
            serde_json::to_vec_pretty(&json!({
                "name": GENERIC_PACKAGE_NAME,
                "version": "0.2.0",
                "bin": { "nexus-proxy": "bin/nexus-proxy" }
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(
            generic_pkg.join("bin/nexus-proxy"),
            b"\x7fELF native proxy stub",
        )
        .unwrap();

        let store = std::sync::Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &nexus_common::Config::default())
            .with_nexus_home(temp_home.path().to_string_lossy().to_string());

        let leg = ensure_managed_proxy_provisioned_for(&state, ProxySlot::Legacy)
            .await
            .expect("provision legacy")
            .expect("legacy package provisioned");
        let gen_p = ensure_managed_proxy_provisioned_for(&state, ProxySlot::Generic)
            .await
            .expect("provision generic")
            .expect("generic package provisioned");

        assert_eq!(leg.slot, ProxySlot::Legacy);
        assert_eq!(gen_p.slot, ProxySlot::Generic);
        assert_ne!(leg.grant_id, gen_p.grant_id);
        assert_ne!(leg.control_port, gen_p.control_port);
        assert_ne!(leg.model_port, gen_p.model_port);
        assert_ne!(leg.proxy_config_path, gen_p.proxy_config_path);

        // Both active grants exist simultaneously in ProxyState under their distinct plugin IDs.
        let grants = ProxyState::new(&state.store).list_grants().await.unwrap();
        assert!(grants
            .iter()
            .any(|g| g.plugin_id == "egregore.proxy" && g.grant_id == leg.grant_id));
        assert!(grants
            .iter()
            .any(|g| g.plugin_id == "egregore.proxy.generic" && g.grant_id == gen_p.grant_id));
    }

    struct FakeLeaseProbe {
        snapshot: Option<crate::operator_provenance::ProcessSnapshot>,
        exe: Option<PathBuf>,
        start_ticks: Option<u64>,
    }

    impl crate::operator_provenance::ProcessProvenanceProbe for FakeLeaseProbe {
        fn current_euid(&self) -> Option<u32> {
            Some(1000)
        }
        fn inspect_process(
            &self,
            _pid: u32,
        ) -> Result<crate::operator_provenance::ProcessSnapshot, String> {
            self.snapshot
                .clone()
                .ok_or_else(|| "no such process".to_string())
        }
        fn process_exe(&self, _pid: u32) -> Option<PathBuf> {
            self.exe.clone()
        }
        fn process_start_ticks(&self, _pid: u32) -> Option<u64> {
            self.start_ticks
        }
    }

    #[test]
    fn lease_matching_requires_pid_start_time_program_and_config_path() {
        let lease = ManagedProxyLease {
            schema_version: 1,
            slot: "legacy".into(),
            pid: 424242,
            start_ticks: Some(123456),
            program: "/usr/bin/node".into(),
            bin_entry: "/srv/nexus/runtime/proxy-package/bin/nexus-proxy.mjs".into(),
            proxy_config_path: "/srv/nexus/runtime/proxy-supervisor/supervisor-config.json".into(),
            control_port: 4102,
            model_port: 4101,
            recorded_at_ms: 1_700_000_000_000,
        };
        let matching_snapshot = crate::operator_provenance::ProcessSnapshot {
            pid: 424242,
            ppid: Some(1),
            comm: Some("node".into()),
            cmdline: vec![
                "/usr/bin/node".into(),
                "/srv/nexus/runtime/proxy-package/bin/nexus-proxy.mjs".into(),
                "--config".into(),
                "/srv/nexus/runtime/proxy-supervisor/supervisor-config.json".into(),
            ],
            cgroup_text: None,
        };

        // Exact match -> MatchesOwned.
        let ok_probe = FakeLeaseProbe {
            snapshot: Some(matching_snapshot.clone()),
            exe: Some(PathBuf::from("/usr/bin/node")),
            start_ticks: Some(123456),
        };
        assert_eq!(
            lease_matches_live_process(&lease, &ok_probe),
            StaleProxyCheck::MatchesOwned
        );

        // PID reused with different start time -> Mismatch.
        let reused_probe = FakeLeaseProbe {
            snapshot: Some(matching_snapshot.clone()),
            exe: Some(PathBuf::from("/usr/bin/node")),
            start_ticks: Some(999999),
        };
        assert!(matches!(
            lease_matches_live_process(&lease, &reused_probe),
            StaleProxyCheck::Mismatch(ref r) if r.contains("start_ticks_mismatch")
        ));

        // Same interpreter (`node`) but different config path -> Mismatch.
        let mut other_cfg = matching_snapshot.clone();
        other_cfg.cmdline[3] = "/other/home/supervisor-config.json".into();
        let other_cfg_probe = FakeLeaseProbe {
            snapshot: Some(other_cfg),
            exe: Some(PathBuf::from("/usr/bin/node")),
            start_ticks: Some(123456),
        };
        assert!(matches!(
            lease_matches_live_process(&lease, &other_cfg_probe),
            StaleProxyCheck::Mismatch(ref r) if r.contains("config_path_mismatch")
        ));

        // Foreign program -> Mismatch.
        let mut other_prog = matching_snapshot;
        other_prog.comm = Some("python3".into());
        other_prog.cmdline[0] = "/usr/bin/python3".into();
        let other_prog_probe = FakeLeaseProbe {
            snapshot: Some(other_prog),
            exe: Some(PathBuf::from("/usr/bin/python3")),
            start_ticks: Some(123456),
        };
        assert!(matches!(
            lease_matches_live_process(&lease, &other_prog_probe),
            StaleProxyCheck::Mismatch(ref r) if r.contains("program_mismatch")
        ));

        // Gone process -> Gone.
        let gone_probe = FakeLeaseProbe {
            snapshot: None,
            exe: None,
            start_ticks: None,
        };
        assert_eq!(
            lease_matches_live_process(&lease, &gone_probe),
            StaleProxyCheck::Gone
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn reap_stale_managed_proxy_kills_verified_orphan_and_frees_same_port() {
        use crate::operator_provenance::{OsProcessProvenanceProbe, ProcessProvenanceProbe};

        let temp_home = tempfile::tempdir().unwrap();
        let sup_dir = temp_home.path().join("runtime/proxy-supervisor");
        std::fs::create_dir_all(&sup_dir).unwrap();
        let config_path = sup_dir.join("supervisor-config.json");
        std::fs::write(&config_path, b"{}").unwrap();

        // Pick an ephemeral port, release it, and spawn a dummy orphaned child that holds it.
        let probe_sock = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = probe_sock.local_addr().unwrap().port();
        drop(probe_sock);

        let script = format!(
            "import socket, sys, time; s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind(('127.0.0.1', {port})); s.listen(1); print('BOUND', flush=True); time.sleep(30)"
        );
        let mut child = std::process::Command::new("python3")
            .arg("-c")
            .arg(&script)
            .arg("--config")
            .arg(&config_path)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn dummy orphan");

        // Wait until the dummy process binds the port.
        let mut line = String::new();
        let mut stdout = std::io::BufReader::new(child.stdout.take().unwrap());
        std::io::BufRead::read_line(&mut stdout, &mut line).unwrap();
        assert!(line.contains("BOUND"), "expected BOUND, got {line:?}");
        assert!(
            TcpListener::bind(("127.0.0.1", port)).is_err(),
            "orphan should hold port {port}"
        );

        let pid = child.id();
        let start_ticks = OsProcessProvenanceProbe.process_start_ticks(pid);
        let lease = ManagedProxyLease {
            schema_version: 1,
            slot: "legacy".into(),
            pid,
            start_ticks,
            program: "python3".into(),
            bin_entry: "python3".into(),
            proxy_config_path: config_path.to_string_lossy().into_owned(),
            control_port: port.saturating_add(1),
            model_port: port,
            recorded_at_ms: now(),
        };
        write_file_atomic_mode(
            &proxy_lease_path(temp_home.path(), ProxySlot::Legacy),
            &serde_json::to_vec_pretty(&lease).unwrap(),
            0o600,
        )
        .unwrap();

        // First: verify a mismatched start_ticks lease leaves the process alive!
        let mut bad_lease = lease.clone();
        bad_lease.start_ticks = start_ticks.map(|t| t.wrapping_add(777));
        write_file_atomic_mode(
            &proxy_lease_path(temp_home.path(), ProxySlot::Legacy),
            &serde_json::to_vec_pretty(&bad_lease).unwrap(),
            0o600,
        )
        .unwrap();
        assert!(
            !reap_stale_managed_proxy_for(temp_home.path(), ProxySlot::Legacy).await,
            "mismatched start_ticks must NOT reap process"
        );
        assert!(
            child.try_wait().unwrap().is_none(),
            "process must still be alive after mismatched lease"
        );

        // Now write the true matching lease -> reap MUST terminate it and free the exact same port.
        write_file_atomic_mode(
            &proxy_lease_path(temp_home.path(), ProxySlot::Legacy),
            &serde_json::to_vec_pretty(&lease).unwrap(),
            0o600,
        )
        .unwrap();
        let reaped = reap_stale_managed_proxy_for(temp_home.path(), ProxySlot::Legacy).await;
        let _ = child.wait();
        assert!(reaped, "matching orphan lease must be reaped");
        assert!(
            !proxy_lease_path(temp_home.path(), ProxySlot::Legacy).exists(),
            "lease file must be cleared after reap"
        );
        let rebound = TcpListener::bind(("127.0.0.1", port));
        assert!(
            rebound.is_ok(),
            "exact same port {port} must be free immediately after reaping orphan"
        );
    }

    #[test]
    fn check_proxy_ports_available_reports_foreign_port_holder() {
        let holder = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let held_port = holder.local_addr().unwrap().port();
        let free_sock = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let free_port = free_sock.local_addr().unwrap().port();
        drop(free_sock);

        let err = check_proxy_ports_available(free_port, held_port)
            .expect_err("held model port must fail availability check");
        assert_eq!(err.0, held_port);
        assert_eq!(err.1, "model");
        assert!(
            err.2.contains("held by another process"),
            "unexpected conflict message: {}",
            err.2
        );
        drop(holder);
        assert!(check_proxy_ports_available(free_port, held_port).is_ok());
    }

    #[test]
    fn windows_exe_only_process_snapshot_matches_owned_proxy_lease() {
        use crate::operator_provenance::{ProcessProvenanceProbe, ProcessSnapshot};
        use std::path::PathBuf;

        struct FakeWindowsProbe {
            pid: u32,
            start_ticks: u64,
            exe_name: String,
        }

        impl ProcessProvenanceProbe for FakeWindowsProbe {
            fn current_euid(&self) -> Option<u32> {
                None
            }

            fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
                if pid != self.pid {
                    return Err("not found".into());
                }
                Ok(ProcessSnapshot {
                    pid,
                    ppid: Some(1),
                    comm: Some(self.exe_name.clone()),
                    cmdline: vec![self.exe_name.clone()],
                    cgroup_text: None,
                })
            }

            fn process_start_ticks(&self, pid: u32) -> Option<u64> {
                (pid == self.pid).then_some(self.start_ticks)
            }

            fn process_exe(&self, _pid: u32) -> Option<PathBuf> {
                None
            }
        }

        let lease = ManagedProxyLease {
            schema_version: 1,
            slot: "legacy".into(),
            pid: 42424,
            start_ticks: Some(987654321),
            program: r"C:\Program Files\nodejs\node.exe".into(),
            bin_entry: r"C:\Users\owner\.nexus\runtime\proxy\bin\nexus-proxy.mjs".into(),
            proxy_config_path: r"C:\Users\owner\.nexus\runtime\proxy\proxy.config.json".into(),
            control_port: 4199,
            model_port: 4198,
            recorded_at_ms: now(),
        };

        let probe_match = FakeWindowsProbe {
            pid: 42424,
            start_ticks: 987654321,
            exe_name: "node.exe".into(),
        };
        assert_eq!(
            lease_matches_live_process_inner(&lease, &probe_match, true),
            StaleProxyCheck::MatchesOwned,
            "Windows exe-only snapshot with matching start_ticks and program must match owned lease"
        );

        let probe_wrong_ticks = FakeWindowsProbe {
            pid: 42424,
            start_ticks: 111111111,
            exe_name: "node.exe".into(),
        };
        assert!(
            matches!(
                lease_matches_live_process_inner(&lease, &probe_wrong_ticks, true),
                StaleProxyCheck::Mismatch(_)
            ),
            "mismatched start_ticks on Windows must be refused"
        );

        let probe_wrong_exe = FakeWindowsProbe {
            pid: 42424,
            start_ticks: 987654321,
            exe_name: "notepad.exe".into(),
        };
        assert!(
            matches!(
                lease_matches_live_process_inner(&lease, &probe_wrong_exe, true),
                StaleProxyCheck::Mismatch(_)
            ),
            "unrelated executable on Windows must be refused"
        );

        // On non-Windows platforms where full argv is expected, exe-only cmdline without config path is still refused.
        assert_eq!(
            lease_matches_live_process_inner(&lease, &probe_match, false),
            StaleProxyCheck::Mismatch("config_path_mismatch".into())
        );
    }

    #[tokio::test]
    async fn foreign_port_conflict_settles_proxy_lifecycle_to_degraded_immediately() {
        let lifecycle = crate::daemon::proxy_control::lifecycle::ProxyLifecycle::new(true);
        assert_eq!(
            lifecycle.mode(),
            crate::daemon::proxy_control::lifecycle::ProxyMode::Recovering
        );
        let conflict = "proxy control port 4199 is held by another process".to_string();
        lifecycle.mark_degraded(conflict.clone());
        assert_eq!(
            lifecycle.mode(),
            crate::daemon::proxy_control::lifecycle::ProxyMode::Degraded
        );
        assert!(
            lifecycle.is_global_enabled(),
            "degraded port conflict must keep global_enabled=true so supervisor auto-recovers"
        );
        assert_eq!(lifecycle.last_reason().as_deref(), Some(conflict.as_str()));

        let started = std::time::Instant::now();
        let settled = lifecycle.wait_until_settled(Duration::from_secs(5)).await;
        assert_eq!(
            settled,
            crate::daemon::proxy_control::lifecycle::ProxyMode::Degraded
        );
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "wait_until_settled must return immediately once Degraded, took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn stage_runtime_package_normalizes_windows_backslash_relative_paths() {
        let dir = tempfile::tempdir().expect("tempdir");
        let stage_dir = dir.path().join("stage");
        let mut files = BTreeMap::new();
        files.insert(
            "package.json".to_string(),
            br#"{"name":"@egregore/nexus-proxy","version":"0.1.0","bin":{"nexus-proxy":"bin/nexus-proxy.mjs"}}"#.to_vec(),
        );
        files.insert(
            r"bin\nexus-proxy.mjs".to_string(),
            b"#!/usr/bin/env node\nconsole.log('ok');\n".to_vec(),
        );
        files.insert(
            r"src\control-store.mjs".to_string(),
            b"export const ok = true;\n".to_vec(),
        );

        stage_runtime_package(&stage_dir, &files, r"bin\nexus-proxy.mjs")
            .expect("staging must accept Windows backslash relative keys");
        let staged_bin = stage_dir.join("bin").join("nexus-proxy.mjs");
        assert!(staged_bin.is_file(), "staged bin entry must exist on disk");
        assert!(stage_dir.join("src").join("control-store.mjs").is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&staged_bin).unwrap().permissions().mode() & 0o777;
            assert_eq!(
                mode, 0o755,
                "bin entry matched across Windows backslash and POSIX slash must be executable"
            );
        }

        // Source package validation also accepts backslash bin declarations cleanly.
        let src_dir = dir.path().join("source");
        std::fs::create_dir_all(src_dir.join("bin")).unwrap();
        std::fs::write(
            src_dir.join("package.json"),
            r#"{"name":"@egregore/nexus-proxy","version":"0.1.0","bin":{"nexus-proxy":"bin\\nexus-proxy.mjs"}}"#,
        )
        .unwrap();
        std::fs::write(src_dir.join("bin").join("nexus-proxy.mjs"), b"ok").unwrap();
        assert!(is_valid_source_package_dir(&src_dir, ProxySlot::Legacy));
        let (pkg_name, version, bin_rel) = read_package_meta(&src_dir, ProxySlot::Legacy).unwrap();
        assert_eq!(pkg_name, "@egregore/nexus-proxy");
        assert_eq!(version, "0.1.0");
        assert_eq!(bin_rel, "bin/nexus-proxy.mjs");
        assert_eq!(
            select_proxy_bin_entry(&src_dir, "bin/nexus-proxy", None).unwrap(),
            "bin/nexus-proxy"
        );
        assert_eq!(
            select_proxy_bin_entry(&src_dir, "bin/nexus-proxy", Some("js")).unwrap(),
            "bin/nexus-proxy.mjs"
        );

        // Staging under NEXUS_PROXY_IMPL=js must still keep the native binary executable for
        // subsequent stage reuse once NEXUS_PROXY_IMPL=js is unset.
        let mut dual_files = BTreeMap::new();
        dual_files.insert("bin/nexus-proxy.mjs".to_string(), b"#!/usr/bin/env node\n".to_vec());
        dual_files.insert("bin/nexus-proxy".to_string(), b"native".to_vec());
        let dual_stage = dir.path().join("dual-stage");
        stage_runtime_package(&dual_stage, &dual_files, "bin/nexus-proxy.mjs")
            .expect("dual staging succeeds");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let native_path = dual_stage.join("bin").join("nexus-proxy");
            let mode = std::fs::metadata(&native_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o755, "native binary must stay executable when JS is selected");
            let mut non_exec = std::fs::metadata(&native_path).unwrap().permissions();
            non_exec.set_mode(0o644);
            std::fs::set_permissions(&native_path, non_exec).unwrap();
            ensure_staged_bin_executable(&native_path).unwrap();
            let restored = std::fs::metadata(&native_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(restored, 0o755, "stage reuse must restore execute bit on native binary");
        }
    }

    #[test]
    fn ready_timeout_uses_60s_only_for_first_start() {
        assert_eq!(ready_timeout_for_attempt(false), Duration::from_secs(60));
        assert_eq!(ready_timeout_for_attempt(true), Duration::from_secs(10));
    }

    #[tokio::test]
    async fn first_start_stdout_wait_allows_slow_ready_while_restart_stays_bounded() {
        let mut slow_ok = tokio::process::Command::new("node");
        slow_ok
            .args([
                "-e",
                "setTimeout(() => { process.stdout.write(JSON.stringify({status:'ready',modelDeferred:false})+'\\n'); }, 250);",
            ])
            .stdout(Stdio::piped())
            .kill_on_drop(true);
        let mut child_ok = slow_ok.spawn().expect("spawn slow node stub");
        let stdout_ok = child_ok.stdout.take().expect("stdout");
        let (deferred, _) = read_stdout_ready_status(stdout_ok, Duration::from_millis(800))
            .await
            .expect("cold first start must wait without killing a slow live child");
        assert!(!deferred);
        let _ = child_ok.wait().await;

        let mut slow_restart = tokio::process::Command::new("node");
        slow_restart
            .args([
                "-e",
                "setTimeout(() => { process.stdout.write(JSON.stringify({status:'ready',modelDeferred:false})+'\\n'); }, 400);",
            ])
            .stdout(Stdio::piped())
            .kill_on_drop(true);
        let mut child_timeout = slow_restart.spawn().expect("spawn slow restart stub");
        let stdout_timeout = child_timeout.stdout.take().expect("stdout");
        let err = read_stdout_ready_status(stdout_timeout, Duration::from_millis(100))
            .await
            .expect_err("subsequent restart must keep short timeout");
        assert_eq!(err, "timed out waiting for proxy stdout ready line");
        let _ = child_timeout.kill().await;
    }

    #[tokio::test]
    async fn fresh_home_waits_for_own_proxy_token_and_clears_early_token_on_publish() {
        let temp_home = tempfile::tempdir().expect("tempdir");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(
                temp_home.path(),
                std::fs::Permissions::from_mode(0o700),
            );
        }

        let starts_log = temp_home.path().join("starts.log");
        let pkg_dir = temp_home.path().join("plugins/egregore.proxy/package");
        let bin_dir = pkg_dir.join("bin");
        std::fs::create_dir_all(&bin_dir).expect("mkdir package bin");
        std::fs::write(
            pkg_dir.join("package.json"),
            serde_json::to_vec_pretty(&json!({
                "name": PACKAGE_NAME,
                "version": "0.1.0",
                "bin": { "nexus-proxy": "bin/nexus-proxy.mjs" }
            }))
            .unwrap(),
        )
        .expect("write package.json");
        let stub = format!(
            "import fs from 'node:fs';\n\
             fs.appendFileSync({}, String(process.pid) + '|' + (process.env.NEXUS_PLUGIN_DB_TOKEN || '') + '\\n');\n\
             setTimeout(() => process.stdin.resume(), 50);\n\
             setTimeout(() => process.exit(0), 2500);\n",
            serde_json::to_string(&starts_log.to_string_lossy().to_string()).unwrap(),
        );
        std::fs::write(bin_dir.join("nexus-proxy.mjs"), stub.as_bytes())
            .expect("write proxy stub");

        let store = std::sync::Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &nexus_common::Config::default())
            .with_nexus_home(temp_home.path().to_string_lossy().to_string());
        state.plugin_manager.arm_boot_migration_barrier();

        fixture::select_legacy(&state.store).await;
        let handle = spawn_proxy_supervisor(state.clone())
            .await
            .expect("spawn_proxy_supervisor")
            .expect("supervisor handle");

        // While boot migrations are unsettled and no proxy.routing token exists,
        // the supervisor must NOT spawn the proxy child or record any failed start.
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(
            !starts_log.exists(),
            "proxy spawned prematurely before its own plugin migration token arrived"
        );
        assert_eq!(
            state.proxy_lifecycle.mode(),
            crate::daemon::proxy_control::lifecycle::ProxyMode::Recovering
        );
        assert!(
            state.proxy_lifecycle.last_reason().is_none(),
            "waiting for own plugin token must not record a failure reason"
        );

        // Publish only the proxy.routing token while other plugins remain unsettled.
        state
            .plugin_manager
            .publish_early_proxy_routing_token("tok_own_proxy".to_string());
        assert_eq!(
            state
                .plugin_manager
                .db_token_for_capability("proxy.routing")
                .as_deref(),
            Some("tok_own_proxy")
        );

        let deadline = Instant::now() + Duration::from_secs(3);
        let lines = loop {
            if let Ok(text) = std::fs::read_to_string(&starts_log) {
                let collected: Vec<String> =
                    text.lines().map(|l| l.to_string()).collect();
                if !collected.is_empty() {
                    break collected;
                }
            }
            assert!(
                Instant::now() < deadline,
                "proxy did not start promptly after receiving its own migration token"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        assert!(!state.plugin_manager.is_boot_migrations_settled());
        assert_eq!(lines.len(), 1, "expected exactly one start, got {lines:?}");
        assert!(
            lines[0].ends_with("|tok_own_proxy"),
            "proxy did not receive its own migration token: {lines:?}"
        );

        // Confirm publish_snapshot clears the temporary early token.
        state
            .plugin_manager
            .install_test_active_plugins(BTreeMap::new());
        assert!(state
            .plugin_manager
            .db_token_for_capability("proxy.routing")
            .is_none());

        state.plugin_manager.mark_boot_migrations_settled();
        handle.shutdown_with_budget(Duration::from_secs(2)).await;
    }

    #[tokio::test]
    async fn settlement_before_token_read_delivers_final_token_without_recycling() {
        use crate::cli::plugin_registry::{PluginManifest, PluginRequires, PluginTier};
        use crate::daemon::plugin_manager::ActivePluginRuntime;

        let temp_home = tempfile::tempdir().expect("tempdir");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(
                temp_home.path(),
                std::fs::Permissions::from_mode(0o700),
            );
        }

        let starts_log = temp_home.path().join("starts.log");
        let pkg_dir = temp_home.path().join("plugins/egregore.proxy/package");
        let bin_dir = pkg_dir.join("bin");
        std::fs::create_dir_all(&bin_dir).expect("mkdir package bin");
        std::fs::write(
            pkg_dir.join("package.json"),
            serde_json::to_vec_pretty(&json!({
                "name": PACKAGE_NAME,
                "version": "0.1.0",
                "bin": { "nexus-proxy": "bin/nexus-proxy.mjs" }
            }))
            .unwrap(),
        )
        .expect("write package.json");
        let stub = format!(
            "import fs from 'node:fs';\n\
             fs.appendFileSync({}, String(process.pid) + '|' + (process.env.NEXUS_PLUGIN_DB_TOKEN || '') + '\\n');\n\
             setTimeout(() => process.stdin.resume(), 50);\n\
             setTimeout(() => process.exit(0), 2500);\n",
            serde_json::to_string(&starts_log.to_string_lossy().to_string()).unwrap(),
        );
        std::fs::write(bin_dir.join("nexus-proxy.mjs"), stub.as_bytes())
            .expect("write proxy stub");

        let store = std::sync::Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &nexus_common::Config::default())
            .with_nexus_home(temp_home.path().to_string_lossy().to_string());
        state.plugin_manager.arm_boot_migration_barrier();

        let make_active = |tok: &str| {
            let mut active = BTreeMap::new();
            active.insert(
                "proxy".to_string(),
                ActivePluginRuntime {
                    id: "proxy".to_string(),
                    manifest: PluginManifest {
                        schema_version: 2,
                        id: "proxy".to_string(),
                        package: "@egregore/nexus-proxy".to_string(),
                        version: "0.3.0".to_string(),
                        display_name: Some("Proxy".to_string()),
                        summary: None,
                        tier: PluginTier::Standard,
                        cli_subcommand: None,
                        commands: Vec::new(),
                        binary: "bin/nexus-proxy.mjs".to_string(),
                        state_dir: None,
                        requires: PluginRequires::default(),
                        dependencies: Vec::new(),
                        storage: None,
                        provides: Vec::new(),
                        hooks: Vec::new(),
                        lifecycle_states: Vec::new(),
                        lifecycle: Default::default(),
                        capabilities: vec!["proxy.routing".to_string()],
                        files: BTreeMap::new(),
                        provider_protocol: None,
                    },
                    install_dir: pkg_dir.clone(),
                    binary_path: bin_dir.join("nexus-proxy.mjs"),
                    activated_binary: None,
                    state_dir: "proxy-state".to_string(),
                    db_token: Some(tok.to_string()),
                },
            );
            active
        };

        // Deterministic interleaving: publish final snapshot + mark boot settled RIGHT BETWEEN
        // the settlement read and token read. Reading settlement first MUST still observe the
        // final token (never a stale pre-snapshot None).
        state
            .plugin_manager
            .publish_early_proxy_routing_token("tok_early_only".to_string());
        let interleaved = sample_boot_proxy_token_state_with(&state.plugin_manager, || {
            state
                .plugin_manager
                .install_test_active_plugins(make_active("tok_final_atomic"));
            state.plugin_manager.mark_boot_migrations_settled();
        });
        assert_eq!(interleaved, (false, Some("tok_final_atomic".to_string())));
        assert_eq!(
            sample_boot_proxy_token_state(&state.plugin_manager),
            (true, Some("tok_final_atomic".to_string()))
        );

        // And the real supervisor spawns its very first child with `tok_final_atomic` and does not recycle.
        fixture::select_legacy(&state.store).await;
        let handle = spawn_proxy_supervisor(state.clone())
            .await
            .expect("spawn_proxy_supervisor")
            .expect("supervisor handle");

        let deadline = Instant::now() + Duration::from_secs(3);
        let lines = loop {
            if let Ok(text) = std::fs::read_to_string(&starts_log) {
                let collected: Vec<String> = text.lines().map(|l| l.to_string()).collect();
                if !collected.is_empty() {
                    break collected;
                }
            }
            assert!(Instant::now() < deadline, "proxy did not start with final token");
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        let final_lines: Vec<String> = std::fs::read_to_string(&starts_log)
            .unwrap()
            .lines()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            final_lines.len(),
            1,
            "first child must receive final token without recycling, got {final_lines:?} (initial {lines:?})"
        );
        assert!(
            final_lines[0].ends_with("|tok_final_atomic"),
            "expected final token in first child env, got {final_lines:?}"
        );

        handle.shutdown_with_budget(Duration::from_secs(2)).await;
    }

    #[tokio::test]
    async fn generic_provision_failure_shuts_down_legacy_slot_without_fallback() {
        let temp_home = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(
                temp_home.path(),
                std::fs::Permissions::from_mode(0o700),
            );
        }
        let generic_pkg = temp_home
            .path()
            .join("plugins/egregore.proxy.generic/package");
        std::fs::create_dir_all(generic_pkg.join("bin")).unwrap();
        std::fs::write(
            generic_pkg.join("package.json"),
            serde_json::to_vec_pretty(&json!({
                "name": GENERIC_PACKAGE_NAME,
                "version": "0.2.0",
                "bin": { "nexus-proxy": "bin/nexus-proxy" }
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(
            generic_pkg.join("bin/nexus-proxy"),
            b"\x7fELF native proxy stub",
        )
        .unwrap();
        // Trigger a deterministic post-discovery provisioning error (`depth > 8`).
        let mut nested = generic_pkg.join("bin");
        for i in 0..10 {
            nested = nested.join(format!("d{i}"));
        }
        std::fs::create_dir_all(&nested).unwrap();

        let store = std::sync::Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &nexus_common::Config::default())
            .with_nexus_home(temp_home.path().to_string_lossy().to_string());
        // Legacy slot enters the deferred supervisor loop before Generic fails provisioning.
        state
            .proxy_lifecycle_for(ProxySlot::Legacy)
            .set_global_enabled(false, Some("test_deferred_legacy".into()));

        let err = tokio::time::timeout(Duration::from_secs(5), spawn_proxy_supervisor(state.clone()))
            .await
            .expect("spawn_proxy_supervisor must stop and join Legacy instead of hanging")
            .err()
            .expect("Generic provision failure must return Err loudly");
        assert!(
            err.contains("generic proxy slot unavailable")
                && err.contains("no silent fallback to legacy proxy slot")
                && err.contains("proxy package directory nesting exceeds limit"),
            "unexpected error wording: {err}"
        );
        let generic_lc = state.proxy_lifecycle_for(ProxySlot::Generic);
        assert!(!generic_lc.is_global_enabled());
        assert!(
            generic_lc
                .last_reason()
                .as_deref()
                .is_some_and(|r| r.contains("proxy_provision_failed:")
                    && r.contains("proxy package directory nesting exceeds limit")),
            "expected proxy_provision_failed nesting reason, got {:?}",
            generic_lc.last_reason()
        );
    }

    #[test]
    fn stage_layout_discovers_plugins_proxy_over_stale_js_only_and_reports_absent_paths() {
        let stage_root = tempfile::tempdir().unwrap();
        let nexus_home = tempfile::tempdir().unwrap();
        let bin_dir = stage_root.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();

        // Stale JS-only `<stage>/nexus-proxy` must NOT satisfy Generic; it must fall through to
        // `<stage>/plugins/proxy` when that unified bundle carries the native binary.
        let stale_js_dir = stage_root.path().join("nexus-proxy");
        std::fs::create_dir_all(stale_js_dir.join("bin")).unwrap();
        std::fs::write(
            stale_js_dir.join("package.json"),
            serde_json::to_vec_pretty(&json!({
                "name": PACKAGE_NAME,
                "version": "0.1.0",
                "bin": { "nexus-proxy": "bin/nexus-proxy.mjs" }
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(stale_js_dir.join("bin/nexus-proxy.mjs"), b"// js only\n").unwrap();

        let plugins_proxy_dir = stage_root.path().join("plugins/proxy");
        std::fs::create_dir_all(plugins_proxy_dir.join("bin")).unwrap();
        std::fs::write(
            plugins_proxy_dir.join("package.json"),
            serde_json::to_vec_pretty(&json!({
                "name": PACKAGE_NAME,
                "version": "0.1.0",
                "bin": { "nexus-proxy": "bin/nexus-proxy" }
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(
            plugins_proxy_dir
                .join("bin")
                .join(Path::new(native_proxy_bin_rel()).file_name().unwrap()),
            b"\x7fELF native proxy stub",
        )
        .unwrap();
        std::fs::write(
            plugins_proxy_dir.join("bin/nexus-proxy.mjs"),
            b"// rollback js\n",
        )
        .unwrap();

        let expected_plugins_proxy = bin_dir.join("..").join("plugins").join("proxy");
        let expected_stale_js = bin_dir.join("..").join("nexus-proxy");

        let (found_generic, searched_generic) = discover_proxy_package_dir_from_exe_with_report(
            nexus_home.path(),
            Some(&bin_dir),
            ProxySlot::Generic,
            None,
        );
        assert_eq!(found_generic.as_deref(), Some(expected_plugins_proxy.as_path()));
        assert!(
            searched_generic
                .iter()
                .all(|(p, _)| p != &expected_stale_js),
            "plugins/proxy should be checked before stale nexus-proxy: {searched_generic:?}"
        );

        // Removing the native package causes Generic discovery to fail with default mode
        // while listing both stage paths, and succeed explicitly with NEXUS_PROXY_IMPL=js.
        std::fs::remove_dir_all(&plugins_proxy_dir).unwrap();
        let (absent_generic, absent_searched) = discover_proxy_package_dir_from_exe_with_report(
            nexus_home.path(),
            Some(&bin_dir),
            ProxySlot::Generic,
            None,
        );
        assert!(absent_generic.is_none());
        assert!(
            absent_searched.iter().any(|(p, _)| p == &expected_plugins_proxy),
            "expected plugins/proxy candidate in absence report: {absent_searched:?}"
        );
        assert!(
            absent_searched.iter().any(|(p, _)| p == &expected_stale_js),
            "expected nexus-proxy candidate in absence report: {absent_searched:?}"
        );

        let (js_override_found, _) = discover_proxy_package_dir_from_exe_with_report(
            nexus_home.path(),
            Some(&bin_dir),
            ProxySlot::Generic,
            Some("js"),
        );
        assert_eq!(
            js_override_found.as_deref(),
            Some(expected_stale_js.as_path()),
            "NEXUS_PROXY_IMPL=js must allow Generic discovery to accept a JS-only unified package"
        );
    }

    #[test]
    fn unified_staged_proxy_package_routes_generic_to_native_and_legacy_to_js() {
        let temp = tempfile::tempdir().unwrap();
        let pkg_dir = temp.path().join("plugins").join("egregore.proxy").join("package");
        let bin_dir = pkg_dir.join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let native_rel = native_proxy_bin_rel();
        let native_name = Path::new(native_rel).file_name().unwrap();
        std::fs::write(bin_dir.join("nexus-proxy.mjs"), "#!/usr/bin/env node\n").unwrap();
        std::fs::write(
            pkg_dir.join("package.json"),
            serde_json::to_vec(&json!({
                "name": PACKAGE_NAME,
                "version": "0.3.10",
                "bin": { "nexus-proxy": native_rel }
            }))
            .unwrap(),
        )
        .unwrap();

        // JS-only package (native binary missing) must be rejected by Generic and accepted by Legacy.
        assert!(!is_valid_source_package_dir(&pkg_dir, ProxySlot::Generic));
        let js_only_pkg = pkg_dir.join("package.json");
        std::fs::write(
            &js_only_pkg,
            serde_json::to_vec(&json!({
                "name": PACKAGE_NAME,
                "version": "0.3.10",
                "bin": { "nexus-proxy": "bin/nexus-proxy.mjs" }
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(is_valid_source_package_dir(&pkg_dir, ProxySlot::Legacy));
        assert!(!is_valid_source_package_dir(&pkg_dir, ProxySlot::Generic));

        // Adding the native binary makes the same @egregore/nexus-proxy bundle valid for both slots.
        std::fs::write(bin_dir.join(native_name), b"native-stub").unwrap();
        assert!(is_valid_source_package_dir(&pkg_dir, ProxySlot::Generic));
        assert!(is_valid_source_package_dir(&pkg_dir, ProxySlot::Legacy));
        assert_eq!(
            discover_proxy_package_dir_for(temp.path(), ProxySlot::Generic).as_deref(),
            Some(pkg_dir.as_path())
        );
        assert_eq!(
            discover_proxy_package_dir_for(temp.path(), ProxySlot::Legacy).as_deref(),
            Some(pkg_dir.as_path())
        );
        let (_, _, gen_bin) = read_package_meta(&pkg_dir, ProxySlot::Generic).unwrap();
        let (_, _, leg_bin) = read_package_meta(&pkg_dir, ProxySlot::Legacy).unwrap();
        assert_eq!(gen_bin, native_rel);
        assert_eq!(leg_bin, "bin/nexus-proxy.mjs");
    }
}

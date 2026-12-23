//! Zero-config `@egregore/nexus-proxy` auto-provisioning, process supervision, crash recovery,
//! and automatic live route rebinding (`T-1602`).
//!
//! When enabled (default auto mode; disabled via `NEXUS_PROXY_ENABLED=0`), the daemon discovers
//! the `@egregore/nexus-proxy` package, stages a clean owner-private runtime copy, provisions
//! `control.key`, `manifest.json`, `proxy.json`, and the `ProxyState` grant idempotently, spawns
//! `node <pkg>/bin/nexus-proxy.mjs --config <proxy.json>`, verifies Control v1 `health`, restarts
//! on unexpected exit with bounded backoff (`1s -> 2s -> 5s -> 15s`) while rebinding all active
//! agent routes, and terminates cleanly on daemon shutdown.

use std::collections::BTreeMap;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use nexus_common::{new_proxy_opaque_id, now, sha256_hex, ProxyCapability};
use nexus_contracts::{ProxyProtocol, RegisterPlugin, SessionId};
use nexus_store::repos::proxy_state::{ProxyGrantStatus, ProxyState};
use nexus_store::repos::DaemonState;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

use super::discovery::{self, resolve_ready_control};
use super::hmac_signing::{ControlEndpoint, ControlManifest, ModelListenerEndpoint};
use super::policy::proxy_enabled_env;
use crate::daemon::AppState;

const PLUGIN_ID: &str = "egregore.proxy";
const PACKAGE_NAME: &str = "@egregore/nexus-proxy";
const RUNTIME_SUBDIRS: &[&str] = &["bin", "src", "schemas"];
const BACKOFF_STEPS_SECS: &[u64] = &[1, 2, 5, 15];
const HEALTHY_RESET_SECS: u64 = 30;
const STARTUP_READY_TIMEOUT_SECS: u64 = 10;
const UNSAFE_ANCESTOR_RECHECK_SECS: u64 = 30;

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

/// Prepared local runtime configuration for spawning the supervised proxy child.
#[derive(Debug, Clone)]
pub struct ProvisionedProxy {
    pub grant_id: String,
    pub package_root: PathBuf,
    pub bin_entry: PathBuf,
    pub proxy_config_path: PathBuf,
    pub control_port: u16,
    pub model_port: u16,
}

/// Live handle to the supervised `nexus-proxy` child process task.
pub struct ProxySupervisorHandle {
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
    ready_rx: Option<oneshot::Receiver<Result<(), String>>>,
    provisioned: ProvisionedProxy,
}

impl ProxySupervisorHandle {
    /// Provisioned proxy metadata (ports, paths, grant ID).
    pub fn provisioned(&self) -> &ProvisionedProxy {
        &self.provisioned
    }

    /// Wait up to `timeout` for the initial proxy child to report ready and pass Control v1 health.
    pub async fn wait_initial_ready(&mut self, timeout: Duration) -> Result<(), String> {
        let Some(rx) = self.ready_rx.take() else {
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

    /// Request graceful `SIGTERM` shutdown of the supervised proxy child within `budget`.
    pub async fn shutdown_with_budget(mut self, budget: Duration) {
        // SAFE-IGNORE: shutdown receiver may already have exited.
        let _ = self.shutdown_tx.send(true);
        if let Some(mut task) = self.task.take() {
            if budget.is_zero() || tokio::time::timeout(budget, &mut task).await.is_err() {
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
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// Discover a candidate `@egregore/nexus-proxy` package directory on disk.
///
/// Discovery order:
/// 1. `NEXUS_PROXY_PACKAGE_DIR` (explicit override)
/// 2. `<nexus_home>/plugins/egregore.proxy/package`
/// 3. `<current_exe_dir>/../nexus-proxy` (standard Nexus release runtime layout)
/// 4. `<current_exe_dir>/../share/nexus-proxy`
/// 5. `<current_exe_dir>/share/nexus-proxy`
pub fn discover_proxy_package_dir(nexus_home: &Path) -> Option<PathBuf> {
    let mut candidates = Vec::new();
    if let Ok(raw) = std::env::var("NEXUS_PROXY_PACKAGE_DIR") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            candidates.push(PathBuf::from(trimmed));
        }
    }
    candidates.push(nexus_home.join("plugins/egregore.proxy/package"));
    if let Ok(exe) = std::env::current_exe() {
        if let Some(bin_dir) = exe.parent() {
            candidates.push(bin_dir.join("../nexus-proxy"));
            candidates.push(bin_dir.join("../share/nexus-proxy"));
            candidates.push(bin_dir.join("share/nexus-proxy"));
        }
    }
    for candidate in candidates {
        if is_valid_source_package_dir(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn is_valid_source_package_dir(dir: &Path) -> bool {
    let pkg_json_path = dir.join("package.json");
    let Ok(bytes) = std::fs::read(&pkg_json_path) else {
        return false;
    };
    let Ok(val) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return false;
    };
    if val.get("name").and_then(|v| v.as_str()) != Some(PACKAGE_NAME) {
        return false;
    }
    let Some(version) = val.get("version").and_then(|v| v.as_str()) else {
        return false;
    };
    if version.len() > 128 || semver::Version::parse(version).is_err() {
        return false;
    }
    let Some(bin_rel) = val
        .get("bin")
        .and_then(|b| b.get("nexus-proxy"))
        .and_then(|v| v.as_str())
    else {
        return false;
    };
    dir.join(bin_rel).is_file()
}

fn read_package_meta(dir: &Path) -> Result<(String, String), String> {
    let bytes = std::fs::read(dir.join("package.json"))
        .map_err(|e| format!("read package.json: {e}"))?;
    let val: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|e| format!("parse package.json: {e}"))?;
    if val.get("name").and_then(|v| v.as_str()) != Some(PACKAGE_NAME) {
        return Err("unexpected package name".into());
    }
    let version = val
        .get("version")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "missing package version".to_string())?
        .to_string();
    let bin_rel = val
        .get("bin")
        .and_then(|b| b.get("nexus-proxy"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| "missing bin.nexus-proxy".to_string())?
        .to_string();
    Ok((version, bin_rel))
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
            let rel = path
                .strip_prefix(base)
                .map_err(|e| format!("strip prefix: {e}"))?
                .to_str()
                .ok_or_else(|| "non-utf8 path in proxy package".to_string())?
                .to_string();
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

#[cfg(not(unix))]
fn ensure_dir_mode(path: &Path, _mode: u32) -> Result<(), String> {
    std::fs::create_dir_all(path).map_err(|e| format!("create_dir_all {}: {e}", path.display()))
}

#[cfg(unix)]
fn ensure_home_not_group_world_writable(home: &Path) {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    if let Ok(meta) = std::fs::symlink_metadata(home) {
        if meta.is_dir() && meta.uid() == unsafe { libc::geteuid() } && (meta.mode() & 0o022) != 0 {
            let clean = (meta.mode() & 0o7777) & !0o022;
            // SAFE-IGNORE: best-effort tightening of group/world write bits on existing NEXUS_HOME.
            let _ = std::fs::set_permissions(home, std::fs::Permissions::from_mode(clean));
        }
    }
}

#[cfg(not(unix))]
fn ensure_home_not_group_world_writable(_home: &Path) {}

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
    if stage_dir.exists() {
        std::fs::remove_dir_all(stage_dir)
            .map_err(|e| format!("remove old stage dir {}: {e}", stage_dir.display()))?;
    }
    ensure_dir_mode(stage_dir, 0o755)?;
    for (rel, bytes) in files {
        let dest = stage_dir.join(rel);
        if let Some(parent) = dest.parent() {
            let mut cur = stage_dir.to_path_buf();
            if let Ok(rel_parent) = parent.strip_prefix(stage_dir) {
                for comp in rel_parent.components() {
                    cur.push(comp);
                    ensure_dir_mode(&cur, 0o755)?;
                }
            }
        }
        let mode = if rel == bin_rel { 0o755 } else { 0o644 };
        write_file_atomic_mode(&dest, bytes, mode)?;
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

fn allocate_or_reuse_loopback_ports(
    prev_control: Option<u16>,
    prev_model: Option<u16>,
) -> Result<(u16, u16), String> {
    let parse_override = |var: &str| -> Option<u16> {
        std::env::var(var)
            .ok()
            .and_then(|s| s.trim().parse::<u16>().ok())
            .filter(|&p| p > 0)
    };
    let control_override = parse_override("NEXUS_PROXY_CONTROL_PORT");
    let model_override = parse_override("NEXUS_PROXY_MODEL_PORT");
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
    let bytes = serde_json::to_vec_pretty(&payload)
        .map_err(|e| format!("serialize proxy supervisor config: {e}"))?;
    write_file_atomic_mode(proxy_config_path, &bytes, 0o600)
}

/// Idempotently provision a daemon-managed `@egregore/nexus-proxy` installation when no external
/// operator registration owns `egregore.proxy`.
///
/// Returns `Ok(None)` when proxy auto-mode is disabled, no package is discovered on disk, or an
/// external operator registration/revocation exists.
pub async fn ensure_managed_proxy_provisioned(
    state: &AppState,
) -> Result<Option<ProvisionedProxy>, String> {
    if !proxy_enabled_env() {
        return Ok(None);
    }
    let nexus_home_raw = state.nexus_home_path().to_path_buf();
    let Some(source_pkg) = discover_proxy_package_dir(&nexus_home_raw) else {
        tracing::info!(
            target: "nexus::proxy",
            event = "proxy.supervisor.package_absent",
            "no @egregore/nexus-proxy package discovered; skipping zero-config proxy startup"
        );
        return Ok(None);
    };

    std::fs::create_dir_all(&nexus_home_raw)
        .map_err(|e| format!("create nexus_home {}: {e}", nexus_home_raw.display()))?;
    ensure_home_not_group_world_writable(&nexus_home_raw);
    let nexus_home = std::fs::canonicalize(&nexus_home_raw)
        .map_err(|e| format!("canonicalize nexus_home: {e}"))?;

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
    ensure_home_not_group_world_writable(&nexus_home);
    ensure_home_not_group_world_writable(&runtime_dir);
    let sup_dir = runtime_dir.join("proxy-supervisor");
    let state_dir = runtime_dir.join("proxy-state");
    let stage_dir = runtime_dir.join("proxy-package");
    let marker_path = sup_dir.join("managed.json");
    let manifest_path = sup_dir.join("manifest.json");
    let daemon_endpoint_path = nexus_home.join("daemon-ipc-endpoint.json");

    let (pkg_version, bin_rel) = read_package_meta(&source_pkg)?;
    let source_files = collect_source_runtime_files(&source_pkg)?;
    let source_digest = compute_files_digest(&source_files);

    let existing_marker: Option<ManagedProxyMarker> = std::fs::read(&marker_path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok());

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
        .filter(|g| g.plugin_id == PLUGIN_ID)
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
                "existing operator-registered egregore.proxy grant detected; supervisor will not overwrite it"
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
            // Refresh daemonEndpointPath inside proxy.json in case nexus_home changed layout.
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
            )?;
            let bin_entry = PathBuf::from(&marker.staged_package_root).join(&bin_rel);
            return Ok(Some(ProvisionedProxy {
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
                "egregore.proxy registration was revoked by operator; skipping auto-provisioning"
            );
            return Ok(None);
        }
    }

    ensure_dir_mode(&runtime_dir, 0o700)?;
    ensure_dir_mode(&sup_dir, 0o700)?;
    ensure_dir_mode(&state_dir, 0o700)?;
    ensure_dir_mode(&nexus_home.join("plugins"), 0o700)?;
    ensure_dir_mode(&nexus_home.join("plugins/egregore.proxy"), 0o700)?;
    ensure_dir_mode(&nexus_home.join("plugins/egregore.proxy/grants"), 0o700)?;

    stage_runtime_package(&stage_dir, &source_files, &bin_rel)?;
    let prev_ports = existing_marker
        .as_ref()
        .map(|m| (Some(m.control_port), Some(m.model_port)))
        .unwrap_or((None, None));
    let (control_port, model_port) =
        allocate_or_reuse_loopback_ports(prev_ports.0, prev_ports.1)?;

    let protocols = all_supported_protocols();
    let manifest = ControlManifest {
        plugin_interface: 1,
        id: PLUGIN_ID.to_string(),
        package: PACKAGE_NAME.to_string(),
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
                        let bin_entry = stage_dir.join(&bin_rel);
                        tracing::info!(
                            target: "nexus::proxy",
                            event = "proxy.supervisor.upgraded_in_place",
                            grant_id = %active.grant_id,
                            control_port,
                            model_port,
                            "upgraded managed @egregore/nexus-proxy in place preserving grant, model port, and route state"
                        );
                        return Ok(Some(ProvisionedProxy {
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
    let grant_dir = nexus_home
        .join("plugins/egregore.proxy/grants")
        .join(&grant_id);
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

    let bin_entry = stage_dir.join(&bin_rel);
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

/// Spawn the daemon-owned `ProxySupervisor` if a `@egregore/nexus-proxy` package is available and
/// enabled. Returns `Ok(None)` when disabled, absent, or managed externally by an operator.
pub async fn spawn_proxy_supervisor(
    state: AppState,
) -> Result<Option<ProxySupervisorHandle>, String> {
    let Some(provisioned) = ensure_managed_proxy_provisioned(&state).await? else {
        return Ok(None);
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (ready_tx, ready_rx) = oneshot::channel();
    let sup_provisioned = provisioned.clone();

    // Signal that the proxy supervisor is now spawning so the revive readiness clock starts
    // strictly after proxy spawn (never during earlier plugin `on-enable` hooks).
    state.mark_proxy_boot_spawned();
    let task = tokio::spawn(async move {
        run_supervisor_loop(state, sup_provisioned, shutdown_rx, Some(ready_tx)).await;
    });

    Ok(Some(ProxySupervisorHandle {
        shutdown_tx,
        task: Some(task),
        ready_rx: Some(ready_rx),
        provisioned,
    }))
}

/// Configure the managed `@egregore/nexus-proxy` child process environment with `NEXUS_HOME` and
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
    provisioned: ProvisionedProxy,
    mut shutdown_rx: watch::Receiver<bool>,
    mut initial_ready_tx: Option<oneshot::Sender<Result<(), String>>>,
) {
    struct ProxyReadyClearGuard<'a>(&'a AppState);
    impl Drop for ProxyReadyClearGuard<'_> {
        fn drop(&mut self) {
            self.0.plugin_runtime.set_proxy_routing_endpoint(None);
        }
    }
    let _clear_proxy_ready_on_exit = ProxyReadyClearGuard(&state);
    state.plugin_runtime.set_proxy_routing_endpoint(None);

    let mut lifecycle_gen_rx = state.plugin_manager.subscribe_lifecycle_generation();
    let mut backoff_idx = 0usize;
    let mut is_restart = false;
    let mut last_preflight_diag: Option<String> = None;

    loop {
        if *shutdown_rx.borrow() {
            state.plugin_runtime.set_proxy_routing_endpoint(None);
            if let Some(tx) = initial_ready_tx.take() {
                // SAFE-IGNORE: caller may have dropped wait_initial_ready receiver after timeout.
                let _ = tx.send(Err("proxy supervisor shutting down".into()));
            }
            return;
        }

        // Pre-flight check ancestor & leaf directory permissions before spawning node so an
        // unsafe parent dir (e.g. Linux umask 0002 `0775`) surfaces an exact remediation once
        // and waits cleanly instead of crash-looping on opaque `proxy_unavailable`.
        if let Some(diag) = diagnose_proxy_supervisor_paths(
            state.nexus_home_path(),
            Some(&provisioned.proxy_config_path),
        ) {
            state.plugin_runtime.set_proxy_routing_endpoint(None);
            let summary = diag.summary();
            if last_preflight_diag.as_deref() != Some(summary.as_str()) {
                tracing::error!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.unsafe_ancestor",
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
            if !sleep_or_shutdown(&mut shutdown_rx, preflight_recheck_duration()).await {
                return;
            }
            continue;
        }
        if last_preflight_diag.take().is_some() {
            tracing::info!(
                target: "nexus::proxy",
                event = "proxy.supervisor.ancestor_remediated",
                "proxy ancestor directory permissions are now safe; resuming @egregore/nexus-proxy startup"
            );
            backoff_idx = 0;
        }

        // Snapshot lifecycle generation before reading the live capability token so any concurrent
        // hot enable/upgrade/disable marks `lifecycle_gen_rx` changed for the select loop below.
        let _ = lifecycle_gen_rx.borrow_and_update();
        let spawned_plugin_token = state
            .plugin_manager
            .db_token_for_capability("proxy.routing");
        if spawned_plugin_token.is_none() {
            tracing::warn!(
                target: "nexus::proxy",
                event = "proxy.supervisor.missing_plugin_token",
                is_restart,
                "spawning @egregore/nexus-proxy without NEXUS_PLUGIN_DB_TOKEN (no active proxy.routing plugin DB credential)"
            );
        }

        let started_at = Instant::now();
        let node_bin = resolve_node_binary();
        let mut cmd = Command::new(&node_bin);
        cmd.arg(&provisioned.bin_entry)
            .arg("--config")
            .arg(&provisioned.proxy_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        configure_proxy_child_env(
            &mut cmd,
            state.nexus_home_path(),
            spawned_plugin_token.as_deref(),
        );

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(error) => {
                state.plugin_runtime.set_proxy_routing_endpoint(None);
                let msg = format!("failed to spawn {node_bin}: {error}");
                tracing::warn!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.spawn_failed",
                    %error,
                    node_bin = %node_bin,
                    "failed to spawn @egregore/nexus-proxy child"
                );
                if let Some(tx) = initial_ready_tx.take() {
                    // SAFE-IGNORE: caller may have dropped wait_initial_ready receiver after timeout.
                    let _ = tx.send(Err(msg));
                }
                if !sleep_or_shutdown(&mut shutdown_rx, backoff_duration(&mut backoff_idx)).await {
                    return;
                }
                continue;
            }
        };

        let child_pid = child.id();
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

        let ready_res = match child.stdout.take() {
            Some(stdout) => wait_for_child_ready_and_health(&state, stdout).await,
            None => Err("proxy child stdout not piped".into()),
        };

        if ready_res.is_ok() {
            tracing::info!(
                target: "nexus::proxy",
                event = "proxy.supervisor.ready",
                pid = ?child_pid,
                control_port = provisioned.control_port,
                model_port = provisioned.model_port,
                is_restart,
                "@egregore/nexus-proxy is ready and authenticated"
            );
            if is_restart {
                rebind_active_routes_after_proxy_restart(&state).await;
            }
            state.plugin_runtime.set_proxy_routing_endpoint(Some(format!(
                "http://127.0.0.1:{}",
                provisioned.model_port
            )));
            if let Some(tx) = initial_ready_tx.take() {
                // SAFE-IGNORE: caller may have dropped wait_initial_ready receiver.
                let _ = tx.send(Ok(()));
            }
        } else {
            state.plugin_runtime.set_proxy_routing_endpoint(None);
            let err_reason = ready_res.unwrap_err();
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
                pid = ?child_pid,
                reason = %detail,
                "@egregore/nexus-proxy failed startup readiness or health check; terminating child"
            );
            terminate_child_gracefully(&mut child, Duration::from_secs(2)).await;
            if let Some(tx) = initial_ready_tx.take() {
                // SAFE-IGNORE: caller may have dropped wait_initial_ready receiver after timeout.
                let _ = tx.send(Err(detail));
            }
            is_restart = true;
            if !sleep_or_shutdown(&mut shutdown_rx, backoff_duration(&mut backoff_idx)).await {
                return;
            }
            continue;
        }

        let mut watch_lifecycle = true;
        loop {
            tokio::select! {
                status = child.wait() => {
                    state.plugin_runtime.set_proxy_routing_endpoint(None);
                    if *shutdown_rx.borrow() {
                        return;
                    }
                    let ran_secs = started_at.elapsed().as_secs();
                    if ran_secs >= HEALTHY_RESET_SECS {
                        backoff_idx = 0;
                    }
                    tracing::warn!(
                        target: "nexus::proxy",
                        event = "proxy.supervisor.exited",
                        pid = ?child_pid,
                        status = ?status,
                        ran_secs,
                        "@egregore/nexus-proxy exited unexpectedly; scheduling restart"
                    );
                    is_restart = true;
                    if !sleep_or_shutdown(&mut shutdown_rx, backoff_duration(&mut backoff_idx)).await {
                        return;
                    }
                    break;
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
                        state.plugin_runtime.set_proxy_routing_endpoint(None);
                        tracing::info!(
                            target: "nexus::proxy",
                            event = "proxy.supervisor.token_rotated",
                            pid = ?child_pid,
                            has_new_token = current_token.is_some(),
                            "proxy.routing plugin DB token changed; recycling managed @egregore/nexus-proxy child"
                        );
                        terminate_child_gracefully(&mut child, Duration::from_secs(2)).await;
                        backoff_idx = 0;
                        is_restart = true;
                        break;
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        state.plugin_runtime.set_proxy_routing_endpoint(None);
                        tracing::info!(
                            target: "nexus::proxy",
                            event = "proxy.supervisor.stopping",
                            pid = ?child_pid,
                            "stopping supervised @egregore/nexus-proxy child"
                        );
                        terminate_child_gracefully(&mut child, Duration::from_secs(2)).await;
                        return;
                    }
                }
            }
        }
    }
}

fn backoff_duration(idx: &mut usize) -> Duration {
    let secs = BACKOFF_STEPS_SECS[(*idx).min(BACKOFF_STEPS_SECS.len().saturating_sub(1))];
    if *idx + 1 < BACKOFF_STEPS_SECS.len() {
        *idx += 1;
    }
    Duration::from_secs(secs)
}

async fn sleep_or_shutdown(shutdown_rx: &mut watch::Receiver<bool>, delay: Duration) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(delay) => !*shutdown_rx.borrow(),
        _ = shutdown_rx.changed() => !*shutdown_rx.borrow(),
    }
}

async fn wait_for_child_ready_and_health(
    state: &AppState,
    stdout: tokio::process::ChildStdout,
) -> Result<(), String> {
    let mut lines = BufReader::new(stdout).lines();
    let deadline = Duration::from_secs(STARTUP_READY_TIMEOUT_SECS);
    let read_res = tokio::time::timeout(deadline, async {
        while let Ok(Some(line)) = lines.next_line().await {
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(&line) {
                if val.get("status").and_then(|v| v.as_str()) == Some("ready") {
                    return Ok(());
                }
            }
        }
        Err("proxy child exited stdout before printing ready status".to_string())
    })
    .await;

    match read_res {
        Ok(Ok(())) => {}
        Ok(Err(e)) => return Err(e),
        Err(_) => return Err("timed out waiting for proxy stdout ready line".to_string()),
    }

    // Keep draining stdout so the child never blocks on a full stdout pipe.
    tokio::spawn(async move {
        while let Ok(Some(_)) = lines.next_line().await {}
    });

    resolve_ready_control(state)
        .await
        .map(|_| ())
        .map_err(|e| format!("resolve_ready_control failed: {:?}: {}", e.code, e.message))
}

async fn terminate_child_gracefully(child: &mut tokio::process::Child, grace: Duration) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // SAFETY: sending SIGTERM to our own child PID.
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGTERM);
        }
    }
    if tokio::time::timeout(grace, child.wait()).await.is_err() {
        // SAFE-IGNORE: child may have exited between grace timeout and SIGKILL.
        let _ = child.kill().await;
        // SAFE-IGNORE: best-effort reap after SIGKILL during shutdown.
        let _ = child.wait().await;
    }
}

/// Rebind every currently active agent proxy route against the newly restarted `nexus-proxy`
/// instance so running headless and headed agents continue forwarding with their standing
/// instructions intact.
pub async fn rebind_active_routes_after_proxy_restart(state: &AppState) -> usize {
    let Some(supervisor) = state.pty_supervisor() else {
        return 0;
    };
    let mut rebound = 0usize;

    for sid in supervisor.active_claude_proxy_sessions() {
        match super::claude_route::rebind_claude_proxy_route_on_restart(state, &sid.0).await {
            Ok(route) => {
                supervisor.attach_claude_proxy_route(sid, route);
                rebound += 1;
            }
            Err(error) => {
                tracing::warn!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.rebind_failed",
                    harness = "claude",
                    session_id = %sid.0,
                    reason = %error.message,
                    "failed to rebind active Claude proxy route after proxy restart"
                );
            }
        }
    }

    for sid in supervisor.active_codex_proxy_sessions() {
        match super::codex_route::rebind_codex_proxy_route_on_restart(state, &sid.0).await {
            Ok(route) => {
                supervisor.attach_codex_proxy_route(sid, route);
                rebound += 1;
            }
            Err(error) => {
                tracing::warn!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.rebind_failed",
                    harness = "codex",
                    session_id = %sid.0,
                    reason = %error.message,
                    "failed to rebind active Codex proxy route after proxy restart"
                );
            }
        }
    }

    for sid in supervisor.active_agy_proxy_sessions() {
        match super::agy_route::rebind_agy_proxy_route_on_restart(state, &sid.0).await {
            Ok(route) => {
                supervisor.attach_agy_proxy_route(sid, route);
                rebound += 1;
            }
            Err(error) => {
                tracing::warn!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.rebind_failed",
                    harness = "agy",
                    session_id = %sid.0,
                    reason = %error.message,
                    "failed to rebind active Antigravity proxy route after proxy restart"
                );
            }
        }
    }

    for sid in supervisor.active_opencode_proxy_sessions() {
        match super::opencode_route::rebind_opencode_proxy_route_on_restart(state, &sid.0).await {
            Ok(route) => {
                supervisor.attach_opencode_proxy_route(sid, route);
                rebound += 1;
            }
            Err(error) => {
                tracing::warn!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.rebind_failed",
                    harness = "opencode",
                    session_id = %sid.0,
                    reason = %error.message,
                    "failed to rebind active OpenCode proxy route after proxy restart"
                );
            }
        }
    }

    for sid in supervisor.active_hermes_proxy_sessions() {
        match super::hermes_route::rebind_hermes_proxy_route_on_restart(state, &sid.0).await {
            Ok(route) => {
                supervisor.attach_hermes_proxy_route(sid, route);
                rebound += 1;
            }
            Err(error) => {
                tracing::warn!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.rebind_failed",
                    harness = "hermes",
                    session_id = %sid.0,
                    reason = %error.message,
                    "failed to rebind active Hermes proxy route after proxy restart"
                );
            }
        }
    }

    for sid in supervisor.active_pi_proxy_sessions() {
        match super::pi_route::rebind_pi_proxy_route_on_restart(state, &sid.0).await {
            Ok(route) => {
                supervisor.attach_pi_proxy_route(sid, route);
                rebound += 1;
            }
            Err(error) => {
                tracing::warn!(
                    target: "nexus::proxy",
                    event = "proxy.supervisor.rebind_failed",
                    harness = "pi",
                    session_id = %sid.0,
                    reason = %error.message,
                    "failed to rebind active Pi proxy route after proxy restart"
                );
            }
        }
    }

    if rebound > 0 {
        tracing::info!(
            target: "nexus::proxy",
            event = "proxy.supervisor.rebound_routes",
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
}

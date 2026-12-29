//! Cross-`NEXUS_HOME` isolation guards (T-1943).
//!
//! Prevents a second `nexus daemon run` started against a copied `nexus.db` (e.g. a benchmark or
//! test harness with a different `NEXUS_HOME`) from:
//! - Reading another `NEXUS_HOME`'s proxy control key and advancing the live proxy's `highest_epoch`.
//! - Reviving or signalling another `NEXUS_HOME`'s active runtimes / PIDs.
//! - Colliding with another `NEXUS_HOME`'s live terminal sockets.

use std::path::{Component, Path, PathBuf};

use nexus_common::now;
use nexus_store::repos::proxy_state::{ProxyGrantRecord, ProxyGrantStatus, ProxyState};
use nexus_store::repos::{AgentRuntimes, DaemonState};
use nexus_store::Store;

/// Lexically normalize a path and canonicalize its deepest existing ancestor so symlinked
/// prefixes (e.g. `/var` -> `/private/var`) compare consistently even for not-yet-created paths.
pub fn resolve_path_for_boundary(path: &Path) -> PathBuf {
    if let Ok(canonical) = std::fs::canonicalize(path) {
        return nexus_common::strip_windows_verbatim_path(&canonical);
    }
    let mut existing = path.to_path_buf();
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name() else {
            break;
        };
        tail.push(name.to_os_string());
        if !existing.pop() {
            break;
        }
    }
    let mut base = std::fs::canonicalize(&existing)
        .map(|canonical| nexus_common::strip_windows_verbatim_path(&canonical))
        .unwrap_or_else(|_| nexus_common::strip_windows_verbatim_path(&existing));
    for part in tail.into_iter().rev() {
        base.push(part);
    }
    normalize_lexical(&base)
}

fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Returns `true` iff `candidate` resolves inside `nexus_home`.
pub fn path_is_within_home(candidate: &Path, nexus_home: &Path) -> bool {
    if !candidate.is_absolute() {
        return false;
    }
    let resolved_home = resolve_path_for_boundary(nexus_home);
    let resolved_candidate = resolve_path_for_boundary(candidate);
    resolved_candidate.starts_with(&resolved_home)
}

/// Returns `true` iff every filesystem path referenced by `grant` (`control_secret_path`,
/// `installation.package_root`, `installation.manifest_path`) lies strictly inside `nexus_home`.
pub fn grant_belongs_to_nexus_home(grant: &ProxyGrantRecord, nexus_home: &Path) -> bool {
    if !path_is_within_home(Path::new(&grant.control_secret_path), nexus_home) {
        return false;
    }
    if let Some(inst) = grant.installation.as_ref() {
        if !path_is_within_home(Path::new(&inst.package_root), nexus_home) {
            return false;
        }
        if !path_is_within_home(Path::new(&inst.manifest_path), nexus_home) {
            return false;
        }
    }
    true
}

/// Inspect `store` and `nexus_home` at daemon startup (BEFORE `reap_runtime_process_ledger`,
/// `set_boot_epoch`/`core_epoch`, proxy supervision, or startup revive).
///
/// Refuses startup with an actionable error if:
/// 1. Any active `proxy_grants_state` entry points to a `control_secret_path`, `package_root`,
///    or `manifest_path` outside `nexus_home`.
/// 2. `daemon_state["nexus_home_owner"]` records a different `NEXUS_HOME` AND the DB still holds
///    un-scrubbed active/PID runtimes or active proxy grants.
/// 3. Any `terminal-endpoints/*.json` manifest under `nexus_home` points to a live socket outside
///    this `NEXUS_HOME`'s terminal socket namespace.
///
/// On a clean pass, records `daemon_state["nexus_home_owner"] = canonical(nexus_home)`.
pub async fn enforce_daemon_home_isolation(store: &Store, nexus_home: &Path) -> Result<(), String> {
    let canonical_home = resolve_path_for_boundary(nexus_home);
    let canonical_home_str = canonical_home.to_string_lossy().into_owned();
    let mut violations: Vec<String> = Vec::new();

    // 1. Check active proxy grants for paths outside this NEXUS_HOME.
    let grants = ProxyState::new(store)
        .list_grants()
        .await
        .map_err(|e| format!("failed to inspect proxy grants during home isolation check: {e}"))?;
    let active_grants: Vec<_> = grants
        .into_iter()
        .filter(|g| matches!(g.status, ProxyGrantStatus::Active {}))
        .collect();
    for grant in &active_grants {
        if !grant_belongs_to_nexus_home(grant, &canonical_home) {
            violations.push(format!(
                "active proxy grant '{}' references control_secret_path '{}' or installation outside NEXUS_HOME '{}'",
                grant.grant_id, grant.control_secret_path, canonical_home_str
            ));
        }
    }

    // 2. Check recorded nexus_home_owner against current NEXUS_HOME.
    let daemon_state = DaemonState::new(store);
    let mut foreign_owner_recorded = false;
    if let Some(recorded_owner) = daemon_state
        .nexus_home_owner()
        .await
        .map_err(|e| format!("failed to read nexus_home_owner: {e}"))?
    {
        let resolved_owner = resolve_path_for_boundary(Path::new(&recorded_owner));
        if resolved_owner != canonical_home {
            foreign_owner_recorded = true;
            let active_runtimes = AgentRuntimes::new(store)
                .list_active_or_pid_runtime_ids()
                .await
                .map_err(|e| {
                    format!("failed to list active runtimes for home isolation check: {e}")
                })?;
            if !active_runtimes.is_empty() {
                violations.push(format!(
                    "nexus.db belongs to NEXUS_HOME '{}' and still has {} un-scrubbed active/PID runtime(s) (e.g. {})",
                    resolved_owner.display(),
                    active_runtimes.len(),
                    active_runtimes[0]
                ));
            }
            if !active_grants.is_empty() && violations.is_empty() {
                violations.push(format!(
                    "nexus.db belongs to NEXUS_HOME '{}' and still has {} active proxy grant(s)",
                    resolved_owner.display(),
                    active_grants.len()
                ));
            }
        }
    }

    // 3. Check terminal-endpoints manifests for live foreign sockets.
    let endpoints_dir = canonical_home.join("terminal-endpoints");
    if let Ok(entries) = std::fs::read_dir(&endpoints_dir) {
        let own_hash = super::terminal_socket::terminal_socket_home_hash(&canonical_home);
        let own_tmp_prefix = format!("nexus-t-{own_hash}-");
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("json") {
                continue;
            }
            let Ok(raw) = std::fs::read_to_string(&path) else {
                continue;
            };
            let Ok(json) = serde_json::from_str::<serde_json::Value>(&raw) else {
                continue;
            };
            let Some(sock_str) = json.get("path").and_then(|v| v.as_str()) else {
                continue;
            };
            let sock_path = Path::new(sock_str);
            let file_name = sock_path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            let within_home = path_is_within_home(sock_path, &canonical_home);
            let matches_own_hash = file_name.starts_with(&own_tmp_prefix);
            if within_home || matches_own_hash || !sock_path.exists() {
                continue;
            }
            // Legacy pre-T-1943 `/tmp/nexus-terminal-<sid>.sock` files remain on disk after an
            // unclean shutdown (`SIGKILL`) on the same home. Only treat a legacy unscoped socket as
            // a conflict if a listener is actively answering on it (or if the DB owner is foreign).
            let is_legacy_unscoped = file_name.starts_with("nexus-terminal-");
            let conflict = if is_legacy_unscoped && !foreign_owner_recorded {
                #[cfg(unix)]
                {
                    std::os::unix::net::UnixStream::connect(sock_path).is_ok()
                }
                #[cfg(not(unix))]
                {
                    true
                }
            } else {
                true
            };
            if conflict {
                violations.push(format!(
                    "terminal endpoint '{}' points to live foreign socket '{}'",
                    path.display(),
                    sock_str
                ));
            }
        }
    }

    if !violations.is_empty() {
        let joined = violations.join("\n- ");
        tracing::error!(
            target: "nexus::daemon",
            event = "daemon.home_isolation.refused",
            outcome = "fail",
            nexus_home = %canonical_home_str,
            violation_count = violations.len(),
            "refusing to start daemon against un-scrubbed state from another NEXUS_HOME"
        );
        return Err(format!(
            "Refusing to start nexus daemon for NEXUS_HOME '{}': nexus.db or runtime state belongs to another NEXUS_HOME and has not been scrubbed:\n- {}\nScrub foreign proxy grants, active runtimes/PIDs, and terminal endpoints before starting against a copied DB.",
            canonical_home_str, joined
        ));
    }

    daemon_state
        .set_nexus_home_owner(&canonical_home_str, now())
        .await
        .map_err(|e| format!("failed to persist nexus_home_owner: {e}"))?;
    Ok(())
}

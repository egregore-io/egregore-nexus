//! Harness-agnostic role-delivery broker.
//!
//! Persists or clears a session's resolved [`LaunchConfig`] snapshot and delegates per-harness
//! artifact synchronization and capability reporting through the shared [`Harness`] registry.

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use nexus_contracts::{
    ApplyLaunchConfigResponse, ContractError, HarnessId, LaunchConfig, LaunchSkillSpec,
    RoleDeliveryCapabilityReport, SessionId,
};
use serde::{Deserialize, Serialize};

use crate::daemon::launch_config::{
    launch_config_snapshot_path, load_launch_config_snapshot, remove_launch_config_snapshot,
    save_launch_config_snapshot,
};

/// Shared per-session synchronization and monotonic generation fence for launch-config snapshots,
/// on-disk role artifacts, and applied-baseline tracking.
pub(crate) struct SessionLaunchConfigState {
    pub(crate) lock: Mutex<()>,
    pub(crate) generation: AtomicU64,
}

pub(crate) fn session_launch_config_state(
    nexus_home: &Path,
    session: &SessionId,
) -> Arc<SessionLaunchConfigState> {
    static STATES: OnceLock<Mutex<HashMap<(PathBuf, String), Arc<SessionLaunchConfigState>>>> =
        OnceLock::new();
    let table = STATES.get_or_init(|| Mutex::new(HashMap::new()));
    let key = (nexus_home.to_path_buf(), session.0.clone());
    let mut guard = table.lock().unwrap_or_else(|e| e.into_inner());
    Arc::clone(guard.entry(key).or_insert_with(|| {
        Arc::new(SessionLaunchConfigState {
            lock: Mutex::new(()),
            generation: AtomicU64::new(0),
        })
    }))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct AppliedLaunchConfigRecord {
    pub(crate) config: Option<LaunchConfig>,
}

fn applied_baseline_path(nexus_home: &Path, session: &SessionId) -> std::io::Result<PathBuf> {
    let snap = launch_config_snapshot_path(nexus_home, session)?;
    let file_name = snap.file_name().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "invalid session snapshot path",
        )
    })?;
    Ok(nexus_home
        .join("launch-configs")
        .join("applied")
        .join(file_name))
}

pub(crate) fn load_applied_baseline_locked(
    nexus_home: &Path,
    session: &SessionId,
) -> std::io::Result<Option<AppliedLaunchConfigRecord>> {
    let path = applied_baseline_path(nexus_home, session)?;
    let meta = match std::fs::symlink_metadata(&path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "applied launch-config baseline is not a regular file",
        ));
    }
    let raw = std::fs::read_to_string(&path)?;
    let rec: AppliedLaunchConfigRecord = serde_json::from_str(&raw)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    Ok(Some(rec))
}

pub(crate) fn save_applied_baseline_locked(
    nexus_home: &Path,
    session: &SessionId,
    config: Option<&LaunchConfig>,
) -> std::io::Result<()> {
    let path = applied_baseline_path(nexus_home, session)?;
    let dir = path.parent().ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "missing parent directory")
    })?;
    std::fs::create_dir_all(dir)?;
    let dir_meta = std::fs::symlink_metadata(dir)?;
    if dir_meta.file_type().is_symlink() || !dir_meta.file_type().is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "applied launch-config directory is not a regular directory",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700));
    }
    let payload = serde_json::to_vec(&AppliedLaunchConfigRecord {
        config: config.cloned(),
    })
    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let tmp_name = format!(
        ".{}.tmp.{}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("applied"),
        std::process::id()
    );
    let tmp_path = dir.join(tmp_name);
    let mut file = {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        opts.open(&tmp_path)?
    };
    file.write_all(&payload)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp_path, &path)?;
    Ok(())
}

pub(crate) fn remove_applied_baseline_locked(
    nexus_home: &Path,
    session: &SessionId,
) -> std::io::Result<()> {
    let path = applied_baseline_path(nexus_home, session)?;
    match std::fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Record the [`LaunchConfig`] that a session runtime actually booted with (on spawn, resume, or
/// restart), clearing any pending restart state for fields now active in the live process.
pub fn mark_session_launch_config_applied(
    nexus_home: &Path,
    session: &SessionId,
    config: Option<&LaunchConfig>,
) -> std::io::Result<()> {
    let state = session_launch_config_state(nexus_home, session);
    let _guard = state.lock.lock().unwrap_or_else(|e| e.into_inner());
    save_applied_baseline_locked(nexus_home, session, config)
}

/// Commit a confirmed process respawn's live applied baseline using the exact snapshot recorded
/// at spawn read time (`load_launch_config_snapshot_for_spawn`), falling back to `fallback` only
/// if the spawn path did not read a snapshot from disk.
pub fn commit_spawned_launch_config(
    nexus_home: &Path,
    session: &SessionId,
    fallback: Option<&LaunchConfig>,
) -> std::io::Result<()> {
    let state = session_launch_config_state(nexus_home, session);
    let _guard = state.lock.lock().unwrap_or_else(|e| e.into_inner());
    let consumed = crate::daemon::launch_config::take_spawn_launch_config_read(nexus_home, session);
    let effective = match consumed {
        Some(ref snap) => snap.as_ref(),
        None => fallback,
    };
    save_applied_baseline_locked(nexus_home, session, effective)
}

/// Read the session's persisted launch-config snapshot under the per-session lock.
pub(crate) fn read_session_launch_config_locked(
    nexus_home: &Path,
    session: &SessionId,
) -> std::io::Result<Option<LaunchConfig>> {
    let state = session_launch_config_state(nexus_home, session);
    let _guard = state.lock.lock().unwrap_or_else(|e| e.into_inner());
    load_launch_config_snapshot(nexus_home, session)
}

/// Read-only inspection of whether the local Nexus MCP Hub enforces deny-all grants.
pub fn detect_mcp_hub_deny_enforced(nexus_home: &Path) -> Option<bool> {
    let grants_path = nexus_home.join("mcp-hub").join("grants.json");
    let meta = std::fs::symlink_metadata(&grants_path).ok()?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return None;
    }
    let raw = std::fs::read_to_string(&grants_path).ok()?;
    let doc: serde_json::Value = serde_json::from_str(&raw).ok()?;
    doc.get("enforceDenyAll").and_then(|v| v.as_bool())
}

fn resolve_contract(harness: &str) -> &'static dyn nexus_harness_core::Harness {
    let trimmed = harness.trim();
    let parsed = HarnessId::new(trimmed.to_ascii_lowercase())
        .unwrap_or_else(|_| HarnessId::new("other").expect("other is a valid harness id"));
    crate::harness_registry::harness_registry_by_id(&parsed)
}

/// Produce an honest, harness-specific capability report by delegating to the registered harness
/// contract.
pub fn capability_report_for_harness(
    harness: &str,
    mode: &str,
    live_update_applied: bool,
    hub_enforced: Option<bool>,
) -> RoleDeliveryCapabilityReport {
    resolve_contract(harness).role_delivery_capabilities(mode, live_update_applied, hub_enforced)
}

fn has_unapplied_non_artifact_changes(
    previous: Option<&LaunchConfig>,
    effective: Option<&LaunchConfig>,
) -> bool {
    let prev_settings = previous.and_then(|c| c.settings.as_ref());
    let next_settings = effective.and_then(|c| c.settings.as_ref());
    if prev_settings != next_settings {
        return true;
    }
    let prev_mcp = previous.map(|c| &c.mcp_servers).filter(|m| !m.is_empty());
    let next_mcp = effective.map(|c| &c.mcp_servers).filter(|m| !m.is_empty());
    if prev_mcp != next_mcp {
        return true;
    }
    let prev_grants = previous.map(|c| c.hub_grants.as_slice()).unwrap_or(&[]);
    let next_grants = effective.map(|c| c.hub_grants.as_slice()).unwrap_or(&[]);
    prev_grants != next_grants
}

/// Persist (or clear) a session's [`LaunchConfig`] snapshot and synchronize its harness-specific
/// on-disk role artifacts through the unified harness contract registry.
///
/// Operations for the same `(nexus_home, session)` are serialized. Snapshot read failures fail
/// closed instead of assuming an empty prior state. If on-disk artifact synchronization fails,
/// both the previous snapshot and the previous on-disk artifacts are restored and any rollback
/// error is surfaced in the returned [`ContractError`].
///
/// `live_update_applied` is reported true only when the session runtime is currently live
/// (`session_live == true`), the harness contract reports live artifact delivery, AND no
/// non-artifact launch fields (`settings`, `mcpServers`, `hubGrants`) changed.
pub fn apply_session_launch_config(
    nexus_home: &Path,
    session: &SessionId,
    harness: &str,
    mode: &str,
    config: Option<&LaunchConfig>,
    session_live: bool,
) -> Result<ApplyLaunchConfigResponse, ContractError> {
    let effective = match config {
        Some(cfg) if !cfg.is_empty() => {
            cfg.validate(&[]).map_err(|msg| ContractError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: msg,
            })?;
            Some(cfg)
        }
        Some(_) | None => None,
    };

    let state = session_launch_config_state(nexus_home, session);
    let _guard = state.lock.lock().unwrap_or_else(|e| e.into_inner());

    let previous = load_launch_config_snapshot(nexus_home, session).map_err(|e| ContractError {
        code: nexus_contracts::codes::INTERNAL_ERROR,
        message: format!("read existing session launch config: {e}"),
    })?;

    let applied_baseline = if session_live {
        match load_applied_baseline_locked(nexus_home, session).map_err(|e| ContractError {
            code: nexus_contracts::codes::INTERNAL_ERROR,
            message: format!("read applied session launch config baseline: {e}"),
        })? {
            Some(record) => record.config,
            None => {
                // First live update on an already-running session: pin the pre-update snapshot as
                // what the running process booted with until a relaunch commits a newer baseline.
                save_applied_baseline_locked(nexus_home, session, previous.as_ref()).map_err(
                    |e| ContractError {
                        code: nexus_contracts::codes::INTERNAL_ERROR,
                        message: format!("persist applied session launch config baseline: {e}"),
                    },
                )?;
                previous.clone()
            }
        }
    } else {
        None
    };

    let persist_res = match effective {
        Some(cfg) => save_launch_config_snapshot(nexus_home, session, cfg).map(|_| ()),
        None => remove_launch_config_snapshot(nexus_home, session),
    };
    persist_res.map_err(|e| ContractError {
        code: nexus_contracts::codes::INTERNAL_ERROR,
        message: format!("persist session launch config: {e}"),
    })?;

    let instructions = effective.and_then(|c| c.instructions.as_ref());
    let skills: &[LaunchSkillSpec] = effective.map(|c| c.skills.as_slice()).unwrap_or(&[]);
    let contract = resolve_contract(harness);

    let synced_live = match contract.sync_role_launch_artifacts(
        nexus_home,
        session,
        mode,
        instructions,
        skills,
    ) {
        Ok(live) => {
            state.generation.fetch_add(1, Ordering::SeqCst);
            live
        }
        Err(err) => {
            let mut rollback_errors: Vec<String> = Vec::new();
            let snap_restore = match previous.as_ref() {
                Some(prev) => save_launch_config_snapshot(nexus_home, session, prev).map(|_| ()),
                None => remove_launch_config_snapshot(nexus_home, session),
            };
            if let Err(snap_err) = snap_restore {
                rollback_errors.push(format!("snapshot restore failed: {snap_err}"));
            }
            let prev_instructions = previous.as_ref().and_then(|c| c.instructions.as_ref());
            let prev_skills: &[LaunchSkillSpec] = previous
                .as_ref()
                .map(|c| c.skills.as_slice())
                .unwrap_or(&[]);
            if let Err(file_err) = contract.sync_role_launch_artifacts(
                nexus_home,
                session,
                mode,
                prev_instructions,
                prev_skills,
            ) {
                rollback_errors.push(format!("artifact restore failed: {file_err}"));
            }
            if !rollback_errors.is_empty() {
                state.generation.fetch_add(1, Ordering::SeqCst);
            }
            let message = if rollback_errors.is_empty() {
                format!("apply session role artifacts: {err}")
            } else {
                format!(
                    "apply session role artifacts: {err}; rollback incomplete: {}",
                    rollback_errors.join("; ")
                )
            };
            return Err(ContractError {
                code: nexus_contracts::codes::INTERNAL_ERROR,
                message,
            });
        }
    };

    let unapplied_non_artifact =
        session_live && has_unapplied_non_artifact_changes(applied_baseline.as_ref(), effective);
    let live_applied = session_live && synced_live && !unapplied_non_artifact;

    let hub_enforced = detect_mcp_hub_deny_enforced(nexus_home);
    let mut report = contract.role_delivery_capabilities(mode, live_applied, hub_enforced);
    if unapplied_non_artifact {
        report.live_update_applied = false;
        report.restart_required = true;
        report.limitations.push(
            "Launch settings, custom MCP servers, or MCP Hub grant changes are saved in the session snapshot and require a session restart to take effect."
                .to_string(),
        );
    } else if !session_live {
        report.live_update_applied = false;
        report.restart_required = true;
    }

    Ok(ApplyLaunchConfigResponse {
        session_id: session.clone(),
        applied: true,
        role_id: instructions.and_then(|i| i.role_id.clone()),
        project_id: instructions.and_then(|i| i.project_id.clone()),
        report,
    })
}

//! Per-runtime launch configuration broker (`T-1103`): snapshot persistence re-exported from
//! [`nexus_common::launch_config`] plus MCP Hub grant sync and fail-closed pre-spawn orchestration.

use std::path::{Path, PathBuf};

use nexus_contracts::{ContractError, LaunchConfig, LaunchGrantEffect, SessionId};

pub use nexus_common::launch_config::{
    launch_config_snapshot_path, load_launch_config_snapshot, remove_launch_config_snapshot,
    save_launch_config_snapshot,
};

/// RAII rollback guard for a persisted per-runtime [`LaunchConfig`] snapshot (`T-1103`).
///
/// Unless [`Self::commit`] is called once the launch or resume succeeds, dropping this guard
/// restores any previous snapshot (or removes the newly created snapshot if none existed) so
/// grant-sync or spawn failures never leak stale launch config snapshots on disk.
#[derive(Debug)]
pub struct LaunchConfigSnapshotGuard {
    nexus_home: PathBuf,
    session: SessionId,
    previous: Option<LaunchConfig>,
    armed: bool,
}

impl LaunchConfigSnapshotGuard {
    /// Construct an armed rollback guard for an already-persisted snapshot.
    pub fn new_armed(
        nexus_home: &Path,
        session: &SessionId,
        previous: Option<LaunchConfig>,
    ) -> Self {
        Self {
            nexus_home: nexus_home.to_path_buf(),
            session: session.clone(),
            previous,
            armed: true,
        }
    }

    /// Disarm rollback once the launch or resume has committed.
    pub fn commit(&mut self) {
        self.armed = false;
    }

    /// Explicitly restore the previous snapshot (or delete the newly created snapshot).
    pub fn rollback(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        match &self.previous {
            Some(prev) => {
                let _ = save_launch_config_snapshot(&self.nexus_home, &self.session, prev);
            }
            None => {
                let _ = remove_launch_config_snapshot(&self.nexus_home, &self.session);
            }
        }
    }
}

impl Drop for LaunchConfigSnapshotGuard {
    fn drop(&mut self) {
        self.rollback();
    }
}

/// Sync resolved `hub_grants` from a [`LaunchConfig`] to the live `nexus-mcp-hub` service for
/// immutable `agent_id` before launching the harness. Fails closed if the Hub rejects a grant.
pub async fn sync_launch_config_hub_grants(
    nexus_home: &Path,
    agent_id: &str,
    config: &LaunchConfig,
) -> Result<(), ContractError> {
    if config.hub_grants.is_empty() {
        return Ok(());
    }
    for grant in &config.hub_grants {
        let effect = match grant.effect {
            LaunchGrantEffect::Allow => nexus_mcp_hub::grants::GrantEffect::Allow,
            LaunchGrantEffect::Deny => nexus_mcp_hub::grants::GrantEffect::Deny,
        };
        let req = nexus_mcp_hub::grants::SetGrantRequest {
            agent_id: agent_id.to_string(),
            target: grant.target.clone(),
            effect,
            actor: "launch-config".to_string(),
            note: Some("T-1103 launchConfig sync".to_string()),
            expected_revision: None,
        };
        let _ = crate::daemon::mcp_hub_client::hub_set_grant(nexus_home, &req).await?;
    }
    Ok(())
}

/// Validate, atomically persist (`0600`), and sync MCP Hub grants for a resolved per-agent
/// [`LaunchConfig`] strictly before spawning or resuming a harness runtime.
///
/// Returns an armed [`LaunchConfigSnapshotGuard`]; if grant sync fails, the snapshot is rolled
/// back immediately before returning `Err`. Callers must call `guard.commit()` once spawn/resume
/// succeeds so spawn failures also roll back cleanly.
pub async fn apply_launch_config_before_spawn(
    nexus_home: &Path,
    session: &SessionId,
    agent_id: &str,
    config: &LaunchConfig,
) -> Result<LaunchConfigSnapshotGuard, ContractError> {
    config
        .validate(&[])
        .map_err(|msg| ContractError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: msg,
        })?;
    let previous = load_launch_config_snapshot(nexus_home, session).ok().flatten();
    save_launch_config_snapshot(nexus_home, session, config).map_err(|e| ContractError {
        code: nexus_contracts::codes::INTERNAL_ERROR,
        message: format!("persist launch config snapshot: {e}"),
    })?;
    let mut guard = LaunchConfigSnapshotGuard {
        nexus_home: nexus_home.to_path_buf(),
        session: session.clone(),
        previous,
        armed: true,
    };
    if let Err(err) = sync_launch_config_hub_grants(nexus_home, agent_id, config).await {
        guard.rollback();
        return Err(err);
    }
    Ok(guard)
}

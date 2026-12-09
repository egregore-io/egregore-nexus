//! Per-runtime launch configuration broker (`T-1103`): snapshot persistence re-exported from
//! [`nexus_common::launch_config`] plus MCP Hub grant sync and fail-closed pre-spawn orchestration.

use std::path::Path;

use nexus_contracts::{ContractError, LaunchConfig, LaunchGrantEffect, SessionId};

pub use nexus_common::launch_config::{
    launch_config_snapshot_path, load_launch_config_snapshot, remove_launch_config_snapshot,
    save_launch_config_snapshot,
};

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
pub async fn apply_launch_config_before_spawn(
    nexus_home: &Path,
    session: &SessionId,
    agent_id: &str,
    config: &LaunchConfig,
) -> Result<(), ContractError> {
    config
        .validate(&[])
        .map_err(|msg| ContractError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: msg,
        })?;
    save_launch_config_snapshot(nexus_home, session, config).map_err(|e| ContractError {
        code: nexus_contracts::codes::INTERNAL_ERROR,
        message: format!("persist launch config snapshot: {e}"),
    })?;
    sync_launch_config_hub_grants(nexus_home, agent_id, config).await?;
    Ok(())
}

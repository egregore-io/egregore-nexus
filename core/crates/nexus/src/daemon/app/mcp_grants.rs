//! Daemon-owned MCP Hub access grant operations (T-921).
//!
//! Enforces strict local-human-operator-only authority (`locality == Local`, `tier == Admin`,
//! `agent_id.is_none()`), resolves agent targets to immutable `agent_id`s, and synchronizes
//! mutations against the live `nexus-mcp-hub` control API (or atomically edits `grants.json`
//! under exclusive `hub.lock` when no hub process is running).

use std::collections::HashMap;
use std::path::Path;

use nexus_contracts::{
    codes, Caller, ContractError, Locality, McpGrantAuditEntry, McpGrantAuditRequest,
    McpGrantAuditResponse, McpGrantEffect, McpGrantEffectiveProvider, McpGrantEffectiveRequest,
    McpGrantEffectiveResponse, McpGrantEffectiveTool, McpGrantEntry, McpGrantListRequest,
    McpGrantListResponse, McpGrantMutationResponse, McpGrantResetRequest, McpGrantResetResponse,
    McpGrantSetRequest, Tier,
};
use nexus_mcp_hub::grants::{
    DefaultGrantPolicy, GrantAuditEntry, GrantAuditOp, GrantEffect, GrantEntry, GrantStore,
    GrantTarget, ResetGrantsRequest, SetGrantRequest, MAX_GRANT_AUDIT_ENTRIES,
};
use nexus_mcp_hub::types::{CallerOrigin, HubError};
use nexus_store::repos::{AgentRef, Agents};

use crate::cli::commands::mcp_hub::StateDirLock;
use crate::daemon::mcp_hub_client;

use super::AppState;

/// Strict local human owner check matching T-924 / Gateway ACL R4:
/// remote Admins and Admin-tier agents are refused.
pub(crate) fn require_local_human_operator(caller: &Caller) -> Result<(), ContractError> {
    if caller.tier != Tier::Admin
        || caller.locality != Locality::Local
        || caller.agent_id.is_some()
    {
        return Err(ContractError {
            code: codes::FORBIDDEN,
            message: "MCP access grants require a local human operator".into(),
        });
    }
    Ok(())
}

impl AppState {
    /// T-1296: MCP grants are operator authority. The local human operator, or a privileged
    /// agent (local admin-tier agent with its own credential). Remote Admins stay refused.
    pub(crate) async fn require_mcp_grant_operator(
        &self,
        caller: &Caller,
    ) -> Result<(), ContractError> {
        if require_local_human_operator(caller).is_ok()
            || self.caller_is_admin_agent(caller).await?
        {
            return Ok(());
        }
        Err(ContractError {
            code: codes::FORBIDDEN,
            message: "MCP access grants require local operator authority".into(),
        })
    }
}

fn actor_label(caller: &Caller) -> String {
    format!("operator:{}:{}", caller.project, caller.name)
}

fn to_hub_effect(effect: McpGrantEffect) -> GrantEffect {
    match effect {
        McpGrantEffect::Allow => GrantEffect::Allow,
        McpGrantEffect::Deny => GrantEffect::Deny,
    }
}

fn from_hub_effect(effect: GrantEffect) -> McpGrantEffect {
    match effect {
        GrantEffect::Allow => McpGrantEffect::Allow,
        GrantEffect::Deny => McpGrantEffect::Deny,
    }
}

fn default_policy_str(policy: DefaultGrantPolicy) -> String {
    match policy {
        DefaultGrantPolicy::AllowLocal => "allow_local".into(),
        DefaultGrantPolicy::DenyAll => "deny_all".into(),
    }
}

fn audit_op_str(op: GrantAuditOp) -> String {
    match op {
        GrantAuditOp::Grant => "grant".into(),
        GrantAuditOp::Revoke => "revoke".into(),
        GrantAuditOp::Reset => "reset".into(),
    }
}

fn map_hub_err(err: HubError) -> ContractError {
    let code = match &err {
        HubError::InvalidIdentifier(_) | HubError::InvalidArguments(_) => codes::INVALID_PARAMS,
        HubError::Conflict(_) => codes::CONFLICT,
        HubError::PermissionDenied(_) => codes::FORBIDDEN,
        _ => codes::INTERNAL_ERROR,
    };
    ContractError {
        code,
        message: err.to_string(),
    }
}

fn map_entry(e: GrantEntry, names: &HashMap<String, String>) -> McpGrantEntry {
    let agent_name = names.get(&e.agent_id).cloned();
    McpGrantEntry {
        agent_id: e.agent_id,
        agent_name,
        target: e.target,
        effect: from_hub_effect(e.effect),
        updated_at: e.updated_at,
        updated_by: e.updated_by,
        note: e.note,
    }
}

fn map_audit_entry(e: GrantAuditEntry, names: &HashMap<String, String>) -> McpGrantAuditEntry {
    let agent_name = names.get(&e.agent_id).cloned();
    McpGrantAuditEntry {
        revision: e.revision,
        at: e.at,
        actor: e.actor,
        op: audit_op_str(e.op),
        agent_id: e.agent_id,
        agent_name,
        target: e.target,
        effect: e.effect.map(from_hub_effect),
        removed_count: e.removed_count.map(|n| n as u32),
        note: e.note,
    }
}

impl AppState {
    async fn agent_name_map(&self) -> HashMap<String, String> {
        let Ok(rows) = Agents::new(&self.store).list(None, true).await else {
            return HashMap::new();
        };
        let mut map = HashMap::with_capacity(rows.len());
        for row in rows {
            if let Some(name) = row.name {
                map.insert(row.agent_id, name);
            }
        }
        map
    }

    async fn resolve_grant_agent(
        &self,
        caller: &Caller,
        raw: &str,
    ) -> Result<(String, Option<String>), ContractError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "agent target must not be empty".into(),
            });
        }
        let agent_ref = AgentRef::parse(trimmed);
        let row = Agents::new(&self.store)
            .resolve_ref_case_insensitive(&caller.project, &agent_ref, true)
            .await
            .map_err(|err| err.to_contract_error())?;
        Ok((row.agent_id, row.name))
    }

    fn acquire_offline_hub_store(&self) -> Result<(StateDirLock, GrantStore), ContractError> {
        let state_dir = Path::new(&self.nexus_home).join("mcp-hub");
        let lock = StateDirLock::try_acquire(&state_dir).map_err(|err| ContractError {
            code: codes::INTERNAL_ERROR,
            message: format!(
                "MCP hub state directory '{}' is busy without hub.json; refusing out-of-band grant access: {err}",
                state_dir.display()
            ),
        })?;
        let store = GrantStore::from_file(state_dir.join("grants.json")).map_err(map_hub_err)?;
        Ok((lock, store))
    }

    /// Set an explicit per-agent MCP grant (`Allow`) or revocation (`Deny`).
    pub async fn mcp_hub_set_grant(
        &self,
        caller: &Caller,
        req: McpGrantSetRequest,
        effect: McpGrantEffect,
    ) -> Result<McpGrantMutationResponse, ContractError> {
        self.require_mcp_grant_operator(caller).await?;
        let canonical_target = GrantTarget::parse(&req.target)
            .map_err(map_hub_err)?
            .canonical();
        let (agent_id, agent_name) = self.resolve_grant_agent(caller, &req.agent).await?;
        let hub_req = SetGrantRequest {
            agent_id: agent_id.clone(),
            target: canonical_target,
            effect: to_hub_effect(effect),
            actor: actor_label(caller),
            note: req.note,
            expected_revision: req.expected_revision,
        };
        let nexus_home = Path::new(&self.nexus_home);
        let res = match mcp_hub_client::hub_set_grant(nexus_home, &hub_req).await? {
            Some(live) => live,
            None => {
                let (_lock, store) = self.acquire_offline_hub_store()?;
                store.set_grant(hub_req).map_err(map_hub_err)?
            }
        };
        let mut names = HashMap::new();
        if let Some(name) = agent_name {
            names.insert(agent_id, name);
        }
        Ok(McpGrantMutationResponse {
            revision: res.revision,
            entry: map_entry(res.entry, &names),
            changed: res.changed,
        })
    }

    /// Clear explicit per-agent MCP override(s), returning the agent to the default policy.
    pub async fn mcp_hub_reset_grants(
        &self,
        caller: &Caller,
        req: McpGrantResetRequest,
    ) -> Result<McpGrantResetResponse, ContractError> {
        self.require_mcp_grant_operator(caller).await?;
        let target = match req.target.as_deref() {
            Some(raw) if !raw.trim().is_empty() => {
                Some(GrantTarget::parse(raw).map_err(map_hub_err)?.canonical())
            }
            _ => None,
        };
        let (agent_id, agent_name) = self.resolve_grant_agent(caller, &req.agent).await?;
        let hub_req = ResetGrantsRequest {
            agent_id: agent_id.clone(),
            target,
            actor: actor_label(caller),
            expected_revision: req.expected_revision,
        };
        let nexus_home = Path::new(&self.nexus_home);
        let res = match mcp_hub_client::hub_reset_grants(nexus_home, &hub_req).await? {
            Some(live) => live,
            None => {
                let (_lock, store) = self.acquire_offline_hub_store()?;
                store.reset_grants(hub_req).map_err(map_hub_err)?
            }
        };
        Ok(McpGrantResetResponse {
            revision: res.revision,
            agent_id,
            agent_name,
            removed_count: res.removed_count as u32,
        })
    }

    /// List Nexus-owned per-agent MCP grants, optionally filtered by agent and/or provider.
    pub async fn mcp_hub_list_grants(
        &self,
        caller: &Caller,
        req: McpGrantListRequest,
    ) -> Result<McpGrantListResponse, ContractError> {
        self.require_mcp_grant_operator(caller).await?;
        let agent_id = match req.agent.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw) => Some(self.resolve_grant_agent(caller, raw).await?.0),
            None => None,
        };
        let provider = match req
            .provider
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => match GrantTarget::parse(raw).map_err(map_hub_err)? {
                GrantTarget::Provider(p) => Some(p),
                _ => {
                    return Err(ContractError {
                        code: codes::INVALID_PARAMS,
                        message: format!(
                            "provider filter '{raw}' must be a valid provider identifier"
                        ),
                    });
                }
            },
            None => None,
        };
        let nexus_home = Path::new(&self.nexus_home);
        let snap = match mcp_hub_client::hub_list_grants(
            nexus_home,
            agent_id.as_deref(),
            provider.as_deref(),
        )
        .await?
        {
            Some(live) => live,
            None => {
                let (_lock, store) = self.acquire_offline_hub_store()?;
                store.list(agent_id.as_deref(), provider.as_deref())
            }
        };
        let names = self.agent_name_map().await;
        Ok(McpGrantListResponse {
            revision: snap.revision,
            default_policy: default_policy_str(snap.default_policy),
            updated_at: snap.updated_at,
            grants: snap
                .grants
                .into_iter()
                .map(|g| map_entry(g, &names))
                .collect(),
        })
    }

    /// Explain effective MCP access for one agent across all registered hub providers/tools.
    pub async fn mcp_hub_effective_grants(
        &self,
        caller: &Caller,
        req: McpGrantEffectiveRequest,
    ) -> Result<McpGrantEffectiveResponse, ContractError> {
        self.require_mcp_grant_operator(caller).await?;
        let (agent_id, agent_name) = self.resolve_grant_agent(caller, &req.agent).await?;
        let nexus_home = Path::new(&self.nexus_home);
        let mut names = HashMap::new();
        if let Some(ref name) = agent_name {
            names.insert(agent_id.clone(), name.clone());
        }
        match mcp_hub_client::hub_effective_grants(nexus_home, &agent_id).await? {
            Some(report) => Ok(McpGrantEffectiveResponse {
                revision: report.revision,
                agent_id: report.agent_id,
                agent_name,
                origin: match report.origin {
                    CallerOrigin::Local => "local".into(),
                    CallerOrigin::Remote => "remote".into(),
                },
                default_policy: default_policy_str(report.default_policy),
                overrides: report
                    .overrides
                    .into_iter()
                    .map(|g| map_entry(g, &names))
                    .collect(),
                providers: report
                    .providers
                    .into_iter()
                    .map(|p| McpGrantEffectiveProvider {
                        provider_id: p.provider_id,
                        display_name: p.display_name,
                        online: p.online,
                        allowed: p.allowed,
                        effect: from_hub_effect(p.effect),
                        reason: p.reason,
                        matched_target: p.matched_target,
                        is_override: p.is_override,
                        tools: p
                            .tools
                            .into_iter()
                            .map(|t| McpGrantEffectiveTool {
                                tool_id: t.tool_id,
                                wire_name: t.wire_name,
                                allowed: t.allowed,
                                effect: from_hub_effect(t.effect),
                                reason: t.reason,
                                matched_target: t.matched_target,
                                is_override: t.is_override,
                            })
                            .collect(),
                    })
                    .collect(),
            }),
            None => {
                let (_lock, store) = self.acquire_offline_hub_store()?;
                let snap = store.list(Some(&agent_id), None);
                Ok(McpGrantEffectiveResponse {
                    revision: snap.revision,
                    agent_id,
                    agent_name,
                    origin: "local".into(),
                    default_policy: default_policy_str(snap.default_policy),
                    overrides: snap
                        .grants
                        .into_iter()
                        .map(|g| map_entry(g, &names))
                        .collect(),
                    providers: Vec::new(),
                })
            }
        }
    }

    /// Return recent audit records for Nexus-owned MCP grant mutations.
    pub async fn mcp_hub_grants_audit(
        &self,
        caller: &Caller,
        req: McpGrantAuditRequest,
    ) -> Result<McpGrantAuditResponse, ContractError> {
        self.require_mcp_grant_operator(caller).await?;
        let limit = req.limit.unwrap_or(50) as usize;
        if limit == 0 || limit > MAX_GRANT_AUDIT_ENTRIES {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: format!("limit must be between 1 and {MAX_GRANT_AUDIT_ENTRIES}"),
            });
        }
        let nexus_home = Path::new(&self.nexus_home);
        let (revision, entries) = match mcp_hub_client::hub_grants_audit(nexus_home, limit).await? {
            Some(live) => (live.revision, live.entries),
            None => {
                let (_lock, store) = self.acquire_offline_hub_store()?;
                store.audit(limit)
            }
        };
        let names = self.agent_name_map().await;
        Ok(McpGrantAuditResponse {
            revision,
            entries: entries
                .into_iter()
                .map(|e| map_audit_entry(e, &names))
                .collect(),
        })
    }
}

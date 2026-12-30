//! Daemon-owned MCP Hub access grant operations (T-921 / T-1923 Slice 1).
//!
//! Enforces strict local operator authority, resolves agent targets to immutable `agent_id`s, and
//! dispatches grant operations strictly through plugin IPC (`PluginRuntime::dispatch_mcp_hub_control`
//! -> `mcp.hub.control` worker, falling back to `mcp_hub_client::call_hub_control` over `hub.sock`
//! / verified plugin binary `--plugin-rpc`). Zero HTTP control API, zero `nexus-mcp-hub` crate
//! coupling, zero direct access to hub files.

use std::collections::HashMap;
use std::path::Path;

use nexus_contracts::{
    codes, Caller, ContractError, LaunchGrantEffect, Locality, McpGrantAuditEntry,
    McpGrantAuditRequest, McpGrantAuditResponse, McpGrantEffect, McpGrantEffectiveProvider,
    McpGrantEffectiveRequest, McpGrantEffectiveResponse, McpGrantEffectiveTool, McpGrantEntry,
    McpGrantGlobalProvider, McpGrantGlobalResponse, McpGrantGlobalTool, McpGrantListRequest,
    McpGrantListResponse, McpGrantMigrateAuthorityRequest, McpGrantMigrateAuthorityResponse,
    McpGrantMutationResponse, McpGrantResetRequest, McpGrantResetResponse,
    McpGrantSetGlobalRequest, McpGrantSetGlobalResponse, McpGrantSetRequest,
    McpOverriddenDenyRecord, SessionId, Tier,
};
use nexus_store::repos::{AgentRef, Agents, Sessions};
use serde_json::{json, Value};

use crate::daemon::mcp_hub_client::{
    self, HubEffectiveGrantsReport, HubGlobalGrantsSnapshot, HubGrantAuditEntry,
    HubGrantAuditResult, HubGrantEffect, HubGrantEntry, HubGrantsSnapshot,
    HubMigrateAuthorityParityReport, HubResetGrantsRequest, HubResetGrantsResult,
    HubSetGlobalGrantRequest, HubSetGlobalGrantResult, HubSetGrantRequest, HubSetGrantResult,
};

use super::AppState;

const MAX_GRANT_AUDIT_ENTRIES: usize = 200;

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
            || crate::daemon::system_identities::is_delegated_full_operator_caller(caller)
            || self.caller_is_admin_agent(caller).await?
        {
            return Ok(());
        }
        Err(ContractError {
            code: codes::FORBIDDEN,
            message: "MCP access grants require local operator authority".into(),
        })
    }

    /// Emit a live `mcp_hub.changed` frame over the Gateway stream socket so Lens/Gateway
    /// refresh strictly on real changes without polling (T-1923).
    pub(crate) fn publish_mcp_hub_changed(
        &self,
        scope: &str,
        revision: Option<u64>,
        agent_id: Option<&str>,
        op: &str,
    ) {
        if let Some(publisher) = self.ws.gateway_stream_publisher() {
            publisher.publish_mcp_hub_changed(scope, revision, agent_id, op);
        }
    }

    /// Dispatch a control operation to the enabled `mcp.hub` plugin strictly over plugin IPC
    /// (prefers `PluginRuntime`'s persistent `mcp.hub.control` worker, falling back to direct
    /// `<state_dir>/hub.sock` / `--plugin-rpc`).
    async fn call_mcp_hub_control(&self, op: &str, payload: Value) -> Result<Value, ContractError> {
        if let Some(val) = self
            .plugin_runtime
            .dispatch_mcp_hub_control(op, payload.clone())
            .await?
        {
            return Ok(val);
        }
        mcp_hub_client::call_hub_control(Path::new(&self.nexus_home), op, payload).await
    }
}

fn actor_label(caller: &Caller) -> String {
    if let Some(agent_id) = caller.agent_id.as_ref() {
        format!("agent:{}:{}:{}", caller.project, caller.name, agent_id.0)
    } else {
        format!("operator:{}:{}", caller.project, caller.name)
    }
}

fn to_hub_effect(effect: McpGrantEffect) -> HubGrantEffect {
    match effect {
        McpGrantEffect::Allow => HubGrantEffect::Allow,
        McpGrantEffect::Deny => HubGrantEffect::Deny,
    }
}

fn from_hub_effect(effect: HubGrantEffect) -> McpGrantEffect {
    match effect {
        HubGrantEffect::Allow => McpGrantEffect::Allow,
        HubGrantEffect::Deny => McpGrantEffect::Deny,
    }
}

fn map_entry(e: HubGrantEntry, names: &HashMap<String, String>) -> McpGrantEntry {
    let agent_name = names.get(&e.agent_id).cloned();
    McpGrantEntry {
        agent_id: e.agent_id,
        agent_name,
        target: e.target,
        effect: from_hub_effect(e.effect),
        origin_scope: e.origin_scope,
        updated_at: e.updated_at,
        updated_by: e.updated_by,
        note: e.note,
    }
}

fn map_audit_entry(e: HubGrantAuditEntry, names: &HashMap<String, String>) -> McpGrantAuditEntry {
    let agent_name = names.get(&e.agent_id).cloned();
    McpGrantAuditEntry {
        revision: e.revision,
        at: e.at,
        actor: e.actor,
        op: e.op,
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

    /// Set an explicit per-agent MCP grant (`Allow`) or revocation (`Deny`).
    pub async fn mcp_hub_set_grant(
        &self,
        caller: &Caller,
        req: McpGrantSetRequest,
        effect: McpGrantEffect,
    ) -> Result<McpGrantMutationResponse, ContractError> {
        self.require_mcp_grant_operator(caller).await?;
        let target = req.target.trim().to_string();
        if target.is_empty() {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "grant target must not be empty".into(),
            });
        }
        let (agent_id, agent_name) = self.resolve_grant_agent(caller, &req.agent).await?;
        let hub_req = HubSetGrantRequest {
            agent_id: agent_id.clone(),
            target,
            effect: to_hub_effect(effect),
            actor: actor_label(caller),
            note: req.note,
            expected_revision: req.expected_revision,
        };
        let payload = serde_json::to_value(&hub_req).map_err(|e| ContractError {
            code: codes::INVALID_PARAMS,
            message: format!("serialize grant request: {e}"),
        })?;
        let val = self.call_mcp_hub_control("grants.set", payload).await?;
        let res: HubSetGrantResult = serde_json::from_value(val).map_err(|e| ContractError {
            code: codes::INTERNAL_ERROR,
            message: format!("invalid grants.set response: {e}"),
        })?;
        let mut names = HashMap::new();
        if let Some(name) = agent_name {
            names.insert(agent_id.clone(), name);
        }
        if res.changed {
            self.publish_mcp_hub_changed(
                "grants",
                Some(res.revision),
                Some(&res.entry.agent_id),
                "grants.set",
            );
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
        let target = req
            .target
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let (agent_id, agent_name) = self.resolve_grant_agent(caller, &req.agent).await?;
        let hub_req = HubResetGrantsRequest {
            agent_id: agent_id.clone(),
            target,
            actor: actor_label(caller),
            expected_revision: req.expected_revision,
        };
        let payload = serde_json::to_value(&hub_req).map_err(|e| ContractError {
            code: codes::INVALID_PARAMS,
            message: format!("serialize grant reset request: {e}"),
        })?;
        let val = self.call_mcp_hub_control("grants.reset", payload).await?;
        let res: HubResetGrantsResult = serde_json::from_value(val).map_err(|e| ContractError {
            code: codes::INTERNAL_ERROR,
            message: format!("invalid grants.reset response: {e}"),
        })?;
        if res.removed_count > 0 {
            self.publish_mcp_hub_changed(
                "grants",
                Some(res.revision),
                Some(&agent_id),
                "grants.reset",
            );
        }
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
        let provider = req
            .provider
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if let Some(ref p) = provider {
            if p.contains('/') || p.contains('*') || p.contains("__") {
                return Err(ContractError {
                    code: codes::INVALID_PARAMS,
                    message: format!("provider filter '{p}' must be a valid provider identifier"),
                });
            }
        }
        let val = self
            .call_mcp_hub_control(
                "grants.list",
                json!({
                    "agentId": agent_id,
                    "provider": provider,
                }),
            )
            .await?;
        let snap: HubGrantsSnapshot = serde_json::from_value(val).map_err(|e| ContractError {
            code: codes::INTERNAL_ERROR,
            message: format!("invalid grants.list response: {e}"),
        })?;
        let names = self.agent_name_map().await;
        Ok(McpGrantListResponse {
            revision: snap.revision,
            default_policy: snap.default_policy,
            migration_version: snap.migration_version,
            enforce_deny_all: snap.enforce_deny_all,
            enforce_deny_all_providers: snap.enforce_deny_all_providers,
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
        let mut names = HashMap::new();
        if let Some(ref name) = agent_name {
            names.insert(agent_id.clone(), name.clone());
        }
        let val = self
            .call_mcp_hub_control(
                "grants.effective",
                json!({
                    "agentId": agent_id,
                    "origin": "local",
                }),
            )
            .await?;
        let report: HubEffectiveGrantsReport =
            serde_json::from_value(val).map_err(|e| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("invalid grants.effective response: {e}"),
            })?;
        Ok(McpGrantEffectiveResponse {
            revision: report.revision,
            agent_id: report.agent_id,
            agent_name,
            origin: report.origin,
            default_policy: report.default_policy,
            migration_version: report.migration_version,
            enforce_deny_all: report.enforce_deny_all,
            enforce_deny_all_providers: report.enforce_deny_all_providers,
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
                    would_deny: p.would_deny,
                    global_enabled: p.global_enabled,
                    blocked_by: p.blocked_by,
                    can_grant_for_agent: p.can_grant_for_agent,
                    source: p.source,
                    plugin_id: p.plugin_id,
                    plugin_display_name: p.plugin_display_name,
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
                            would_deny: t.would_deny,
                            global_enabled: t.global_enabled,
                            blocked_by: t.blocked_by,
                            can_grant_for_agent: t.can_grant_for_agent,
                        })
                        .collect(),
                })
                .collect(),
        })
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
        let val = self
            .call_mcp_hub_control("grants.audit", json!({ "limit": limit }))
            .await?;
        let audit: HubGrantAuditResult = serde_json::from_value(val).map_err(|e| ContractError {
            code: codes::INTERNAL_ERROR,
            message: format!("invalid grants.audit response: {e}"),
        })?;
        let names = self.agent_name_map().await;
        Ok(McpGrantAuditResponse {
            revision: audit.revision,
            entries: audit
                .entries
                .into_iter()
                .map(|e| map_audit_entry(e, &names))
                .collect(),
        })
    }

    /// Read Hub-wide global enable/disable state for every registered provider and tool.
    pub async fn mcp_hub_global_grants(
        &self,
        caller: &Caller,
    ) -> Result<McpGrantGlobalResponse, ContractError> {
        self.require_mcp_grant_operator(caller).await?;
        let val = self.call_mcp_hub_control("grants.global", json!({})).await?;
        let report: HubGlobalGrantsSnapshot =
            serde_json::from_value(val).map_err(|e| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("invalid grants.global response: {e}"),
            })?;
        Ok(McpGrantGlobalResponse {
            revision: report.revision,
            default_policy: report.default_policy,
            migration_version: report.migration_version,
            enforce_deny_all: report.enforce_deny_all,
            disabled_providers: report.disabled_providers,
            disabled_tools: report.disabled_tools,
            providers: report
                .providers
                .into_iter()
                .map(|p| McpGrantGlobalProvider {
                    provider_id: p.provider_id,
                    display_name: p.display_name,
                    online: p.online,
                    enabled: p.enabled,
                    source: p.source,
                    plugin_id: p.plugin_id,
                    plugin_display_name: p.plugin_display_name,
                    tools: p
                        .tools
                        .into_iter()
                        .map(|t| McpGrantGlobalTool {
                            tool_id: t.tool_id,
                            wire_name: t.wire_name,
                            enabled: t.enabled,
                        })
                        .collect(),
                })
                .collect(),
        })
    }

    /// Enable or disable a provider or single tool globally at the Hub across every project
    /// and running session. Emits `mcp_hub.changed` (`scope: "global"`) when changed.
    pub async fn mcp_hub_set_global_grant(
        &self,
        caller: &Caller,
        req: McpGrantSetGlobalRequest,
    ) -> Result<McpGrantSetGlobalResponse, ContractError> {
        self.require_mcp_grant_operator(caller).await?;
        let target = req.target.trim().to_string();
        if target.is_empty() {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "global grant target must not be empty".into(),
            });
        }
        let hub_req = HubSetGlobalGrantRequest {
            target,
            enabled: req.enabled,
            actor: actor_label(caller),
            note: req.note,
            expected_revision: req.expected_revision,
        };
        let payload = serde_json::to_value(&hub_req).map_err(|e| ContractError {
            code: codes::INVALID_PARAMS,
            message: format!("serialize global grant request: {e}"),
        })?;
        let val = self
            .call_mcp_hub_control("grants.set_global", payload)
            .await?;
        let res: HubSetGlobalGrantResult =
            serde_json::from_value(val).map_err(|e| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("invalid grants.set_global response: {e}"),
            })?;
        if res.changed {
            self.publish_mcp_hub_changed(
                "global",
                Some(res.revision),
                None,
                "grants.set_global",
            );
        }
        Ok(McpGrantSetGlobalResponse {
            revision: res.revision,
            target: res.target,
            enabled: res.enabled,
            changed: res.changed,
            notified_sessions: res.notified_sessions as u32,
        })
    }

    /// Migrate legacy role & persisted `launchConfig.hubGrants` into the Hub as explicit grants
    /// with before/after callable-tool parity verification, preserving every explicit Hub deny
    /// (returned in `overridden_denies`) and reporting all configured non-Hub MCP servers.
    pub async fn mcp_hub_migrate_authority(
        &self,
        caller: &Caller,
        req: McpGrantMigrateAuthorityRequest,
    ) -> Result<McpGrantMigrateAuthorityResponse, ContractError> {
        self.require_mcp_grant_operator(caller).await?;
        let mut inventory =
            crate::daemon::launch_config::scan_persisted_launch_configs(Path::new(&self.nexus_home));
        let mut external_grants = Vec::new();
        let sessions = Sessions::new(&self.store);
        for (sid, target, effect, source) in inventory.legacy_hub_grants {
            let agent_id = match sessions
                .find_by_session_id(&SessionId(sid.clone()))
                .await
                .ok()
                .flatten()
                .and_then(|s| s.agent_id)
            {
                Some(aid) => aid,
                None => continue,
            };
            external_grants.push(json!({
                "agentId": agent_id,
                "target": target,
                "effect": match effect {
                    LaunchGrantEffect::Allow => "allow",
                    LaunchGrantEffect::Deny => "deny",
                },
                "source": source,
            }));
        }
        for srv in &mut inventory.non_hub_mcp_servers {
            if let Ok(Some(row)) = sessions
                .find_by_session_id(&SessionId(srv.session_id.clone()))
                .await
            {
                srv.agent_id = row.agent_id;
            }
        }
        let home_dir = std::env::var_os("HOME")
            .or_else(|| std::env::var_os("USERPROFILE"))
            .map(std::path::PathBuf::from);
        for pre in crate::daemon::launch_config::scan_preexisting_non_hub_mcp_servers(
            home_dir.as_deref(),
            None,
            None,
        ) {
            let transport = pre.transport_kind().to_string();
            inventory
                .non_hub_mcp_servers
                .push(nexus_contracts::McpNonHubServerInventoryEntry {
                    session_id: format!("config:{}", pre.source),
                    agent_id: None,
                    server_name: pre.original_name,
                    transport,
                });
        }
        for ext in req.external_grants {
            let (agent_id, _) = self.resolve_grant_agent(caller, &ext.agent).await?;
            external_grants.push(json!({
                "agentId": agent_id,
                "target": ext.target,
                "effect": match ext.effect {
                    McpGrantEffect::Allow => "allow",
                    McpGrantEffect::Deny => "deny",
                },
                "source": ext.source.unwrap_or_else(|| "role".to_string()),
            }));
        }
        let val = self
            .call_mcp_hub_control(
                "grants.migrate_authority",
                json!({
                    "externalGrants": external_grants,
                    "actor": actor_label(caller),
                }),
            )
            .await?;
        let report: HubMigrateAuthorityParityReport =
            serde_json::from_value(val).map_err(|e| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("invalid grants.migrate_authority response: {e}"),
            })?;
        let names = self.agent_name_map().await;
        if report.imported_count > 0 {
            self.publish_mcp_hub_changed(
                "grants",
                Some(report.revision),
                None,
                "grants.migrate_authority",
            );
        }
        Ok(McpGrantMigrateAuthorityResponse {
            revision: report.revision,
            parity_ok: report.parity_ok,
            imported_count: report.imported_count as u32,
            migrated_grants: report
                .migrated_grants
                .into_iter()
                .map(|g| map_entry(g, &names))
                .collect(),
            overridden_denies: report
                .overridden_denies
                .into_iter()
                .map(|o| McpOverriddenDenyRecord {
                    agent_name: names.get(&o.agent_id).cloned(),
                    agent_id: o.agent_id,
                    target: o.target,
                    denied_by: o.denied_by,
                    overridden_by_source: o.overridden_by_source,
                    overridden_target: o.overridden_target,
                })
                .collect(),
            unexpected_diffs: report.unexpected_diffs,
            non_hub_mcp_servers: inventory.non_hub_mcp_servers,
        })
    }

    /// T-1923 Slice 3: run the idempotent one-time `AllowLocal -> explicit Local * Allow + DenyAll
    /// (Log-Only mode)` migration against the enabled `mcp.hub` plugin over plugin IPC.
    ///
    /// Collects the union of all known agent IDs from core `agents` PLUS any active plugin's
    /// exported read view declaring an `agent_id` column (neutrally discovered from manifest
    /// `storage.exports` with zero hardcoded plugin names), and passes them to
    /// `grants.migrate_deny_all` (which also unions `tokens.json` and `grants.json`).
    pub async fn migrate_mcp_hub_grants_to_deny_all_log_only(&self) {
        if crate::cli::plugin_registry::find_enabled_mcp_hub_plugin(Path::new(&self.nexus_home))
            .is_none()
        {
            return;
        }
        let mut ids: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        if let Ok(rows) = Agents::new(&self.store).list(None, true).await {
            for row in rows {
                ids.insert(row.agent_id);
            }
        }
        let db_path = Path::new(&self.nexus_home).join("nexus.db");
        let dir_views = self.plugin_manager.exported_agent_directory_views();
        if !dir_views.is_empty() && db_path.is_file() {
            let extra = tokio::task::spawn_blocking(move || {
                let mut found = Vec::new();
                for view in dir_views {
                    if let Ok(view_ids) =
                        nexus_store::plugin_db::read_distinct_agent_ids_from_view(&db_path, &view)
                    {
                        found.extend(view_ids);
                    }
                }
                found
            })
            .await
            .unwrap_or_default();
            for id in extra {
                ids.insert(id);
            }
        }
        let identity_ids: Vec<String> = ids.into_iter().collect();
        match self
            .call_mcp_hub_control(
                "grants.migrate_deny_all",
                json!({
                    "identityIds": identity_ids,
                    "actor": "daemon:t1923-slice3-migration",
                }),
            )
            .await
        {
            Ok(val) => {
                let migrated = val.get("migrated").and_then(Value::as_bool).unwrap_or(false);
                if migrated {
                    let count = val
                        .get("grantedAgentIds")
                        .and_then(Value::as_array)
                        .map(|a| a.len())
                        .unwrap_or(0);
                    let revision = val.get("revision").and_then(Value::as_u64);
                    self.publish_mcp_hub_changed(
                        "grants",
                        revision,
                        None,
                        "grants.migrate_deny_all",
                    );
                    tracing::info!(
                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                        event = "mcp_hub.grants.migrated_deny_all_log_only",
                        granted_count = count,
                        "migrated MCP Hub grants to explicit local * Allow + DenyAll (log-only mode)"
                    );
                }
            }
            Err(err) => {
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "mcp_hub.grants.migration_deferred",
                    error = %err.message,
                    "deferred MCP Hub Slice 3 grant migration until hub plugin is reachable"
                );
            }
        }
    }
}

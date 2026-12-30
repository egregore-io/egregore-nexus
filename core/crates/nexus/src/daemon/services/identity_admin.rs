//! Durable agent identity/admin verbs: groups, roles, projects, tiers, credentials,
//! delegated ACLs, runtime listing, and metadata writes. Owns only the ports these paths use.

use std::collections::HashMap;
use std::sync::Arc;

use nexus_common::{hash_runtime_credential, now, NexusError};
use nexus_contracts::ids::{AgentId, CredentialId, SessionId};
use nexus_contracts::{
    AdminGroupAssignRequest, AdminGroupAssignResponse, AdminPort, AgentAccessGrantRequest,
    AgentAccessGrantResponse, AgentAccessRevokeRequest, AgentAccessRevokeResponse, AgentAccessRole,
    AgentCreateRequest, AgentCreateResponse, AgentCredentialCreateRequest,
    AgentCredentialCreateResponse, AgentCredentialRevokeRequest, AgentCredentialRevokeResponse,
    AgentListRequest, AgentListResponse, AgentOwnerTransferRequest, AgentOwnerTransferResponse,
    AgentRuntimeListRequest, AgentRuntimeListResponse, AgentRuntimeSummary, AgentShowRequest,
    AgentShowResponse, AgentSummary, AssignProjectRequest, AssignProjectResponse,
    AssignRoleRequest, AssignRoleResponse, Caller, ContractError, EventSink,
    GatewayProjectionEffect, GatewayProjectionKind, GrantTierRequest, GrantTierResponse, HarnessId,
    Locality, MetadataEntityKind, MetadataGetRequest, MetadataResponse, MetadataSetRequest,
    Presence, RpcError, RuntimeSubagentSummary, RuntimeSupervisionReport, Tier, WsEvent,
};
use nexus_store::repos::{
    agent_acl_audit_with_event, agent_metadata_is_system_identity, AgentAccessGrants,
    AgentCredentials, AgentGroups, AgentMetadataWriter, AgentOwner, AgentRef, AgentRuntimes,
    Agents, DaemonState, DeveloperEvents, Metadata, MetadataEntity, NewAgent, NewAgentAccessGrant,
    NewAgentCredential, Sessions, AGENT_ACL_AUDIT_METADATA_KEY, ROLE_CO_OWNER, ROLE_VIEWER,
};
use nexus_store::types::{AgentRow, AgentRuntimeRow, SessionRow};
use nexus_store::Store;

use crate::daemon::subagents::RuntimeSubagentRegistry;
use crate::local_operator::LOCAL_OPERATOR_SESSION_ID;

struct AclPrincipalRefs {
    name: String,
    project: String,
    session_id: Option<String>,
    agent_id: Option<String>,
}

enum AclCallerPrincipal {
    StableAgent(String),
    Legacy {
        session_id: String,
        allow_unbound_name: bool,
    },
}

#[derive(Clone)]
pub(crate) struct IdentityAdminService {
    store: Arc<Store>,
    events: Arc<dyn EventSink>,
    admin: Arc<dyn AdminPort>,
    subagents: Option<Arc<RuntimeSubagentRegistry>>,
    turn_active_probe: Option<Arc<dyn Fn(&str) -> Option<bool> + Send + Sync>>,
}

impl IdentityAdminService {
    pub(crate) fn new(
        store: Arc<Store>,
        events: Arc<dyn EventSink>,
        admin: Arc<dyn AdminPort>,
    ) -> Self {
        Self {
            store,
            events,
            admin,
            subagents: None,
            turn_active_probe: None,
        }
    }

    pub(crate) fn with_subagents(mut self, subagents: Arc<RuntimeSubagentRegistry>) -> Self {
        self.subagents = Some(subagents);
        self
    }

    pub(crate) fn with_turn_active_probe(
        mut self,
        probe: Arc<dyn Fn(&str) -> Option<bool> + Send + Sync>,
    ) -> Self {
        self.turn_active_probe = Some(probe);
        self
    }

    async fn live_subagents_snapshot(&self) -> HashMap<String, Vec<RuntimeSubagentSummary>> {
        let Some(registry) = &self.subagents else {
            return HashMap::new();
        };
        let runtime_roots = AgentRuntimes::new(&self.store)
            .list_active_runtime_pids()
            .await
            .unwrap_or_default();
        let registry = registry.clone();
        tokio::task::spawn_blocking(move || registry.snapshot_all(&runtime_roots))
            .await
            .unwrap_or_default()
    }

    pub(crate) async fn supervision_snapshot(
        &self,
    ) -> Result<HashMap<(String, String), RuntimeSupervisionReport>, ContractError> {
        let plan = DaemonState::new(&self.store)
            .startup_revive_state()
            .await
            .map_err(|error| error.to_contract_error())?;
        Ok(plan
            .into_iter()
            .flat_map(|plan| plan.candidates)
            .filter_map(|candidate| {
                candidate.supervision.map(|supervision| {
                    (
                        (candidate.runtime_id, candidate.agent_id),
                        supervision.report,
                    )
                })
            })
            .collect())
    }

    pub(crate) fn random_suffix() -> String {
        nexus_common::new_source_token()
            .strip_prefix("src_")
            .unwrap_or_default()
            .to_string()
    }

    fn new_agent_id() -> AgentId {
        AgentId(format!("a_{}", Self::random_suffix()))
    }

    fn new_credential_id() -> CredentialId {
        CredentialId(format!("cred_{}", Self::random_suffix()))
    }

    fn new_runtime_secret() -> String {
        format!("nexus_rt_{}", Self::random_suffix())
    }

    pub(crate) fn harness_to_store(harness: HarnessId) -> String {
        harness.as_str().to_string()
    }

    fn harness_from_store(value: &str) -> HarnessId {
        HarnessId::new(value)
            .unwrap_or_else(|_| HarnessId::new("other").expect("builtin harness id is valid"))
    }

    fn presence_from_store(value: Option<&str>, active: bool) -> Presence {
        match value {
            Some(v) => nexus_common::presence::presence_from_token(Some(v)),
            None => {
                if active {
                    Presence::Online
                } else {
                    Presence::Offline
                }
            }
        }
    }

    fn row_to_runtime_summary_with_subagents(
        &self,
        row: AgentRuntimeRow,
        subagents_by_runtime: &HashMap<String, Vec<RuntimeSubagentSummary>>,
        supervision_by_owner: &HashMap<(String, String), RuntimeSupervisionReport>,
    ) -> AgentRuntimeSummary {
        let supervision_report = supervision_by_owner
            .get(&(row.runtime_id.clone(), row.agent_id.clone()))
            .cloned();
        let mut live_subagents = if row.active && row.stopped_at.is_none() {
            subagents_by_runtime
                .get(&row.runtime_id)
                .cloned()
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let has_live_bg = live_subagents.iter().any(|s| s.live);
        let background_tasks = crate::daemon::idle::background_tasks_wire_count(&live_subagents);
        live_subagents.retain(|entry| !entry.kind.is_background_process());
        let stored_presence = Self::presence_from_store(row.presence.as_deref(), row.active);
        let presence = if stored_presence == Presence::Online && has_live_bg {
            Presence::Busy
        } else {
            stored_presence
        };
        let turn_active = if row.active && row.stopped_at.is_none() {
            self.turn_active_probe
                .as_ref()
                .and_then(|probe| probe(&row.runtime_id))
        } else {
            None
        };
        let login_allowed =
            row.active && row.stopped_at.is_none() && presence != Presence::Offline;
        let account_login_handle = if login_allowed {
            row.account_login_handle
        } else {
            None
        };
        let account_login_name = if login_allowed {
            row.account_login_name.or_else(|| account_login_handle.clone())
        } else {
            None
        };
        AgentRuntimeSummary {
            runtime_id: SessionId(row.runtime_id),
            agent_id: AgentId(row.agent_id),
            harness: Self::harness_from_store(&row.harness),
            cwd: row.cwd,
            transport: row.transport,
            presence,
            active: row.active,
            started_at: row.started_at,
            stopped_at: row.stopped_at,
            last_heartbeat: row.last_heartbeat,
            model_report: row.model_report,
            supervision_report,
            subagents: live_subagents,
            turn_active,
            background_tasks,
            account_login_handle,
            account_login_name,
        }
    }

    fn row_to_agent_summary(
        &self,
        row: AgentRow,
        active_runtime: Option<AgentRuntimeRow>,
    ) -> AgentSummary {
        self.row_to_agent_summary_with_subagents(
            row,
            active_runtime,
            &HashMap::new(),
            &HashMap::new(),
        )
    }

    fn row_to_agent_summary_with_subagents(
        &self,
        row: AgentRow,
        active_runtime: Option<AgentRuntimeRow>,
        subagents_by_runtime: &HashMap<String, Vec<RuntimeSubagentSummary>>,
        supervision_by_owner: &HashMap<(String, String), RuntimeSupervisionReport>,
    ) -> AgentSummary {
        let active_transport = active_runtime
            .as_ref()
            .and_then(|rt| rt.transport.as_deref());
        let auto_reply = Some(nexus_store::repos::resolve_agent_auto_reply(
            row.metadata_json.as_deref(),
            active_transport,
        ));
        let default_mode =
            nexus_store::repos::parse_agent_default_mode(row.metadata_json.as_deref());
        let proxy_enabled =
            nexus_store::repos::parse_agent_proxy_enabled(row.metadata_json.as_deref());
        AgentSummary {
            agent_id: AgentId(row.agent_id),
            name: row.name,
            project: row.project,
            default_harness: row.default_harness.as_deref().map(Self::harness_from_store),
            role: row.role,
            tier: Some(row.tier),
            disabled: row.disabled_at.is_some(),
            auto_reply,
            default_mode,
            proxy_enabled,
            active_runtime: active_runtime.map(|rt| {
                self.row_to_runtime_summary_with_subagents(
                    rt,
                    subagents_by_runtime,
                    supervision_by_owner,
                )
            }),
        }
    }

    fn invalid_agent_params(message: impl Into<String>) -> ContractError {
        NexusError::Invalid(message.into()).to_contract_error()
    }

    fn agent_not_found(id: impl Into<String>) -> ContractError {
        NexusError::NotFound(format!("agent:{}", id.into())).to_contract_error()
    }

    async fn resolve_agent(
        &self,
        agent_id: Option<&AgentId>,
        name: Option<&str>,
    ) -> Result<AgentRow, ContractError> {
        let agents = Agents::new(&self.store);
        if let Some(agent_id) = agent_id {
            return agents
                .find_by_id(&agent_id.0)
                .await
                .map_err(|e| e.to_contract_error())?
                .ok_or_else(|| Self::agent_not_found(&agent_id.0));
        }
        let Some(name) = name else {
            return Err(Self::invalid_agent_params("agent_id or name is required"));
        };
        let name = name.trim();
        if name.is_empty() {
            return Err(Self::invalid_agent_params("agent name is required"));
        }
        let parsed = AgentRef::parse(name);
        match agents.resolve_ref("", &parsed, true).await {
            Ok(agent) => Ok(agent),
            Err(NexusError::NotFound(_)) if matches!(parsed, AgentRef::Id(_)) => agents
                .resolve_ref("", &AgentRef::Name(name.to_string()), true)
                .await
                .map_err(|error| error.to_contract_error()),
            Err(error) => Err(error.to_contract_error()),
        }
    }

    pub(crate) async fn caller_is_human_admin(
        &self,
        caller: &Caller,
    ) -> Result<bool, ContractError> {
        if crate::daemon::device_authority::is_verified_owner_peer_caller(caller)
            || crate::daemon::device_authority::is_verified_gateway_owner_caller(caller)
        {
            return Ok(true);
        }
        if caller.tier != Tier::Admin {
            return Ok(false);
        }
        let sessions = Sessions::new(&self.store);
        match sessions
            .find_by_session_id(&caller.session)
            .await
            .map_err(|e| e.to_contract_error())?
        {
            Some(row) => Ok(row.is_human()),
            None => Ok(caller.session.0 == LOCAL_OPERATOR_SESSION_ID),
        }
    }

    /// A local operator: an Admin-tier human (or the local operator session) whose locality is
    /// local. Remote (External/Trusted) Admin Principals and every agent, Admin-tier agents
    /// included, are not operators.
    pub(crate) async fn caller_is_local_operator(
        &self,
        caller: &Caller,
    ) -> Result<bool, ContractError> {
        if caller.locality != Locality::Local {
            return Ok(false);
        }
        self.caller_is_human_admin(caller).await
    }

    /// T-1296: a privileged agent. A local agent authenticated with its OWN credential whose
    /// tier is Admin (granted through the keyring). It is never the operator's session, a
    /// device, an owner peer, a system identity or a remote caller.
    pub(crate) async fn caller_is_admin_agent(
        &self,
        caller: &Caller,
    ) -> Result<bool, ContractError> {
        if caller.tier != Tier::Admin
            || caller.locality != Locality::Local
            || caller.agent_id.is_none()
            || caller.session.0 == LOCAL_OPERATOR_SESSION_ID
            || crate::daemon::device_authority::is_verified_owner_peer_caller(caller)
            || crate::daemon::device_authority::is_verified_gateway_owner_caller(caller)
            || crate::daemon::device_authority::is_verified_device_caller(caller)
        {
            return Ok(false);
        }
        let row = Sessions::new(&self.store)
            .find_by_session_id(&caller.session)
            .await
            .map_err(|e| e.to_contract_error())?;
        Ok(row
            .is_some_and(|row| matches!(row.entity_kind(), Ok((_, nexus_contracts::Kind::Agent)))))
    }

    /// T-1296: operator authority. The verified human operator, or a local admin-tier agent
    /// with its own credential. The exclusions (daemon stop/shutdown/restart, agent
    /// delete/remove) and acting AS the human keep using `caller_is_human_admin`.
    pub(crate) async fn caller_has_operator_authority(
        &self,
        caller: &Caller,
    ) -> Result<bool, ContractError> {
        Ok(self.caller_is_human_admin(caller).await? || self.caller_is_admin_agent(caller).await?)
    }

    async fn require_human_admin(&self, caller: &Caller) -> Result<(), ContractError> {
        if self.caller_is_human_admin(caller).await? {
            Ok(())
        } else {
            Err(NexusError::Unauthorized.to_contract_error())
        }
    }

    async fn agent_acl_admin_override_allowed(
        &self,
        caller: &Caller,
        agent: &AgentRow,
    ) -> Result<bool, ContractError> {
        if caller.tier != Tier::Admin {
            return Ok(false);
        }
        // T-1296: a privileged agent has the operator's override, protected targets included.
        if self.caller_has_operator_authority(caller).await? {
            return Ok(true);
        }
        Ok(!self.protected_agent_acl_target(agent).await?)
    }

    async fn protected_agent_acl_target(&self, agent: &AgentRow) -> Result<bool, ContractError> {
        if agent.tier == tier_token(Tier::Admin)
            || agent
                .role
                .as_deref()
                .is_some_and(|role| role.eq_ignore_ascii_case("lead"))
        {
            return Ok(true);
        }
        let session = self.session_row_for_agent_id(&agent.agent_id).await?;
        Ok(session.as_ref().is_some_and(protected_remove_target))
    }

    async fn enforce_agent_acl_authority(
        &self,
        caller: &Caller,
        agent: &AgentRow,
    ) -> Result<(), ContractError> {
        if self.caller_is_agent_owner(caller, agent).await? {
            return Ok(());
        }
        let grants = AgentAccessGrants::new(&self.store);
        match self.acl_caller_principal(caller).await? {
            Some(AclCallerPrincipal::StableAgent(caller_agent_id)) => {
                if grants
                    .is_co_owner_agent_id(&agent.agent_id, &caller_agent_id)
                    .await
                    .map_err(|e| e.to_contract_error())?
                {
                    return Ok(());
                }
            }
            Some(AclCallerPrincipal::Legacy {
                session_id,
                allow_unbound_name,
            }) => {
                if grants
                    .is_co_owner_legacy_principal(
                        &agent.agent_id,
                        &session_id,
                        &caller.name,
                        allow_unbound_name,
                    )
                    .await
                    .map_err(|e| e.to_contract_error())?
                {
                    return Ok(());
                }
            }
            None => {}
        }
        if self.agent_acl_admin_override_allowed(caller, agent).await? {
            return Ok(());
        }
        Err(NexusError::Unauthorized.to_contract_error())
    }

    /// Return whether `caller` owns `agent`, preferring durable ids whenever the owner has one.
    ///
    /// Older caller envelopes may not carry `agent_id`. Resolve that caller label globally before
    /// comparing it to a durable owner id; project metadata must never change ownership authority.
    async fn caller_is_agent_owner(
        &self,
        caller: &Caller,
        agent: &AgentRow,
    ) -> Result<bool, ContractError> {
        if let Some(owner_agent_id) = agent.owner_agent_id.as_deref() {
            return Ok(matches!(
                self.acl_caller_principal(caller).await?,
                Some(AclCallerPrincipal::StableAgent(caller_agent_id))
                    if caller_agent_id == owner_agent_id
            ));
        }
        if let Some(owner_session_id) = agent.owner_session_id.as_deref() {
            return Ok(caller.session.0 == owner_session_id);
        }
        // Ownership is keyed strictly by stable id or session; never fall back to owner_name.
        Ok(false)
    }

    /// Recover the stable identity behind an older caller envelope, or prove the compatibility
    /// identity behind a genuinely name/session-keyed ACL edge.
    ///
    /// Exact authenticated session state wins. A caller envelope that predates `agent_id` may still
    /// recover the globally unique durable agent named by that envelope. Name-only fossils are
    /// accepted only when no durable agent or session currently owns the label, so a human/app or
    /// another stable identity cannot acquire authority by reusing it.
    async fn acl_caller_principal(
        &self,
        caller: &Caller,
    ) -> Result<Option<AclCallerPrincipal>, ContractError> {
        if let Some(agent_id) = caller.agent_id.as_ref() {
            return Ok(Some(AclCallerPrincipal::StableAgent(agent_id.0.clone())));
        }
        let sessions = Sessions::new(&self.store);
        if let Some(row) = sessions
            .find_by_session_id(&caller.session)
            .await
            .map_err(|error| error.to_contract_error())?
        {
            if row.display_name() != caller.name {
                return Ok(None);
            }
            if let Some(agent_id) = row.agent_id {
                return Ok(Some(AclCallerPrincipal::StableAgent(agent_id)));
            }
            let allow_unbound_name = if row.is_agent() {
                match sessions.find_unique_by_name_any_project(&caller.name).await {
                    Ok(Some(unique)) => unique.session_id == row.session_id,
                    Ok(None) | Err(NexusError::NotFound(_)) | Err(NexusError::Ambiguous(_)) => {
                        false
                    }
                    Err(error) => return Err(error.to_contract_error()),
                }
            } else {
                false
            };
            return Ok(Some(AclCallerPrincipal::Legacy {
                session_id: row.session_id.0,
                allow_unbound_name,
            }));
        }

        match Agents::new(&self.store)
            .resolve_ref("", &AgentRef::Name(caller.name.clone()), true)
            .await
        {
            Ok(agent) => {
                return Ok(Some(AclCallerPrincipal::StableAgent(agent.agent_id)));
            }
            Err(NexusError::NotFound(_)) => {}
            Err(NexusError::Ambiguous(_)) => return Ok(None),
            Err(error) => return Err(error.to_contract_error()),
        }

        match sessions.find_unique_by_name_any_project(&caller.name).await {
            Ok(None) | Err(NexusError::NotFound(_)) => Ok(Some(AclCallerPrincipal::Legacy {
                session_id: caller.session.0.clone(),
                allow_unbound_name: true,
            })),
            Ok(Some(_)) | Err(NexusError::Ambiguous(_)) => Ok(None),
            Err(error) => Err(error.to_contract_error()),
        }
    }

    async fn enforce_agent_owner_transfer_authority(
        &self,
        caller: &Caller,
        agent: &AgentRow,
    ) -> Result<(), ContractError> {
        if self.caller_is_agent_owner(caller, agent).await?
            || self.agent_acl_admin_override_allowed(caller, agent).await?
        {
            Ok(())
        } else {
            Err(NexusError::Unauthorized.to_contract_error())
        }
    }

    async fn session_row_for_agent_id(
        &self,
        agent_id: &str,
    ) -> Result<Option<SessionRow>, ContractError> {
        let sessions = Sessions::new(&self.store);
        match sessions
            .active_runtime_session_for_agent(agent_id)
            .await
            .map_err(|e| e.to_contract_error())?
        {
            Some(row) => Ok(Some(row)),
            None => Ok(sessions
                .find_by_agent_id(agent_id)
                .await
                .map_err(|e| e.to_contract_error())?),
        }
    }

    async fn acl_session_id_for_agent(
        &self,
        agent_id: &str,
    ) -> Result<Option<String>, ContractError> {
        let session = self.session_row_for_agent_id(agent_id).await?;
        Ok(session.map(|row| row.session_id.0))
    }

    async fn resolve_acl_principal_refs(
        &self,
        project: &str,
        principal: &str,
        principal_agent_id: Option<&AgentId>,
    ) -> Result<AclPrincipalRefs, ContractError> {
        let agents = Agents::new(&self.store);
        let sessions = Sessions::new(&self.store);
        if let Some(principal_agent_id) = principal_agent_id {
            let agent = agents
                .find_by_id(&principal_agent_id.0)
                .await
                .map_err(|e| e.to_contract_error())?
                .ok_or_else(|| {
                    NexusError::NotFound(format!("principal:{}", principal_agent_id.0))
                        .to_contract_error()
                })?;
            return Ok(AclPrincipalRefs {
                name: agent
                    .require_name("ACL principal")
                    .map_err(|e| e.to_contract_error())?
                    .to_string(),
                project: agent.project,
                session_id: self.acl_session_id_for_agent(&agent.agent_id).await?,
                agent_id: Some(agent.agent_id),
            });
        }

        let parsed = AgentRef::parse(principal);
        let resolved = match agents.resolve_ref("", &parsed, true).await {
            Err(NexusError::NotFound(_)) if matches!(parsed, AgentRef::Id(_)) => {
                agents
                    .resolve_ref("", &AgentRef::Name(principal.to_string()), true)
                    .await
            }
            result => result,
        };
        match resolved {
            Ok(agent) => {
                return Ok(AclPrincipalRefs {
                    name: agent
                        .require_name("ACL principal")
                        .map_err(|e| e.to_contract_error())?
                        .to_string(),
                    project: agent.project.clone(),
                    session_id: self.acl_session_id_for_agent(&agent.agent_id).await?,
                    agent_id: Some(agent.agent_id),
                });
            }
            Err(NexusError::NotFound(_)) => {}
            Err(e) => return Err(e.to_contract_error()),
        }

        let session = sessions
            .find_unique_by_name_any_project(principal)
            .await
            .map_err(|e| e.to_contract_error())?;
        Ok(AclPrincipalRefs {
            name: principal.to_string(),
            project: session
                .as_ref()
                .map(|row| row.project.clone())
                .unwrap_or_else(|| project.to_string()),
            session_id: session.as_ref().map(|row| row.session_id.0.clone()),
            agent_id: session.and_then(|row| row.agent_id),
        })
    }

    async fn resolve_transfer_owner(
        &self,
        project: &str,
        owner: &str,
        owner_agent_id: Option<&AgentId>,
    ) -> Result<AgentOwner, ContractError> {
        if let Some(owner_agent_id) = owner_agent_id {
            let agent = Agents::new(&self.store)
                .find_by_id(&owner_agent_id.0)
                .await
                .map_err(|e| e.to_contract_error())?
                .ok_or_else(|| {
                    NexusError::NotFound(format!("principal:{}", owner_agent_id.0))
                        .to_contract_error()
                })?;
            return Ok(AgentOwner {
                name: agent
                    .require_name("agent owner")
                    .map_err(|e| e.to_contract_error())?
                    .to_string(),
                project: agent.project,
                session_id: self.acl_session_id_for_agent(&agent.agent_id).await?,
                agent_id: Some(agent.agent_id),
            });
        }

        let refs = self
            .resolve_acl_principal_refs(project, owner, None)
            .await?;
        if refs.session_id.is_none() && refs.agent_id.is_none() {
            return Err(
                NexusError::NotFound(format!("principal:{project}/{owner}")).to_contract_error()
            );
        }
        Ok(AgentOwner {
            name: refs.name,
            project: refs.project,
            session_id: refs.session_id,
            agent_id: refs.agent_id,
        })
    }

    async fn record_agent_acl_audit(
        &self,
        agent: &AgentRow,
        event: serde_json::Value,
    ) -> Result<(), ContractError> {
        let metadata_repo = Metadata::new(&self.store);
        for attempt in 0..4 {
            let current = metadata_repo
                .get(&agent.project, MetadataEntity::Agent, &agent.agent_id)
                .await
                .map_err(|e| e.to_contract_error())?;
            // Daemon-internal writer: the unguarded merge path is the only way to change the
            // externally protected `nexusAclAudit` key.
            let mut patch = serde_json::Map::new();
            patch.insert(
                AGENT_ACL_AUDIT_METADATA_KEY.to_string(),
                agent_acl_audit_with_event(&current.metadata, event.clone()),
            );
            let patch = serde_json::Value::Object(patch);
            match metadata_repo
                .merge_patch(
                    &agent.project,
                    MetadataEntity::Agent,
                    &agent.agent_id,
                    &patch,
                    Some(current.revision),
                )
                .await
            {
                Ok(updated) => {
                    self.emit_agent_metadata_updated(
                        &agent.agent_id,
                        agent.name.as_deref(),
                        &updated.metadata,
                        updated.revision,
                    )
                    .await;
                    return Ok(());
                }
                Err(NexusError::PreconditionFailed { .. }) if attempt < 3 => continue,
                Err(error) => return Err(error.to_contract_error()),
            }
        }
        Err(
            NexusError::Store("exhausted retries updating agent ACL audit metadata".into())
                .to_contract_error(),
        )
    }

    pub(crate) async fn emit_agent_metadata_updated(
        &self,
        agent_id: &str,
        name: Option<&str>,
        metadata: &serde_json::Value,
        revision: i64,
    ) {
        self.events
            .project(GatewayProjectionEffect {
                event_id: format!(
                    "identity-metadata:{agent_id}:{revision}:{}",
                    uuid::Uuid::new_v4().simple()
                ),
                occurred_at: now(),
                kind: GatewayProjectionKind::IdentityMetadataUpdated,
                payload: serde_json::json!({
                    "agentId": agent_id,
                    "name": name,
                    "metadata": metadata,
                    "revision": revision,
                }),
            })
            .await;
    }

    async fn republish_materialized_identity(&self, agent: &AgentRow) {
        match self.session_row_for_agent_id(&agent.agent_id).await {
            Ok(Some(session)) => {
                self.events
                    .emit(WsEvent::AgentSpawned {
                        session_id: session.session_id,
                        name: agent.name.clone(),
                        agent_id: Some(agent.agent_id.clone()),
                    })
                    .await;
            }
            Ok(None) => {}
            Err(error) => tracing::warn!(
                target: "nexus::gateway_projection",
                agent_id = %agent.agent_id,
                %error,
                "failed to republish changed materialized identity projection"
            ),
        }
    }

    /// Admin-guarded: assign a durable agent identity to a project-scoped message-policy group.
    ///
    /// Group assignment is policy metadata only. It does not write messages, enqueue deliveries, or
    /// mutate thread membership; the Message Post policy evaluator reads the membership before
    /// canonical message rows are written.
    pub async fn assign_agent_group(
        &self,
        caller: &Caller,
        req: AdminGroupAssignRequest,
    ) -> Result<AdminGroupAssignResponse, ContractError> {
        nexus_identity::permissions::authorize(caller, "agent.admin").map_err(|e| e.to_contract_error())?;
        let group = req.group.trim();
        if group.is_empty() {
            return Err(Self::invalid_agent_params("group name is required (usage: nexus admin group assign <group> <name> — group first)"));
        }
        let row = self
            .resolve_agent(req.agent_id.as_ref(), Some(&req.name))
            .await?;
        let project = req.project.unwrap_or_else(|| caller.project.clone());
        let agent_id = AgentId(row.agent_id.clone());
        let row_name = row
            .require_name("agent group assignment")
            .map_err(|e| e.to_contract_error())?
            .to_string();
        AgentGroups::new(&self.store)
            .assign(&project, group, &agent_id, &row_name)
            .await
            .map_err(|e| e.to_contract_error())?;
        Ok(AdminGroupAssignResponse {
            project,
            group: group.to_string(),
            name: Some(row_name),
            agent_id,
        })
    }

    /// Admin-guarded: set a display-only role label by stable id when supplied.
    ///
    /// Legacy callers without `agent_id` still flow through the admin service. Id-capable callers
    /// resolve the target once and update the durable identity plus the selected compatibility
    /// session row directly, so a stale request name cannot retarget the mutation.
    pub async fn assign_agent_role(
        &self,
        caller: &Caller,
        req: AssignRoleRequest,
    ) -> Result<AssignRoleResponse, ContractError> {
        nexus_identity::permissions::authorize(caller, "agent.admin").map_err(|e| e.to_contract_error())?;
        let Some(agent_id) = req.agent_id.as_ref() else {
            return self.admin.assign_role(caller, req).await;
        };

        let role = req.role.trim();
        if role.is_empty() {
            return Err(NexusError::Invalid(
                "role must not be empty (usage: nexus admin assign-role <name> <role>)".into(),
            )
            .to_contract_error());
        }
        let row = self.resolve_agent(Some(agent_id), Some(&req.name)).await?;
        self.admin
            .assign_role(
                caller,
                AssignRoleRequest {
                    agent_id: None,
                    name: row.agent_id,
                    role: role.to_string(),
                },
            )
            .await
    }

    /// Admin-guarded: move an exact agent session to another project when `agent_id` is supplied.
    ///
    /// The compatibility session row is selected by `agent_id`, then both the session and durable
    /// identity rows are moved by stable keys. Legacy name-only callers continue to use the
    /// existing admin service path.
    pub async fn assign_agent_project(
        &self,
        caller: &Caller,
        req: AssignProjectRequest,
    ) -> Result<AssignProjectResponse, ContractError> {
        nexus_identity::permissions::authorize(caller, "agent.admin").map_err(|e| e.to_contract_error())?;
        let Some(agent_id) = req.agent_id.as_ref() else {
            return self.admin.assign_project(caller, req).await;
        };

        let row = self.resolve_agent(Some(agent_id), Some(&req.name)).await?;
        let sessions = Sessions::new(&self.store);
        let session = self
            .session_row_for_agent_id(&row.agent_id)
            .await?
            .ok_or_else(|| NexusError::NotFound(row.display_name()).to_contract_error())?;
        if session.agent_id.as_deref() != Some(row.agent_id.as_str()) {
            sessions
                .set_agent_id(&session.session_id, &row.agent_id)
                .await
                .map_err(|e| e.to_contract_error())?;
        }

        if session.project == req.project {
            return Ok(AssignProjectResponse {
                name: session.name,
                project: req.project,
            });
        }
        if let Some(name) = session.name.as_deref() {
            if sessions
                .name_exists_in(&req.project, name)
                .await
                .map_err(|e| e.to_contract_error())?
            {
                return Err(NexusError::DuplicateName(format!(
                    "{} already bound in project {}",
                    name, req.project
                ))
                .to_contract_error());
            }
        }

        sessions
            .set_project(&session.session_id, &req.project)
            .await
            .map_err(|e| e.to_contract_error())?;
        if let Err(error) = Agents::new(&self.store)
            .set_project(&row.agent_id, &req.project)
            .await
        {
            if let Err(compensation) = sessions
                .set_project(&session.session_id, &session.project)
                .await
            {
                return Err(NexusError::Store(format!(
                    "{error}; transport project compensation failed: {compensation}"
                ))
                .to_contract_error());
            }
            return Err(error.to_contract_error());
        }
        self.events
            .emit(WsEvent::AgentSpawned {
                session_id: session.session_id,
                name: session.name.clone(),
                agent_id: Some(row.agent_id),
            })
            .await;

        Ok(AssignProjectResponse {
            name: session.name,
            project: req.project,
        })
    }

    /// Human-admin-only: set a durable agent identity's authorization tier.
    ///
    /// Agent-admins may use admin capability, but they cannot mint new admins. The grant updates
    /// both the stable identity row and any materialized compatibility session so the next resolved
    /// command sees the new ceiling without requiring a restart. Project remains descriptive
    /// metadata; it is not an identity or authorization partition.
    pub async fn grant_agent_tier(
        &self,
        caller: &Caller,
        req: GrantTierRequest,
    ) -> Result<GrantTierResponse, ContractError> {
        nexus_identity::permissions::authorize(caller, "agent.admin").map_err(|e| e.to_contract_error())?;
        self.require_human_admin(caller).await?;
        if req.tier == Tier::System {
            return Err(NexusError::Invalid(
                "tier system is never granted; only local.system.ensure creates it".into(),
            )
            .to_contract_error());
        }

        let row = self
            .resolve_agent(req.agent_id.as_ref(), Some(&req.name))
            .await?;
        // A system identity keeps its own tier: its admin commands come only from a declared,
        // operator-approved grant, never from a tier change.
        if row.tier == Tier::System.token()
            || agent_metadata_is_system_identity(row.metadata_json.as_deref())
        {
            return Err(NexusError::Forbidden(
                "a system identity's tier cannot be changed".into(),
            )
            .to_contract_error());
        }
        let sessions = Sessions::new(&self.store);
        let session = self.session_row_for_agent_id(&row.agent_id).await?;
        if matches!(session.as_ref(), Some(s) if !s.is_agent()) {
            return Err(NexusError::Unauthorized.to_contract_error());
        }

        let tier = tier_token(req.tier);
        Agents::new(&self.store)
            .set_tier(&row.agent_id, tier)
            .await
            .map_err(|e| e.to_contract_error())?;
        if let Some(session) = session {
            sessions
                .set_tier(&session.session_id, tier)
                .await
                .map_err(|e| e.to_contract_error())?;
        }

        Ok(GrantTierResponse {
            name: row.name,
            tier: req.tier,
        })
    }

    /// Admin-guarded: create a durable agent identity.
    pub async fn create_agent_identity(
        &self,
        caller: &Caller,
        req: AgentCreateRequest,
    ) -> Result<AgentCreateResponse, ContractError> {
        nexus_identity::permissions::authorize(caller, "agent.admin").map_err(|e| e.to_contract_error())?;
        let name = req.name.trim();
        if name.is_empty() {
            return Err(Self::invalid_agent_params("agent name is required"));
        }
        if name.contains('@') {
            return Err(Self::invalid_agent_params(
                "local agent name must not contain '@' (`name@node` is reserved for linked remote agents)",
            ));
        }
        let project = req.project.unwrap_or_else(|| caller.project.clone());
        let default_harness = req.default_harness.map(Self::harness_to_store);
        let row_id = Agents::new(&self.store)
            .create(NewAgent {
                agent_id: Self::new_agent_id().0,
                project,
                name: Some(name.to_string()),
                default_harness,
                role: req.role,
                tier: Some("agent".to_string()),
                owner: None,
            })
            .await
            .map_err(|e| e.to_contract_error())?;
        if let Some(auto_reply) = req.auto_reply {
            let updated = Metadata::new(&self.store)
                .set_agent_auto_reply(&row_id, auto_reply)
                .await
                .map_err(|e| e.to_contract_error())?;
            self.emit_agent_metadata_updated(
                &row_id,
                Some(name),
                &updated.metadata,
                updated.revision,
            )
            .await;
        }
        let row = Agents::new(&self.store)
            .find_by_id(&row_id)
            .await
            .map_err(|e| e.to_contract_error())?
            .ok_or_else(|| Self::agent_not_found(row_id))?;
        Ok(AgentCreateResponse {
            agent: self.row_to_agent_summary(row, None),
            credential: None,
        })
    }

    /// List durable agents through an explicit presentation filter.
    ///
    /// The caller project is the compatibility default when the request omits that filter; it is
    /// not used to authorize or resolve an identity.
    pub async fn list_agent_identities(
        &self,
        caller: &Caller,
        req: AgentListRequest,
    ) -> Result<AgentListResponse, ContractError> {
        let project = req.project.unwrap_or_else(|| caller.project.clone());
        let runtimes = AgentRuntimes::new(&self.store);
        let subagents = self.live_subagents_snapshot().await;
        let supervision = self.supervision_snapshot().await?;
        let mut agents = Vec::new();
        for row in Agents::new(&self.store)
            .list(Some(&project), req.include_disabled.unwrap_or(false))
            .await
            .map_err(|e| e.to_contract_error())?
        {
            if row.agent_id.starts_with("h_") {
                continue;
            }
            let active = runtimes
                .active_for_agent(&row.agent_id)
                .await
                .map_err(|e| e.to_contract_error())?;
            agents.push(self.row_to_agent_summary_with_subagents(
                row,
                active,
                &subagents,
                &supervision,
            ));
        }
        Ok(AgentListResponse { agents })
    }

    /// Show a durable agent identity and its runtime history.
    pub async fn show_agent_identity(
        &self,
        _caller: &Caller,
        req: AgentShowRequest,
    ) -> Result<AgentShowResponse, ContractError> {
        let row = self
            .resolve_agent(req.agent_id.as_ref(), req.name.as_deref())
            .await?;
        let runtimes_repo = AgentRuntimes::new(&self.store);
        let subagents = self.live_subagents_snapshot().await;
        let supervision = self.supervision_snapshot().await?;
        let active = runtimes_repo
            .active_for_agent(&row.agent_id)
            .await
            .map_err(|e| e.to_contract_error())?;
        let runtimes = runtimes_repo
            .list_for_agent(&row.agent_id, true)
            .await
            .map_err(|e| e.to_contract_error())?
            .into_iter()
            .map(|rt| self.row_to_runtime_summary_with_subagents(rt, &subagents, &supervision))
            .collect();
        Ok(AgentShowResponse {
            agent: self.row_to_agent_summary_with_subagents(row, active, &subagents, &supervision),
            runtimes,
        })
    }

    /// Grant delegated access to a managed agent session.
    ///
    /// Owners and co-owners may delegate `viewer`/`coOwner` access. Admin override follows the
    /// protected-target policy used by remove/delete: local/root human admins can override any
    /// target, while agent-admin override is limited to ordinary agent targets.
    pub async fn grant_agent_access(
        &self,
        caller: &Caller,
        req: AgentAccessGrantRequest,
    ) -> Result<AgentAccessGrantResponse, ContractError> {
        let target = self
            .resolve_agent(req.agent_id.as_ref(), Some(&req.name))
            .await?;
        self.enforce_agent_acl_authority(caller, &target).await?;
        let principal = req.principal.trim();
        if principal.is_empty() {
            return Err(Self::invalid_agent_params("principal name is required (usage: nexus agents grant-access <agent-name> <principal> <viewer|co_owner>)"));
        }
        let project = req.project.unwrap_or_else(|| caller.project.clone());
        let role = agent_access_role_to_store(req.role);
        let principal_refs = self
            .resolve_acl_principal_refs(&project, principal, req.principal_agent_id.as_ref())
            .await?;

        let grant = AgentAccessGrants::new(&self.store)
            .grant(NewAgentAccessGrant {
                agent_id: target.agent_id.clone(),
                principal_project: principal_refs.project.clone(),
                principal_name: principal_refs.name,
                principal_session_id: principal_refs.session_id,
                principal_agent_id: principal_refs.agent_id,
                role: role.to_string(),
                granted_by_name: caller.name.clone(),
                granted_by_project: caller.project.clone(),
            })
            .await
            .map_err(|e| e.to_contract_error())?;
        self.record_agent_acl_audit(
            &target,
            serde_json::json!({
                "op": "grant",
                "actor": caller.name,
                "actorProject": caller.project,
                "principal": grant.principal_name,
                "principalProject": grant.principal_project,
                "role": grant.role,
                "at": grant.updated_at,
            }),
        )
        .await?;
        self.republish_materialized_identity(&target).await;

        Ok(AgentAccessGrantResponse {
            name: target.name,
            principal: grant.principal_name,
            project: grant.principal_project,
            role: store_agent_access_role(&grant.role)?,
        })
    }

    /// Revoke delegated access to a managed agent session.
    ///
    /// Revocation uses the same authority rule as grants. When a durable principal id resolves,
    /// revoke removes both the id-keyed grant and the requested legacy name-keyed grant so mixed
    /// compatibility rows do not keep authorizing the current label. Removing non-existent grants
    /// is idempotent and returns `revoked=false`.
    pub async fn revoke_agent_access(
        &self,
        caller: &Caller,
        req: AgentAccessRevokeRequest,
    ) -> Result<AgentAccessRevokeResponse, ContractError> {
        let target = self
            .resolve_agent(req.agent_id.as_ref(), Some(&req.name))
            .await?;
        self.enforce_agent_acl_authority(caller, &target).await?;
        let principal = req.principal.trim();
        if principal.is_empty() {
            return Err(Self::invalid_agent_params("principal name is required (usage: nexus agents grant-access <agent-name> <principal> <viewer|co_owner>)"));
        }
        let project = req.project.unwrap_or_else(|| caller.project.clone());
        let principal_refs = self
            .resolve_acl_principal_refs(&project, principal, req.principal_agent_id.as_ref())
            .await?;
        let grants = AgentAccessGrants::new(&self.store);
        let revoked = match principal_refs.agent_id {
            Some(principal_agent_id) => {
                let revoked_by_id = grants
                    .revoke_by_principal_agent_id(&target.agent_id, &principal_agent_id)
                    .await
                    .map_err(|e| e.to_contract_error())?;
                let revoked_by_name = grants
                    .revoke(
                        &target.agent_id,
                        &principal_refs.project,
                        &principal_refs.name,
                    )
                    .await
                    .map_err(|e| e.to_contract_error())?;
                revoked_by_id || revoked_by_name
            }
            None => grants
                .revoke(
                    &target.agent_id,
                    &principal_refs.project,
                    &principal_refs.name,
                )
                .await
                .map_err(|e| e.to_contract_error())?,
        };
        self.record_agent_acl_audit(
            &target,
            serde_json::json!({
                "op": "revoke",
                "actor": caller.name,
                "actorProject": caller.project,
                "principal": principal_refs.name.clone(),
                "principalProject": principal_refs.project.clone(),
                "revoked": revoked,
                "at": now(),
            }),
        )
        .await?;
        self.republish_materialized_identity(&target).await;

        Ok(AgentAccessRevokeResponse {
            name: target.name,
            principal: principal_refs.name,
            project: principal_refs.project,
            revoked,
        })
    }

    /// Transfer durable ownership of a managed agent session.
    ///
    /// Only the current owner or an admin override may transfer ownership. Co-owner grants remain
    /// delegation rights and do not authorize replacing the `owner_*` fact.
    pub async fn transfer_agent_owner(
        &self,
        caller: &Caller,
        req: AgentOwnerTransferRequest,
    ) -> Result<AgentOwnerTransferResponse, ContractError> {
        let target = self
            .resolve_agent(req.agent_id.as_ref(), Some(&req.name))
            .await?;
        self.enforce_agent_owner_transfer_authority(caller, &target)
            .await?;
        let owner = req.owner.trim();
        if owner.is_empty() {
            return Err(Self::invalid_agent_params("owner name is required (usage: nexus agents transfer-owner <agent-name> <new-owner>)"));
        }
        let project = req.project.unwrap_or_else(|| caller.project.clone());
        let next_owner = self
            .resolve_transfer_owner(&project, owner, req.owner_agent_id.as_ref())
            .await?;
        let previous_owner = target.owner_name.clone();
        let previous_project = target.owner_project.clone();

        Agents::new(&self.store)
            .set_owner(&target.agent_id, &next_owner)
            .await
            .map_err(|e| e.to_contract_error())?;
        self.record_agent_acl_audit(
            &target,
            serde_json::json!({
                "op": "transfer",
                "actor": caller.name,
                "actorProject": caller.project,
                "previousOwner": previous_owner.clone(),
                "previousProject": previous_project.clone(),
                "owner": next_owner.name.clone(),
                "ownerProject": next_owner.project.clone(),
                "at": now(),
            }),
        )
        .await?;
        self.republish_materialized_identity(&target).await;

        Ok(AgentOwnerTransferResponse {
            name: target.name,
            previous_owner,
            previous_project,
            owner: next_owner.name,
            project: next_owner.project,
        })
    }

    /// Admin-guarded: create a runtime credential and return the plaintext secret once.
    pub async fn create_agent_credential(
        &self,
        caller: &Caller,
        req: AgentCredentialCreateRequest,
    ) -> Result<AgentCredentialCreateResponse, ContractError> {
        nexus_identity::permissions::authorize(caller, "agent.admin").map_err(|e| e.to_contract_error())?;
        let row = self
            .resolve_agent(req.agent_id.as_ref(), req.name.as_deref())
            .await?;
        let credential_id = Self::new_credential_id();
        let secret = Self::new_runtime_secret();
        AgentCredentials::new(&self.store)
            .create_hash(NewAgentCredential {
                credential_id: credential_id.0.clone(),
                agent_id: row.agent_id.clone(),
                secret_hash: hash_runtime_credential(&secret),
                purpose: req.purpose.clone(),
                label: req.label.clone(),
                scopes_json: serde_json::to_string(&req.scopes).map_err(|e| {
                    NexusError::Internal(format!("failed to encode credential scopes: {e}"))
                        .to_contract_error()
                })?,
                metadata_json: None,
            })
            .await
            .map_err(|e| e.to_contract_error())?;
        Ok(AgentCredentialCreateResponse {
            credential_id,
            agent_id: AgentId(row.agent_id),
            secret,
            label: req.label,
            purpose: req.purpose,
            scopes: req.scopes,
        })
    }

    /// Admin-guarded: revoke a runtime credential.
    pub async fn revoke_agent_credential(
        &self,
        caller: &Caller,
        req: AgentCredentialRevokeRequest,
    ) -> Result<AgentCredentialRevokeResponse, ContractError> {
        nexus_identity::permissions::authorize(caller, "agent.admin").map_err(|e| e.to_contract_error())?;
        let credentials = AgentCredentials::new(&self.store);
        let credential = credentials
            .find_by_id(&req.credential_id.0)
            .await
            .map_err(|e| e.to_contract_error())?
            .ok_or_else(|| {
                NexusError::NotFound(format!("credential:{}", req.credential_id.0))
                    .to_contract_error()
            })?;
        credentials
            .revoke(&req.credential_id.0)
            .await
            .map_err(|e| e.to_contract_error())?;
        self.clear_active_runtime_client_key(&credential.agent_id)
            .await
            .map_err(|e| e.to_contract_error())?;
        Ok(AgentCredentialRevokeResponse {
            credential_id: req.credential_id,
            revoked: true,
        })
    }

    /// List runtimes for a durable agent identity.
    pub async fn list_agent_runtimes(
        &self,
        _caller: &Caller,
        req: AgentRuntimeListRequest,
    ) -> Result<AgentRuntimeListResponse, ContractError> {
        let row = self
            .resolve_agent(req.agent_id.as_ref(), req.name.as_deref())
            .await?;
        let subagents = self.live_subagents_snapshot().await;
        let supervision = self.supervision_snapshot().await?;
        let runtimes = AgentRuntimes::new(&self.store)
            .list_for_agent(&row.agent_id, req.include_stopped.unwrap_or(false))
            .await
            .map_err(|e| e.to_contract_error())?
            .into_iter()
            .map(|rt| self.row_to_runtime_summary_with_subagents(rt, &subagents, &supervision))
            .collect();
        Ok(AgentRuntimeListResponse {
            agent_id: AgentId(row.agent_id),
            runtimes,
        })
    }

    /// Read one core entity's opaque metadata JSON bag.
    pub async fn get_entity_metadata(
        &self,
        caller: &Caller,
        req: MetadataGetRequest,
    ) -> Result<MetadataResponse, RpcError> {
        let entity = metadata_entity(req.entity);
        let repo = Metadata::new(&self.store);
        let row = if entity == MetadataEntity::Thread {
            let selector = match req.id_kind.as_deref() {
                Some("id") => nexus_store::repos::metadata::ThreadSelector::Id(&req.id),
                Some("name") => nexus_store::repos::metadata::ThreadSelector::Name(&req.id),
                None => nexus_store::repos::metadata::ThreadSelector::IdOrName(&req.id),
                Some(other) => {
                    return Err(crate::error::nexus_error_to_rpc(&NexusError::Invalid(
                        format!("invalid thread idKind {other:?}; expected \"id\" or \"name\""),
                    )));
                }
            };
            repo.get_thread_by_selector(&caller.project, selector)
                .await
                .map_err(|e| crate::error::nexus_error_to_rpc(&e))?
        } else {
            repo.get(&caller.project, entity, &req.id)
                .await
                .map_err(|e| crate::error::nexus_error_to_rpc(&e))?
        };
        let etag = (row.entity == MetadataEntity::Agent).then(|| format!("\"{}\"", row.revision));
        Ok(MetadataResponse {
            entity: metadata_entity_kind(row.entity),
            id: row.id,
            agent_id: row.agent_id,
            metadata: row.metadata,
            revision: row.revision,
            etag,
        })
    }

    /// Merge-patch (for agents by default) or replace a core entity's opaque metadata JSON bag.
    ///
    /// Metadata is authenticated and otherwise ungated integration state, with two agent keys as
    /// the exception, checked atomically with the write: `role` (it drives the Gateway MCP ACL
    /// `role:` subjects) may be set, changed or cleared only by a local operator, and every such
    /// change is appended to the agent's ACL audit; `nexusAclAudit` is daemon-owned and no
    /// external caller may write or remove it. Refusals are `forbidden` (HTTP 403).
    pub async fn set_entity_metadata(
        &self,
        caller: &Caller,
        req: MetadataSetRequest,
    ) -> Result<MetadataResponse, RpcError> {
        let entity = metadata_entity(req.entity);
        let repo = Metadata::new(&self.store);
        let row = if entity == MetadataEntity::Agent {
            let writer = self
                .agent_metadata_writer(caller)
                .await
                .map_err(|e| crate::error::contract_to_rpc(&e))?;
            if let Some(obj) = req.metadata.as_object() {
                let touches_auto_approve = obj
                    .contains_key(nexus_store::repos::AGENT_AUTO_APPROVE_PERMISSIONS_METADATA_KEY)
                    || obj.contains_key("auto_approve_permissions");
                if touches_auto_approve
                    && !writer.human_operator
                    && !crate::daemon::system_identities::is_delegated_full_operator_caller(caller)
                {
                    return Err(crate::error::nexus_error_to_rpc(&NexusError::Forbidden(
                        "agent metadata key `autoApprovePermissions` is operator-only: only a \
                         local operator can set, change or clear auto-approve permissions"
                            .into(),
                    )));
                }
                let requested_proxy_off = obj
                    .get(nexus_store::repos::AGENT_PROXY_ENABLED_METADATA_KEY)
                    .and_then(serde_json::Value::as_bool)
                    .or_else(|| {
                        obj.get("proxy_enabled")
                            .and_then(serde_json::Value::as_bool)
                    })
                    == Some(false);
                if requested_proxy_off {
                    if !writer.human_operator {
                        return Err(crate::error::nexus_error_to_rpc(&NexusError::Forbidden(
                            "agent metadata key `proxyEnabled` is operator-only: only a local \
                             operator can set, change or clear an agent's proxy routing setting"
                                .into(),
                        )));
                    }
                    if let Ok(existing) = repo.get(&caller.project, MetadataEntity::Agent, &req.id).await {
                        if let Some(target_agent_id) = existing.agent_id.as_deref() {
                            crate::daemon::account_launch::validate_agent_proxy_disable_allowed(
                                &self.store,
                                target_agent_id,
                                None,
                            )
                            .await
                            .map_err(|e| crate::error::nexus_error_to_rpc(&e))?;
                        }
                    }
                }
            }
            let updated = repo
                .write_agent_metadata_as(
                    &req.id,
                    &req.metadata,
                    req.expected_revision,
                    req.replace == Some(true),
                    &writer,
                )
                .await
                .map_err(|e| crate::error::nexus_error_to_rpc(&e))?;
            if let Some(resolved_agent_id) = updated.agent_id.as_deref() {
                let agent_name = Agents::new(&self.store)
                    .find_by_id(resolved_agent_id)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|agent| agent.name);
                self.emit_agent_metadata_updated(
                    resolved_agent_id,
                    agent_name.as_deref(),
                    &updated.metadata,
                    updated.revision,
                )
                .await;
            }
            updated
        } else if entity == MetadataEntity::Thread {
            let selector = match req.id_kind.as_deref() {
                Some("id") => nexus_store::repos::metadata::ThreadSelector::Id(&req.id),
                Some("name") => nexus_store::repos::metadata::ThreadSelector::Name(&req.id),
                None => nexus_store::repos::metadata::ThreadSelector::IdOrName(&req.id),
                Some(other) => {
                    return Err(crate::error::nexus_error_to_rpc(&NexusError::Invalid(
                        format!("invalid thread idKind {other:?}; expected \"id\" or \"name\""),
                    )));
                }
            };
            repo.set_thread_by_selector(&caller.project, selector, &req.metadata)
                .await
                .map_err(|e| crate::error::nexus_error_to_rpc(&e))?
        } else {
            repo.set(&caller.project, entity, &req.id, &req.metadata)
                .await
                .map_err(|e| crate::error::nexus_error_to_rpc(&e))?
        };
        self.append_metadata_action_best_effort(caller, row.entity, &row.id)
            .await;
        let etag = (row.entity == MetadataEntity::Agent).then(|| format!("\"{}\"", row.revision));
        Ok(MetadataResponse {
            entity: metadata_entity_kind(row.entity),
            id: row.id,
            agent_id: row.agent_id,
            metadata: row.metadata,
            revision: row.revision,
            etag,
        })
    }

    /// The caller facts the agent-metadata guard needs: operator status and a stable identity
    /// for the role-change audit event.
    async fn agent_metadata_writer(
        &self,
        caller: &Caller,
    ) -> Result<AgentMetadataWriter, ContractError> {
        let actor_id = match (&caller.agent_id, &caller.principal_id) {
            (Some(agent_id), _) => format!("agent:{}", agent_id.0),
            (None, Some(principal_id)) => format!("principal:{principal_id}"),
            (None, None) => format!("session:{}", caller.session.0),
        };
        let human_operator = self.caller_is_local_operator(caller).await?;
        Ok(AgentMetadataWriter {
            // T-1296: `role` is operator authority, so a privileged agent may set it too (still
            // audited with its actor). `default_mode` stays with the human operator.
            operator: human_operator || self.caller_is_admin_agent(caller).await?,
            human_operator,
            actor: caller.name.clone(),
            actor_id,
            actor_project: caller.project.clone(),
            at: now(),
        })
    }

    async fn append_metadata_action_best_effort(
        &self,
        caller: &Caller,
        entity: MetadataEntity,
        id: &str,
    ) {
        let token = entity.token();
        if let Err(error) = DeveloperEvents::new(&self.store)
            .append_action(
                &format!("sys.metadata.{token}"),
                "metadata.set",
                Some(&caller.name),
                matches!(entity, MetadataEntity::Thread).then_some(id),
                matches!(entity, MetadataEntity::Agent).then_some(id),
                matches!(entity, MetadataEntity::Session).then_some(id),
                serde_json::json!({
                    "entity": token,
                    "id": id,
                }),
                now(),
            )
            .await
        {
            tracing::warn!(
                target: "nexus::identity_admin",
                entity = token,
                id,
                error = ?error,
                "failed to append metadata action developer event"
            );
        }
    }

    /// Invalidate the active runtime's command client key after credential revocation. The process
    /// may still be alive, but its next command intent must fail caller verification instead of
    /// continuing under stale authority.
    async fn clear_active_runtime_client_key(&self, agent_id: &str) -> Result<(), NexusError> {
        let Some(runtime) = AgentRuntimes::new(&self.store)
            .active_for_agent(agent_id)
            .await?
        else {
            return Ok(());
        };
        Sessions::new(&self.store)
            .clear_client_key(&SessionId(runtime.runtime_id))
            .await
    }
}

/// The tier token stored on `sessions.tier`.
fn tier_token(t: Tier) -> &'static str {
    t.token()
}

fn protected_remove_target(row: &SessionRow) -> bool {
    row.is_human()
        || row.tier == tier_token(Tier::Admin)
        || row
            .role
            .as_deref()
            .is_some_and(|role| role.eq_ignore_ascii_case("lead"))
}

fn agent_access_role_to_store(role: AgentAccessRole) -> &'static str {
    match role {
        AgentAccessRole::Viewer => ROLE_VIEWER,
        AgentAccessRole::CoOwner => ROLE_CO_OWNER,
    }
}

fn store_agent_access_role(role: &str) -> Result<AgentAccessRole, ContractError> {
    match role {
        ROLE_VIEWER => Ok(AgentAccessRole::Viewer),
        ROLE_CO_OWNER => Ok(AgentAccessRole::CoOwner),
        other => Err(
            NexusError::Invalid(format!("unknown agent access role: {other}")).to_contract_error(),
        ),
    }
}

fn metadata_entity(kind: MetadataEntityKind) -> MetadataEntity {
    match kind {
        MetadataEntityKind::Message => MetadataEntity::Message,
        MetadataEntityKind::Session => MetadataEntity::Session,
        MetadataEntityKind::Thread => MetadataEntity::Thread,
        MetadataEntityKind::Agent => MetadataEntity::Agent,
    }
}

fn metadata_entity_kind(entity: MetadataEntity) -> MetadataEntityKind {
    match entity {
        MetadataEntity::Message => MetadataEntityKind::Message,
        MetadataEntity::Session => MetadataEntityKind::Session,
        MetadataEntity::Thread => MetadataEntityKind::Thread,
        MetadataEntity::Agent => MetadataEntityKind::Agent,
    }
}

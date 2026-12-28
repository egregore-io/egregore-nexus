//! Exact active native ACP session configuration. Reads never launch or discover a harness.
use std::sync::Arc;

use futures::FutureExt;
use nexus_contracts::{codes, Caller, ContractError, SessionId, Tier};
use nexus_store::{
    repos::{AgentAccessGrants, AgentRuntimes, Agents, Sessions},
    types::AgentAccessGrantRow,
    Store,
};
use serde_json::{json, Value};

pub struct UnsupportedAcpSessions;
#[async_trait::async_trait]
impl nexus_contracts::AcpSessionPort for UnsupportedAcpSessions {}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StateRequest {
    pub agent_id: String,
    pub expected_session_id: String,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CallRequest {
    pub agent_id: String,
    pub expected_session_id: String,
    pub method: String,
    pub params: Value,
}

fn error(code: i32, message: &str) -> ContractError {
    ContractError {
        code,
        message: message.into(),
    }
}

/// Certify the exact active Store binding, not a mutable label or a previous native root.
pub async fn binding(
    store: &Store,
    agent_id: &str,
    session: &SessionId,
) -> Result<Value, ContractError> {
    if agent_id.trim().is_empty() || session.0.trim().is_empty() {
        return Err(error(
            codes::INVALID_PARAMS,
            "agentId and expectedSessionId are required",
        ));
    }
    let runtimes = AgentRuntimes::new(store);
    let active = runtimes
        .active_for_agent(agent_id)
        .await
        .map_err(|e| e.to_contract_error())?
        .ok_or_else(|| error(codes::NOT_FOUND, "agent has no active runtime"))?;
    let row = Sessions::new(store)
        .find_by_session_id(session)
        .await
        .map_err(|e| e.to_contract_error())?
        .ok_or_else(|| error(codes::NOT_FOUND, "public Nexus session does not exist"))?;
    if active.runtime_id != session.0
        || active.agent_id != agent_id
        || row.agent_id.as_deref() != Some(agent_id)
        || !runtimes
            .active_sibling_runtime_pairs(agent_id, &active.runtime_id)
            .await
            .map_err(|e| e.to_contract_error())?
            .is_empty()
    {
        return Err(error(
            codes::INVALID_PARAMS,
            "active agent/runtime/session binding changed",
        ));
    }
    Ok(json!({"agentId":agent_id,"runtimeId":active.runtime_id,"sessionId":session.0}))
}

/// Same explicit-bound-principal rules as child streams, with co-owner required for control.
pub async fn authorize(
    store: &Store,
    caller: &Caller,
    agent_id: &str,
    session: &SessionId,
    write: bool,
) -> Result<(), ContractError> {
    authorized_grant(store, caller, agent_id, session, write)
        .await
        .map(|_| ())
}

// A delegated decision returns the actual row that matched. Direct authority
// (admin, self, or owner) has no grant. Both checks use this same decision.
pub(crate) async fn authorized_grant(
    store: &Store,
    caller: &Caller,
    agent_id: &str,
    session: &SessionId,
    write: bool,
) -> Result<Option<AgentAccessGrantRow>, ContractError> {
    authorized_grant_for_action(store, caller, agent_id, session, write, None).await
}

pub(crate) async fn authorized_grant_for_action(
    store: &Store,
    caller: &Caller,
    agent_id: &str,
    session: &SessionId,
    write: bool,
    required_operate_action: Option<&str>,
) -> Result<Option<AgentAccessGrantRow>, ContractError> {
    let agent = Agents::new(store)
        .find_by_id(agent_id)
        .await
        .map_err(|e| e.to_contract_error())?
        .ok_or_else(|| error(codes::NOT_FOUND, "unknown agent"))?;
    // Self is the shared rule's first step and needs no further facts: decide it before any other
    // store read. A channel re-check runs while lifecycle boundaries hold the store, and the
    // target's own session must not wait behind them.
    if caller.session == *session || caller.agent_id.as_ref().is_some_and(|id| id.0 == agent_id) {
        return Ok(None);
    }
    // Authentication evidence the daemon verifies itself: the owner's own peer, then a device
    // (re-checked against its live grant). A device never has reach.
    if crate::daemon::device_authority::is_verified_owner_peer_caller(caller) {
        return Ok(None);
    }
    if crate::daemon::device_authority::is_verified_device_caller(caller) {
        crate::daemon::device_authority::recheck_verified_device_caller(
            store,
            caller,
            agent_id,
            if write { "operate" } else { "read" },
            required_operate_action,
            nexus_common::now(),
        )
        .await?;
        return Ok(None);
    }
    // T-1234 2(b): everything else is the one shared agent-access rule (nexus-identity
    // agent_access, the same rule the Gateway applies). This site only gathers the facts.
    use nexus_identity::agent_access::{
        decide_agent_access, AgentAccessCaller, AgentAccessDecision, AgentAccessGrant,
        AgentAccessMode, AgentAccessTarget,
    };
    let sessions = Sessions::new(store);
    let caller_row = sessions
        .find_by_session_id(&caller.session)
        .await
        .map_err(|e| e.to_contract_error())?;
    let human = match &caller_row {
        Some(row) => row.is_human(),
        None => caller.session.0 == crate::local_operator::LOCAL_OPERATOR_SESSION_ID,
    };
    let target_row = sessions
        .find_by_session_id(session)
        .await
        .map_err(|e| e.to_contract_error())?;
    let grant_rows = AgentAccessGrants::new(store)
        .list_for_agent(agent_id)
        .await
        .map_err(|e| e.to_contract_error())?;
    let decision = {
        let facts_caller = AgentAccessCaller {
            human,
            device: false,
            tier: Some(caller.tier),
            agent_id: caller.agent_id.as_ref().map(|id| id.0.as_str()),
            session_id: Some(caller.session.0.as_str()),
            project: caller.project.as_str(),
            name: caller.name.as_str(),
        };
        let target = AgentAccessTarget {
            agent_id: Some(agent_id),
            session_id: Some(session.0.as_str()),
            owner_agent_id: agent.owner_agent_id.as_deref(),
            owner_session_id: agent.owner_session_id.as_deref(),
            owner_name: agent.owner_name.as_deref(),
            owner_project: agent.owner_project.as_deref(),
            agent_tier: Some(agent.tier.as_str()),
            session_kind: target_row
                .as_ref()
                .filter(|row| row.is_human())
                .map(|_| "human"),
            session_tier: target_row.as_ref().map(|row| row.tier.as_str()),
            role: agent.role.as_deref(),
        };
        let grants: Vec<AgentAccessGrant<'_>> = grant_rows
            .iter()
            .map(|row| AgentAccessGrant {
                role: row.role.as_str(),
                principal_project: row.principal_project.as_str(),
                principal_name: row.principal_name.as_str(),
                principal_agent_id: row.principal_agent_id.as_deref(),
                principal_session_id: row.principal_session_id.as_deref(),
            })
            .collect();
        let mode = if write {
            AgentAccessMode::Control
        } else {
            AgentAccessMode::Read
        };
        decide_agent_access(&facts_caller, &target, &grants, mode)
    };
    match decision {
        AgentAccessDecision::Grant(index) => Ok(Some(grant_rows[index].clone())),
        AgentAccessDecision::Deny => Err(error(
            codes::UNAUTHORIZED,
            "native ACP session requires owner/admin or an appropriately bound access grant",
        )),
        _ => Ok(None),
    }
}

// Private context for the one ACP call that creates detached work. Task-local scope
// follows the dispatch future through the existing ports and is never inherited by a worker.
pub(crate) type ConfigureCheck = Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync>;
tokio::task_local! {
    pub(crate) static MODEL_SWITCH_CHECK: ConfigureCheck;
}

pub(crate) fn capture_configure_check() -> Result<ConfigureCheck, ContractError> {
    MODEL_SWITCH_CHECK
        .try_with(Arc::clone)
        .map_err(|_| error(codes::UNAUTHORIZED, "authority_unavailable"))
}

pub(crate) fn configure_check(
    state: &crate::daemon::AppState,
    caller: Caller,
    agent_id: String,
    session: SessionId,
    retained: Option<AgentAccessGrantRow>,
) -> ConfigureCheck {
    let store = state.store.clone();
    let identity = state.identity.clone();
    let registered = crate::daemon::daemon_ipc::REGISTERED_QUERY_CREDENTIAL
        .try_with(Clone::clone)
        .ok()
        .flatten();
    Arc::new(move || {
        // The embedded Store reads complete synchronously. A future Store that needs
        // to park cannot certify admission under the native lock; fail closed.
        async {
            check_requesting_principal(&store, &caller).await?;
            if let Some(credential) = &registered {
                credential
                    .recheck(&store, identity.as_ref(), &caller)
                    .await?;
            } else if caller.agent_id.is_some() {
                return Err("authority_unavailable");
            }
            binding(&store, &agent_id, &session)
                .await
                .map_err(|_| "native_binding_changed")?;
            let current = authorized_grant(&store, &caller, &agent_id, &session, true)
                .await
                .map_err(|e| match e.code {
                    codes::UNAUTHORIZED | codes::NOT_FOUND => "authority_revoked",
                    _ => "authority_unavailable",
                })?;
            // The Store keys grants by target/project/name and binds optional stable
            // principal IDs. Its creation timestamp survives role updates on that row.
            let same = match (&retained, current) {
                (None, None) => true,
                (Some(old), Some(now)) => {
                    old.principal_project == now.principal_project
                        && old.principal_name == now.principal_name
                        && old.principal_session_id == now.principal_session_id
                        && old.principal_agent_id == now.principal_agent_id
                        && old.created_at == now.created_at
                }
                _ => false,
            };
            if same {
                Ok(())
            } else {
                Err("authority_revoked")
            }
        }
        .now_or_never()
        .unwrap_or(Err("authority_unavailable"))
    })
}

async fn check_requesting_principal(store: &Store, caller: &Caller) -> Result<(), &'static str> {
    if crate::daemon::device_authority::is_verified_device_caller(caller)
        || crate::daemon::device_authority::is_verified_owner_peer_caller(caller)
    {
        return Ok(());
    }
    // The boot-authenticated local operator has no registration row.
    if caller.session.0 == crate::local_operator::LOCAL_OPERATOR_SESSION_ID
        && caller.agent_id.is_none()
        && caller.tier == Tier::Admin
    {
        return Ok(());
    }
    let row = Sessions::new(store)
        .find_by_session_id(&caller.session)
        .await
        .map_err(|_| "authority_unavailable")?
        .ok_or("authority_revoked")?;
    let agent_id = caller.agent_id.as_ref().map(|id| id.0.as_str());
    // The exact stored tier: a caller must not keep a reach (admin or system) its row lost.
    if row.agent_id.as_deref() != agent_id || Tier::from_stored(&row.tier) != caller.tier {
        return Err("authority_revoked");
    }
    // Only look up the retained stable IDs. A name must never select another caller.
    let (project, name) = if let Some(id) = agent_id {
        let agent = Agents::new(store)
            .find_by_id(id)
            .await
            .map_err(|_| "authority_unavailable")?
            .ok_or("authority_revoked")?;
        (
            agent.project,
            agent.name.unwrap_or_else(|| row.display_name()),
        )
    } else {
        (row.project, row.name.ok_or("authority_revoked")?)
    };
    if caller.project == project && caller.name == name {
        Ok(())
    } else {
        Err("authority_revoked")
    }
}

pub fn allow_method(method: &str) -> Result<(), ContractError> {
    if !matches!(
        method,
        "session/set_config_option"
            | "session/set_mode"
            | "session/set_model"
            | "session/cancel"
            | crate::daemon::headed_acp::STOP
            | crate::daemon::headed_acp::COMPACT
            | nexus_contracts::headed_models::QUEUE_MODEL_SWITCH
            | nexus_contracts::history_ops::SESSION_FORK
            | nexus_contracts::history_ops::NEXUS_SESSION_FORK
            | nexus_contracts::history_ops::NEXUS_SESSION_REWIND
            | nexus_contracts::background_ops::NEXUS_SESSION_BACKGROUND_TASK
            | nexus_contracts::background_ops::NEXUS_SESSION_BACKGROUND_TASKS_LIST
            | nexus_contracts::background_ops::NEXUS_SESSION_BACKGROUND_TASKS_FOREGROUND
            | nexus_contracts::background_ops::NEXUS_SESSION_BACKGROUND_TASKS_STOP
    ) {
        return Err(error(
            codes::METHOD_NOT_FOUND,
            "native ACP call is not allowlisted",
        ));
    }
    Ok(())
}

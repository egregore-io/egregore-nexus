//! Additional limits on authenticated agent calls while owner signing is locked.
//! This module cannot authenticate a caller or substitute for a signed session.
use super::app::AppState;
use super::session_mint::OwnerKeyState;
use nexus_contracts::{codes, RpcError, Tier};

fn denied() -> RpcError {
    RpcError {
        code: codes::FORBIDDEN,
        message: "Current agent authority could not be confirmed".into(),
        data: None,
    }
}

/// Called after live binding, revocation and restricted-method checks. Missing
/// evidence must never fall back to the tier from the launch descriptor.
pub(crate) fn cap(
    state: &AppState,
    agent_id: &str,
    session_id: Option<&str>,
    method: &str,
    current: Option<Tier>,
) -> Result<Option<Tier>, RpcError> {
    match state.session_mints.owner_key_state() {
        OwnerKeyState::Unlocked { .. }
            if !state
                .session_key_proofs
                .requires_revalidation(agent_id, session_id) =>
        {
            return Ok(current)
        }
        // Unlock alone is not re-attestation. Wait for a newly verified session.
        OwnerKeyState::Unlocked { .. } => return Err(denied()),
        OwnerKeyState::Locked { .. } => {}
        OwnerKeyState::NoKey | OwnerKeyState::Lost { .. } => return Err(denied()),
    }
    let locked = || RpcError {
        message: state.session_mints.owner_notice().locked_message().into(),
        ..denied()
    };
    let session = session_id.filter(|id| !id.is_empty()).ok_or_else(locked)?;
    if agent_id.is_empty() || !matches!(current, Some(Tier::Agent | Tier::Admin)) {
        return Err(locked());
    }
    let Some((pid, Some(ticks))) = state.session_key_proofs.root_process(session) else {
        return Err(locked());
    };
    let binding = state.session_key_proofs.locked_binding(session);
    if !matches!(binding, Some((id, p, t)) if id == agent_id && p == pid && t == ticks) {
        return Err(locked());
    }
    if pid == 0
        || ticks == 0
        || nexus_common::process_ids::process_identity_for_pid(pid)
            .filter(|identity| identity.is_live)
            .and_then(|identity| identity.start_time_ticks)
            != Some(ticks)
    {
        return Err(locked());
    }
    // Keep this narrower than the ordinary tier until each additional route
    // consumes the live decision and cannot forward a cached delegation.
    match method {
        "whoami" | "members" | "agent.show" | "agent.list" | "inbox" | "read" | "messages.read"
        | "dm.history" | "thread.history" | "search" | "messages.search" | "send" | "dm" => {
            Ok(Some(Tier::Agent))
        }
        _ => Err(locked()),
    }
}

/// Launch configuration is prepared before the child process exists. A Hub
/// capability issued here could outlive both a failed spawn and a rank change.
pub(crate) fn may_issue_hub_token(state: &AppState) -> bool {
    matches!(
        state.session_mints.owner_key_state(),
        OwnerKeyState::Unlocked { .. }
    )
}

/// Verify the persisted process ledger after spawn. This records evidence only.
/// The router still requires live authority and the transport's caller proof.
pub(super) async fn bind_root(
    state: &AppState,
    session: &nexus_contracts::SessionId,
) -> Result<(), RpcError> {
    use nexus_contracts::{Kind, Locality};
    use nexus_store::repos::{
        AgentRuntimes, Agents, SessionBindingStatus, SessionBindings, Sessions,
    };

    let proofs = &state.session_key_proofs;
    let (agent, generation) = proofs.pending_generation(&session.0).ok_or_else(denied)?;
    let row = Sessions::new(&state.store)
        .find_by_session_id(session)
        .await
        .map_err(|_| denied())?
        .ok_or_else(denied)?;
    if !matches!(row.entity_kind(), Ok((Locality::Local, Kind::Agent)))
        || row.agent_id.as_deref() != Some(agent.as_str())
        || row.tier == Tier::System.token()
        || row.paused
    {
        return Err(denied());
    }
    let owner = Agents::new(&state.store)
        .find_by_id(&agent)
        .await
        .map_err(|_| denied())?
        .ok_or_else(denied)?;
    if owner.disabled_at.is_some()
        || owner.project != row.project
        || owner.tier == Tier::System.token()
    {
        return Err(denied());
    }
    let runtime = AgentRuntimes::new(&state.store)
        .find_by_runtime_id(&session.0)
        .await
        .map_err(|_| denied())?
        .ok_or_else(denied)?;
    let binding = SessionBindings::new(&state.store)
        .get(&agent)
        .await
        .map_err(|_| denied())?
        .ok_or_else(denied)?;
    let Some((pid, Some(ticks))) = proofs.root_process(&session.0) else {
        return Err(denied());
    };
    if !runtime.active
        || runtime.stopped_at.is_some()
        || runtime.agent_id != agent
        || runtime.os_pid != Some(i64::from(pid))
        || binding.status != SessionBindingStatus::Active
        || binding.active_session_id.as_deref() != Some(session.0.as_str())
        || binding
            .key_id
            .as_deref()
            .is_some_and(|id| binding.is_key_revoked(id))
        || !state.session_mints.is_owner_key_locked()
        || nexus_common::process_ids::process_identity_for_pid(pid)
            .filter(|identity| identity.is_live)
            .and_then(|identity| identity.start_time_ticks)
            != Some(ticks)
    {
        return Err(denied());
    }
    let handle = row.client_key.as_deref().ok_or_else(denied)?;
    proofs.pin_locked_binding(&session.0, &agent, pid, ticks, (generation, handle));
    if proofs.locked_binding(&session.0) != Some((agent, pid, ticks)) {
        return Err(denied());
    }
    Ok(())
}

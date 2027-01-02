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
    let proofs = &state.session_key_proofs;
    let (agent, generation) = proofs.pending_generation(&session.0).ok_or_else(denied)?;
    let (pid, ticks, handle) = live_root(state, session, &agent, Binding::External).await?;
    if !state.session_mints.is_owner_key_locked() {
        return Err(denied());
    }
    proofs.pin_locked_binding(&session.0, &agent, pid, ticks, (generation, &handle));
    if proofs.locked_binding(&session.0) != Some((agent, pid, ticks)) {
        return Err(denied());
    }
    Ok(())
}

/// The binding table is populated by external identity modules. Local
/// sessions without a module still have a signed head and a process ledger.
pub(super) enum Binding {
    Local,
    External,
}

async fn live_root(
    state: &AppState,
    session: &nexus_contracts::SessionId,
    agent: &str,
    expected: Binding,
) -> Result<(u32, u64, String), RpcError> {
    use nexus_contracts::{Kind, Locality};
    use nexus_store::repos::{
        AgentRuntimes, Agents, SessionBindingStatus, SessionBindings, Sessions,
    };

    let proofs = &state.session_key_proofs;
    let row = Sessions::new(&state.store)
        .find_by_session_id(session)
        .await
        .map_err(|_| denied())?
        .ok_or_else(denied)?;
    if !matches!(row.entity_kind(), Ok((Locality::Local, Kind::Agent)))
        || row.agent_id.as_deref() != Some(agent)
        || row.tier == Tier::System.token()
        || row.paused
    {
        return Err(denied());
    }
    let owner = Agents::new(&state.store)
        .find_by_id(agent)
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
    match SessionBindings::new(&state.store)
        .get(agent)
        .await
        .map_err(|_| denied())?
    {
        Some(binding)
            if matches!(expected, Binding::External)
                && binding.status == SessionBindingStatus::Active
                && binding.active_session_id.as_deref() == Some(session.0.as_str())
                && !binding
                    .key_id
                    .as_deref()
                    .is_some_and(|id| binding.is_key_revoked(id)) => {}
        None if matches!(expected, Binding::Local) => {}
        _ => return Err(denied()),
    }
    let Some((pid, Some(ticks))) = proofs.root_process(&session.0) else {
        return Err(denied());
    };
    if !runtime.active
        || runtime.stopped_at.is_some()
        || runtime.agent_id != agent
        || runtime.os_pid != Some(i64::from(pid))
        || pid == 0
        || ticks == 0
        || nexus_common::process_ids::process_identity_for_pid(pid)
            .filter(|identity| identity.is_live)
            .and_then(|identity| identity.start_time_ticks)
            != Some(ticks)
    {
        return Err(denied());
    }
    Ok((pid, ticks, row.client_key.ok_or_else(denied)?))
}

/// Retry on demand so either the process ledger or the signature can arrive last.
/// A flushed queue alone says nothing about a particular session.
pub(super) async fn revalidate(
    state: &AppState,
    agent: &str,
    session: &str,
    expected: Binding,
) -> Result<(), RpcError> {
    use super::session_mint::{current_verified_ticket_digest, verify_mint_record};
    use nexus_store::repos::SessionMints;

    let proofs = &state.session_key_proofs;
    let Some(generation) = proofs.locked_generation(session, agent) else {
        return Ok(());
    };
    if !matches!(
        state.session_mints.owner_key_state(),
        OwnerKeyState::Unlocked { .. }
    ) {
        return Ok(()); // cap still enforces the locked policy
    }
    let repo = SessionMints::new(&state.store);
    if repo
        .find_pending_signature(session)
        .await
        .map_err(|_| denied())?
        .is_some()
    {
        return Err(denied());
    }
    let mint = repo
        .find_by_session_id(session)
        .await
        .map_err(|_| denied())?
        .ok_or_else(denied)?;
    let head = repo
        .get_head(agent)
        .await
        .map_err(|_| denied())?
        .ok_or_else(denied)?;
    if mint.agent_id != agent
        || mint.retired_at_ms.is_some()
        || head.head_session_id != session
        || head.head_mint_id != mint.mint_id
        || head.head_mint_hash != mint.mint_hash
        || verify_mint_record(&mint).is_err()
    {
        return Err(denied());
    }
    let digest = current_verified_ticket_digest(&state.store, &mint)
        .await
        .map_err(|_| denied())?
        .ok_or_else(denied)?;
    let sid = nexus_contracts::SessionId(session.to_owned());
    let (pid, ticks, handle) = live_root(state, &sid, agent, expected).await?;
    if !may_issue_hub_token(state) {
        return Err(denied());
    }
    // An unlock during registration can leave the root pending. Pinning is
    // one-shot and cannot overwrite an earlier root or a replacement key.
    proofs.pin_locked_binding(session, agent, pid, ticks, (generation, &handle));
    proofs
        .retire_locked_binding(session, generation, &handle, &digest, (pid, ticks))
        .ok_or_else(denied)
}

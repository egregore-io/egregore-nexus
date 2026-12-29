//! Gateway-delegated outside-caller structural attribution for daemon IPC and the command worker.
//!
//! Architectural boundary (T-1084): the Gateway is the sole boundary for all outside traffic
//! (phones, web console, remote devices, Owner/Talk Peer Links, passkey sign-in, and owner
//! credential replication). The daemon never re-authenticates outside callers or re-enforces
//! outside device/peer ACL tables; it trusts the boot-token-authenticated local Gateway and
//! validates only well-formed caller attribution shapes here.

use nexus_contracts::{
    codes, Caller, ContractError, DaemonIpcCaller, DeviceCallerAuthority, Kind, Locality,
    SessionId, Tier,
};
use nexus_store::Store;
use serde_json::Value;

/// Structurally validated remote-device caller attribution produced from a boot-token-authenticated
/// local Gateway IPC call.
#[derive(Debug, Clone)]
pub(crate) struct VerifiedDeviceAuthority {
    pub(crate) caller: Caller,
    pub(crate) authority: DeviceCallerAuthority,
}

/// Returns true only when `caller` carries the exact synthesized remote-device shape.
pub(crate) fn is_verified_device_caller(caller: &Caller) -> bool {
    caller.tier == Tier::Agent
        && caller.locality == Locality::External
        && caller.agent_id.is_none()
        && caller.access.as_deref() == Some("device")
        && caller.session.0.starts_with("dvs_")
        && caller.session.0.len() > 4
        && caller
            .principal_id
            .as_deref()
            .is_some_and(|p| p.starts_with("device:") && p.len() > 7)
}

/// Returns true only when `caller` carries the exact Gateway-delegated Owner Peer Link shape
/// (`access == "peer:owner"`). Outside Owner vs Talk link enforcement lives strictly in Gateway.
pub(crate) fn is_verified_owner_peer_caller(caller: &Caller) -> bool {
    caller.tier == Tier::Agent
        && caller.locality == Locality::Trusted
        && caller.agent_id.is_none()
        && caller.access.as_deref() == Some("peer:owner")
        && nexus_store::peer_caller::parse_qualified_peer_name(&caller.name).is_some()
        && nexus_store::peer_caller::parse_peer_identity(&caller.session.0).is_some()
        && caller
            .principal_id
            .as_deref()
            .is_some_and(|p| nexus_store::peer_caller::parse_peer_identity(p).is_some())
}

/// Returns true only when an IPC `caller` carries the exact Gateway-delegated Owner Peer Link
/// shape (`access == "peer:owner"`, `Tier::Agent`, `Kind::Human`, `Locality::Trusted`,
/// qualified peer name, `peer:*` session & principal, no `client_key`/`agent_id`/`device_authority`).
pub(crate) fn is_verified_owner_peer_ipc_caller(caller: &DaemonIpcCaller) -> bool {
    caller.device_authority.is_none()
        && caller.access.as_deref() == Some("peer:owner")
        && caller.tier == Tier::Agent
        && caller.kind == Kind::Human
        && caller.locality == Locality::Trusted
        && caller.client_key.is_none()
        && caller.agent_id.is_none()
        && caller
            .name
            .as_deref()
            .is_some_and(|n| nexus_store::peer_caller::parse_qualified_peer_name(n).is_some())
        && matches!(
            (
                caller
                    .session_id
                    .as_deref()
                    .and_then(nexus_store::peer_caller::parse_peer_identity),
                caller
                    .principal_id
                    .as_deref()
                    .and_then(nexus_store::peer_caller::parse_peer_identity),
            ),
            (Some((session_ns, _)), Some((principal_ns, _))) if session_ns == principal_ns
        )
        && caller
            .runtime_id
            .as_deref()
            .is_none_or(|r| Some(r) == caller.session_id.as_deref())
}

/// Returns true only when `caller` carries the exact Gateway-delegated verified owner-passkey
/// shape (`access == "owner"`, `Tier::Admin`, `Kind::Human`, non-local `Locality`, `dvs_*`
/// session, `owner:*` principal, no `client_key` or `agent_id` or `device_authority`).
pub(crate) fn is_verified_gateway_owner_ipc_caller(caller: &DaemonIpcCaller) -> bool {
    caller.device_authority.is_none()
        && caller.access.as_deref() == Some("owner")
        && caller.tier == Tier::Admin
        && caller.kind == Kind::Human
        && caller.locality != Locality::Local
        && caller.client_key.is_none()
        && caller.agent_id.is_none()
        && caller
            .session_id
            .as_deref()
            .is_some_and(|s| s.starts_with("dvs_") && s.len() > 4)
        && caller
            .runtime_id
            .as_deref()
            .is_none_or(|r| Some(r) == caller.session_id.as_deref())
        && caller
            .principal_id
            .as_deref()
            .is_some_and(|p| p.starts_with("owner:") && p.len() > 6)
}

/// Returns true only when domain `caller` carries the verified Gateway-delegated owner-passkey
/// attribution shape (`access == "owner"`, `Tier::Admin`, non-local `Locality`, `dvs_*`, `owner:*`).
pub(crate) fn is_verified_gateway_owner_caller(caller: &Caller) -> bool {
    caller.tier == Tier::Admin
        && caller.locality != Locality::Local
        && caller.agent_id.is_none()
        && caller.access.as_deref() == Some("owner")
        && caller.session.0.starts_with("dvs_")
        && caller.session.0.len() > 4
        && caller
            .principal_id
            .as_deref()
            .is_some_and(|p| p.starts_with("owner:") && p.len() > 6)
}

/// Convert a structurally verified Gateway-delegated owner-passkey IPC caller into a [`Caller`].
pub(crate) fn gateway_owner_caller_from_ipc(evidence: &DaemonIpcCaller) -> Option<Caller> {
    if !is_verified_gateway_owner_ipc_caller(evidence) {
        return None;
    }
    let session = evidence.session_id.clone()?;
    let name = evidence
        .name
        .as_deref()
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(crate::local_operator::display_name);
    let project = if evidence.project.trim().is_empty() {
        "default".to_string()
    } else {
        evidence.project.clone()
    };
    Some(Caller {
        agent_id: None,
        session: SessionId(session),
        name,
        project,
        tier: Tier::Admin,
        locality: evidence.locality,
        access: Some("owner".into()),
        principal_id: evidence.principal_id.clone(),
    })
}

/// Convert a structurally verified Gateway-delegated owner-peer IPC caller into a [`Caller`].
/// Preserves `Tier::Agent`, `Locality::Trusted`, and `access = "peer:owner"`; never elevates to
/// local operator or `Tier::Admin`.
pub(crate) fn owner_peer_caller_from_ipc(evidence: &DaemonIpcCaller) -> Option<Caller> {
    if !is_verified_owner_peer_ipc_caller(evidence) {
        return None;
    }
    let session = evidence.session_id.clone()?;
    let name = evidence.name.as_deref()?.trim().to_string();
    let project = if evidence.project.trim().is_empty() {
        "default".to_string()
    } else {
        evidence.project.clone()
    };
    Some(Caller {
        agent_id: None,
        session: SessionId(session),
        name,
        project,
        tier: Tier::Agent,
        locality: Locality::Trusted,
        access: Some("peer:owner".into()),
        principal_id: evidence.principal_id.clone(),
    })
}

/// Validate structural remote-device caller attribution forwarded by the boot-token-authenticated
/// local Gateway. Outside device policy, key epochs, scopes, operate TTLs, and resource grants are
/// enforced strictly at the Gateway boundary.
pub(crate) async fn verify_remote_device_authority(
    _store: &Store,
    evidence: &DaemonIpcCaller,
    _kind_or_method: &str,
    _params: &Value,
    _now_ms: i64,
) -> Result<VerifiedDeviceAuthority, ContractError> {
    let auth = evidence
        .device_authority
        .as_ref()
        .ok_or_else(|| forbidden("missing_device_authority: caller has no deviceAuthority"))?;

    if evidence.client_key.is_some() {
        return Err(forbidden(
            "invalid_device_caller: device caller must not carry clientKey",
        ));
    }
    if evidence.kind != Kind::Human {
        return Err(forbidden(
            "invalid_device_caller: device caller kind must be human",
        ));
    }
    if evidence.tier != Tier::Agent {
        return Err(forbidden(
            "device_admin_tier_forbidden: device caller tier must be agent, never admin",
        ));
    }
    if evidence.locality != Locality::External {
        return Err(forbidden(
            "invalid_device_caller: device caller locality must be external",
        ));
    }
    if evidence.agent_id.is_some() {
        return Err(forbidden(
            "invalid_device_caller: device caller must not carry agentId",
        ));
    }
    let device_id = auth.device_id.trim();
    if device_id.is_empty() {
        return Err(forbidden(
            "invalid_device_caller: deviceAuthority.deviceId must not be empty",
        ));
    }
    if !auth.session_id.starts_with("dvs_") || auth.session_id.len() <= 4 {
        return Err(forbidden(
            "invalid_device_caller: deviceAuthority.sessionId must start with dvs_",
        ));
    }
    if evidence
        .session_id
        .as_deref()
        .is_some_and(|session_id| session_id != auth.session_id)
    {
        return Err(forbidden(
            "invalid_device_caller: sessionId does not match deviceAuthority.sessionId",
        ));
    }
    if evidence
        .runtime_id
        .as_deref()
        .is_some_and(|runtime_id| runtime_id != auth.session_id)
    {
        return Err(forbidden(
            "invalid_device_caller: runtimeId does not match deviceAuthority.sessionId",
        ));
    }
    let expected_principal = format!("device:{device_id}");
    if evidence
        .principal_id
        .as_deref()
        .is_some_and(|principal_id| principal_id != expected_principal)
    {
        return Err(forbidden(
            "invalid_device_caller: principalId does not match deviceAuthority.deviceId",
        ));
    }

    let display_name = evidence
        .name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| device_id.to_string());
    let caller = Caller {
        agent_id: None,
        session: SessionId(auth.session_id.clone()),
        name: display_name,
        project: evidence.project.clone(),
        tier: Tier::Agent,
        locality: Locality::External,
        access: Some("device".into()),
        principal_id: Some(expected_principal),
    };

    Ok(VerifiedDeviceAuthority {
        caller,
        authority: auth.clone(),
    })
}

/// Structural check for a previously constructed Gateway-delegated device [`Caller`].
/// Live outside device policy/revocation enforcement lives strictly in Gateway.
pub(crate) async fn recheck_verified_device_caller(
    _store: &Store,
    caller: &Caller,
    _agent_id: &str,
    _required_scope: &str,
    _required_action: Option<&str>,
    _now_ms: i64,
) -> Result<(), ContractError> {
    if !is_verified_device_caller(caller) {
        return Err(forbidden("invalid_device_caller: missing device principal"));
    }
    Ok(())
}

fn forbidden(message: impl Into<String>) -> ContractError {
    ContractError {
        code: codes::FORBIDDEN,
        message: message.into(),
    }
}

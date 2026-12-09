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

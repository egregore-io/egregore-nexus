//! A Gateway-only, notification-only return channel for committed peer DM failures.
//! This is deliberately separate from delegated peer commands and operator authority.

use nexus_contracts::{DaemonIpcCaller, Kind, Locality, Tier};
use serde_json::Value;

pub const SOURCE: &str = nexus_store::peer_caller::PEER_DELIVERY_FAILURE_SOURCE;

pub fn valid_identity(caller: &DaemonIpcCaller) -> bool {
    let Some(identity) = caller.session_id.as_deref() else {
        return false;
    };
    nexus_store::peer_caller::parse_peer_delivery_identity(identity).is_some()
        && caller.name.as_deref() == Some(SOURCE)
        && caller.project == "default"
        && caller.runtime_id.as_deref() == Some(identity)
        && caller.principal_id.as_deref() == Some(identity)
        && caller.agent_id.is_none()
        && caller.client_key.is_none()
        && caller.kind == Kind::Notification
        && caller.locality == Locality::Trusted
        && caller.tier == Tier::Agent
        && caller.access.as_deref() == Some("peer-delivery")
}

/// Validate at IPC acceptance so new submissions stay on the strict 7-field body.
pub fn valid_request(
    kind: &str,
    caller: &DaemonIpcCaller,
    params: &Value,
    key: Option<&str>,
) -> bool {
    valid_request_with_legacy_uncertain_receipt(kind, caller, params, key, false)
}

/// Validate an already-persisted durable command before draining it.
///
/// Allows only the pre-upgrade `5760ea0d` `"uncertainReceipt": true` boolean marker so pending or
/// recoverable-claimed rows stored before upgrade drain cleanly once without weakening new IPC
/// ingress validation.
pub fn valid_durable_request(
    kind: &str,
    caller: &DaemonIpcCaller,
    params: &Value,
    key: Option<&str>,
) -> bool {
    valid_request_with_legacy_uncertain_receipt(kind, caller, params, key, true)
}

fn valid_request_with_legacy_uncertain_receipt(
    kind: &str,
    caller: &DaemonIpcCaller,
    params: &Value,
    key: Option<&str>,
    allow_legacy_uncertain_receipt: bool,
) -> bool {
    if kind != nexus_store::command_kinds::notification::SEND || !valid_identity(caller) {
        return false;
    }
    let Some((_, report)) = caller
        .session_id
        .as_deref()
        .and_then(nexus_store::peer_caller::parse_peer_delivery_identity)
    else {
        return false;
    };
    nexus_store::peer_caller::parse_peer_delivery_failure_request(
        params,
        report,
        key,
        allow_legacy_uncertain_receipt,
    )
    .is_some()
}

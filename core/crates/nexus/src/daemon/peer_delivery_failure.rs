//! A Gateway-only, notification-only return channel for committed peer DM failures.
//! This is deliberately separate from delegated peer commands and operator authority.

use nexus_contracts::{DaemonIpcCaller, Kind, Locality, Tier};
use serde_json::Value;

pub const SOURCE: &str = "peer.delivery.failure";

pub fn valid_identity(caller: &DaemonIpcCaller) -> bool {
    let Some(identity) = caller.session_id.as_deref() else {
        return false;
    };
    let Some(rest) = identity.strip_prefix("peer-delivery:") else {
        return false;
    };
    let Some((namespace, report)) = rest.split_once(':') else {
        return false;
    };
    nexus_store::peer_caller::is_valid_peer_namespace(namespace)
        && report.len() == 64
        && report
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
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

/// Validate again when draining the durable command, not just at IPC acceptance.
pub fn valid_request(
    kind: &str,
    caller: &DaemonIpcCaller,
    params: &Value,
    key: Option<&str>,
) -> bool {
    if kind != nexus_store::command_kinds::notification::SEND || !valid_identity(caller) {
        return false;
    }
    let report = caller
        .session_id
        .as_deref()
        .unwrap()
        .rsplit(':')
        .next()
        .unwrap();
    let expected_key = format!("peer-delivery:{report}");
    if key != Some(expected_key.as_str())
        || params.get("source").and_then(Value::as_str) != Some(SOURCE)
        || params.get("idempotencyKey").and_then(Value::as_str) != Some(expected_key.as_str())
    {
        return false;
    }
    let Some(body) = params
        .get("body")
        .and_then(Value::as_str)
        .filter(|s| s.len() <= 4096)
    else {
        return false;
    };
    let Ok(body) = serde_json::from_str::<Value>(body) else {
        return false;
    };
    let fields = [
        "reportId",
        "localMessageId",
        "remoteMessageId",
        "failedRecipientAgentId",
        "attempt",
        "errorCode",
        "senderAgentId",
        "uncertainReceipt",
    ];
    if !body
        .as_object()
        .is_some_and(|o| o.keys().all(|k| fields.contains(&k.as_str())))
        || body
            .get("uncertainReceipt")
            .is_some_and(|value| !value.is_boolean())
        || body.get("reportId").and_then(Value::as_str) != Some(report)
        || ![
            "localMessageId",
            "remoteMessageId",
            "failedRecipientAgentId",
        ]
        .iter()
        .all(|k| {
            body.get(k).and_then(Value::as_str).is_some_and(|s| {
                !s.is_empty() && s.len() <= 256 && !s.chars().any(char::is_control)
            })
        })
        || !body
            .get("attempt")
            .and_then(Value::as_u64)
            .is_some_and(|n| n > 0 && n <= 1_000_000)
        || body.get("errorCode").and_then(Value::as_str) != Some("receiver_delivery_failed")
    {
        return false;
    }
    let target = &params["target"];
    body.get("senderAgentId")
        .and_then(Value::as_str)
        .is_some_and(|agent| {
            !agent.is_empty()
                && agent.len() <= 256
                && !agent.chars().any(char::is_control)
                && target["kind"] == "agent"
                && target["agentId"] == agent
        })
}

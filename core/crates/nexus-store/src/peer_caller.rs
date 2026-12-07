//! Validation and parsing helpers for Gateway-delegated peer caller identities.
//!
//! Gateway emits immutable link-scoped `peer:<link_namespace>:<id>` session and principal
//! identifiers (either `lnk_<uuid>` for fresh links or legacy `<original_label>` for backfilled
//! links) while `caller.name` carries `<sender>@<current_label>` so link renames update display
//! attribution without breaking immutable identity or durable retry equivalence.

/// Validate an immutable peer link namespace token (`lnk_<uuid>` or legacy node label).
pub fn is_valid_peer_namespace(namespace: &str) -> bool {
    !namespace.is_empty()
        && namespace.len() <= 128
        && namespace.as_bytes()[0].is_ascii_alphanumeric()
        && namespace
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Validate a human-readable peer link label (`<node>` in `<sender>@<node>`).
pub fn is_valid_peer_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 64
        && label.as_bytes()[0].is_ascii_alphanumeric()
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Parse a qualified delegated peer display name `<sender>@<label>`.
pub fn parse_qualified_peer_name(raw: &str) -> Option<(&str, &str)> {
    let (sender, label) = raw.rsplit_once('@')?;
    if sender.trim().is_empty() || sender.bytes().any(|b| b.is_ascii_control()) {
        return None;
    }
    if !is_valid_peer_label(label) {
        return None;
    }
    Some((sender, label))
}

/// Parse a `peer:<namespace>:<id>` principal or session identifier.
pub fn parse_peer_identity(raw: &str) -> Option<(&str, &str)> {
    let rest = raw.strip_prefix("peer:")?;
    let (namespace, id) = rest.split_once(':')?;
    if !is_valid_peer_namespace(namespace)
        || id.is_empty()
        || id
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
    {
        return None;
    }
    Some((namespace, id))
}

pub const PEER_DELIVERY_FAILURE_SOURCE: &str = "peer.delivery.failure";

const PEER_DELIVERY_FAILURE_BODY_FIELDS: [&str; 7] = [
    "reportId",
    "localMessageId",
    "remoteMessageId",
    "failedRecipientAgentId",
    "attempt",
    "errorCode",
    "senderAgentId",
];

fn valid_peer_delivery_token(value: Option<&serde_json::Value>) -> Option<&str> {
    value
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.is_empty() && s.len() <= 256 && !s.chars().any(char::is_control))
}

/// Parse a `peer-delivery:<namespace>:<report_id>` session or principal identifier.
pub fn parse_peer_delivery_identity(raw: &str) -> Option<(&str, &str)> {
    let rest = raw.strip_prefix("peer-delivery:")?;
    let (namespace, report) = rest.split_once(':')?;
    if !is_valid_peer_namespace(namespace)
        || report.len() != 64
        || !report
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        return None;
    }
    Some((namespace, report))
}

/// Validate a `peer.delivery.failure` `notification.send` request envelope and return its parsed
/// body object when valid.
///
/// When `allow_legacy_uncertain_receipt` is `true`, only the pre-upgrade `5760ea0d` boolean marker
/// `"uncertainReceipt": true` is additionally permitted; all other values and extra keys fail.
pub fn parse_peer_delivery_failure_request(
    params: &serde_json::Value,
    report_id: &str,
    idempotency_key: Option<&str>,
    allow_legacy_uncertain_receipt: bool,
) -> Option<serde_json::Map<String, serde_json::Value>> {
    let expected_key = format!("peer-delivery:{report_id}");
    let params_obj = params.as_object()?;
    if !params_obj
        .keys()
        .all(|k| matches!(k.as_str(), "target" | "source" | "idempotencyKey" | "body"))
        || idempotency_key != Some(expected_key.as_str())
        || params_obj
            .get("source")
            .and_then(serde_json::Value::as_str)
            != Some(PEER_DELIVERY_FAILURE_SOURCE)
        || params_obj
            .get("idempotencyKey")
            .and_then(serde_json::Value::as_str)
            != Some(expected_key.as_str())
    {
        return None;
    }
    let body_str = params_obj
        .get("body")
        .and_then(serde_json::Value::as_str)
        .filter(|s| s.len() <= 4096)?;
    let serde_json::Value::Object(body) = serde_json::from_str::<serde_json::Value>(body_str).ok()?
    else {
        return None;
    };
    let keys_valid = body.keys().all(|k| {
        PEER_DELIVERY_FAILURE_BODY_FIELDS.contains(&k.as_str())
            || (allow_legacy_uncertain_receipt && k == "uncertainReceipt")
    });
    if !keys_valid {
        return None;
    }
    if let Some(marker) = body.get("uncertainReceipt") {
        if !allow_legacy_uncertain_receipt || marker != &serde_json::Value::Bool(true) {
            return None;
        }
    }
    if body.get("reportId").and_then(serde_json::Value::as_str) != Some(report_id)
        || valid_peer_delivery_token(body.get("localMessageId")).is_none()
        || valid_peer_delivery_token(body.get("remoteMessageId")).is_none()
        || valid_peer_delivery_token(body.get("failedRecipientAgentId")).is_none()
        || !body
            .get("attempt")
            .and_then(serde_json::Value::as_u64)
            .is_some_and(|n| n > 0 && n <= 1_000_000)
        || body.get("errorCode").and_then(serde_json::Value::as_str)
            != Some("receiver_delivery_failed")
    {
        return None;
    }
    let sender_agent_id = valid_peer_delivery_token(body.get("senderAgentId"))?;
    let target = params_obj.get("target")?.as_object()?;
    if target.len() != 2
        || target.get("kind").and_then(serde_json::Value::as_str) != Some("agent")
        || target.get("agentId").and_then(serde_json::Value::as_str) != Some(sender_agent_id)
    {
        return None;
    }
    Some(body)
}

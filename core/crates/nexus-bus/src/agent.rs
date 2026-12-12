//! Agent consumer adapter. Only this boundary renders the opaque payload for a text harness.
//! The same stable recipient, policy, hooks and durable injection claim apply to headed and
//! headless consumption. An admission is not evidence that the harness has accepted anything.

use base64::{engine::general_purpose::STANDARD, Engine};
use nexus_common::new_message_id;
use nexus_contracts::{
    codes,
    ports::{BusPort, Caller, ContractError, PortResult},
    send::{Ack, SendRequest, SendTarget},
    AgentId, DeliveryTiming, Kind,
};
use serde_json::{Map, Value};

fn invalid(message: &str) -> ContractError {
    ContractError {
        code: codes::INVALID_PARAMS,
        message: message.into(),
    }
}

pub(crate) fn producer(caller: &Caller) -> &str {
    caller
        .agent_id
        .as_ref()
        .map(|a| a.0.as_str())
        .or(caller.principal_id.as_deref())
        .unwrap_or(&caller.session.0)
}

pub(crate) fn receipt_owner(caller: &Caller) -> String {
    format!("native:{}", producer(caller))
}

/// Render an opaque agent payload only at the native consumer boundary.
pub fn render(envelope: &Value) -> PortResult<String> {
    let encoded = envelope["payload"]
        .as_str()
        .ok_or_else(|| invalid("missing base64 payload"))?;
    let bytes = STANDARD
        .decode(encoded)
        .map_err(|_| invalid("invalid base64 payload"))?;
    // Do not interpret arbitrary bytes as terminal input or substitute replacement characters.
    if let Ok(text) = std::str::from_utf8(&bytes) {
        if !text.trim().is_empty()
            && !text
                .chars()
                .any(|c| c.is_control() && c != '\n' && c != '\t')
        {
            return Ok(text.into());
        }
    }
    Ok(format!("base64:{encoded}"))
}

pub(crate) fn envelope(metadata: Option<&Map<String, Value>>) -> Option<&Value> {
    metadata?.get("busEnvelope").filter(|value| {
        value["payload"].is_string() && value["ttlMs"].as_i64().is_some_and(|ttl| ttl > 0)
    })
}

/// Legacy DM metadata and message hooks can also carry a bus envelope. Only
/// restore/requeue may supply an admission clock; every new write starts now.
pub(crate) fn normalize_admission(metadata: Option<&mut Map<String, Value>>) -> PortResult<()> {
    if let Some(envelope) = metadata
        .and_then(|map| map.get_mut("busEnvelope"))
        .filter(|value| value["payload"].is_string())
        .and_then(Value::as_object_mut)
    {
        envelope.remove("acceptedAt");
        if let Some(ttl) = envelope.get("ttlMs") {
            validate_ttl(ttl)?;
        }
    }
    Ok(())
}

fn validate_ttl(value: &Value) -> PortResult<()> {
    if !value
        .as_i64()
        .is_some_and(|ttl| (1..=31_536_000_000).contains(&ttl))
    {
        return Err(invalid("ttlMs must be between 1 and 31536000000"));
    }
    Ok(())
}

pub(crate) fn timing(metadata: Option<&Map<String, Value>>) -> DeliveryTiming {
    match envelope(metadata) {
        Some(value) if value["headers"]["priority"] != "urgent" => DeliveryTiming::YieldTurn,
        _ => DeliveryTiming::default(),
    }
}

/// Admit one envelope to the authenticated local agent's ordinary DM queue.
pub async fn send(
    bus: &dyn BusPort,
    caller: &Caller,
    agent: AgentId,
    envelope: &Value,
) -> PortResult<Ack> {
    send_with_kind(bus, caller, agent, envelope, None).await
}

/// As `send`, with a daemon-verified sender kind for delegated ingress.
pub async fn send_with_kind(
    bus: &dyn BusPort,
    caller: &Caller,
    agent: AgentId,
    envelope: &Value,
    kind: Option<Kind>,
) -> PortResult<Ack> {
    if caller.agent_id.as_ref() == Some(&agent) {
        return Err(invalid("agents cannot deliver a DM to themselves"));
    }
    let body = render(envelope)?;
    let mut envelope = envelope.clone();
    // Destination admission owns the clock. A producer cannot backdate or extend a lease.
    let fields = envelope
        .as_object_mut()
        .ok_or_else(|| invalid("invalid envelope"))?;
    fields.remove("acceptedAt");
    let ttl = fields
        .entry("ttlMs")
        .or_insert(nexus_store::repos::inbox::DELIVERY_TIMEOUT_TTL_MS.into());
    validate_ttl(ttl)?;
    // Unkeyed sends must not be coalesced by the compatibility text-duplicate window.
    let key = envelope["idempotencyKey"]
        .as_str()
        .filter(|key| !key.is_empty())
        .map(|key| format!("bus:{}:{key}", agent.0))
        .unwrap_or_else(|| format!("fresh:{}", new_message_id().0));
    bus.send_with_expected_thread_id_and_kind(
        caller,
        SendRequest {
            to: SendTarget::dm_agent(agent, None),
            body,
            summary: None,
            mention: vec![],
            metadata: Some([("busEnvelope".into(), envelope)].into_iter().collect()),
            idempotency_key: Some(key),
            auto_reply: false,
        },
        None,
        kind,
    )
    .await
}

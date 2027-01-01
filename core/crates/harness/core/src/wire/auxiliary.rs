//! Recording an auxiliary exchange must not start, consume or finish a chat turn.

use super::{NormalizedEvent, RawProxyExchange, SeenRecorderPiece};
use nexus_contracts::AgentUpdateKind;
use serde_json::{json, Value};

/// Keep the wire user block and its answer in exchange order. Deliberately
/// omit the turn and client keys. The exchange ID and item position identify
/// these pieces even when a different tool call is outstanding on this lane.
pub fn record_auxiliary(
    exchange: &RawProxyExchange,
    origin: &'static str,
    text: &str,
    events: &[(NormalizedEvent, Option<Value>)],
) -> Vec<SeenRecorderPiece> {
    let prompt = (!text.is_empty()).then(|| (AgentUpdateKind::UserInput, json!({"text":text})));
    record_auxiliary_blocks(exchange, origin, prompt, events)
}

/// Request blocks may include tool results or an assistant prefill. A reply
/// remains recordable even if no new text was supplied by the caller.
pub fn record_auxiliary_blocks(
    exchange: &RawProxyExchange,
    origin: &'static str,
    blocks: impl IntoIterator<Item = (AgentUpdateKind, Value)>,
    events: &[(NormalizedEvent, Option<Value>)],
) -> Vec<SeenRecorderPiece> {
    let mut pieces = Vec::new();
    let mut append = |kind, mut data: Value| {
        data["turnOrigin"] = json!(origin);
        data["exchangeId"] = json!(exchange.exchange_id);
        data["attempt"] = json!(exchange.attempt);
        data["source"] = json!("seen");
        if let Some(step) = exchange.step_number {
            data["stepNumber"] = json!(step);
        }
        pieces.push(SeenRecorderPiece { kind, data });
    };
    for (kind, data) in blocks {
        append(kind, data);
    }
    for (event, _) in events {
        match event {
            NormalizedEvent::Text { value } if !value.is_empty() => {
                append(AgentUpdateKind::Text, json!({"text":value}));
            }
            NormalizedEvent::ToolCall { id, tool, input, .. } => {
                append(AgentUpdateKind::ToolCall, json!({
                    "id":id, "name":tool, "input":input
                }));
            }
            _ => {}
        }
    }
    pieces
}

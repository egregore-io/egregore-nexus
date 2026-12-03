//! Explicit limited native mapping. Original native evidence is embedded as raw
//! JSON, never reserialized through Value (including private-number-like keys).
use super::*;
use serde_json::{value::RawValue, Value};
use std::collections::HashMap;

fn field<'a>(raw: &'a str, key: &str) -> AcpPortResult<&'a str> {
    let fields: HashMap<&str, &RawValue> =
        serde_json::from_str(raw).map_err(|_| AcpPortError::UnsupportedMethod)?;
    fields
        .get(key)
        .map(|value| value.get())
        .ok_or(AcpPortError::UnsupportedMethod)
}
fn optional_field<'a>(raw: &'a str, key: &str) -> Option<&'a str> {
    field(raw, key).ok()
}
pub(super) fn request_id(request: &AcpMessage) -> AcpPortResult<&str> {
    field(request.raw_json(), "id")
}
fn quoted(text: &str) -> String {
    serde_json::to_string(text).expect("string")
}
// Maximum JSON string spelling, without allocating an escaped copy before charge.
fn string_bound(text: &str) -> usize {
    text.len().saturating_mul(6).saturating_add(2)
}
pub(super) fn initialize(state: &State, request: &AcpMessage) -> AcpPortResult<()> {
    let id = field(request.raw_json(), "id")?;
    state.enqueue(id.len() + 1024, || format!(r#"{{"jsonrpc":"2.0","id":{id},"result":{{"protocolVersion":1,"agentCapabilities":{{"loadSession":false,"promptCapabilities":{{"image":false,"audio":false,"embeddedContext":false}},"mcpCapabilities":{{"http":false,"sse":false}},"sessionCapabilities":{{}}}},"authMethods":[],"agentInfo":{{"name":"nexus-codex-structured-bridge","version":"{}"}}}}}}"#, env!("CARGO_PKG_VERSION")))
}
pub(super) fn validate_prompt(request: &AcpMessage) -> AcpPortResult<()> {
    let params = &request.value()["params"];
    if params["sessionId"].as_str() != Some("primary") {
        return Err(AcpPortError::InvalidTarget);
    }
    if !params["prompt"].as_array().is_some_and(|blocks| {
        !blocks.is_empty()
            && blocks.iter().all(|block| {
                block["type"].as_str() == Some("text")
                    && block["text"].as_str().is_some_and(|s| !s.is_empty())
            })
    }) {
        return Err(AcpPortError::UnsupportedMethod);
    }
    Ok(())
}
pub(super) fn prepare(
    state: &State,
    request: &AcpMessage,
) -> AcpPortResult<super::super::raw_turn::OwnedRawTurn> {
    let params = field(request.raw_json(), "params")?;
    let blocks: Vec<&RawValue> = serde_json::from_str(field(params, "prompt")?)
        .map_err(|_| AcpPortError::UnsupportedMethod)?;
    let bound = request.raw_json().len() + string_bound(state.binding.raw.thread()) + 128;
    let _charge = state
        .budget
        .charge(bound)
        .map_err(|_| AcpPortError::StreamGap)?;
    let mut native = format!(
        r#"{{"threadId":{},"input":["#,
        quoted(state.binding.raw.thread())
    );
    for (index, block) in blocks.iter().enumerate() {
        if index != 0 {
            native.push(',');
        }
        // ACP text and native text blocks share these fields. Preserve complete
        // block metadata and lexemes rather than lossy typed text flattening.
        native.push_str(block.get());
    }
    native.push(']');
    if let Some(meta) = optional_field(params, "_meta") {
        native.push_str(",\"_meta\":");
        native.push_str(meta);
    }
    native.push('}');
    state.binding.raw.prepare(&native).map_err(local)
}
fn native_tool_status(item: &Value, started: bool) -> AcpPortResult<&'static str> {
    // The three native execution kinds require different status enums.
    // WebSearchItem has no status field: its event kind is the evidence.
    let status = match (item["type"].as_str(), item["status"].as_str()) {
        (Some("webSearch"), _) => "completed",
        (Some("commandExecution" | "fileChange"), Some("declined")) => "failed",
        (Some("commandExecution" | "fileChange" | "mcpToolCall"), Some("completed")) => "completed",
        (Some("commandExecution" | "fileChange" | "mcpToolCall"), Some("failed")) => "failed",
        (Some("commandExecution" | "fileChange" | "mcpToolCall"), Some("inProgress"))
            if started =>
        {
            "in_progress"
        }
        _ => return Err(local(RawRequestError::Unknown)),
    };
    // Retain item/started event semantics after validating its required native
    // shape/known enum, without inventing additional native temporal ordering.
    Ok(if started { "in_progress" } else { status })
}
pub(super) fn update(state: &State, raw: &str) -> AcpPortResult<()> {
    let parsed =
        super::super::raw_terminal::decode(raw).map_err(|_| local(RawRequestError::Unknown))?;
    let native = &parsed.value()["params"];
    let params = &native["params"];
    match native["method"].as_str() {
        Some("item/agentMessage/delta") => {
            let text = params["delta"]
                .as_str()
                .ok_or_else(|| local(RawRequestError::Unknown))?;
            state.enqueue(raw.len() + string_bound(text) + 256, || format!(r#"{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"primary","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":{}}},"_meta":{{"nexus":{{"codexNative":{raw}}}}}}}}}}}"#, quoted(text)))
        }
        Some(method @ ("item/started" | "item/completed")) => {
            let item = &params["item"];
            let kind = match item["type"].as_str() {
                Some("commandExecution") => "execute",
                Some("fileChange") => "edit",
                Some("mcpToolCall") => "other",
                Some("webSearch") => "search",
                // Agent messages, reasoning and valid unknown native kinds are
                // not made-up text/tool events. Their mapping is not offered.
                _ => return Ok(()),
            };
            let id = item["id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or_else(|| local(RawRequestError::Unknown))?;
            let title = item
                .get("command")
                .or_else(|| item.get("tool"))
                .or_else(|| item.get("query"))
                .and_then(Value::as_str)
                .unwrap_or(item["type"].as_str().unwrap());
            let started = method == "item/started";
            let status = native_tool_status(item, started)?;
            let update = if started {
                "tool_call"
            } else {
                "tool_call_update"
            };
            state.enqueue(raw.len() + string_bound(id) + string_bound(title) + 384, || format!(r#"{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"primary","update":{{"sessionUpdate":"{update}","toolCallId":{},"title":{},"kind":"{kind}","status":"{status}","_meta":{{"nexus":{{"codexNative":{raw}}}}}}}}}}}"#, quoted(id), quoted(title)))
        }
        _ => Ok(()),
    }
}
pub(super) fn outcome(state: &State, id: &str, outcome: NativeOutcome) -> AcpPortResult<()> {
    match outcome {
        NativeOutcome::Terminal {
            status,
            terminal,
            start,
            request: native_request,
        } => {
            let terminal = terminal.raw();
            let start = start.raw();
            let native_request = native_request.raw();
            let bound = id.len() + terminal.len() + start.len() + native_request.len() + 512;
            state.enqueue(bound, || {
                let evidence = format!(r#"{{"nexus":{{"codexNative":{{"request":{native_request},"start":{start},"terminal":{terminal}}}}}}}"#);
                match status {
                    TerminalStatus::Completed | TerminalStatus::Interrupted => format!(r#"{{"jsonrpc":"2.0","id":{id},"result":{{"stopReason":"{}","_meta":{evidence}}}}}"#, if status == TerminalStatus::Completed { "end_turn" } else { "cancelled" }),
                    TerminalStatus::Failed => format!(r#"{{"jsonrpc":"2.0","id":{id},"error":{{"code":-32004,"message":"Codex native turn failed","data":{evidence}}}}}"#),
                }
            })
        }
        NativeOutcome::StartRejected {
            response,
            request: native_request,
        } => {
            let response = response.raw();
            let native_request = native_request.raw();
            state.enqueue(id.len() + response.len() + native_request.len() + 256, || format!(r#"{{"jsonrpc":"2.0","id":{id},"error":{{"code":-32004,"message":"Codex native start rejected","data":{{"nexus":{{"codexNative":{{"request":{native_request},"startError":{response}}}}}}}}}}}"#))
        }
    }
}

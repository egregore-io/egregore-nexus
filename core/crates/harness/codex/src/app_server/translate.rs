//! `translate_codex` — maps codex app-server notifications to nexus [`StreamEvent`]s.
//!
//! The companion [`tool_call_observations`] helper maps the same app-server tool item facts into
//! ephemeral `ToolCallObservation` values. Those observations feed daemon developer-event streams
//! only; they do not write store rows, wake realtime, or alter the visible AG-UI stream.
//!
//! # Schema source of truth
//! Pinned from `codex-rs/app-server-protocol/schema/json/ServerNotification.json`
//!
//! ## Confirmed `item/completed` item shapes (schema lines 3278–3937)
//!
//! Emitted payloads follow C-TOOL v1 (docs/tool-call-contract.md): `tool` = canonical machine
//! name, `input`/`output` = structured values.
//!
//! | item.type          | id   | tool / title / input / output derivation                         |
//! |--------------------|------|------------------------------------------------------------------|
//! | commandExecution   | id   | tool = "shell"; title = item["command"]; input = {command,cwd}; output = item["aggregatedOutput"] |
//! | fileChange         | id   | tool = "edit"; title = "fileChange"; input = item["changes"]     |
//! | webSearch          | id   | tool = "search"; title = item["query"]; input = {query}          |
//! | mcpToolCall        | id   | tool = title = "{server}/{tool}"; input = item["arguments"]; output = item["result"] |
//! | agentMessage       | id   | text + itemId = item["text"] + item["id"] (durable Text)       |
//!
//! **Item field mapping:**
//! - `commandExecution` does NOT have `input`/`output` fields. Output is `aggregatedOutput`
//!   (string|null). Command string is `command` (used as title).
//! - `fileChange` does NOT have `input`/`output` fields. It has `changes` (array).
//! - `mcpToolCall` sources args from `arguments` and output from `result` (schema names).
//! - `webSearch` has no output field; `query` is used as title.
//!
//! ## Sanitizer
//! Uses the shared deliberately lossy C-TOOL v1 sanitizer in `nexus_transcript::tool_sanitize`
//! (8 KiB string ceiling, inline base64 omission, portable-JSON normalization, depth and aggregate
//! ASCII-JSON byte bounds).

use nexus_agent::StreamEvent;
use nexus_contracts::AgentUpdateKind;
use nexus_transcript::{
    sanitize_tool_str, sanitize_tool_value, ToolCallObservation, ToolCallPhase,
};
use serde_json::{json, Value};

use super::protocol::method;

/// Map one codex app-server notification to a nexus [`StreamEvent`].
///
/// Returns `None` for non-renderable notifications (thread/*, turn/started, non-tool item/started,
/// tokenUsage, approvals).
///
/// # Mapping
///
/// | method                                | StreamEvent.kind | StreamEvent.data                                         |
/// |---------------------------------------|------------------|----------------------------------------------------------|
/// | item/agentMessage/delta               | Text             | {"text": params["delta"], "itemId": params["itemId"]}   |
/// | item/reasoning/textDelta              | Thinking         | {"text": params["delta"]}                                |
/// | item/plan/delta                       | Plan             | {"text": params["delta"]}                                |
/// | item/started (commandExecution etc)   | ToolCall         | {"id", "tool", "title", "status":"in_progress", "kind", ...} |
/// | item/commandExecution/outputDelta     | ToolCall         | {"id", "tool":"shell", "title", "status":"in_progress", "kind":"commandExecution", "output": delta} |
/// | item/completed (commandExecution etc) | ToolCall         | {"id", "title", "status":"completed", "kind", ...}       |
/// | item/completed (agentMessage)         | Text             | {"text": item["text"], "itemId": item["id"]}            |
/// | item/completed (userMessage)          | UserInput        | {"text": joined text/placeholder content}                |
/// | turn/completed OR "error"             | TurnEnd          | {}                                                       |
/// | item/started|completed contextCompaction | Compaction    | {"operationId": "codex-<item id>", "phase", "source"}    |
/// | everything else                       | None             |                                                          |
/// `source` carried on Codex compaction episodes.
pub const CODEX_COMPACTION_SOURCE: &str = "codex";

fn compaction_event(started: bool, params: &Value) -> Option<StreamEvent> {
    let id = params
        .pointer("/item/id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let mut data = json!({
        "operationId": format!("codex-{}", sanitize_str(id)),
        "phase": if started { "started" } else { "ended" },
        "source": CODEX_COMPACTION_SOURCE,
    });
    data[if started { "startedAt" } else { "endedAt" }] = json!(now);
    if !started {
        if let Some(summary) = params
            .pointer("/item/summary")
            .or_else(|| params.pointer("/item/text"))
            .or_else(|| params.pointer("/item/content"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            data["summary"] = json!(sanitize_str(summary));
        }
    }
    Some(StreamEvent {
        kind: AgentUpdateKind::Compaction,
        data,
    })
}

pub fn translate_codex(method: &str, params: &Value) -> Option<StreamEvent> {
    match method {
        m if m == method::AGENT_MESSAGE_DELTA => {
            let delta = sanitize_str(params["delta"].as_str().unwrap_or(""));
            let item_id = params["itemId"].as_str().unwrap_or("");
            Some(StreamEvent {
                kind: AgentUpdateKind::Text,
                data: json!({ "text": delta, "itemId": item_id }),
            })
        }

        m if m == method::REASONING_TEXT_DELTA => {
            let delta = sanitize_str(params["delta"].as_str().unwrap_or(""));
            let item_id = params["itemId"]
                .as_str()
                .or_else(|| params["item_id"].as_str())
                .map(str::trim)
                .filter(|id| !id.is_empty());
            let mut data = json!({ "text": delta });
            if let Some(id) = item_id {
                data["itemId"] = Value::String(id.to_string());
            }
            Some(StreamEvent {
                kind: AgentUpdateKind::Thinking,
                data,
            })
        }

        m if m == method::PLAN_DELTA => {
            let delta = sanitize_str(params["delta"].as_str().unwrap_or(""));
            Some(StreamEvent {
                kind: AgentUpdateKind::Plan,
                data: json!({ "text": delta }),
            })
        }

        m if m == method::COMMAND_OUTPUT_DELTA => {
            let id = params["itemId"].as_str().unwrap_or("");
            let raw = sanitize_str(params["delta"].as_str().unwrap_or(""));
            let title = params
                .get("command")
                .and_then(Value::as_str)
                .map(sanitize_str)
                .filter(|cmd| !cmd.is_empty())
                .unwrap_or_else(|| "commandExecution".to_string());
            Some(StreamEvent {
                kind: AgentUpdateKind::ToolCall,
                data: json!({
                    "id": id,
                    "tool": "shell",
                    "title": title,
                    "status": "in_progress",
                    "kind": "commandExecution",
                    "output": raw,
                }),
            })
        }

        // T-395: a context compaction item opens and closes one keyed episode (its item id).
        m if (m == method::ITEM_STARTED || m == method::ITEM_COMPLETED)
            && params.pointer("/item/type").and_then(Value::as_str)
                == Some("contextCompaction") =>
        {
            compaction_event(m == method::ITEM_STARTED, params)
        }

        // Render tool items as soon as Codex starts them so silent long-running commands (e.g.
        // buffered stdout) appear in progress immediately and share the exact `id`/`tool`/`title`
        // with `item/completed` for single-row deduplication in Lens and PACT.
        m if m == method::ITEM_STARTED => translate_tool_item(&params["item"], true),

        m if m == method::ITEM_COMPLETED => {
            let item = &params["item"];
            let item_type = item["type"].as_str().unwrap_or("");

            match item_type {
                "agentMessage" => {
                    // Durable final message — deltas already streamed.
                    let text = sanitize_str(item["text"].as_str().unwrap_or(""));
                    let item_id = item["id"].as_str().unwrap_or("");
                    Some(StreamEvent {
                        kind: AgentUpdateKind::Text,
                        data: json!({ "text": text, "itemId": item_id }),
                    })
                }

                "userMessage" | "UserMessage" => {
                    let text = user_message_text(item);
                    if text.is_empty() {
                        return None;
                    }
                    let mut data = json!({ "text": sanitize_str(&text) });
                    if let Some(id) = item["id"]
                        .as_str()
                        .map(str::trim)
                        .filter(|id| !id.is_empty())
                    {
                        data["clientMessageId"] = Value::String(format!("codex_user:{id}"));
                    }
                    Some(StreamEvent {
                        kind: AgentUpdateKind::UserInput,
                        data,
                    })
                }

                _ => translate_tool_item(item, false),
            }
        }

        // turn/completed or terminal "error" (= method::TURN_FAILED). Retrying errors are
        // progress, not a turn boundary; Codex will emit a later terminal notification.
        m if m == method::TURN_FAILED
            && params.get("willRetry").and_then(Value::as_bool) == Some(true) =>
        {
            None
        }
        m if m == method::TURN_COMPLETED || m == method::TURN_FAILED => Some(StreamEvent {
            kind: AgentUpdateKind::TurnEnd,
            data: json!({}),
        }),

        // Non-renderable: thread/*, turn/started, non-tool item/started, tokenUsage, approvals
        _ => None,
    }
}

fn translate_tool_item(item: &Value, is_started: bool) -> Option<StreamEvent> {
    let item_type = item["type"].as_str().unwrap_or("");
    let status = if is_started {
        "in_progress"
    } else {
        "completed"
    };

    match item_type {
        "commandExecution" => {
            let id = item["id"].as_str().unwrap_or("");
            if is_started && id.trim().is_empty() {
                return None;
            }
            let title = sanitize_str(item["command"].as_str().unwrap_or("commandExecution"));
            let mut data = json!({
                "id": id,
                "tool": "shell",
                "title": title,
                "status": status,
                "kind": "commandExecution",
            });
            let mut raw_input = serde_json::Map::new();
            if let Some(command) = item["command"].as_str() {
                raw_input.insert("command".to_string(), Value::String(sanitize_str(command)));
            }
            if let Some(cwd) = item["cwd"].as_str() {
                raw_input.insert("cwd".to_string(), Value::String(sanitize_str(cwd)));
            }
            if !raw_input.is_empty() {
                data["input"] = Value::Object(raw_input);
            }
            if !is_started {
                let raw_output = item.get("aggregatedOutput").cloned().unwrap_or(Value::Null);
                if !raw_output.is_null() {
                    data["output"] = sanitized(raw_output);
                }
            }
            Some(StreamEvent {
                kind: AgentUpdateKind::ToolCall,
                data,
            })
        }

        "fileChange" => {
            let id = item["id"].as_str().unwrap_or("");
            if is_started && id.trim().is_empty() {
                return None;
            }
            let changes = item.get("changes").cloned().unwrap_or(Value::Null);
            let mut data = json!({
                "id": id,
                "tool": "edit",
                "title": "fileChange",
                "status": status,
                "kind": "fileChange",
            });
            if !changes.is_null() {
                data["input"] = sanitized(changes);
            }
            Some(StreamEvent {
                kind: AgentUpdateKind::ToolCall,
                data,
            })
        }

        "webSearch" => {
            let id = item["id"].as_str().unwrap_or("");
            if is_started && id.trim().is_empty() {
                return None;
            }
            let title = sanitize_str(item["query"].as_str().unwrap_or("webSearch"));
            let mut data = json!({
                "id": id,
                "tool": "search",
                "title": title,
                "status": status,
                "kind": "webSearch",
            });
            if let Some(query) = item["query"].as_str() {
                data["input"] = json!({ "query": sanitize_str(query) });
            }
            Some(StreamEvent {
                kind: AgentUpdateKind::ToolCall,
                data,
            })
        }

        "mcpToolCall" => {
            let id = sanitize_tool_str(item["id"].as_str().unwrap_or(""));
            if is_started && id.trim().is_empty() {
                return None;
            }
            let server = item["server"].as_str().unwrap_or("");
            let tool = item["tool"].as_str().unwrap_or("");
            let title = sanitize_tool_str(&format!("{server}/{tool}"));
            let raw_input = item.get("arguments").cloned().unwrap_or(Value::Null);
            let mut data = json!({
                "id": id,
                "tool": title.clone(),
                "title": title,
                "status": status,
                "kind": "mcpToolCall",
            });
            if !raw_input.is_null() {
                data["input"] = sanitized(raw_input);
            }
            if !is_started {
                let raw_output = item.get("result").cloned().unwrap_or(Value::Null);
                if !raw_output.is_null() {
                    data["output"] = sanitized(raw_output);
                }
            }
            Some(StreamEvent {
                kind: AgentUpdateKind::ToolCall,
                data,
            })
        }

        // All other item types (hookPrompt, plan, reasoning,
        // dynamicToolCall, collabAgentToolCall, imageView, imageGeneration,
        // enteredReviewMode, exitedReviewMode, contextCompaction) → not rendered here.
        _ => None,
    }
}

/// Map one codex app-server notification to ephemeral tool-call observations.
///
/// This deliberately mirrors only the tool-producing subset of [`translate_codex`]. Callers are
/// responsible for per-item-id pre-phase suppression across repeated output deltas.
pub fn tool_call_observations(method: &str, params: &Value) -> Vec<ToolCallObservation> {
    match method {
        m if m == method::COMMAND_OUTPUT_DELTA => {
            let id = params["itemId"].as_str().unwrap_or("").to_string();
            if id.is_empty() {
                return Vec::new();
            }
            vec![ToolCallObservation {
                tool_call_id: Some(id),
                tool: "commandExecution".to_string(),
                phase: ToolCallPhase::Pre,
                ok: true,
            }]
        }
        m if m == method::ITEM_COMPLETED => completed_tool_observation(&params["item"])
            .into_iter()
            .collect(),
        _ => Vec::new(),
    }
}

fn completed_tool_observation(item: &Value) -> Option<ToolCallObservation> {
    let item_type = item["type"].as_str().unwrap_or("");
    let id = item["id"].as_str().unwrap_or("").to_string();
    if id.is_empty() {
        return None;
    }
    let tool = match item_type {
        "commandExecution" => sanitize_str(item["command"].as_str().unwrap_or("commandExecution")),
        "fileChange" => "fileChange".to_string(),
        "webSearch" => sanitize_str(item["query"].as_str().unwrap_or("webSearch")),
        "mcpToolCall" => {
            let server = item["server"].as_str().unwrap_or("");
            let tool = item["tool"].as_str().unwrap_or("");
            let title = format!("{server}/{tool}");
            if title == "/" {
                "mcpToolCall".to_string()
            } else {
                title
            }
        }
        _ => return None,
    };
    Some(ToolCallObservation {
        tool_call_id: Some(id),
        tool,
        phase: ToolCallPhase::Post,
        ok: tool_item_ok(item),
    })
}

fn tool_item_ok(item: &Value) -> bool {
    if let Some(ok) = item.get("ok").and_then(Value::as_bool) {
        return ok;
    }
    if let Some(success) = item.get("success").and_then(Value::as_bool) {
        return success;
    }
    if item.get("is_error").and_then(Value::as_bool) == Some(true)
        || item.get("isError").and_then(Value::as_bool) == Some(true)
    {
        return false;
    }
    if item
        .get("exit_code")
        .or_else(|| item.get("exitCode"))
        .and_then(Value::as_i64)
        .is_some_and(|code| code != 0)
    {
        return false;
    }
    if item
        .get("error")
        .is_some_and(|error| !error.is_null() && error.as_str() != Some(""))
    {
        return false;
    }
    let Some(status) = item.get("status").and_then(Value::as_str) else {
        return true;
    };
    !matches!(
        status.to_ascii_lowercase().as_str(),
        "error"
            | "errored"
            | "failed"
            | "failure"
            | "denied"
            | "rejected"
            | "cancelled"
            | "canceled"
            | "blocked"
    )
}

pub(super) fn user_message_text(item: &Value) -> String {
    let Some(content) = item
        .get("content")
        .and_then(Value::as_array)
        .or_else(|| item.get("input").and_then(Value::as_array))
    else {
        return item
            .get("text")
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
            .map(str::to_string)
            .unwrap_or_default();
    };
    content
        .iter()
        .filter_map(|part| match part.get("type").and_then(Value::as_str) {
            Some("text" | "Text" | "input_text") => part
                .get("text")
                .and_then(Value::as_str)
                .filter(|text| !text.is_empty())
                .map(str::to_string),
            Some(kind) => Some(format!("[{kind} input]")),
            None => Some("[user input]".to_string()),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

// ─── Sanitizer (delegates to shared `nexus_transcript::tool_sanitize`) ───────────────────────

fn sanitized(value: Value) -> Value {
    sanitize_tool_value(value)
}

fn sanitize_str(s: &str) -> String {
    sanitize_tool_str(s)
}

//! Antigravity-native record codec for the headed forwarding seam.

use nexus_contracts::AgentUpdateKind;
use nexus_transcript::{
    sanitize_tool_str, sanitize_tool_value, ToolCallObservation, ToolCallPhase,
};
use serde_json::{json, Value};

use crate::native::transcript::{AntigravityToolUpdate, AntigravityTurnBoundary};

/// Renderable Antigravity-native event emitted to Nexus `EventSink`.
#[derive(Debug, Clone, PartialEq)]
pub struct AntigravityNativeEvent {
    pub kind: AgentUpdateKind,
    pub data: Value,
}

impl AntigravityNativeEvent {
    /// Attach the source creation timestamp (Unix ms) to the event payload when present and > 0.
    pub fn with_created_at(mut self, created_at_ms: Option<u64>) -> Self {
        if let (Some(ms), Value::Object(obj)) = (created_at_ms.filter(|&v| v > 0), &mut self.data) {
            obj.entry("createdAt".to_string())
                .or_insert_with(|| json!(ms));
        }
        self
    }
}

/// Assistant text emitted from a `PLANNER_RESPONSE` transcript row.
pub fn text_event(text: impl Into<String>) -> AntigravityNativeEvent {
    text_event_correlated(text, None, false)
}

/// Assistant text emitted with optional native turn correlation and explicit background tagging
/// when output arrives outside any correlated user turn.
pub fn text_event_correlated(
    text: impl Into<String>,
    native_turn_id: Option<&str>,
    background: bool,
) -> AntigravityNativeEvent {
    text_event_with_item_id(text, native_turn_id, background, None)
}

/// Assistant text emitted with optional native turn correlation, background tagging, and stable
/// `itemId`.
pub fn text_event_with_item_id(
    text: impl Into<String>,
    native_turn_id: Option<&str>,
    background: bool,
    item_id: Option<&str>,
) -> AntigravityNativeEvent {
    let mut data = json!({ "text": text.into() });
    if let Some(id) = item_id.map(str::trim).filter(|id| !id.is_empty()) {
        data["itemId"] = Value::String(id.to_string());
    }
    if let Some(turn_id) = native_turn_id {
        data["nativeTurnId"] = Value::String(turn_id.to_string());
    }
    if background {
        data["attribution"] = Value::String("background".to_string());
        data["uncorrelated"] = Value::Bool(true);
    }
    AntigravityNativeEvent {
        kind: AgentUpdateKind::Text,
        data,
    }
}

/// Model reasoning emitted from a `PLANNER_RESPONSE.thinking` field.
pub fn thinking_event(text: impl Into<String>) -> AntigravityNativeEvent {
    thinking_event_correlated(text, None, false)
}

/// Model reasoning emitted with optional native turn correlation and explicit background tagging.
pub fn thinking_event_correlated(
    text: impl Into<String>,
    native_turn_id: Option<&str>,
    background: bool,
) -> AntigravityNativeEvent {
    thinking_event_with_item_id(text, native_turn_id, background, None)
}

/// Model reasoning emitted with optional native turn correlation, background tagging, and stable
/// `itemId`.
pub fn thinking_event_with_item_id(
    text: impl Into<String>,
    native_turn_id: Option<&str>,
    background: bool,
    item_id: Option<&str>,
) -> AntigravityNativeEvent {
    let mut data = json!({ "text": text.into() });
    if let Some(id) = item_id.map(str::trim).filter(|id| !id.is_empty()) {
        data["itemId"] = Value::String(id.to_string());
    }
    if let Some(turn_id) = native_turn_id {
        data["nativeTurnId"] = Value::String(turn_id.to_string());
    }
    if background {
        data["attribution"] = Value::String("background".to_string());
        data["uncorrelated"] = Value::Bool(true);
    }
    AntigravityNativeEvent {
        kind: AgentUpdateKind::Thinking,
        data,
    }
}

/// User prompt submitted into the headed Antigravity session.
pub fn user_input_event(text: impl Into<String>) -> AntigravityNativeEvent {
    user_input_event_correlated(text, None, None)
}

/// User prompt correlated to a native Antigravity turn and non-null prompt identifier.
pub fn user_input_event_correlated(
    text: impl Into<String>,
    native_turn_id: Option<&str>,
    prompt_id: Option<&str>,
) -> AntigravityNativeEvent {
    let client_message_id = prompt_id
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(|id| format!("agy_user:{id}"))
        .or_else(|| {
            native_turn_id
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(|id| format!("agy_user:{id}"))
        });
    let mut data = json!({
        "text": text.into(),
        "promptId": prompt_id.map(str::to_string),
    });
    if let Some(id) = client_message_id {
        data["clientMessageId"] = Value::String(id);
    }
    if let Some(turn_id) = native_turn_id {
        data["nativeTurnId"] = Value::String(turn_id.to_string());
    }
    AntigravityNativeEvent {
        kind: AgentUpdateKind::UserInput,
        data,
    }
}

/// C-TOOL v1 compliant tool-call event from `PreToolUse` / `PostToolUse` hooks.
///
/// Tool inputs and error strings are deliberately bounded and normalized via
/// [`sanitize_tool_value`] / [`sanitize_tool_str`] (oversized strings > 8 KiB, inline base64 data
/// URIs, deep/wide trees, and non-portable JSON numbers are omitted/truncated/stringified rather
/// than retained verbatim).
pub fn tool_event(update: &AntigravityToolUpdate) -> AntigravityNativeEvent {
    tool_event_correlated(update, None)
}

/// C-TOOL v1 compliant tool-call event carrying optional native turn correlation.
pub fn tool_event_correlated(
    update: &AntigravityToolUpdate,
    native_turn_id: Option<&str>,
) -> AntigravityNativeEvent {
    let mut data = match update {
        AntigravityToolUpdate::Start { id, name, input } => {
            let clean_id = sanitize_tool_str(id);
            let clean_name = sanitize_tool_str(name);
            let mut data = json!({
                "id": clean_id,
                "tool": clean_name,
                "title": clean_name,
                "status": "in_progress",
            });
            if let Some(input) = input {
                data["input"] = sanitize_tool_value(input.clone());
            }
            data
        }
        AntigravityToolUpdate::Result { id, name, error } => {
            let status = if error.is_some() {
                "failed"
            } else {
                "completed"
            };
            let mut data = json!({
                "id": sanitize_tool_str(id),
                "tool": sanitize_tool_str(name),
                "status": status,
            });
            if let Some(err) = error {
                data["content"] = Value::String(sanitize_tool_str(err));
            }
            data
        }
    };
    if let Some(turn_id) = native_turn_id {
        data["nativeTurnId"] = Value::String(turn_id.to_string());
    }
    AntigravityNativeEvent {
        kind: AgentUpdateKind::ToolCall,
        data,
    }
}

/// Convert an Antigravity tool update into an ephemeral gateway developer-event observation.
pub fn tool_observation(update: &AntigravityToolUpdate) -> ToolCallObservation {
    match update {
        AntigravityToolUpdate::Start { id, name, .. } => ToolCallObservation {
            tool_call_id: Some(id.clone()),
            tool: name.clone(),
            phase: ToolCallPhase::Pre,
            ok: true,
        },
        AntigravityToolUpdate::Result { id, name, error } => ToolCallObservation {
            tool_call_id: Some(id.clone()),
            tool: name.clone(),
            phase: ToolCallPhase::Post,
            ok: error.is_none(),
        },
    }
}

/// Native Antigravity turn completion boundary (`Stop` with `fullyIdle == true`).
pub fn turn_boundary_event(boundary: &AntigravityTurnBoundary) -> AntigravityNativeEvent {
    turn_boundary_event_correlated(boundary, None)
}

/// Native Antigravity turn completion boundary carrying optional native turn correlation.
pub fn turn_boundary_event_correlated(
    boundary: &AntigravityTurnBoundary,
    native_turn_id: Option<&str>,
) -> AntigravityNativeEvent {
    let mut data = if let Some(error) = &boundary.error {
        json!({
            "status": "failed",
            "reason": boundary.termination_reason,
            "error": error,
        })
    } else {
        json!({
            "reason": boundary.termination_reason,
        })
    };
    if let Some(turn_id) = native_turn_id {
        data["nativeTurnId"] = Value::String(turn_id.to_string());
    }
    AntigravityNativeEvent {
        kind: AgentUpdateKind::TurnEnd,
        data,
    }
}

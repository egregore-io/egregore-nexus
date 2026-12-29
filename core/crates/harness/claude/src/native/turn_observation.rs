//! Structured, root-native transcript ancestry for interruption observation.
//!
//! These are metadata facts, not terminal authority by themselves. The daemon must verify the
//! captured transcript's owner, append floor and full-prefix continuity and match the current
//! hook prompt plus assistant ancestry before ending a turn. Prompt text is never inspected.

use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaudeNativeTurnRecord {
    pub native_session_id: String,
    pub record_id: String,
    pub parent_record_id: Option<String>,
    pub at_ms: u64,
    pub kind: ClaudeNativeTurnRecordKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClaudeNativeTurnRecordKind {
    Input {
        prompt_id: String,
    },
    Assistant {
        message_id: String,
    },
    Link,
    Interrupted {
        prompt_id: Option<String>,
        message_id: String,
    },
}

fn id(value: &Value) -> Option<String> {
    value
        .as_str()
        .filter(|s| {
            !s.is_empty()
                && s.len() <= 1024
                && !s.chars().any(|c| c.is_control() || c.is_whitespace())
        })
        .map(str::to_owned)
}

fn exact_alias(value: &Value, names: &[&str]) -> Option<String> {
    let mut found = None;
    for name in names {
        if let Some(raw) = value.get(*name) {
            let next = id(raw)?;
            if found.as_ref().is_some_and(|old| old != &next) {
                return None;
            }
            found = Some(next);
        }
    }
    found
}

/// Accept only explicit root records from the native transcript, never hook wrappers,
/// sidechains, tool-result text, rendered interruption strings or caller-supplied events.
pub fn parse_native_turn_record(value: &Value) -> Option<ClaudeNativeTurnRecord> {
    if value.get("isSidechain").and_then(Value::as_bool) != Some(false)
        || value.get("agentId").is_some_and(|v| !v.is_null())
        || value.get("agent_id").is_some_and(|v| !v.is_null())
        || value.get("payload").is_some()
    {
        return None;
    }
    let native_session_id = exact_alias(value, &["sessionId", "session_id"])?;
    let record_id = id(value.get("uuid")?)?;
    let parent_record_id = match value.get("parentUuid") {
        None | Some(Value::Null) => None,
        Some(raw) => Some(id(raw)?),
    };
    let at_ms = super::transcript::transcript_timestamp_ms(value)?;
    if at_ms > 9_007_199_254_740_991 {
        return None;
    }
    let kind = match value.get("type").and_then(Value::as_str)? {
        "user" if value.get("interruptedMessageId").is_some() => {
            if value.get("rowSource").and_then(Value::as_str) != Some("harness")
                || value.pointer("/message/role").and_then(Value::as_str) != Some("user")
                || parent_record_id.is_none()
            {
                return None;
            }
            let prompt_id = match (value.get("promptId"), value.get("prompt_id")) {
                (None, None)
                | (Some(Value::Null), None)
                | (None, Some(Value::Null))
                | (Some(Value::Null), Some(Value::Null)) => None,
                _ => Some(exact_alias(value, &["promptId", "prompt_id"])?),
            };
            ClaudeNativeTurnRecordKind::Interrupted {
                prompt_id,
                message_id: id(value.get("interruptedMessageId")?)?,
            }
        }
        "user" => {
            if value.pointer("/message/role").and_then(Value::as_str) != Some("user") {
                return None;
            }
            let tool_result = value
                .pointer("/message/content")
                .and_then(Value::as_array)
                .is_some_and(|items| {
                    items
                        .iter()
                        .any(|item| item.get("type") == Some(&Value::String("tool_result".into())))
                });
            let is_meta = value.get("isMeta").and_then(Value::as_bool) == Some(true)
                || crate::native::transcript::is_transcript_only_user_row(value);
            let valid_input_row_source = match value.get("rowSource") {
                None => true,
                Some(raw) => raw.as_str() == Some("recorded"),
            };
            match exact_alias(value, &["promptId", "prompt_id"]) {
                Some(prompt_id) if !tool_result && !is_meta && valid_input_row_source => {
                    ClaudeNativeTurnRecordKind::Input { prompt_id }
                }
                _ => ClaudeNativeTurnRecordKind::Link,
            }
        }
        "assistant" => {
            if value.pointer("/message/role").and_then(Value::as_str) != Some("assistant") {
                return None;
            }
            ClaudeNativeTurnRecordKind::Assistant {
                message_id: id(value.pointer("/message/id")?)?,
            }
        }
        "system" | "attachment" => ClaudeNativeTurnRecordKind::Link,
        _ => return None,
    };
    Some(ClaudeNativeTurnRecord {
        native_session_id,
        record_id,
        parent_record_id,
        at_ms,
        kind,
    })
}

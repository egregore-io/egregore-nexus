//! Parsers for Antigravity native hook JSONL (`hooks.jsonl`) and `transcript_full.jsonl`.

use serde_json::Value;
use sha2::{Digest, Sha256};

/// Compute the canonical lowercase hex SHA-256 digest of a trimmed prompt string (`text.trim()`).
///
/// Matches the streaming compactor's `lastUserInputSha256` witness byte-for-byte across Python,
/// Node.js, and Rust.
pub fn prompt_trimmed_sha256(text: &str) -> String {
    let digest = Sha256::digest(text.trim().as_bytes());
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

/// Validate a canonical 64-character lowercase hex SHA-256 digest.
pub fn is_valid_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Correlate native transcript segments for presentation and inputs from untagged legacy callers.
/// Tagged delivery receipts use [`AntigravityHookRecord::receipt_ids`] or the transcript.
///
/// - For untruncated hooks (`!record.truncated`), compares exact trimmed text of `lastUserInput`.
///   A forged `lastUserInputSha256` on an untruncated record cannot override a mismatching
///   `lastUserInput`.
/// - For compacted/truncated hooks (`record.truncated`), matches ONLY on exact full-content
///   SHA-256 equality (and byte length when present) of `expected.trim()` against the producer's
///   bounded witness, never on a display prefix. Fails closed if the digest is absent or malformed.
pub fn prompt_matches_hook_record(expected: &str, record: &AntigravityHookRecord) -> bool {
    if !record.truncated {
        return record.last_user_input.as_deref().is_some_and(|observed| {
            nexus_common::input_receipt::exact_normalized_match(expected, observed)
        });
    }
    let Some(expected_digest) = record.last_user_input_sha256.as_deref() else {
        return false;
    };
    let trimmed = expected.trim();
    if let Some(expected_len) = record.last_user_input_len {
        if trimmed.len() as u64 != expected_len {
            return false;
        }
    }
    prompt_trimmed_sha256(trimmed) == expected_digest
}

/// One structured tool update derived from `PreToolUse` / `PostToolUse` hook records.
#[derive(Debug, Clone, PartialEq)]
pub enum AntigravityToolUpdate {
    Start {
        id: String,
        name: String,
        input: Option<Value>,
    },
    Result {
        id: String,
        name: String,
        error: Option<String>,
    },
}

/// Turn completion boundary parsed from an Antigravity `Stop` hook record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AntigravityTurnBoundary {
    pub termination_reason: Option<String>,
    pub error: Option<String>,
    pub fully_idle: bool,
}

/// Structured subagent lifecycle event extracted from `agy`'s own `PostToolUse` hook records
/// (`invoke_subagent` / `manage_subagents`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AntigravitySubagentToolEvent {
    Invoked {
        conversation_id: String,
        who: String,
        task: Option<String>,
        model: Option<String>,
    },
    Killed {
        conversation_ids: Vec<String>,
    },
    KilledAll,
}

/// Parsed hook record from `<bridge_dir>/hooks.jsonl`.
#[derive(Debug, Clone, PartialEq)]
pub struct AntigravityHookRecord {
    pub event: Option<String>,
    pub hook_at_ms: Option<u64>,
    pub conversation_id: Option<String>,
    pub root_conversation_id: Option<String>,
    pub transcript_path: Option<String>,
    pub model_name: Option<String>,
    pub last_user_input: Option<String>,
    pub last_user_input_sha256: Option<String>,
    pub last_user_input_len: Option<u64>,
    pub invocation_num: Option<u64>,
    /// `initialNumSteps` on `PreInvocation` (a string or number in agy hook input).
    pub initial_num_steps: Option<u64>,
    pub fully_idle: Option<bool>,
    pub termination_reason: Option<String>,
    pub error: Option<String>,
    pub tool_update: Option<AntigravityToolUpdate>,
    pub subagent_event: Option<AntigravitySubagentToolEvent>,
    pub truncated: bool,
    pub degraded: bool,
    pub degraded_reason: Option<String>,
    pub end_offset: u64,
    pub valid: bool,
}

impl AntigravityHookRecord {
    /// A digest-only hook cannot attest which delivery IDs the full input contained.
    pub fn receipt_ids(
        &self,
    ) -> std::collections::HashSet<nexus_common::input_receipt::InputId<'_>> {
        self.last_user_input
            .as_deref()
            .filter(|_| !self.truncated)
            .map(nexus_common::input_receipt::record_ids)
            .unwrap_or_default()
    }

    /// Whether this record carries a usable prompt identity (either non-empty untruncated
    /// `lastUserInput` or a validated full-content SHA-256 digest for a compacted record).
    pub fn has_prompt_identity(&self) -> bool {
        if self.truncated {
            self.last_user_input_sha256.is_some() && self.last_user_input_len != Some(0)
        } else {
            self.last_user_input
                .as_deref()
                .map(str::trim)
                .is_some_and(|s| !s.is_empty())
        }
    }

    /// Whether this record marks the start of a new user turn (`PreInvocation` with explicit
    /// typed `invocationNum == 0`).
    pub fn is_turn_start(&self) -> bool {
        self.valid
            && self.event.as_deref() == Some("PreInvocation")
            && self.invocation_num == Some(0)
    }

    /// Whether this record marks terminal turn completion (`Stop` with explicit typed
    /// `fullyIdle == true`).
    pub fn is_terminal_stop(&self) -> bool {
        self.valid && self.event.as_deref() == Some("Stop") && self.fully_idle == Some(true)
    }

    /// Whether this record marks the end of the foreground turn (`Stop` with an explicit typed
    /// `fullyIdle` boolean, whether `true` or `false` when background tasks/subagents remain).
    pub fn is_turn_stop(&self) -> bool {
        self.valid && self.event.as_deref() == Some("Stop") && self.fully_idle.is_some()
    }

    /// Turn boundary emitted when `is_terminal_stop()` is true.
    pub fn turn_boundary(&self) -> Option<AntigravityTurnBoundary> {
        if !self.is_terminal_stop() {
            return None;
        }
        Some(AntigravityTurnBoundary {
            termination_reason: self.termination_reason.clone(),
            error: self.error.clone().filter(|e| !e.trim().is_empty()),
            fully_idle: true,
        })
    }

    /// Foreground turn boundary emitted when `is_turn_stop()` is true, preserving `fullyIdle`
    /// (`true` when fully idle, `false` when the foreground turn ended while background work
    /// continues).
    pub fn foreground_turn_boundary(&self) -> Option<AntigravityTurnBoundary> {
        if !self.is_turn_stop() {
            return None;
        }
        Some(AntigravityTurnBoundary {
            termination_reason: self.termination_reason.clone(),
            error: self.error.clone().filter(|e| !e.trim().is_empty()),
            fully_idle: self.fully_idle?,
        })
    }
}

/// Parse one hook envelope (`{"event": "...", "payload": {...}}`) or bare Antigravity hook JSON.
pub fn parse_hook_record(value: &Value, end_offset: u64) -> AntigravityHookRecord {
    let Some(outer) = value.as_object() else {
        return AntigravityHookRecord {
            event: None,
            hook_at_ms: None,
            conversation_id: None,
            root_conversation_id: None,
            transcript_path: None,
            model_name: None,
            last_user_input: None,
            last_user_input_sha256: None,
            last_user_input_len: None,
            invocation_num: None,
            initial_num_steps: None,
            fully_idle: None,
            termination_reason: None,
            error: None,
            tool_update: None,
            subagent_event: None,
            truncated: false,
            degraded: false,
            degraded_reason: None,
            end_offset,
            valid: false,
        };
    };

    let payload = outer
        .get("payload")
        .and_then(Value::as_object)
        .unwrap_or(outer);

    let hook_at_ms = outer.get("at").and_then(Value::as_u64);

    let event = payload
        .get("hookEventName")
        .or_else(|| payload.get("hook_event_name"))
        .or_else(|| outer.get("event"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let raw_conversation_id = payload
        .get("conversationId")
        .or_else(|| payload.get("conversation_id"));
    let mut invalid_conversation_id = false;
    let conversation_id = match raw_conversation_id {
        None | Some(Value::Null) => None,
        Some(Value::String(raw)) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                None
            } else if crate::native::bridge::validate_conversation_id(trimmed) {
                Some(trimmed.to_string())
            } else {
                invalid_conversation_id = true;
                None
            }
        }
        Some(_) => {
            invalid_conversation_id = true;
            None
        }
    };

    let root_conversation_id = payload
        .get("rootConversationId")
        .or_else(|| payload.get("root_conversation_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && crate::native::bridge::validate_conversation_id(s))
        .map(str::to_string);

    let transcript_path = payload
        .get("transcriptPath")
        .or_else(|| payload.get("transcript_path"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let model_name = payload
        .get("modelName")
        .or_else(|| payload.get("model_name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let last_user_input = payload
        .get("lastUserInput")
        .or_else(|| payload.get("last_user_input"))
        .and_then(Value::as_str)
        .map(str::to_string);

    let last_user_input_sha256 = payload
        .get("lastUserInputSha256")
        .or_else(|| payload.get("last_user_input_sha256"))
        .and_then(Value::as_str)
        .filter(|s| is_valid_sha256_hex(s))
        .map(str::to_string);

    let last_user_input_len = payload
        .get("lastUserInputLen")
        .or_else(|| payload.get("last_user_input_len"))
        .and_then(Value::as_u64);

    let invocation_num = payload
        .get("invocationNum")
        .or_else(|| payload.get("invocation_num"))
        .and_then(Value::as_u64);

    let initial_num_steps = payload
        .get("initialNumSteps")
        .or_else(|| payload.get("initial_num_steps"))
        .and_then(|v| {
            v.as_u64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()))
        });

    let fully_idle = payload
        .get("fullyIdle")
        .or_else(|| payload.get("fully_idle"))
        .and_then(Value::as_bool);

    let termination_reason = payload
        .get("terminationReason")
        .or_else(|| payload.get("termination_reason"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let error = payload
        .get("error")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let truncated = payload
        .get("truncated")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let degraded = payload
        .get("degraded")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let degraded_reason = payload
        .get("degradedReason")
        .or_else(|| payload.get("degraded_reason"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let tool_update = parse_hook_tool_update(event.as_deref(), payload, error.as_deref());
    let subagent_event = parse_subagent_tool_event(event.as_deref(), payload, error.as_deref());

    let valid = event.is_some() && !invalid_conversation_id;

    AntigravityHookRecord {
        event,
        hook_at_ms,
        conversation_id,
        root_conversation_id,
        transcript_path,
        model_name,
        last_user_input,
        last_user_input_sha256,
        last_user_input_len,
        invocation_num,
        initial_num_steps,
        fully_idle,
        termination_reason,
        error,
        tool_update,
        subagent_event,
        truncated,
        degraded,
        degraded_reason,
        end_offset,
        valid,
    }
}

fn parse_hook_tool_update(
    event: Option<&str>,
    payload: &serde_json::Map<String, Value>,
    error: Option<&str>,
) -> Option<AntigravityToolUpdate> {
    let tool_call = payload.get("toolCall").and_then(Value::as_object)?;
    let name = tool_call
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_string();
    let step_idx = payload.get("stepIdx").and_then(Value::as_u64);
    let id = tool_call
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| match step_idx {
            Some(idx) => format!("step-{idx}-{name}"),
            None => name.clone(),
        });
    match event {
        Some("PreToolUse") => Some(AntigravityToolUpdate::Start {
            id,
            name,
            input: tool_call.get("args").cloned().filter(|v| !v.is_null()),
        }),
        Some("PostToolUse") => {
            let tool_error = error.map(str::to_string).or_else(|| {
                tool_call
                    .get("error")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            });
            Some(AntigravityToolUpdate::Result {
                id,
                name,
                error: tool_error,
            })
        }
        _ => None,
    }
}

fn parse_subagent_tool_event(
    event: Option<&str>,
    payload: &serde_json::Map<String, Value>,
    error: Option<&str>,
) -> Option<AntigravitySubagentToolEvent> {
    if event != Some("PostToolUse") {
        return None;
    }
    if error.is_some_and(|e| !e.trim().is_empty()) {
        return None;
    }
    let tool_call = payload.get("toolCall").and_then(Value::as_object)?;
    let name = tool_call.get("name").and_then(Value::as_str)?.trim();
    let args = tool_call.get("args").and_then(Value::as_object);
    match name {
        "invoke_subagent" => {
            let conv_id = extract_conversation_id_from_result(payload.get("result")?)?;
            let type_name = args
                .and_then(|a| a.get("TypeName").or_else(|| a.get("typeName")))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let role = args
                .and_then(|a| a.get("Role").or_else(|| a.get("role")))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let who = match (type_name, role) {
                (Some(t), Some(r)) => format!("{t}: {r}"),
                (None, Some(r)) => r.to_string(),
                (Some(t), None) => t.to_string(),
                (None, None) => "subagent".to_string(),
            };
            let model = args
                .and_then(|a| a.get("Model").or_else(|| a.get("model")))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("inherit"))
                .map(str::to_string);
            let task = args
                .and_then(|a| a.get("Prompt").or_else(|| a.get("prompt")))
                .and_then(Value::as_str)
                .and_then(bound_hook_task);
            Some(AntigravitySubagentToolEvent::Invoked {
                conversation_id: conv_id,
                who,
                task,
                model,
            })
        }
        "manage_subagents" => {
            let action = args
                .and_then(|a| a.get("Action").or_else(|| a.get("action")))
                .and_then(Value::as_str)
                .map(str::trim)?;
            match action {
                "kill_all" => Some(AntigravitySubagentToolEvent::KilledAll),
                "kill" => {
                    let ids = args
                        .and_then(|a| {
                            a.get("ConversationIds")
                                .or_else(|| a.get("conversationIds"))
                        })
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .map(str::trim)
                                .filter(|s| {
                                    !s.is_empty()
                                        && crate::native::bridge::validate_conversation_id(s)
                                })
                                .map(str::to_string)
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default();
                    if ids.is_empty() {
                        None
                    } else {
                        Some(AntigravitySubagentToolEvent::Killed {
                            conversation_ids: ids,
                        })
                    }
                }
                _ => None,
            }
        }
        _ => None,
    }
}

fn extract_conversation_id_from_result(result: &Value) -> Option<String> {
    if let Some(obj) = result.as_object() {
        return obj
            .get("conversationId")
            .or_else(|| obj.get("conversation_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| crate::native::bridge::validate_conversation_id(s))
            .map(str::to_string);
    }
    let text = result.as_str()?;
    // Try parsing any embedded JSON object block first (e.g. `Created the following subagent:\n{...}`).
    if let Some(start) = text.find('{') {
        if let Some(end) = text.rfind('}') {
            if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&text[start..=end]) {
                if let Some(id) = map
                    .get("conversationId")
                    .or_else(|| map.get("conversation_id"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| crate::native::bridge::validate_conversation_id(s))
                {
                    return Some(id.to_string());
                }
            }
        }
    }
    // Fallback for truncated result strings that still contain `"conversationId": "<uuid>"`.
    let key_idx = text
        .find("\"conversationId\"")
        .or_else(|| text.find("\"conversation_id\""))?;
    let after_colon = text[key_idx..].split_once(':')?.1.trim_start();
    let quoted = after_colon.strip_prefix('"')?;
    let end_quote = quoted.find('"')?;
    let candidate = quoted[..end_quote].trim();
    crate::native::bridge::validate_conversation_id(candidate).then(|| candidate.to_string())
}

fn bound_hook_task(raw: &str) -> Option<String> {
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return None;
    }
    if collapsed.chars().count() <= 160 {
        return Some(collapsed);
    }
    let mut s: String = collapsed.chars().take(159).collect();
    s.push('…');
    Some(s)
}

/// Parsed record from Antigravity's `transcript_full.jsonl`.
#[derive(Debug, Clone, PartialEq)]
pub struct AntigravityTranscriptRecord {
    pub step_index: Option<u64>,
    pub record_type: Option<String>,
    pub source: Option<String>,
    pub status: Option<String>,
    pub model: Option<String>,
    pub thinking: Option<String>,
    pub content: Option<String>,
    pub user_prompt: Option<String>,
    pub compaction_summary: Option<String>,
    pub input_tokens: Option<u64>,
    pub cache_read_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub created_at: Option<String>,
}

/// Parse one line from Antigravity's `transcript_full.jsonl`.
pub fn parse_transcript_value(value: &Value) -> Option<AntigravityTranscriptRecord> {
    let obj = value.as_object()?;
    let record_type = obj.get("type").and_then(Value::as_str).map(str::to_string);
    let source = obj
        .get("source")
        .and_then(Value::as_str)
        .map(str::to_string);
    let status = obj
        .get("status")
        .and_then(Value::as_str)
        .map(str::to_string);
    let step_index = obj.get("step_index").and_then(Value::as_u64);
    let model = obj
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let thinking = obj
        .get("thinking")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let raw_content = obj
        .get("content")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let (content, user_prompt, compaction_summary) = match record_type.as_deref() {
        Some("USER_INPUT") => {
            let prompt = raw_content.as_deref().map(extract_user_request);
            (None, prompt.filter(|s| !s.is_empty()), None)
        }
        Some("PLANNER_RESPONSE") => (raw_content, None, None),
        Some("CHECKPOINT") => (None, None, raw_content),
        _ => (None, None, None),
    };

    Some(AntigravityTranscriptRecord {
        step_index,
        record_type,
        source,
        status,
        model,
        thinking,
        content,
        user_prompt,
        compaction_summary,
        input_tokens: obj.get("input_tokens").and_then(Value::as_u64),
        cache_read_tokens: obj.get("cache_read_tokens").and_then(Value::as_u64),
        output_tokens: obj.get("output_tokens").and_then(Value::as_u64),
        created_at: obj
            .get("created_at")
            .and_then(Value::as_str)
            .map(str::to_string),
    })
}

/// Extract user text from Antigravity's `<USER_REQUEST>\n...\n</USER_REQUEST>` wrapper by
/// stripping ONLY the documented opening/closing wrapper newline separators while preserving all
/// authored leading/trailing spaces and blank lines.
pub fn extract_user_request(raw: &str) -> String {
    const START: &str = "<USER_REQUEST>";
    const END: &str = "</USER_REQUEST>";
    if let Some(after_start) = raw.find(START).map(|idx| &raw[idx + START.len()..]) {
        if let Some(end_idx) = after_start.find(END) {
            let inner = &after_start[..end_idx];
            let inner = inner
                .strip_prefix("\r\n")
                .or_else(|| inner.strip_prefix('\n'))
                .unwrap_or(inner);
            let inner = inner
                .strip_suffix("\r\n")
                .or_else(|| inner.strip_suffix('\n'))
                .unwrap_or(inner);
            return inner.to_string();
        }
    }
    raw.to_string()
}

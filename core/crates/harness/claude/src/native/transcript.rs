//! Pure parsing for Claude transcript and native hook object-stream records.
//!
//! This module extracts only the facts the native bridge needs later: Claude session id,
//! transcript path, submitted user prompts, assistant text, tool-use/tool-result updates, native
//! tool hook observations, stop boundaries, stop-failure boundaries, and compaction markers. It
//! does not translate records into Nexus stream events, tail files, store cursors, or deduplicate.
//! Claude hook stdin can be pretty-printed, so bridge hook records are parsed as a whitespace
//! separated JSON object stream rather than by physical line.

use std::collections::VecDeque;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use serde_json::Value;

/// One live background task or subagent reported by Claude Code's `background_tasks` hook array.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeBackgroundSubagent {
    pub id: String,
    pub task_type: String,
    pub agent_type: Option<String>,
    pub description: Option<String>,
}

impl ClaudeBackgroundSubagent {
    /// True when this entry represents a Claude subagent rather than a background shell/monitor.
    pub fn is_subagent(&self) -> bool {
        matches!(
            self.task_type.as_str(),
            "subagent" | "agent" | "local_agent"
        )
    }
}

/// Exact hook provenance, separate from transcript-derived display boundaries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeHookRecord {
    pub end_offset: u64,
    pub hook_at_ms: Option<u64>,
    pub session_id: Option<String>,
    pub prompt_id: Option<String>,
    pub kind: Option<String>,
    pub source: Option<String>,
    /// `PreCompact` trigger (`manual` or `auto`), when present.
    pub trigger: Option<String>,
    /// `PreCompact` custom instructions (the arguments of `/compact <instructions>`), when present.
    pub custom_instructions: Option<String>,
    pub valid: bool,
    pub prompt: Option<String>,
    pub agent_id: Option<String>,
    pub agent_type: Option<String>,
    pub agent_transcript_path: Option<String>,
    pub model: Option<String>,
    pub task: Option<String>,
    /// Authoritative running `type == "subagent"` entries from Claude Code's `background_tasks`
    /// array when present on `Stop` / `SubagentStop` hooks (`None` when the field is absent).
    pub background_tasks: Option<Vec<ClaudeBackgroundSubagent>>,
    pub model_switch: Option<ClaudeModelSwitchObservation>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeModelSwitchObservation {
    pub requested: String,
    pub resolved: String,
}

/// Parse authority only from native hook fields; conflicting aliases are not evidence.
pub fn parse_hook_record(value: &Value, end_offset: u64) -> ClaudeHookRecord {
    let payload = wrapped_payload(value);
    let mut valid = value.is_object();
    let mut field = |names: &[&str]| {
        let mut result: Option<String> = None;
        for source in [value, payload] {
            for name in names {
                if let Some(v) = source.get(*name) {
                    match v.as_str().filter(|s| !s.is_empty()) {
                        Some(s) if result.as_deref().is_none_or(|old| old == s) => {
                            result = Some(s.into())
                        }
                        _ => valid = false,
                    }
                }
            }
        }
        result
    };
    let kind = field(&["event", "hook_event_name", "hookEventName"]);
    let session_id = field(&["session_id", "sessionId"]);
    let prompt_id = field(&["prompt_id", "promptId"]);
    let prompt = user_prompt(payload, kind.as_deref()).map(|p| p.text);
    let hook_at_ms = value
        .get("payload")
        .filter(|p| p.is_object())
        .and_then(|_| value.get("at"))
        .and_then(Value::as_u64)
        .or_else(|| value.get("at").and_then(Value::as_u64));
    let agent_id = string_field(payload, &["agent_id", "agentId"]);
    let agent_type = string_field(payload, &["agent_type", "agentType"]);
    let agent_transcript_path =
        string_field(payload, &["agent_transcript_path", "agentTranscriptPath"]);
    let model = string_field(payload, &["model", "model_name", "modelName"])
        .or_else(|| payload.pointer("/message/model").and_then(string_value));
    let source = string_field(payload, &["source"]);
    let trigger = string_field(payload, &["trigger"]);
    let custom_instructions = string_field(payload, &["custom_instructions"]);
    let task = (kind.as_deref() == Some("SubagentStart"))
        .then(|| {
            string_field(
                payload,
                &["task", "description", "prompt", "subagent_prompt", "message"],
            )
        })
        .flatten();
    let background_tasks = payload
        .get("background_tasks")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let obj = item.as_object()?;
                    if obj.get("status").and_then(Value::as_str) != Some("running") {
                        return None;
                    }
                    let task_type = obj
                        .get("type")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or("background")
                        .to_ascii_lowercase();
                    let id = obj
                        .get("id")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())?
                        .to_string();
                    let agent_type = obj
                        .get("agent_type")
                        .or_else(|| obj.get("agentType"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string);
                    let description = obj
                        .get("description")
                        .or_else(|| obj.get("command"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string);
                    Some(ClaudeBackgroundSubagent {
                        id,
                        task_type,
                        agent_type,
                        description,
                    })
                })
                .collect::<Vec<_>>()
        });
    valid &= kind.is_some() && session_id.is_some();
    if kind.as_deref() == Some("UserPromptSubmit") {
        valid &= prompt.is_some();
    }
    if let Some(active) = payload.get("stop_hook_active") {
        valid &= active.as_bool() == Some(false);
    }
    let model_switch = (valid && kind.as_deref() == Some("PostModelSwitch"))
        .then(|| {
            if !matches!(payload["source"].as_str(), Some("command" | "picker"))
                || payload.get("agent_id").is_some_and(|id| !id.is_null())
            {
                return None;
            }
            let model = |key: &str| {
                payload[key]
                    .as_str()
                    .filter(|v| {
                        !v.is_empty()
                            && v.len() <= 1024
                            && !v.chars().any(|c| c.is_control() || c.is_whitespace())
                    })
                    .map(str::to_owned)
            };
            Some(ClaudeModelSwitchObservation {
                requested: model("requested_model")?,
                resolved: model("to_model")?,
            })
        })
        .flatten();
    ClaudeHookRecord {
        end_offset,
        hook_at_ms,
        model_switch,
        session_id,
        prompt_id,
        kind,
        source,
        trigger,
        custom_instructions,
        valid,
        prompt,
        agent_id,
        agent_type,
        agent_transcript_path,
        model,
        task,
        background_tasks,
    }
}

/// Parsed facts from one Claude transcript or hook-like JSONL record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptRecord {
    /// Bridge hook receive time (Unix milliseconds), when a wrapper supplies it.
    pub hook_at_ms: Option<u64>,
    /// Native message creation time (Unix milliseconds) from transcript RFC 3339 `timestamp`
    /// or bridge hook `at`, when present.
    pub timestamp_ms: Option<u64>,
    /// Claude session id from `sessionId`, `session_id`, or nested hook payload fields.
    pub session_id: Option<String>,
    /// Claude transcript path from hook payloads or transcript records, when present.
    pub transcript_path: Option<String>,
    /// Claude prompt id carried by lifecycle/user hook records, when present.
    pub prompt_id: Option<String>,
    /// Claude model message id for an assistant transcript record, including thinking-only rows.
    pub assistant_message_id: Option<String>,
    /// Strict root response metadata, independent of display text or hook aliases.
    pub response_model: Option<crate::native::model_reporting::ClaudeResponseModel>,
    /// User prompt recovered from Claude's `UserPromptSubmit` native hook.
    pub user_prompt: Option<UserPrompt>,
    /// Assistant text fragments recovered from transcript message content.
    pub assistant_text: Vec<AssistantText>,
    /// Tool call starts and results recovered from Claude transcript content blocks or
    /// `PreToolUse`/`PostToolUse` hook records.
    pub tool_updates: Vec<ClaudeToolUpdate>,
    /// Stop or stop-failure boundary recovered from hook records or assistant stop reasons.
    pub boundary: Option<TurnBoundary>,
    /// Compaction marker recovered from pre/post compact hook records or transcript summaries.
    pub compaction: Option<CompactionMarker>,
    /// Native sidechain marks (`isSidechain`, `agentId`, `parentUuid`) when the record belongs
    /// to a subagent rather than the root conversation. `None` for root records.
    pub sidechain: Option<SidechainMark>,
}

/// Native marks Claude Code writes on subagent transcript records. `agent_id` is the native
/// subagent id (also the file name under `subagents/`); `parent_uuid` links records inside one
/// file and is not agent ancestry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SidechainMark {
    pub agent_id: Option<String>,
    pub parent_uuid: Option<String>,
}

/// Claude's own origin marks on a `user` row (`turnOrigin`, `isMeta`, `wakeupSource`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UserInputOriginMarks {
    pub turn_origin: Option<String>,
    pub is_meta: bool,
    pub wakeup_source: Option<String>,
}

impl UserInputOriginMarks {
    pub fn is_empty(&self) -> bool {
        self.turn_origin.is_none() && !self.is_meta && self.wakeup_source.is_none()
    }

    pub fn merge(&mut self, other: &Self) {
        if self.turn_origin.is_none() {
            self.turn_origin = other.turn_origin.clone();
        }
        if other.is_meta {
            self.is_meta = true;
        }
        if self.wakeup_source.is_none() {
            self.wakeup_source = other.wakeup_source.clone();
        }
    }
}

/// Extract Claude's own row origin marks (`turnOrigin`, `isMeta`, `wakeupSource`) from a
/// transcript `user` record or `UserPromptSubmit` hook payload without inventing marks.
pub fn extract_user_input_origin_marks(value: &Value) -> UserInputOriginMarks {
    let payload = wrapped_payload(value);
    let read_str = |names: &[&str]| {
        string_field(payload, names).or_else(|| string_field(value, names))
    };
    let read_origin_field = |names: &[&str]| {
        for source in [payload, value] {
            if let Some(origin) = source.get("origin") {
                if let Some(s) = origin.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    if names.contains(&"kind") {
                        return Some(s.to_owned());
                    }
                }
                if let Some(found) = string_field(origin, names) {
                    return Some(found);
                }
            }
        }
        None
    };
    let turn_origin = read_str(&["turnOrigin", "turn_origin"])
        .or_else(|| read_origin_field(&["turnOrigin", "turn_origin", "kind"]));
    let is_meta = payload.get("isMeta").and_then(Value::as_bool) == Some(true)
        || payload.get("is_meta").and_then(Value::as_bool) == Some(true)
        || value.get("isMeta").and_then(Value::as_bool) == Some(true)
        || value.get("is_meta").and_then(Value::as_bool) == Some(true);
    let wakeup_source = read_str(&["wakeupSource", "wakeup_source"])
        .or_else(|| read_origin_field(&["wakeupSource", "wakeup_source", "source"]));
    UserInputOriginMarks {
        turn_origin,
        is_meta,
        wakeup_source,
    }
}

/// One user prompt submitted into a Claude native session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserPrompt {
    /// Claude prompt id, when the hook supplies one.
    pub prompt_id: Option<String>,
    /// The prompt text as submitted to Claude.
    pub text: String,
    /// Claude's own origin marks on this prompt, when present.
    pub origin_marks: UserInputOriginMarks,
}

/// One assistant text fragment from a transcript assistant message record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssistantText {
    /// Claude model message id, when present.
    pub message_id: Option<String>,
    /// Text content from a `text` content block or string content field.
    pub text: String,
}

/// One Claude tool-use or tool-result update from transcript content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaudeToolUpdate {
    /// Claude started a tool call.
    Start {
        /// Claude tool-use id.
        id: String,
        /// Tool name supplied by Claude.
        name: String,
        /// Tool input payload, when present.
        input: Option<Value>,
    },
    /// Claude returned a result for a previously started tool call.
    Result {
        /// Claude tool-use id this result belongs to.
        id: String,
        /// Renderable result content, when present.
        content: Option<String>,
        /// Whether Claude marked the tool result as an error.
        is_error: Option<bool>,
    },
}

/// A Claude turn boundary recovered from a hook or transcript record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TurnBoundary {
    /// Claude stopped normally. Hook records may include the last assistant message.
    Stop {
        /// Claude stop reason, when the source record provides one.
        reason: Option<String>,
        /// Last assistant message from a `Stop` hook record, when present.
        last_assistant_message: Option<String>,
        /// Frozen opaque owner turn key assigned by `ClaudeTurnCompletion`, when resolved.
        producer_turn_id: Option<String>,
    },
    /// Claude ended the turn because the API request failed.
    StopFailure {
        /// Claude error category, when present.
        error: Option<String>,
        /// Extra error detail, stringified when Claude supplies an object or array.
        error_details: Option<String>,
        /// Last assistant message from a `StopFailure` hook record, when present.
        last_assistant_message: Option<String>,
        /// Frozen opaque owner turn key assigned by `ClaudeTurnCompletion`, when resolved.
        producer_turn_id: Option<String>,
    },
    /// The turn was interrupted mid-reply (Esc). Claude fires no `Stop` hook for it; its only
    /// native record is the structured interrupted `user` transcript row, recognised by
    /// [`super::turn_observation::parse_native_turn_record`] (never by its text) (T-1050).
    Interrupted {
        /// Claude prompt id of the interrupted turn.
        prompt_id: String,
        /// Frozen opaque owner turn key assigned by `ClaudeTurnCompletion`, when resolved.
        producer_turn_id: Option<String>,
    },
}

/// A compaction marker recovered from hook or transcript records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionMarker {
    /// Whether this came before compaction, after compaction, or from a transcript summary record.
    pub phase: CompactionPhase,
    /// Claude compaction trigger such as `manual` or `auto`, when present.
    pub trigger: Option<String>,
    /// User instructions passed to manual compaction, when present.
    pub custom_instructions: Option<String>,
    /// Generated compact summary, when present.
    pub summary: Option<String>,
    /// Context size before compaction (`compactMetadata.preTokens`), when present.
    pub pre_tokens: Option<u64>,
    /// Context size after compaction (`compactMetadata.postTokens`), when present.
    pub post_tokens: Option<u64>,
    /// How long compaction took (`compactMetadata.durationMs`), when present.
    pub duration_ms: Option<u64>,
    /// When the record was written (its `timestamp`, as Unix milliseconds), when present.
    pub at_ms: Option<u64>,
}

/// Source phase for a compaction marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionPhase {
    /// `PreCompact` hook input.
    Pre,
    /// `PostCompact` hook input.
    Post,
    /// Transcript summary or compact record.
    Transcript,
    /// Transcript `compact_boundary` system record: compaction finished (T-395).
    Boundary,
    /// Transcript `local_command` system record: a slash command printed output and ended without
    /// changing the conversation (for example `/compact` answering "Not enough messages to
    /// compact."). The printed text is in [`CompactionMarker::summary`]. A successful `/compact`
    /// writes its output as a `user` record after its `compact_boundary`, never as this.
    CommandOutput,
    /// Transcript `user` record marked `isCompactSummary: true` carrying the generated compaction
    /// summary text. Never operator input.
    Summary,
}

/// Parse one Claude transcript or hook-like JSONL line.
///
/// Returns `None` for invalid JSON or records that contain none of the supported facts.
/// Hook bridge wrapper records with `event`, optional `at`, and `payload`, and raw
/// Claude hook input records are both accepted.
pub fn parse_transcript_line(line: &str) -> Option<TranscriptRecord> {
    let value: Value = serde_json::from_str(line).ok()?;
    parse_transcript_value(&value)
}

/// Parse many JSON object stream records into [`TranscriptRecord`] values.
///
/// Irrelevant records are skipped. Parsing stops at the first malformed or partial record so
/// file-tail callers can retry it on a later pass without advancing past unread data. The returned
/// vector preserves append order.
pub fn parse_transcript_jsonl(jsonl: &str) -> Vec<TranscriptRecord> {
    json_stream_values(jsonl)
        .iter()
        .filter_map(parse_transcript_value)
        .collect()
}

/// Parse one JSON object into a [`TranscriptRecord`].
///
/// This is useful for tests that already have a `serde_json::Value` fixture.
pub fn parse_transcript_value(value: &Value) -> Option<TranscriptRecord> {
    let payload = wrapped_payload(value);
    if is_api_request_snapshot(value) || is_api_request_snapshot(payload) {
        return None;
    }
    let event = event_name(value, payload);
    let session_id = string_field(payload, &["session_id", "sessionId"])
        .or_else(|| string_field(value, &["session_id", "sessionId"]))
        .or_else(|| {
            value
                .pointer("/worktreeSession/sessionId")
                .and_then(string_value)
        });
    let transcript_path = string_field(payload, &["transcript_path", "transcriptPath"])
        .or_else(|| string_field(value, &["transcript_path", "transcriptPath"]));
    let prompt_id = string_field(payload, &["prompt_id", "promptId"])
        .or_else(|| string_field(value, &["prompt_id", "promptId"]));
    let assistant_message_id = assistant_message_id(payload);
    let user_prompt = user_prompt(payload, event.as_deref());
    let assistant_text = assistant_text(payload);
    let tool_updates = tool_updates(payload, event.as_deref());
    let boundary = boundary(payload, event.as_deref())
        .or_else(|| interrupted_row_boundary(value, payload, event.as_deref()));
    let compaction = compaction(payload, event.as_deref());
    let sidechain = sidechain_mark(payload);

    if session_id.is_none()
        && transcript_path.is_none()
        && prompt_id.is_none()
        && assistant_message_id.is_none()
        && user_prompt.is_none()
        && assistant_text.is_empty()
        && tool_updates.is_empty()
        && boundary.is_none()
        && compaction.is_none()
    {
        return None;
    }

    let hook_at_ms = value
        .get("payload")
        .filter(|payload| payload.is_object())
        .and_then(|_| value.get("at"))
        .and_then(Value::as_u64);
    let timestamp_ms = transcript_timestamp_ms(payload)
        .or_else(|| transcript_timestamp_ms(value))
        .or(hook_at_ms);

    Some(TranscriptRecord {
        hook_at_ms,
        timestamp_ms,
        session_id,
        transcript_path,
        prompt_id,
        assistant_message_id,
        response_model: crate::native::model_reporting::parse_response_model(value),
        user_prompt,
        assistant_text,
        tool_updates,
        boundary,
        compaction,
        sidechain,
    })
}

/// Claude Code writes `api-request`, `api-request-shape` and `api-request-blob` records into the
/// transcript: its own copy of each API request it sends. After a compaction a blob repeats the
/// summary and the replies kept from before it, with `message.role` set but no message id, uuid or
/// timestamp. They are bookkeeping, not conversation: read as records, an earlier reply came back
/// as a new one below the newest message (T-1008, T-984).
fn is_api_request_snapshot(value: &Value) -> bool {
    value
        .get("type")
        .and_then(Value::as_str)
        .is_some_and(|kind| kind == "api-request" || kind.starts_with("api-request-"))
}

fn wrapped_payload(value: &Value) -> &Value {
    value
        .get("payload")
        .filter(|payload| payload.is_object())
        .unwrap_or(value)
}

/// The native sidechain marks of a transcript record: present when `isSidechain` is `true` or
/// `agentId` is a non-empty string. Root records (`isSidechain: false`, no agent id) yield
/// `None`.
fn sidechain_mark(value: &Value) -> Option<SidechainMark> {
    let flagged = value.get("isSidechain").and_then(Value::as_bool) == Some(true);
    let agent_id = value
        .get("agentId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_owned);
    if !flagged && agent_id.is_none() {
        return None;
    }
    Some(SidechainMark {
        agent_id,
        parent_uuid: value
            .get("parentUuid")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_owned),
    })
}

fn event_name(value: &Value, payload: &Value) -> Option<String> {
    string_field(payload, &["hook_event_name", "hookEventName", "event"])
        .or_else(|| string_field(value, &["event", "hook_event_name", "hookEventName"]))
}

fn user_prompt(value: &Value, event: Option<&str>) -> Option<UserPrompt> {
    if event != Some("UserPromptSubmit") {
        return None;
    }
    let text = string_field(value, &["prompt", "text"])?;
    if text.is_empty() {
        return None;
    }
    Some(UserPrompt {
        prompt_id: string_field(value, &["prompt_id", "promptId"]),
        text,
        origin_marks: extract_user_input_origin_marks(value),
    })
}

fn assistant_text(value: &Value) -> Vec<AssistantText> {
    let is_assistant = value.get("type").and_then(Value::as_str) == Some("assistant")
        || value.pointer("/message/role").and_then(Value::as_str) == Some("assistant");
    if !is_assistant {
        return Vec::new();
    }

    let message_id = assistant_message_id(value);
    let Some(content) = value
        .pointer("/message/content")
        .or_else(|| value.get("content"))
    else {
        return Vec::new();
    };

    if let Some(text) = content.as_str() {
        return vec![AssistantText {
            message_id,
            text: text.to_owned(),
        }];
    }

    let Some(items) = content.as_array() else {
        return Vec::new();
    };

    items
        .iter()
        .filter_map(|item| {
            let is_text = item.get("type").and_then(Value::as_str) == Some("text")
                || item.get("type").is_none();
            if !is_text {
                return None;
            }
            let text = item.get("text").and_then(Value::as_str)?;
            Some(AssistantText {
                message_id: message_id.clone(),
                text: text.to_owned(),
            })
        })
        .collect()
}

fn assistant_message_id(value: &Value) -> Option<String> {
    let is_assistant = value.get("type").and_then(Value::as_str) == Some("assistant")
        || value.pointer("/message/role").and_then(Value::as_str) == Some("assistant");
    if !is_assistant {
        return None;
    }
    string_field(value, &["message_id", "messageId"])
        .or_else(|| value.pointer("/message/id").and_then(string_value))
        .or_else(|| string_field(value, &["uuid"]))
}

fn tool_updates(value: &Value, event: Option<&str>) -> Vec<ClaudeToolUpdate> {
    match event {
        Some("PreToolUse") => pre_tool_use(value).into_iter().collect(),
        Some("PostToolUse") => post_tool_use(value).into_iter().collect(),
        _ => transcript_tool_updates(value),
    }
}

fn pre_tool_use(value: &Value) -> Option<ClaudeToolUpdate> {
    Some(ClaudeToolUpdate::Start {
        id: tool_call_id(value)?,
        name: tool_name(value)?,
        input: tool_input(value),
    })
}

fn post_tool_use(value: &Value) -> Option<ClaudeToolUpdate> {
    Some(ClaudeToolUpdate::Result {
        id: tool_call_id(value)?,
        content: tool_output(value),
        is_error: Some(!post_tool_ok(value)),
    })
}

fn transcript_tool_updates(value: &Value) -> Vec<ClaudeToolUpdate> {
    let Some(content) = value
        .pointer("/message/content")
        .or_else(|| value.get("content"))
    else {
        return Vec::new();
    };
    let Some(items) = content.as_array() else {
        return Vec::new();
    };

    items
        .iter()
        .filter_map(|item| match item.get("type").and_then(Value::as_str) {
            Some("tool_use") => {
                let id = item.get("id").and_then(Value::as_str)?.to_owned();
                let name = item.get("name").and_then(Value::as_str)?.to_owned();
                Some(ClaudeToolUpdate::Start {
                    id,
                    name,
                    input: item.get("input").cloned(),
                })
            }
            Some("tool_result") => {
                let id = item.get("tool_use_id").and_then(Value::as_str)?.to_owned();
                Some(ClaudeToolUpdate::Result {
                    id,
                    content: item.get("content").and_then(tool_result_content),
                    is_error: item.get("is_error").and_then(Value::as_bool),
                })
            }
            _ => None,
        })
        .collect()
}

fn tool_call_id(value: &Value) -> Option<String> {
    string_field(
        value,
        &[
            "tool_use_id",
            "toolUseId",
            "tool_call_id",
            "toolCallId",
            "id",
        ],
    )
    .or_else(|| value.pointer("/tool/id").and_then(string_value))
    .or_else(|| value.pointer("/tool_use/id").and_then(string_value))
    .or_else(|| value.pointer("/toolUse/id").and_then(string_value))
}

fn tool_name(value: &Value) -> Option<String> {
    string_field(value, &["tool_name", "toolName", "name"])
        .or_else(|| value.pointer("/tool/name").and_then(string_value))
        .or_else(|| value.pointer("/tool_use/name").and_then(string_value))
        .or_else(|| value.pointer("/toolUse/name").and_then(string_value))
}

fn tool_input(value: &Value) -> Option<Value> {
    ["input", "tool_input", "toolInput"]
        .iter()
        .find_map(|field| value.get(*field).cloned())
        .or_else(|| value.pointer("/tool/input").cloned())
        .or_else(|| value.pointer("/tool_use/input").cloned())
        .or_else(|| value.pointer("/toolUse/input").cloned())
}

fn tool_output(value: &Value) -> Option<String> {
    ["content", "result", "output"]
        .iter()
        .find_map(|field| value.get(*field).and_then(tool_result_content))
        .or_else(|| value.pointer("/tool/content").and_then(tool_result_content))
        .or_else(|| value.pointer("/tool/result").and_then(tool_result_content))
}

fn post_tool_ok(value: &Value) -> bool {
    if let Some(ok) = value.get("ok").and_then(Value::as_bool) {
        return ok;
    }
    if let Some(success) = value.get("success").and_then(Value::as_bool) {
        return success;
    }
    if value.get("is_error").and_then(Value::as_bool) == Some(true)
        || value.get("isError").and_then(Value::as_bool) == Some(true)
    {
        return false;
    }
    if value
        .get("exit_code")
        .or_else(|| value.get("exitCode"))
        .and_then(Value::as_i64)
        .is_some_and(|code| code != 0)
    {
        return false;
    }
    if value
        .get("error")
        .is_some_and(|error| !error.is_null() && error.as_str() != Some(""))
    {
        return false;
    }
    let Some(status) = string_field(value, &["status", "decision", "outcome"]) else {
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

fn tool_result_content(value: &Value) -> Option<String> {
    if let Some(text) = value.as_str() {
        return Some(text.to_owned());
    }
    if let Some(items) = value.as_array() {
        let text = items
            .iter()
            .filter_map(|item| item.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("");
        if !text.is_empty() {
            return Some(text);
        }
    }
    if value.is_null() {
        None
    } else {
        Some(value.to_string())
    }
}

/// Claude's own structured interrupted `user` row in its transcript (T-1050). Only an unwrapped
/// transcript row qualifies: never a hook record or any wrapper carrying such a row as payload.
fn interrupted_row_boundary(
    value: &Value,
    payload: &Value,
    event: Option<&str>,
) -> Option<TurnBoundary> {
    if event.is_some() || !std::ptr::eq(value, payload) {
        return None;
    }
    use super::turn_observation::{parse_native_turn_record, ClaudeNativeTurnRecordKind};
    match parse_native_turn_record(value)?.kind {
        ClaudeNativeTurnRecordKind::Interrupted { prompt_id, .. } => {
            Some(TurnBoundary::Interrupted {
                prompt_id: prompt_id?,
                producer_turn_id: None,
            })
        }
        _ => None,
    }
}

fn boundary(value: &Value, event: Option<&str>) -> Option<TurnBoundary> {
    match event {
        Some("Stop") => Some(TurnBoundary::Stop {
            reason: string_field(value, &["reason", "stop_reason", "stopReason"]),
            last_assistant_message: string_field(
                value,
                &["last_assistant_message", "lastAssistantMessage"],
            ),
            producer_turn_id: None,
        }),
        Some("StopFailure") => Some(TurnBoundary::StopFailure {
            error: string_field(value, &["error"]),
            error_details: jsonish_field(value, &["error_details", "errorDetails"]),
            last_assistant_message: string_field(
                value,
                &["last_assistant_message", "lastAssistantMessage"],
            ),
            producer_turn_id: None,
        }),
        _ => {
            let reason = value
                .pointer("/message/stop_reason")
                .and_then(string_value)?;
            // `stop_reason: "tool_use"` means Claude paused mid-turn to execute a tool and will
            // continue with the matching `tool_result` in the same turn — never a turn end.
            if reason == "tool_use" {
                return None;
            }
            Some(TurnBoundary::Stop {
                reason: Some(reason),
                last_assistant_message: None,
                producer_turn_id: None,
            })
        }
    }
}

fn compaction(value: &Value, event: Option<&str>) -> Option<CompactionMarker> {
    match event {
        Some("PreCompact") => Some(CompactionMarker {
            phase: CompactionPhase::Pre,
            trigger: string_field(value, &["trigger"]),
            custom_instructions: string_field(
                value,
                &["custom_instructions", "customInstructions"],
            ),
            summary: None,
            pre_tokens: None,
            post_tokens: None,
            duration_ms: None,
            at_ms: None,
        }),
        Some("PostCompact") => Some(CompactionMarker {
            phase: CompactionPhase::Post,
            trigger: string_field(value, &["trigger"]),
            custom_instructions: None,
            summary: string_field(value, &["compact_summary", "compactSummary", "summary"]),
            pre_tokens: None,
            post_tokens: None,
            duration_ms: None,
            at_ms: None,
        }),
        _ => transcript_compaction(value),
    }
}

fn transcript_compaction(value: &Value) -> Option<CompactionMarker> {
    let record_type = value.get("type").and_then(Value::as_str)?;
    if record_type == "system"
        && value.get("subtype").and_then(Value::as_str) == Some("compact_boundary")
    {
        let meta = value.get("compactMetadata");
        let number = |key: &str| meta.and_then(|m| m.get(key)).and_then(Value::as_u64);
        return Some(CompactionMarker {
            phase: CompactionPhase::Boundary,
            trigger: meta.and_then(|m| m.get("trigger")).and_then(string_value),
            custom_instructions: None,
            summary: None,
            pre_tokens: number("preTokens"),
            post_tokens: number("postTokens"),
            duration_ms: number("durationMs"),
            at_ms: transcript_timestamp_ms(value),
        });
    }
    if record_type == "system"
        && value.get("subtype").and_then(Value::as_str) == Some("local_command")
    {
        return Some(CompactionMarker {
            phase: CompactionPhase::CommandOutput,
            trigger: None,
            custom_instructions: None,
            summary: value
                .get("content")
                .and_then(Value::as_str)
                .map(local_command_text)
                .filter(|text| !text.is_empty()),
            pre_tokens: None,
            post_tokens: None,
            duration_ms: None,
            at_ms: transcript_timestamp_ms(value),
        });
    }
    if record_type == "user" && is_compaction_summary_user_row(value) {
        let summary = extract_user_content_text(value)?;
        return Some(CompactionMarker {
            phase: CompactionPhase::Summary,
            trigger: None,
            custom_instructions: None,
            summary: Some(summary),
            pre_tokens: None,
            post_tokens: None,
            duration_ms: None,
            at_ms: transcript_timestamp_ms(value),
        });
    }
    // Newer Claude records what a command printed as a user row. Only an effort answer is read
    // from it: compaction settles on its own records.
    if record_type == "user" {
        let printed = value
            .pointer("/message/content")
            .and_then(Value::as_str)
            .filter(|content| content.starts_with("<local-command-stdout>"))
            .map(local_command_text)
            .filter(|text| super::model_switch::parse_effort_command_output(text).is_some())?;
        return Some(CompactionMarker {
            phase: CompactionPhase::CommandOutput,
            trigger: None,
            custom_instructions: None,
            summary: Some(printed),
            pre_tokens: None,
            post_tokens: None,
            duration_ms: None,
            at_ms: transcript_timestamp_ms(value),
        });
    }
    let is_compaction = matches!(record_type, "summary" | "compact" | "compaction");
    if !is_compaction {
        return None;
    }

    Some(CompactionMarker {
        phase: CompactionPhase::Transcript,
        trigger: string_field(value, &["trigger"]),
        custom_instructions: string_field(value, &["custom_instructions", "customInstructions"]),
        summary: string_field(value, &["summary", "compact_summary", "compactSummary"])
            .or_else(|| value.pointer("/message/content").and_then(string_value)),
        pre_tokens: None,
        post_tokens: None,
        duration_ms: None,
        at_ms: None,
    })
}

/// One root transcript `user` row: what Claude itself recorded as the operator's input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptUserInput {
    /// Claude session id written on the row.
    pub session_id: Option<String>,
    /// The row's text: a string content, or its `text` blocks joined in order.
    pub text: String,
    /// When Claude wrote the row (its `timestamp`, as Unix milliseconds).
    pub at_ms: Option<u64>,
    /// Byte end offset of this JSON record in the transcript `.jsonl` file (`0` when synthetic).
    pub end_offset: u64,
}

/// Root transcript `user` row enriched with native record identity and sub-second timestamp.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptUserInputRow {
    pub input: TranscriptUserInput,
    pub uuid: Option<String>,
    pub raw_timestamp: Option<String>,
    pub timestamp: Option<nexus_common::input_receipt::RowTimestamp>,
}

/// Active-branch lineage of a root (non-sidechain) Claude transcript `type: "user"` prompt row.
///
/// When Claude cancels/rewinds a pre-token turn and resubmits (or edits) it, the append-only JSONL
/// retains the orphaned `user` row alongside its replacement sibling carrying the exact same
/// `parentUuid` (T-1174).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RootUserBranchRow {
    pub uuid: Option<String>,
    pub parent_uuid: String,
    pub prompt_id: Option<String>,
    pub text: String,
}

/// Extract `(prompt_id, text, origin_marks)` from every non-sidechain Claude transcript
/// `type: "user"` prompt row, including rows with empty marks so a plain prompt records
/// its unmarked state instead of letting an earlier marked row leak by text.
pub fn transcript_user_origin_marks(
    value: &Value,
) -> Option<(Option<String>, String, UserInputOriginMarks)> {
    if value.get("type").and_then(Value::as_str) != Some("user") {
        return None;
    }
    let input = transcript_user_input(value)?;
    let marks = extract_user_input_origin_marks(value);
    Some((
        string_field(value, &["promptId", "prompt_id"]),
        input.text,
        marks,
    ))
}

/// Extract root user branch lineage from a Claude transcript JSONL record when it is a
/// non-sidechain `type: "user"` prompt row carrying a non-empty `parentUuid`.
pub fn transcript_root_user_branch_row(value: &Value) -> Option<RootUserBranchRow> {
    if value.get("type").and_then(Value::as_str) != Some("user") {
        return None;
    }
    let input = transcript_user_input(value)?;
    let parent_uuid = string_field(value, &["parentUuid", "parent_uuid"])?;
    Some(RootUserBranchRow {
        uuid: string_field(value, &["uuid"]),
        parent_uuid,
        prompt_id: string_field(value, &["promptId", "prompt_id"]),
        text: input.text,
    })
}

/// Parse a root (non-sidechain) transcript `user` or `queued_command` row with full native
/// provenance metadata (`uuid`, raw RFC 3339 timestamp, and parsed [`RowTimestamp`]).
pub fn transcript_user_input_row(value: &Value) -> Option<TranscriptUserInputRow> {
    let input = transcript_user_input(value)?;
    let raw_timestamp = string_field(value, &["timestamp"]);
    let timestamp = raw_timestamp
        .as_deref()
        .and_then(nexus_common::input_receipt::parse_rfc3339_timestamp);
    Some(TranscriptUserInputRow {
        input,
        uuid: string_field(value, &["uuid"]),
        raw_timestamp,
        timestamp,
    })
}

/// The input text of a root (non-sidechain) transcript `user` row. Tool results and rows
/// without text are not input. Claude writes a local slash command it ran as its
/// `<command-name>` record here; it is returned verbatim for the caller to match.
///
/// An input Claude took from its native queue in the middle of a turn has no `user` row and no
/// submit hook: Claude records it as an `attachment` row of type `queued_command` with
/// `commandMode: "prompt"` and the input as its `prompt` (a string, or content blocks). That row
/// is the agent's own record of the input too. Other queued commands (task notifications) are not
/// operator input.
/// True when a transcript `user` row carries Claude's synthetic compaction summary.
pub fn is_compaction_summary_user_row(value: &Value) -> bool {
    value.get("type").and_then(Value::as_str) == Some("user")
        && value.get("isCompactSummary").and_then(Value::as_bool) == Some(true)
}

/// True when a transcript row is internal/transcript-only (e.g. a compaction summary or
/// `isVisibleInTranscriptOnly`) and must never be treated as operator input.
pub fn is_transcript_only_user_row(value: &Value) -> bool {
    value.get("isCompactSummary").and_then(Value::as_bool) == Some(true)
        || value
            .get("isVisibleInTranscriptOnly")
            .and_then(Value::as_bool)
            == Some(true)
}

fn extract_content_text(content: &Value) -> Option<String> {
    let text = if let Some(text) = content.as_str() {
        text.to_owned()
    } else {
        content
            .as_array()?
            .iter()
            .filter(|item| item.get("type").and_then(Value::as_str) == Some("text"))
            .filter_map(|item| item.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("")
    };
    (!text.is_empty()).then_some(text)
}

fn extract_user_content_text(value: &Value) -> Option<String> {
    extract_content_text(value.pointer("/message/content")?)
}

pub fn transcript_user_input(value: &Value) -> Option<TranscriptUserInput> {
    if sidechain_mark(value).is_some() || is_transcript_only_user_row(value) {
        return None;
    }
    let content = match value.get("type").and_then(Value::as_str) {
        Some("user") => value.pointer("/message/content")?,
        Some("attachment") => {
            let attachment = value.get("attachment")?;
            if attachment.get("type").and_then(Value::as_str) != Some("queued_command")
                || attachment.get("commandMode").and_then(Value::as_str) != Some("prompt")
            {
                return None;
            }
            attachment.get("prompt")?
        }
        _ => return None,
    };
    let text = extract_content_text(content)?;
    Some(TranscriptUserInput {
        session_id: string_field(value, &["sessionId", "session_id"]),
        text,
        at_ms: transcript_timestamp_ms(value),
        end_offset: 0,
    })
}

/// Operation kind on a Claude Code native JSONL `{"type":"queue-operation", ...}` record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TranscriptQueueOperationKind {
    Enqueue,
    Dequeue,
    Remove,
    PopAll,
}

/// One root (non-sidechain) Claude transcript `queue-operation` record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptQueueOperation {
    pub kind: TranscriptQueueOperationKind,
    pub content: Option<String>,
    pub session_id: Option<String>,
    pub at_ms: Option<u64>,
    /// Byte end offset of this JSON record in the transcript `.jsonl` file (`0` when synthetic).
    pub end_offset: u64,
}

/// Parse a root (non-sidechain) Claude transcript `queue-operation` record.
pub fn transcript_queue_operation(value: &Value) -> Option<TranscriptQueueOperation> {
    if sidechain_mark(value).is_some() {
        return None;
    }
    if value.get("type").and_then(Value::as_str) != Some("queue-operation") {
        return None;
    }
    let kind = match value.get("operation").and_then(Value::as_str)? {
        "enqueue" => TranscriptQueueOperationKind::Enqueue,
        "dequeue" => TranscriptQueueOperationKind::Dequeue,
        "remove" => TranscriptQueueOperationKind::Remove,
        "popAll" => TranscriptQueueOperationKind::PopAll,
        _ => return None,
    };
    let content = value.get("content").and_then(|c| {
        if let Some(s) = c.as_str() {
            Some(s.to_owned())
        } else {
            let joined = c
                .as_array()?
                .iter()
                .filter(|item| item.get("type").and_then(Value::as_str) == Some("text"))
                .filter_map(|item| item.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("");
            (!joined.is_empty()).then_some(joined)
        }
    });
    Some(TranscriptQueueOperation {
        kind,
        content,
        session_id: string_field(value, &["sessionId", "session_id"]),
        at_ms: transcript_timestamp_ms(value),
        end_offset: 0,
    })
}

/// Unwrap Claude Code 2.1.334+ `<pasted_content id="...">\n...\n</pasted_content id="...">`
/// wrappers so queue-operation `content` matches the submitted prompt text verbatim.
pub fn unwrap_claude_pasted_content(text: &str) -> String {
    if !text.contains("<pasted_content") && !text.contains("</pasted_content") {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while !rest.is_empty() {
        let open_pos = rest.find("<pasted_content");
        let close_pos = rest.find("</pasted_content");
        let next_is_open = match (open_pos, close_pos) {
            (Some(o), Some(c)) => o < c,
            (Some(_), None) => true,
            _ => false,
        };
        if next_is_open {
            let o = open_pos.unwrap();
            out.push_str(&rest[..o]);
            let after_open = &rest[o..];
            if let Some(gt) = after_open.find('>') {
                let mut next = &after_open[gt + 1..];
                if let Some(stripped) = next.strip_prefix("\r\n") {
                    next = stripped;
                } else if let Some(stripped) = next.strip_prefix('\n') {
                    next = stripped;
                }
                rest = next;
            } else {
                out.push_str(after_open);
                break;
            }
        } else if let Some(c) = close_pos {
            let mut before = &rest[..c];
            if let Some(stripped) = before.strip_suffix("\r\n") {
                before = stripped;
            } else if let Some(stripped) = before.strip_suffix('\n') {
                before = stripped;
            }
            out.push_str(before);
            let after_close = &rest[c..];
            if let Some(gt) = after_close.find('>') {
                rest = &after_close[gt + 1..];
            } else {
                out.push_str(after_close);
                break;
            }
        } else {
            out.push_str(rest);
            break;
        }
    }
    out
}

fn is_internal_task_notification(raw: &str) -> bool {
    raw.trim_start().starts_with("<task-notification>")
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TrackedQueueEntry {
    raw: String,
    normalized: String,
    /// True for Claude internal queue items (e.g. `<task-notification>` or content-less slots)
    /// that occupy a FIFO slot for `dequeue` alignment but are never exposed as user prompts.
    internal: bool,
}

/// Tail window (bytes) seeded on first bind of an existing transcript so already-queued entries
/// survive daemon restart / adoption without reading multi-megabyte transcripts.
const TRANSCRIPT_QUEUE_SEED_TAIL_BYTES: u64 = 64 * 1024;

/// Authoritative native-queue tracker driven by Claude's own JSONL `queue-operation` stream.
///
/// Returns `None` from [`entries`](Self::entries) until a live transcript source has been bound
/// (allowing callers to fall back to screen-reading during cold boot before transcript bind).
#[derive(Debug, Default)]
pub struct ClaudeTranscriptQueueState {
    bound_source: Option<(PathBuf, Option<String>)>,
    last_end_offset: u64,
    entries: VecDeque<TrackedQueueEntry>,
}

impl ClaudeTranscriptQueueState {
    pub fn is_bound(&self) -> bool {
        self.bound_source.is_some()
    }

    /// Bind (or switch on rotation / in-place truncation) to a live transcript file.
    ///
    /// - When `file_id` is `None` (transcript file does not exist yet / `NotFound`), unbinds so
    ///   [`entries`](Self::entries) stays `None` and cold-boot screen fallback remains active.
    /// - On first bind, rotation, or same-`file_id` in-place truncation (`file_len < last_end_offset`),
    ///   resets tracked entries and seeds from the last 64 KiB of the file, recording
    ///   `last_end_offset` so subsequent forwarder passes never double-apply seeded records.
    /// - Returns `true` if seeding discovered at least one user-visible queued entry.
    pub fn bind_source(&mut self, path: &Path, file_id: Option<&str>, file_len: u64) -> bool {
        self.bind_source_with_queue_observer(path, file_id, file_len, |_| {})
    }

    /// Replay the same bounded input on adoption to observers that also need
    /// internal enqueues, even if a dequeue already consumed the prompt.
    pub fn bind_source_with_queue_observer(
        &mut self,
        path: &Path,
        file_id: Option<&str>,
        file_len: u64,
        mut observer: impl FnMut(&TranscriptQueueOperation),
    ) -> bool {
        let Some(fid) = file_id else {
            self.bound_source = None;
            self.entries.clear();
            self.last_end_offset = 0;
            return false;
        };
        let key = (path.to_path_buf(), Some(fid.to_owned()));
        if self.bound_source.as_ref() == Some(&key) && file_len >= self.last_end_offset {
            return false;
        }
        self.bound_source = Some(key);
        self.entries.clear();
        self.last_end_offset = 0;
        self.seed_from_tail(path, &mut observer);
        self.entries.iter().any(|e| !e.internal)
    }

    fn seed_from_tail(
        &mut self,
        path: &Path,
        observer: &mut impl FnMut(&TranscriptQueueOperation),
    ) {
        let Ok(mut file) = std::fs::File::open(path) else {
            return;
        };
        let Ok(len) = file.metadata().map(|m| m.len()) else {
            return;
        };
        if len == 0 {
            return;
        }
        let start = len.saturating_sub(TRANSCRIPT_QUEUE_SEED_TAIL_BYTES);
        if start > 0 && file.seek(SeekFrom::Start(start)).is_err() {
            return;
        }
        let mut buf = Vec::new();
        if file.read_to_end(&mut buf).is_err() {
            return;
        }
        let mut cursor = 0usize;
        if start > 0 {
            match buf.iter().position(|&b| b == b'\n') {
                Some(nl) => cursor = nl + 1,
                None => return,
            }
        }
        while cursor < buf.len() {
            let line_end = match buf[cursor..].iter().position(|&b| b == b'\n') {
                Some(rel) => cursor + rel + 1,
                None => break, // skip trailing incomplete line
            };
            let abs_end = start + line_end as u64;
            if let Ok(line) = std::str::from_utf8(&buf[cursor..line_end]) {
                let trimmed = line.trim();
                if !trimmed.is_empty() {
                    if let Ok(value) = serde_json::from_str::<Value>(trimmed) {
                        if let Some(mut op) = transcript_queue_operation(&value) {
                            op.end_offset = abs_end;
                            observer(&op);
                            let _ = self.apply_operation(&op);
                        } else if let Some(user_input) = transcript_user_input(&value) {
                            self.reconcile_user_input(&user_input.text);
                            self.last_end_offset = self.last_end_offset.max(abs_end);
                        } else {
                            self.last_end_offset = self.last_end_offset.max(abs_end);
                        }
                    }
                }
            }
            cursor = line_end;
        }
    }

    /// Apply one `queue-operation` record in transcript file order. Returns `true` when a
    /// user-visible entry was enqueued so callers can immediately wake delivery waiters.
    pub fn apply_operation(&mut self, op: &TranscriptQueueOperation) -> bool {
        if op.end_offset > 0 {
            if op.end_offset <= self.last_end_offset {
                return false;
            }
            self.last_end_offset = op.end_offset;
        }
        match op.kind {
            TranscriptQueueOperationKind::Enqueue => {
                let raw = op.content.as_deref().unwrap_or("");
                let normalized = unwrap_claude_pasted_content(raw);
                let internal = raw.trim().is_empty()
                    || is_internal_task_notification(raw)
                    || normalized.trim().is_empty();
                self.entries.push_back(TrackedQueueEntry {
                    raw: raw.to_owned(),
                    normalized,
                    internal,
                });
                !internal
            }
            TranscriptQueueOperationKind::Remove => {
                if let Some(content) = op.content.as_deref() {
                    let norm = unwrap_claude_pasted_content(content);
                    if let Some(pos) = self
                        .entries
                        .iter()
                        .position(|e| e.raw == content || (!e.internal && e.normalized == norm))
                    {
                        self.entries.remove(pos);
                    }
                } else {
                    self.entries.pop_front();
                }
                false
            }
            TranscriptQueueOperationKind::Dequeue => {
                self.entries.pop_front();
                false
            }
            TranscriptQueueOperationKind::PopAll => {
                self.entries.clear();
                false
            }
        }
    }

    /// Reconcile against a root transcript `user` or `queued_command` row: if Claude consumed a
    /// queued prompt directly into a turn without emitting a matching `remove`/`dequeue`, drop
    /// that entry so no stale queued item lingers.
    pub fn reconcile_user_input(&mut self, text: &str) {
        if self.entries.is_empty() {
            return;
        }
        let norm = unwrap_claude_pasted_content(text);
        if let Some(pos) = self
            .entries
            .iter()
            .position(|e| !e.internal && (e.raw == text || e.normalized == norm))
        {
            self.entries.remove(pos);
        }
    }

    /// Authoritative user-visible native queue entries when a transcript is bound, or `None`
    /// before bind.
    pub fn entries(&self) -> Option<Vec<String>> {
        self.bound_source.as_ref()?;
        Some(
            self.entries
                .iter()
                .filter(|e| !e.internal)
                .map(|e| e.normalized.clone())
                .collect(),
        )
    }
}

pub(crate) fn transcript_timestamp_ms(value: &Value) -> Option<u64> {
    let ts = value.get("timestamp")?.as_str()?;
    let at =
        time::OffsetDateTime::parse(ts, &time::format_description::well_known::Rfc3339).ok()?;
    Some((at.unix_timestamp_nanos() / 1_000_000) as u64)
}

/// Longest command output carried as a compaction `detail` (characters).
const COMMAND_OUTPUT_MAX_CHARS: usize = 500;

/// The printed text of a `local_command` record: without its `<local-command-stdout>` /
/// `<local-command-stderr>` tags and terminal escape sequences, trimmed and capped.
fn local_command_text(content: &str) -> String {
    let mut text = content.to_string();
    for tag in [
        "<local-command-stdout>",
        "</local-command-stdout>",
        "<local-command-stderr>",
        "</local-command-stderr>",
    ] {
        text = text.replace(tag, "");
    }
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            // CSI: ESC [ params final-byte (0x40..=0x7e).
            if chars.peek() == Some(&'[') {
                chars.next();
                for next in chars.by_ref() {
                    if ('\u{40}'..='\u{7e}').contains(&next) {
                        break;
                    }
                }
            }
            continue;
        }
        if c.is_control() && c != '\n' {
            continue;
        }
        out.push(c);
    }
    out.trim().chars().take(COMMAND_OUTPUT_MAX_CHARS).collect()
}

fn string_field(value: &Value, names: &[&str]) -> Option<String> {
    names
        .iter()
        .find_map(|name| value.get(*name).and_then(string_value))
}

fn string_value(value: &Value) -> Option<String> {
    value.as_str().map(ToOwned::to_owned)
}

fn jsonish_field(value: &Value, names: &[&str]) -> Option<String> {
    names.iter().find_map(|name| {
        let value = value.get(*name)?;
        value
            .as_str()
            .map(ToOwned::to_owned)
            .or_else(|| Some(value.to_string()))
    })
}

fn json_stream_values(text: &str) -> Vec<Value> {
    let mut values = Vec::new();
    let mut stream = serde_json::Deserializer::from_str(text).into_iter::<Value>();
    while let Some(next) = stream.next() {
        match next {
            Ok(value) => values.push(value),
            Err(_) => break,
        }
    }
    values
}

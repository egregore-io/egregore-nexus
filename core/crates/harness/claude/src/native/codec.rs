//! Claude-native record codec for the headed forwarding seam.
//!
//! The headed Claude bridge still owns file tailing and cursor persistence in `forwarder.rs`, but
//! the record-to-agent-update mapping lives here so the later generic native forwarder can reuse
//! the same adapter. Records with a stable Claude message id also implement the shared
//! [`NativeForwardCodec`](nexus_transcript::NativeForwardCodec) seam, which lets the common
//! `ProducerIdentity` suppress streamed/final duplicates by id instead of by text. Claude tool
//! updates are also mapped into the seam's observation type so gateway developer-event transport can
//! surface tool phases without writing durable rows or waking agent turns.

use nexus_agent::adapter::provider_limit::classify_claude_stop_failure;
use nexus_contracts::{AgentUpdateKind, InjectError, SessionId};
use nexus_transcript::{
    sanitize_tool_str, sanitize_tool_value, DecodedRecord, NativeForwardCodec, Surface,
    ToolCallObservation, ToolCallPhase, TranscriptEvent,
};
use serde_json::{json, Value};

use crate::native::transcript::{
    ClaudeToolUpdate, CompactionMarker, CompactionPhase, TurnBoundary, UserInputOriginMarks,
};

/// Renderable Claude-native event after harness-specific parsing.
#[derive(Debug, Clone, PartialEq)]
pub struct ClaudeNativeEvent {
    /// Agent-update kind emitted to Nexus.
    pub kind: AgentUpdateKind,
    /// Loose payload interpreted by AG-UI/gateway clients for this kind.
    pub data: Value,
}

impl ClaudeNativeEvent {
    /// Attach the source creation timestamp (Unix ms) to the event payload when present and > 0.
    /// This prompt row is the message `id` that was sent through Nexus: it carries that id, and
    /// the id Claude's own record would have given it becomes an alias.
    pub fn as_message(mut self, id: &str) -> Self {
        if let Value::Object(obj) = &mut self.data {
            if let Some(own) = obj.insert("clientMessageId".to_string(), json!(id)) {
                if own != id {
                    obj.insert("aliases".to_string(), json!([own]));
                }
            }
        }
        self
    }

    pub fn with_created_at(mut self, created_at_ms: Option<u64>) -> Self {
        if let (Some(ms), Value::Object(obj)) = (created_at_ms.filter(|&v| v > 0), &mut self.data) {
            obj.entry("createdAt".to_string())
                .or_insert_with(|| json!(ms));
        }
        self
    }

    pub fn with_origin_marks(mut self, marks: &UserInputOriginMarks) -> Self {
        if marks.is_empty() {
            return self;
        }
        if let Value::Object(obj) = &mut self.data {
            if let Some(origin) = marks
                .turn_origin
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                obj.insert("turnOrigin".to_string(), json!(origin));
            }
            if marks.is_meta {
                obj.insert("isMeta".to_string(), json!(true));
            }
            if let Some(wakeup) = marks
                .wakeup_source
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                obj.insert("wakeupSource".to_string(), json!(wakeup));
            }
        }
        self
    }
}

/// A Claude-native record that carries a stable producer id and can participate in cross-pass
/// streamed/final suppression.
#[derive(Debug, Clone, PartialEq)]
pub struct ClaudeProducerRecord {
    producer_id: String,
    surface: Surface,
    event: ClaudeNativeEvent,
}

impl ClaudeProducerRecord {
    /// A streamed text chunk/group from Claude `MessageDisplay`.
    pub fn streamed_text(producer_id: impl Into<String>, text: impl Into<String>) -> Self {
        let producer_id = producer_id.into();
        let event = text_event_with_item_id(text, Some(&producer_id));
        Self {
            producer_id,
            surface: Surface::Streamed,
            event,
        }
    }

    /// A final assistant transcript snapshot from Claude's durable transcript.
    pub fn final_text(producer_id: impl Into<String>, text: impl Into<String>) -> Self {
        let producer_id = producer_id.into();
        let event = text_event_with_item_id(text, Some(&producer_id));
        Self {
            producer_id,
            surface: Surface::Final,
            event,
        }
    }

    /// Stable Claude producer identity.
    pub fn producer_id(&self) -> &str {
        &self.producer_id
    }

    /// Producer surface for duplicate suppression.
    pub fn surface(&self) -> Surface {
        self.surface
    }

    /// Renderable agent update for this record.
    pub fn event(&self) -> &ClaudeNativeEvent {
        &self.event
    }
}

/// Claude implementation of the native-forward codec seam.
#[derive(Debug, Clone, Copy, Default)]
pub struct ClaudeNativeAdapter;

impl ClaudeNativeAdapter {
    /// Decode a stable-id text record into a renderable event plus producer metadata.
    pub fn decode_producer(&self, record: &ClaudeProducerRecord) -> DecodedRecord {
        self.decode(record)
            .expect("ClaudeProducerRecord always decodes to one event")
    }
}

impl NativeForwardCodec for ClaudeNativeAdapter {
    type Record = ClaudeProducerRecord;

    fn decode(&self, record: &Self::Record) -> Option<DecodedRecord> {
        if record.producer_id.is_empty() {
            return None;
        }
        Some(DecodedRecord {
            producer_id: record.producer_id.clone(),
            surface: record.surface,
            event: TranscriptEvent {
                kind: agent_update_kind_wire(record.event.kind).to_string(),
                data: record.event.data.clone(),
            },
        })
    }
}

/// A text update from streamed deltas or final transcript rows.
pub fn text_event(text: impl Into<String>) -> ClaudeNativeEvent {
    text_event_with_item_id(text, None)
}

/// A text update from streamed deltas or final transcript rows, carrying an optional
/// non-empty `itemId` so downstream renderers can coalesce chunks of one message.
pub fn text_event_with_item_id(
    text: impl Into<String>,
    item_id: Option<&str>,
) -> ClaudeNativeEvent {
    let data = match item_id.map(str::trim).filter(|id| !id.is_empty()) {
        Some(id) => json!({ "text": text.into(), "itemId": id }),
        None => json!({ "text": text.into() }),
    };
    ClaudeNativeEvent {
        kind: AgentUpdateKind::Text,
        data,
    }
}

/// A later copy of an answer that was already given out as `first_id`: the first id stays the
/// answer's only id, and the copy's own ids are named in `aliases`. Carries no text, because the
/// text went out with the first copy.
pub fn text_alias_event(first_id: &str, aliases: &[&str]) -> ClaudeNativeEvent {
    ClaudeNativeEvent {
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "", "itemId": first_id, "aliases": aliases }),
    }
}

/// An ambiguous equal-text pairing between a rendered transcript fallback and a later-completed
/// held `MessageDisplay` occurrence. Because Claude hook UUIDs and transcript model IDs occupy
/// unrelated namespaces, a transcript echo and a distinct reply with identical bytes cannot be
/// distinguished. Emits a content-free `commands` metadata record (valid under
/// `nexus.processing/v1` with `commands: []`, without opening reasoning or splitting an open text
/// block) while preserving both candidate origins.
pub fn unresolved_text_pairing_event(
    _text: &str,
    hook_message_id: &str,
    transcript_message_id: Option<&str>,
) -> ClaudeNativeEvent {
    ClaudeNativeEvent {
        kind: AgentUpdateKind::Commands,
        data: json!({
            "commands": [],
            "status": "unresolved_text_pairing",
            "resolution": "ambiguous_equal_text",
            "candidateOrigins": [
                {
                    "source": "transcript",
                    "messageId": transcript_message_id,
                },
                {
                    "source": "message_display",
                    "messageId": hook_message_id,
                },
            ],
        }),
    }
}

/// A user prompt submitted into the native Claude session.
pub fn user_input_event(text: impl Into<String>, prompt_id: Option<&str>) -> ClaudeNativeEvent {
    user_input_event_with_occurrence(text, prompt_id, None)
}

/// A user prompt submitted into the native Claude session, disambiguated by hook log byte offset.
///
/// Claude Code reuses the active turn's `prompt_id` on mid-turn queued `UserPromptSubmit` hooks
/// (T-141); including the monotonic `occurrence` offset keeps `clientMessageId` unique per
/// submission while preserving the raw `promptId` field.
pub fn user_input_event_with_occurrence(
    text: impl Into<String>,
    prompt_id: Option<&str>,
    occurrence: Option<u64>,
) -> ClaudeNativeEvent {
    let client_message_id = prompt_id
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(|id| match occurrence {
            Some(offset) => format!("claude_user:{id}:{offset}"),
            None => format!("claude_user:{id}"),
        })
        .unwrap_or_else(|| format!("claude_user_{}", uuid::Uuid::new_v4().simple()));
    ClaudeNativeEvent {
        kind: AgentUpdateKind::UserInput,
        data: json!({
            "text": text.into(),
            "promptId": prompt_id,
            "clientMessageId": client_message_id,
        }),
    }
}

/// A user prompt submitted into the native Claude session with optional active-branch lineage
/// (`parentUuid` and `supersedesClientMessageId`) so downstream materializers and history readers
/// keep only the active branch when Claude rewinds/resubmits a pre-token turn (T-1174).
pub fn user_input_event_with_lineage(
    text: impl Into<String>,
    prompt_id: Option<&str>,
    occurrence: Option<u64>,
    parent_uuid: Option<&str>,
    supersedes_client_message_id: Option<&str>,
) -> ClaudeNativeEvent {
    let mut ev = user_input_event_with_occurrence(text, prompt_id, occurrence);
    if let Some(obj) = ev.data.as_object_mut() {
        if let Some(pu) = parent_uuid.map(str::trim).filter(|s| !s.is_empty()) {
            obj.insert("parentUuid".to_string(), json!(pu));
        }
        if let Some(prev) = supersedes_client_message_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            obj.insert("supersedesClientMessageId".to_string(), json!(prev));
        }
    }
    ev
}

/// A Claude tool-use/tool-result update.
///
/// Tool inputs and result contents are deliberately bounded and normalized via
/// [`sanitize_tool_value`] / [`sanitize_tool_str`] (oversized strings > 8 KiB, inline base64 data
/// URIs, deep/wide trees, and non-portable JSON numbers are omitted/truncated/stringified rather
/// than retained verbatim).
pub fn tool_event(update: &ClaudeToolUpdate) -> ClaudeNativeEvent {
    let data = match update {
        ClaudeToolUpdate::Start { id, name, input } => {
            // C-TOOL v1 (docs/tool-call-contract.md): the Claude tool name IS the machine
            // name; args ride the structured `input` field.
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
        ClaudeToolUpdate::Result {
            id,
            content,
            is_error,
        } => {
            let status = if is_error.unwrap_or(false) {
                "failed"
            } else {
                "completed"
            };
            let mut data = json!({
                "id": sanitize_tool_str(id),
                "status": status,
            });
            if let Some(content) = content {
                data["content"] = Value::String(sanitize_tool_str(content));
            }
            data
        }
    };
    ClaudeNativeEvent {
        kind: AgentUpdateKind::ToolCall,
        data,
    }
}

/// Convert a Claude-native tool update into an ephemeral developer-event observation.
///
/// The matching daemon service carries the tool name from `pre` to `post` by native id, so result
/// updates do not need to synthesize a name when Claude only reports `tool_use_id`.
pub fn tool_observation(update: &ClaudeToolUpdate) -> ToolCallObservation {
    match update {
        ClaudeToolUpdate::Start { id, name, .. } => ToolCallObservation {
            tool_call_id: Some(id.clone()),
            tool: name.clone(),
            phase: ToolCallPhase::Pre,
            ok: true,
        },
        ClaudeToolUpdate::Result { id, is_error, .. } => ToolCallObservation {
            tool_call_id: Some(id.clone()),
            tool: String::new(),
            phase: ToolCallPhase::Post,
            ok: !is_error.unwrap_or(false),
        },
    }
}

/// A native Claude turn boundary.
pub fn turn_boundary_event(boundary: &TurnBoundary) -> ClaudeNativeEvent {
    let (mut data, producer_turn_id) = match boundary {
        TurnBoundary::Stop {
            reason,
            producer_turn_id,
            ..
        } => (json!({ "reason": reason }), producer_turn_id.as_deref()),
        TurnBoundary::StopFailure {
            error,
            error_details,
            producer_turn_id,
            ..
        } => (
            json!({ "status": "failed", "error": error, "errorDetails": error_details }),
            producer_turn_id.as_deref(),
        ),
        // Same shape the PTY transport publishes for an interrupted turn.
        TurnBoundary::Interrupted {
            producer_turn_id, ..
        } => (
            json!({ "status": "interrupted", "reason": "interrupted" }),
            producer_turn_id.as_deref(),
        ),
    };
    if let Some(tid) = producer_turn_id.map(str::trim).filter(|s| !s.is_empty()) {
        if let Some(obj) = data.as_object_mut() {
            obj.insert("producerTurnId".to_string(), json!(tid));
        }
    }
    ClaudeNativeEvent {
        kind: AgentUpdateKind::TurnEnd,
        data,
    }
}

/// Convert Claude's structured native `StopFailure` hook fields into the shared breaker shape.
///
/// The classifier only uses `error` / `error_details` hook fields; `last_assistant_message` remains
/// visible transcript text and is intentionally ignored.
pub fn turn_boundary_inject_error(
    session: &SessionId,
    boundary: &TurnBoundary,
) -> Option<InjectError> {
    let TurnBoundary::StopFailure {
        error,
        error_details,
        ..
    } = boundary
    else {
        return None;
    };
    classify_claude_stop_failure(error.as_deref(), error_details.as_deref())
        .map(|error| error.into_inject_error(session))
}

/// A Claude compaction marker rendered as thinking/status activity.
///
/// `thinking` documents require a string `text` under `nexus.processing/v1`; the Gateway rejects
/// one without it and pauses recording. The text is empty because the marker is status, not
/// model reasoning: the Gateway and the history materializer already read a missing `text` as
/// `""`, so rendering is unchanged, the summary is not shown twice, and nothing reads as thinking.
pub fn compaction_event(compaction: &CompactionMarker) -> ClaudeNativeEvent {
    ClaudeNativeEvent {
        kind: AgentUpdateKind::Thinking,
        data: json!({
            "text": "",
            "status": "compaction",
            "phase": compaction_phase_wire(compaction.phase),
            "trigger": compaction.trigger,
            "summary": compaction.summary,
        }),
    }
}

fn agent_update_kind_wire(kind: AgentUpdateKind) -> &'static str {
    match kind {
        AgentUpdateKind::Text => "text",
        AgentUpdateKind::Thinking => "thinking",
        AgentUpdateKind::ToolCall => "tool_call",
        AgentUpdateKind::Plan => "plan",
        AgentUpdateKind::Commands => "commands",
        AgentUpdateKind::UserInput => "user_input",
        AgentUpdateKind::TurnEnd => "turn_end",
        AgentUpdateKind::Compaction => "compaction",
        AgentUpdateKind::DeliveryStatus => "delivery_status",
    }
}

fn compaction_phase_wire(phase: CompactionPhase) -> &'static str {
    match phase {
        CompactionPhase::Pre => "pre",
        CompactionPhase::Post => "post",
        CompactionPhase::Transcript => "transcript",
        CompactionPhase::Boundary => "boundary",
        CompactionPhase::CommandOutput => "command_output",
        CompactionPhase::Summary => "summary",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_transcript::{forward_record, InMemoryProducerIdentityStore, ProducerIdentity};

    fn tracker() -> ProducerIdentity<InMemoryProducerIdentityStore> {
        ProducerIdentity::new(InMemoryProducerIdentityStore::new(64))
    }

    #[test]
    fn native_codec_suppresses_streamed_then_final_text_by_message_id() {
        let adapter = ClaudeNativeAdapter;
        let mut ids = tracker();

        let streamed = ClaudeProducerRecord::streamed_text("msg_1", "done");
        let first = forward_record(&adapter, &mut ids, "s_runtime", &streamed)
            .expect("streamed text emits");
        assert_eq!(first.kind, "text");
        assert_eq!(first.data["text"], "done");

        let final_snapshot = ClaudeProducerRecord::final_text("msg_1", "done");
        let duplicate = forward_record(&adapter, &mut ids, "s_runtime", &final_snapshot);
        assert!(
            duplicate.is_none(),
            "final snapshot with the same Claude message id is suppressed"
        );
    }

    #[test]
    fn native_codec_allows_same_text_with_different_message_id() {
        let adapter = ClaudeNativeAdapter;
        let mut ids = tracker();

        assert!(forward_record(
            &adapter,
            &mut ids,
            "s_runtime",
            &ClaudeProducerRecord::streamed_text("msg_1", "done")
        )
        .is_some());
        let distinct = forward_record(
            &adapter,
            &mut ids,
            "s_runtime",
            &ClaudeProducerRecord::final_text("msg_2", "done"),
        )
        .expect("different Claude message id is a real message");
        assert_eq!(distinct.kind, "text");
        assert_eq!(distinct.data["text"], "done");
    }

    #[test]
    fn tool_event_emits_the_ctool_contract_shape() {
        let event = tool_event(&ClaudeToolUpdate::Start {
            id: "toolu_read".to_string(),
            name: "Read".to_string(),
            input: Some(json!({ "file_path": "README.md" })),
        });

        assert_eq!(event.kind, AgentUpdateKind::ToolCall);
        assert_eq!(
            event.data,
            json!({
                "id": "toolu_read",
                "tool": "Read",
                "title": "Read",
                "status": "in_progress",
                "input": { "file_path": "README.md" },
            })
        );
    }

    #[test]
    fn stop_failure_rate_limit_surfaces_provider_limit() {
        let session = SessionId("s_claude_native".to_string());
        let err = turn_boundary_inject_error(
            &session,
            &TurnBoundary::StopFailure {
                error: Some("rate_limit".to_string()),
                error_details: Some(r#"{"retry_after_ms":1000}"#.to_string()),
                last_assistant_message: Some("partial visible text".to_string()),
                producer_turn_id: None,
            },
        )
        .expect("structured StopFailure should classify");

        let InjectError::ProviderLimit(limit) = err else {
            panic!("expected provider limit, got {err:?}");
        };
        assert_eq!(
            limit.harness,
            nexus_contracts::HarnessId::new("claude").unwrap()
        );
        assert_eq!(limit.session, session);
        assert_eq!(
            limit.reason,
            nexus_contracts::ProviderLimitReason::RateLimit
        );
        assert!(limit.reset_hint.is_some());
        assert_eq!(limit.source, "claude.native.stop_failure");
    }
}

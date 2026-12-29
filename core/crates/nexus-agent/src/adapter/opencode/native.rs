//! Native session event translation.
//!
//! Headed OpenCode writes structured records to its `opencode.db` `event` table. This module owns
//! the pure row-to-`agent.update` translation used by the daemon-side forwarder; it deliberately
//! does no process management and never reads terminal output. Native `message.part.updated`
//! records carry cumulative text per part, so the translator keeps a small per-part cursor and emits
//! only the newly appended suffix.

use std::collections::{HashMap, HashSet, VecDeque};

use nexus_acp_stream::{sanitize_tool_value, StreamEvent};
use nexus_contracts::AgentUpdateKind;
pub use nexus_harness_telemetry::OPENCODE_PLUGIN_SOURCE as PLUGIN_SOURCE;
use nexus_transcript::{sanitize_tool_str, ToolCallObservation, ToolCallPhase};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// The native assistant constructor records selection, not provider response resolution.
pub fn model_profile() -> super::super::NativeModelReportingProfile {
    use nexus_contracts::{ModelEvidenceCapability as Capability, ModelReportBackend};
    super::super::NativeModelReportingProfile::new(
        ModelReportBackend::new("opencode.plugin").unwrap(),
        Capability::Unverified,
        Capability::Supported,
        Capability::Unverified,
    )
    .unwrap()
    .with_telemetry(super::super::AdapterTelemetryReportingProfile::new(
        super::super::AdapterTelemetryCapability::new(
            Capability::Supported,
            Some(
                nexus_contracts::ModelObservationSource::new(
                    nexus_harness_telemetry::OPENCODE_MESSAGE_USAGE_SOURCE,
                )
                .unwrap(),
            ),
        )
        .unwrap(),
        super::super::AdapterTelemetryCapability::new(
            Capability::Supported,
            Some(
                nexus_contracts::ModelObservationSource::new(
                    nexus_harness_telemetry::OPENCODE_MESSAGE_CONTEXT_SOURCE,
                )
                .unwrap(),
            ),
        )
        .unwrap(),
        super::super::AdapterTelemetryCapability::new(Capability::Unsupported, None).unwrap(),
    ))
}

/// Decode original assistant metadata under a separately captured native root.
pub fn selected_model(
    info: &Value,
    root: &str,
    observed_at: i64,
) -> Option<nexus_contracts::model_report::NativeModelUpdate> {
    use nexus_contracts::model_report::{
        ModelEvidenceField, ModelEvidenceValue, NativeModelUpdate,
    };
    use nexus_contracts::{
        ModelInvalidReason, ModelObservation, ModelObservationSource, ModelUnknownReason,
    };
    if root.trim().is_empty()
        || info.get("sessionID").and_then(Value::as_str) != Some(root)
        || info.get("role").and_then(Value::as_str) != Some("assistant")
    {
        return None;
    }
    let message = info
        .get("id")?
        .as_str()
        .filter(|id| !id.trim().is_empty())?;
    let invalid = || ModelEvidenceValue::Invalid(ModelInvalidReason::MalformedNativeMetadata);
    let decode = || {
        let Some(model) = info.get("modelID") else {
            return ModelEvidenceValue::Unknown(ModelUnknownReason::AwaitingNativeMetadata);
        };
        let Some(model) = model.as_str() else {
            return invalid();
        };
        let provider = match info.get("providerID") {
            None | Some(Value::Null) => None,
            Some(Value::String(value)) => Some(value.clone()),
            Some(_) => return invalid(),
        };
        let native_reported_at = match info.get("time") {
            None => None,
            Some(Value::Object(time)) => match time.get("created") {
                None => None,
                Some(value) => match value.as_i64() {
                    Some(value) => Some(value),
                    None => return invalid(),
                },
            },
            Some(_) => return invalid(),
        };
        let observation = ModelObservation {
            model_id: model.into(),
            provider_id: provider,
            source: ModelObservationSource::new("opencode.plugin.assistant").unwrap(),
            observed_at,
            native_session_id: Some(root.into()),
            native_turn_id: None,
            native_message_id: Some(message.into()),
            native_reported_at,
        };
        if observation.validate().is_ok() {
            ModelEvidenceValue::Observed(observation)
        } else {
            invalid()
        }
    };
    Some(NativeModelUpdate {
        native_session_id: root.into(),
        field: ModelEvidenceField::TurnSelected,
        value: decode(),
    })
}

/// One row from OpenCode's native `event` table.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenCodeEventRow {
    /// Monotonic sequence within the OpenCode aggregate/session.
    pub seq: i64,
    /// OpenCode event type, for example `message.updated.1` or `message.part.updated.1`.
    pub event_type: String,
    /// Parsed JSON payload from the `event.data` column.
    pub data: Value,
}

/// Maximum retained message-role entries per OpenCode forwarder session.
pub const MAX_OPENCODE_TRACKED_MESSAGES: usize = 512;
/// Maximum retained text/user-emit part cursors per OpenCode forwarder session.
pub const MAX_OPENCODE_TRACKED_PARTS: usize = 512;

/// Incremental translation state for one OpenCode session.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct OpenCodeForwardState {
    /// The OpenCode native session id discovered from event payloads.
    pub opencode_session_id: Option<String>,
    /// Last OpenCode event sequence translated.
    pub last_seq: i64,
    message_roles: HashMap<String, MessageRole>,
    #[serde(default)]
    message_role_order: VecDeque<String>,
    part_text: HashMap<String, String>,
    #[serde(default)]
    part_order: VecDeque<String>,
    #[serde(default)]
    user_part_emit_count: HashMap<String, u32>,
    #[serde(default)]
    compaction_parent_ids: HashMap<String, String>,
    #[serde(default)]
    compaction_summary_parts: HashMap<String, Vec<(String, String)>>,
    #[serde(default)]
    compaction_ended: HashSet<String>,
}

impl OpenCodeForwardState {
    /// Create state seeded from a persisted OpenCode session id and event cursor.
    pub fn from_cursor(opencode_session_id: Option<String>, last_seq: i64) -> Self {
        Self::from_persisted(opencode_session_id, last_seq, None)
    }

    /// Restore state from the sidecar row persisted by the daemon forwarder.
    pub fn from_persisted(
        opencode_session_id: Option<String>,
        last_seq: i64,
        parser_state_json: Option<&str>,
    ) -> Self {
        let mut state = parser_state_json
            .filter(|raw| !raw.trim().is_empty())
            .and_then(|raw| serde_json::from_str::<Self>(raw).ok())
            .unwrap_or_default();
        if opencode_session_id.is_some() {
            state.opencode_session_id = opencode_session_id;
        }
        state.last_seq = state.last_seq.max(last_seq.max(0));
        state.normalize_bounds();
        state
    }

    /// Serialize the incremental parser state for the daemon sidecar row.
    pub fn to_persisted_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| "{}".to_string())
    }

    /// Current retained message-role count (for diagnostics and tests).
    pub fn tracked_message_count(&self) -> usize {
        self.message_roles.len()
    }

    /// Current retained part-text cursor count (for diagnostics and tests).
    pub fn tracked_part_count(&self) -> usize {
        self.part_text.len()
    }

    fn normalize_bounds(&mut self) {
        if self.message_role_order.is_empty() && !self.message_roles.is_empty() {
            let mut keys: Vec<String> = self.message_roles.keys().cloned().collect();
            keys.sort();
            self.message_role_order = keys.into();
        }
        self.enforce_message_role_cap();

        if self.part_order.is_empty() && !self.part_text.is_empty() {
            let mut keys: Vec<String> = self.part_text.keys().cloned().collect();
            keys.sort();
            self.part_order = keys.into();
        }
        self.enforce_part_cap();
    }

    fn insert_message_role(&mut self, id: String, role: MessageRole) {
        if !self.message_roles.contains_key(&id) {
            self.message_role_order.push_back(id.clone());
        }
        self.message_roles.insert(id, role);
        self.enforce_message_role_cap();
    }

    fn enforce_message_role_cap(&mut self) {
        while self.message_roles.len() > MAX_OPENCODE_TRACKED_MESSAGES {
            let Some(oldest) = self.message_role_order.pop_front() else {
                break;
            };
            self.message_roles.remove(&oldest);
            self.compaction_parent_ids.remove(&oldest);
            self.compaction_summary_parts.remove(&oldest);
            self.compaction_ended.remove(&oldest);
        }
        if self.message_role_order.len() > MAX_OPENCODE_TRACKED_MESSAGES.saturating_mul(2) {
            self.message_role_order
                .retain(|id| self.message_roles.contains_key(id));
        }
        self.compaction_parent_ids
            .retain(|id, _| self.message_roles.contains_key(id));
        self.compaction_summary_parts
            .retain(|id, _| self.message_roles.contains_key(id));
        self.compaction_ended
            .retain(|id| self.message_roles.contains_key(id));
    }

    fn insert_part_text(&mut self, part_id: String, text: String) {
        if !self.part_text.contains_key(&part_id) {
            self.part_order.push_back(part_id.clone());
        }
        self.part_text.insert(part_id, text);
        self.enforce_part_cap();
    }

    fn enforce_part_cap(&mut self) {
        while self.part_text.len() > MAX_OPENCODE_TRACKED_PARTS {
            let Some(oldest) = self.part_order.pop_front() else {
                break;
            };
            self.part_text.remove(&oldest);
            self.user_part_emit_count.remove(&oldest);
        }
        self.user_part_emit_count
            .retain(|id, _| self.part_text.contains_key(id));
        if self.part_order.len() > MAX_OPENCODE_TRACKED_PARTS.saturating_mul(2) {
            self.part_order.retain(|id| self.part_text.contains_key(id));
        }
    }
}

/// Stateless OpenCode native row codec.
///
/// The daemon owns polling, discovery, and cursor persistence. This adapter owns only the
/// harness-specific row-to-stream-event mapping plus the incremental parser state it receives.
#[derive(Debug, Clone, Copy, Default)]
pub struct OpenCodeNativeAdapter;

impl OpenCodeNativeAdapter {
    /// Decode one OpenCode event row into zero or more Nexus session-stream updates.
    pub fn decode(
        &self,
        row: &OpenCodeEventRow,
        state: &mut OpenCodeForwardState,
    ) -> Vec<StreamEvent> {
        decode_event_row(row, state)
    }

    /// Derive ephemeral tool-call developer-event observations from one native row.
    ///
    /// These observations are side-channel telemetry for `sys.agent.<name>.tool_call`; they never
    /// replace the visible `agent.update:tool_call` stream rows returned by [`Self::decode`].
    pub fn tool_call_observations(&self, row: &OpenCodeEventRow) -> Vec<ToolCallObservation> {
        tool_call_observations(row)
    }
}

/// Compatibility wrapper for the OpenCode native adapter.
pub fn translate_event_row(
    row: &OpenCodeEventRow,
    state: &mut OpenCodeForwardState,
) -> Vec<StreamEvent> {
    OpenCodeNativeAdapter.decode(row, state)
}

/// Compatibility wrapper for deriving OpenCode tool-call observations.
pub fn tool_call_observations(row: &OpenCodeEventRow) -> Vec<ToolCallObservation> {
    if row.event_type != "message.part.updated.1" {
        return Vec::new();
    }
    let Some(part) = row.data.get("part") else {
        return Vec::new();
    };
    if part.get("type").and_then(Value::as_str) != Some("tool") {
        return Vec::new();
    }
    vec![tool_part_observation(part)]
}

fn decode_event_row(row: &OpenCodeEventRow, state: &mut OpenCodeForwardState) -> Vec<StreamEvent> {
    remember_session_id(state, row.data.get("sessionID").and_then(Value::as_str));
    state.last_seq = state.last_seq.max(row.seq);

    match row.event_type.as_str() {
        "message.updated.1" => remember_message_role(state, row.data.get("info")),
        "message.part.updated.1" => translate_part(row.data.get("part"), state),
        _ => Vec::new(),
    }
}

fn remember_session_id(state: &mut OpenCodeForwardState, session_id: Option<&str>) {
    if let Some(session_id) = session_id.filter(|id| !id.is_empty()) {
        state.opencode_session_id = Some(session_id.to_string());
    }
}

fn finish_compaction_summary(
    state: &mut OpenCodeForwardState,
    message_id: &str,
) -> Option<StreamEvent> {
    if message_id.is_empty() || state.compaction_ended.contains(message_id) {
        return None;
    }
    let parts = state.compaction_summary_parts.get(message_id)?;
    let combined = parts
        .iter()
        .map(|(_, text)| text.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    let summary = combined.trim();
    if summary.is_empty() {
        return None;
    }
    let summary = summary.to_string();
    state.compaction_summary_parts.remove(message_id);
    state.compaction_ended.insert(message_id.to_string());
    let op_key = state
        .compaction_parent_ids
        .get(message_id)
        .map(String::as_str)
        .filter(|id| !id.is_empty())
        .unwrap_or(message_id);
    Some(StreamEvent {
        kind: AgentUpdateKind::Compaction,
        data: json!({
            "operationId": format!("{}{op_key}", nexus_harness_telemetry::OPENCODE_COMPACTION_OP_PREFIX),
            "phase": "ended",
            "source": nexus_harness_telemetry::OPENCODE_COMPACTION_SOURCE,
            "summary": summary,
        }),
    })
}

fn remember_message_role(
    state: &mut OpenCodeForwardState,
    info: Option<&Value>,
) -> Vec<StreamEvent> {
    let Some(info) = info else {
        return Vec::new();
    };
    let Some(id) = info.get("id").and_then(Value::as_str) else {
        return Vec::new();
    };
    let is_summary = info.get("summary").and_then(Value::as_bool) == Some(true);
    let role = if is_summary {
        MessageRole::CompactionSummary
    } else {
        let Some(role) = info
            .get("role")
            .and_then(Value::as_str)
            .and_then(MessageRole::parse)
        else {
            return Vec::new();
        };
        role
    };
    state.insert_message_role(id.to_string(), role);
    if is_summary {
        if let Some(parent_id) = info
            .get("parentID")
            .and_then(Value::as_str)
            .filter(|p| !p.is_empty())
        {
            state
                .compaction_parent_ids
                .insert(id.to_string(), parent_id.to_string());
        }
        let completed = info
            .get("time")
            .and_then(|t| t.get("completed"))
            .is_some_and(|v| !v.is_null());
        if completed {
            if let Some(ev) = finish_compaction_summary(state, id) {
                return vec![ev];
            }
        }
    }
    Vec::new()
}

fn translate_part(part: Option<&Value>, state: &mut OpenCodeForwardState) -> Vec<StreamEvent> {
    let Some(part) = part else { return Vec::new() };
    let part_type = part.get("type").and_then(Value::as_str).unwrap_or_default();
    match part_type {
        "text" | "reasoning" => translate_text_part(part, state, part_type),
        "tool" => translate_tool_part(part),
        "compaction" => {
            let message_id = part
                .get("messageID")
                .or_else(|| part.get("id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("unknown");
            let trigger = match part.get("auto").and_then(Value::as_bool) {
                Some(true) => Some("auto"),
                Some(false) => Some("manual"),
                None => None,
            };
            let mut data = json!({
                "operationId": format!("{}{message_id}", nexus_harness_telemetry::OPENCODE_COMPACTION_OP_PREFIX),
                "phase": "started",
                "source": nexus_harness_telemetry::OPENCODE_COMPACTION_SOURCE,
            });
            if let Some(trigger) = trigger {
                data["trigger"] = json!(trigger);
            }
            vec![StreamEvent {
                kind: AgentUpdateKind::Compaction,
                data,
            }]
        }
        "step-finish" => {
            let message_id = part
                .get("messageID")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let reason = part
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("stop");
            if matches!(
                state.message_roles.get(message_id),
                Some(MessageRole::CompactionSummary)
            ) {
                if reason != "tool-calls" {
                    if let Some(ev) = finish_compaction_summary(state, message_id) {
                        return vec![ev];
                    }
                }
                return Vec::new();
            }
            vec![StreamEvent {
                kind: AgentUpdateKind::TurnEnd,
                data: json!({ "reason": reason }),
            }]
        }
        _ => Vec::new(),
    }
}

fn translate_text_part(
    part: &Value,
    state: &mut OpenCodeForwardState,
    part_type: &str,
) -> Vec<StreamEvent> {
    let part_id = part.get("id").and_then(Value::as_str).unwrap_or_default();
    let message_id = part
        .get("messageID")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let text = part.get("text").and_then(Value::as_str).unwrap_or_default();
    if part_id.is_empty() || text.is_empty() {
        return Vec::new();
    }

    let previous = state
        .part_text
        .get(part_id)
        .map(String::as_str)
        .unwrap_or("");
    let delta = if let Some(delta) = text.strip_prefix(previous) {
        delta
    } else {
        text
    };
    state.insert_part_text(part_id.to_string(), text.to_string());
    if delta.is_empty() {
        return Vec::new();
    }

    match state.message_roles.get(message_id) {
        Some(MessageRole::User) => {
            let emit_count = state
                .user_part_emit_count
                .entry(part_id.to_string())
                .or_insert(0);
            *emit_count = emit_count.saturating_add(1);
            let base_id = if !message_id.is_empty() {
                format!("opencode_user:{message_id}:{part_id}")
            } else {
                format!("opencode_user:{part_id}")
            };
            let user_id = if *emit_count == 1 {
                base_id
            } else {
                format!("{base_id}:d{}", *emit_count)
            };
            vec![StreamEvent {
                kind: AgentUpdateKind::UserInput,
                data: json!({ "text": delta, "clientMessageId": user_id }),
            }]
        }
        Some(MessageRole::Assistant) if part_type == "reasoning" => vec![StreamEvent {
            kind: AgentUpdateKind::Thinking,
            data: json!({ "text": delta, "itemId": part_id }),
        }],
        Some(MessageRole::Assistant) => vec![StreamEvent {
            kind: AgentUpdateKind::Text,
            data: json!({ "text": delta, "itemId": part_id }),
        }],
        Some(MessageRole::CompactionSummary) => {
            if part_type != "text" || message_id.is_empty() || state.compaction_ended.contains(message_id) {
                return Vec::new();
            }
            let entry = state
                .compaction_summary_parts
                .entry(message_id.to_string())
                .or_default();
            if let Some((_, existing)) = entry.iter_mut().find(|(id, _)| id == part_id) {
                *existing = text.to_string();
            } else {
                entry.push((part_id.to_string(), text.to_string()));
            }
            Vec::new()
        }
        None => Vec::new(),
    }
}

fn translate_tool_part(part: &Value) -> Vec<StreamEvent> {
    let state = part.get("state").unwrap_or(&Value::Null);
    let id = part
        .get("callID")
        .or_else(|| part.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("tool");
    let title = part.get("tool").and_then(Value::as_str).unwrap_or("tool");
    let status = state
        .get("status")
        .and_then(Value::as_str)
        .map(normalize_status)
        .unwrap_or("in_progress");

    // C-TOOL v1 (docs/tool-call-contract.md): opencode's registered tool name IS the machine
    // name; `input`/`output` are the structured values (deliberately bounded & portable-JSON
    // normalized via the shared sanitizer).
    let clean_id = sanitize_tool_str(id);
    let clean_title = sanitize_tool_str(title);
    let mut data = serde_json::Map::new();
    data.insert("id".to_string(), json!(clean_id));
    data.insert("tool".to_string(), json!(clean_title));
    data.insert("title".to_string(), json!(clean_title));
    data.insert("kind".to_string(), json!("tool"));
    data.insert("status".to_string(), json!(status));
    if let Some(input) = state.get("input").filter(|value| !value.is_null()) {
        data.insert("input".to_string(), sanitize_tool_value(input.clone()));
    }
    if let Some(output) = tool_output(state) {
        data.insert("output".to_string(), sanitize_tool_value(output));
    }

    vec![StreamEvent {
        kind: AgentUpdateKind::ToolCall,
        data: Value::Object(data),
    }]
}

fn tool_part_observation(part: &Value) -> ToolCallObservation {
    let state = part.get("state").unwrap_or(&Value::Null);
    let status = state
        .get("status")
        .and_then(Value::as_str)
        .map(normalize_status)
        .unwrap_or("in_progress");
    ToolCallObservation {
        tool_call_id: part
            .get("callID")
            .or_else(|| part.get("id"))
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_string),
        tool: part
            .get("tool")
            .and_then(Value::as_str)
            .filter(|tool| !tool.is_empty())
            .unwrap_or("tool")
            .to_string(),
        phase: if status == "in_progress" {
            ToolCallPhase::Pre
        } else {
            ToolCallPhase::Post
        },
        ok: status != "failed" && status != "cancelled",
    }
}

fn tool_output(state: &Value) -> Option<Value> {
    state
        .get("output")
        .cloned()
        .or_else(|| state.get("metadata").and_then(|m| m.get("output")).cloned())
}

fn normalize_status(status: &str) -> &'static str {
    match status {
        "completed" => "completed",
        "failed" | "error" => "failed",
        "cancelled" | "canceled" => "cancelled",
        _ => "in_progress",
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum MessageRole {
    User,
    Assistant,
    CompactionSummary,
}

impl MessageRole {
    fn parse(role: &str) -> Option<Self> {
        match role {
            "user" => Some(Self::User),
            "assistant" => Some(Self::Assistant),
            _ => None,
        }
    }
}

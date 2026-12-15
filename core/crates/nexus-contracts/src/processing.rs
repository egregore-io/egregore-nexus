//! Direct local processing, separate from message hooks and external event subscriptions.
//! These are invocation contracts, not an installed runtime or a destination transaction.

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};
use typeshare::typeshare;

use crate::AgentUpdateKind;

pub const PROCESSING_MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
/// Preparation retains original and resolved content. Check the complete frame, including digest.
pub const PROCESSING_MAX_PREPARED_FRAME_BYTES: usize = 2 * PROCESSING_MAX_FRAME_BYTES + 64 * 1024;
pub const PROCESSING_MAX_JSON_DEPTH: usize = 64;
/// Portable semantic JSON: finite binary64 numbers in this range; no negative zero.
/// Larger exact integers must be represented as strings by the producer, never coerced.
pub const PROCESSING_MAX_JSON_INTEGER: u64 = 9_007_199_254_740_991;

#[typeshare]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProcessingProtocol {
    #[serde(rename = "nexus.processing/v1")]
    V1,
}

#[typeshare]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProcessingEvent {
    #[serde(rename = "agent.input")]
    Input,
    #[serde(rename = "agent.output")]
    Output,
}

#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProcessingBinding {
    pub agent_id: String,
    pub runtime_id: String,
    pub session_id: String,
}

#[typeshare]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessingInputPurpose {
    Prompt,
    BusDelivery,
    InitialPrompt,
}

fn present_purpose<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<ProcessingInputPurpose>, D::Error> {
    ProcessingInputPurpose::deserialize(deserializer).map(Some)
}

#[typeshare]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProcessingDocument {
    pub kind: AgentUpdateKind,
    #[typeshare(serialized_as = "Record<string, unknown>")]
    pub data: Map<String, Value>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_purpose"
    )]
    pub purpose: Option<ProcessingInputPurpose>,
}

#[typeshare]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProcessingRequest {
    pub protocol: ProcessingProtocol,
    pub request_id: String,
    pub invocation_id: String,
    pub generation: String,
    pub event: ProcessingEvent,
    pub binding: ProcessingBinding,
    pub document: ProcessingDocument,
}

#[typeshare(serialized_as = "ProcessingProgramResultWire")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProcessingProgramResult {
    Continue {},
    Replace { document: ProcessingDocument },
    RejectInput { reason: String },
}

#[typeshare]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProcessingProgramResponse {
    pub protocol: ProcessingProtocol,
    pub request_id: String,
    pub invocation_id: String,
    pub generation: String,
    #[typeshare(serialized_as = "ProcessingProgramResultWire")]
    pub result: ProcessingProgramResult,
}

#[typeshare]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessingAction {
    Continue,
    RejectInput,
}

#[typeshare]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProcessingResolution {
    pub document: ProcessingDocument,
    pub action: ProcessingAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rejection_reason: Option<String>,
}

/// Gateway-owned preparation. The digest covers the entire object except preparedDigest.
/// The original observation is retained distinctly from derived content.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PreparedProcessing {
    pub protocol: ProcessingProtocol,
    pub invocation_id: String,
    pub generation: String,
    pub event: ProcessingEvent,
    pub binding: ProcessingBinding,
    pub original_document: ProcessingDocument,
    pub resolution: ProcessingResolution,
    pub handler_applied: bool,
    pub prepared_digest: String,
}

#[typeshare]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessingRequirement {
    Disabled,
    Required,
}

/// Absence of a connected Gateway must not be interpreted as Disabled.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProcessingCapabilities {
    pub version: u32,
    pub generation: String,
    pub input: ProcessingRequirement,
    pub output: ProcessingRequirement,
}

#[typeshare]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoreProcessingDispositionKind {
    Stored,
    NativeAccepted,
    Rejected,
}

/// Produced by Core, never by a Python content handler. Receipts are destination-specific.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CoreProcessingDisposition {
    pub kind: CoreProcessingDispositionKind,
    #[typeshare(serialized_as = "Record<string, unknown>")]
    pub receipt: Map<String, Value>,
}

/// Separate phase, called only after Core's write/native disposition exists.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProcessingFinishRequest {
    pub protocol: ProcessingProtocol,
    pub request_id: String,
    pub invocation_id: String,
    pub generation: String,
    pub prepared_digest: String,
    pub binding: ProcessingBinding,
    pub core: CoreProcessingDisposition,
}

#[typeshare]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProcessingDestinationReceipt {
    pub destination_id: String,
    #[typeshare(serialized_as = "Record<string, unknown>")]
    pub receipt: Map<String, Value>,
}

#[typeshare]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProcessingFinishResponse {
    pub protocol: ProcessingProtocol,
    pub request_id: String,
    pub invocation_id: String,
    pub generation: String,
    pub prepared_digest: String,
    pub binding: ProcessingBinding,
    pub destinations: Vec<ProcessingDestinationReceipt>,
}

#[typeshare]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessingFailureCode {
    Unavailable,
    Backpressure,
    InvalidRequest,
    InvalidResult,
    IdentityMismatch,
    IntegrityFailure,
    InputRejected,
}

#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProcessingFailure {
    pub code: ProcessingFailureCode,
}

impl ProcessingFailure {
    pub const fn retryable(&self) -> bool {
        matches!(
            self.code,
            ProcessingFailureCode::Unavailable | ProcessingFailureCode::Backpressure
        )
    }
}

fn failure(code: ProcessingFailureCode) -> ProcessingFailure {
    ProcessingFailure { code }
}

fn identity(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 4096 && !value.chars().any(char::is_control)
}

fn within_frame<T: Serialize>(value: &T) -> bool {
    serde_json::to_value(value).is_ok_and(|json| {
        portable_json(&json, 0, PROCESSING_MAX_JSON_DEPTH)
            && serde_json::to_vec(&json)
                .is_ok_and(|bytes| bytes.len() + 1 <= PROCESSING_MAX_FRAME_BYTES)
    })
}

fn portable_json(value: &Value, depth: usize, max_depth: usize) -> bool {
    if depth > max_depth {
        return false;
    }
    match value {
        Value::Number(n) => {
            if let Some(n) = n.as_u64() {
                return n <= PROCESSING_MAX_JSON_INTEGER;
            }
            if let Some(n) = n.as_i64() {
                return n.unsigned_abs() <= PROCESSING_MAX_JSON_INTEGER;
            }
            n.as_f64().is_some_and(|n| {
                n.is_finite()
                    && n.abs() <= PROCESSING_MAX_JSON_INTEGER as f64
                    && !(n == 0.0 && n.is_sign_negative())
            })
        }
        Value::Array(values) => values
            .iter()
            .all(|v| portable_json(v, depth + 1, max_depth)),
        Value::Object(values) => values
            .values()
            .all(|v| portable_json(v, depth + 1, max_depth)),
        _ => true,
    }
}

impl ProcessingBinding {
    pub fn validate(&self) -> Result<(), ProcessingFailure> {
        if [&self.agent_id, &self.runtime_id, &self.session_id]
            .into_iter()
            .all(|s| identity(s))
        {
            Ok(())
        } else {
            Err(failure(ProcessingFailureCode::InvalidRequest))
        }
    }
}

impl ProcessingDocument {
    pub fn validate(&self, event: ProcessingEvent) -> Result<(), ProcessingFailure> {
        let valid_purpose = match event {
            ProcessingEvent::Input => self.kind == AgentUpdateKind::Text && self.purpose.is_some(),
            ProcessingEvent::Output => self.purpose.is_none(),
        };
        let valid_data = match self.kind {
            AgentUpdateKind::Text | AgentUpdateKind::Thinking | AgentUpdateKind::UserInput => {
                self.data.get("text").is_some_and(Value::is_string)
            }
            // Provider metadata, not Nexus authority tokens. Partial results can omit tool
            // and a producer's missing-item fallback can have an empty id; never fabricate either.
            AgentUpdateKind::ToolCall => {
                self.data.get("id").is_some_and(Value::is_string)
                    && self.data.get("tool").is_none_or(Value::is_string)
            }
            AgentUpdateKind::Plan => {
                (self.data.contains_key("text") || self.data.contains_key("entries"))
                    && self.data.get("text").is_none_or(Value::is_string)
                    && self.data.get("entries").is_none_or(Value::is_array)
            }
            AgentUpdateKind::Commands => self.data.get("commands").is_some_and(Value::is_array),
            // Source lifecycle evidence is portable JSON, entirely observation-only.
            AgentUpdateKind::TurnEnd => true,
            AgentUpdateKind::Compaction => {
                self.data
                    .get("operationId")
                    .and_then(Value::as_str)
                    .is_some_and(|id| !id.is_empty())
                    && matches!(
                        self.data.get("phase").and_then(Value::as_str),
                        Some("started" | "ended" | "cleared")
                    )
            }
            AgentUpdateKind::DeliveryStatus => true,
        };
        if valid_purpose && valid_data {
            Ok(())
        } else {
            Err(failure(ProcessingFailureCode::InvalidRequest))
        }
    }
}

impl ProcessingRequest {
    pub fn validate(&self) -> Result<(), ProcessingFailure> {
        self.binding.validate()?;
        self.document.validate(self.event)?;
        if [&self.request_id, &self.invocation_id, &self.generation]
            .into_iter()
            .all(|s| identity(s))
            && within_frame(self)
        {
            Ok(())
        } else {
            Err(failure(ProcessingFailureCode::InvalidRequest))
        }
    }
}

impl ProcessingCapabilities {
    pub fn validate(&self) -> Result<(), ProcessingFailure> {
        if self.version == 1 && identity(&self.generation) {
            Ok(())
        } else {
            Err(failure(ProcessingFailureCode::InvalidRequest))
        }
    }
}

impl ProcessingFinishRequest {
    pub fn validate(&self) -> Result<(), ProcessingFailure> {
        self.binding.validate()?;
        let digest = self.prepared_digest.len() == 64
            && self
                .prepared_digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if digest
            && !self.core.receipt.is_empty()
            && within_frame(self)
            && [&self.request_id, &self.invocation_id, &self.generation]
                .into_iter()
                .all(|s| identity(s))
        {
            Ok(())
        } else {
            Err(failure(ProcessingFailureCode::InvalidRequest))
        }
    }
}

/// Apply only permitted content changes. Full source evidence remains in the request.
pub fn resolve_processing_result(
    request: &ProcessingRequest,
    response: Option<&ProcessingProgramResponse>,
) -> Result<ProcessingResolution, ProcessingFailure> {
    request.validate()?;
    let mut resolved = ProcessingResolution {
        document: request.document.clone(),
        action: ProcessingAction::Continue,
        rejection_reason: None,
    };
    let Some(response) = response else {
        return Ok(resolved);
    };
    if response.request_id != request.request_id
        || response.invocation_id != request.invocation_id
        || response.generation != request.generation
    {
        return Err(failure(ProcessingFailureCode::IdentityMismatch));
    }
    if !within_frame(response) {
        return Err(failure(ProcessingFailureCode::InvalidResult));
    }
    match &response.result {
        ProcessingProgramResult::Continue {} => {}
        ProcessingProgramResult::RejectInput { reason } => {
            if request.event != ProcessingEvent::Input || !identity(reason) || reason.len() > 256 {
                return Err(failure(ProcessingFailureCode::InvalidResult));
            }
            resolved.action = ProcessingAction::RejectInput;
            resolved.rejection_reason = Some(reason.clone());
        }
        ProcessingProgramResult::Replace { document } => {
            document
                .validate(request.event)
                .map_err(|_| failure(ProcessingFailureCode::InvalidResult))?;
            if document.kind != request.document.kind
                || document.purpose != request.document.purpose
            {
                return Err(failure(ProcessingFailureCode::InvalidResult));
            }
            let editable: &[&str] = match document.kind {
                AgentUpdateKind::Text | AgentUpdateKind::Thinking | AgentUpdateKind::UserInput => {
                    &["text"]
                }
                AgentUpdateKind::Plan => &["text", "entries"],
                AgentUpdateKind::ToolCall => &["title", "input", "output"],
                // Commands are capabilities; turn_end and compaction are lifecycle facts. All are
                // observation-only.
                AgentUpdateKind::Commands
                | AgentUpdateKind::TurnEnd
                | AgentUpdateKind::Compaction
                | AgentUpdateKind::DeliveryStatus => &[],
            };
            let mut before = request.document.data.clone();
            let mut after = document.data.clone();
            for field in editable {
                // Do not invent a previously absent tool result or erase null/absent provenance.
                if before.contains_key(*field) != after.contains_key(*field) {
                    return Err(failure(ProcessingFailureCode::InvalidResult));
                }
                before.remove(*field);
                after.remove(*field);
            }
            if before != after {
                return Err(failure(ProcessingFailureCode::InvalidResult));
            }
            resolved.document = document.clone();
        }
    }
    Ok(resolved)
}

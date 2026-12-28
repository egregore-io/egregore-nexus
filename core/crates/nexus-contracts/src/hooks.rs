//! Language-neutral message-hook wire contracts.
//!
//! Gateway evaluates these contracts only at canonical Message Post boundaries. Agent-session
//! updates and token streams deliberately do not use them.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use typeshare::typeshare;

use crate::enums::{Kind, Scope};
use crate::ids::{AgentId, MessageId, SessionId, ThreadId};
use crate::send::{Ack, SendTarget};

/// Public delivery timing selected by a `before_send` hook pipeline.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryTiming {
    Interrupt,
    YieldTurn,
    AfterToolLoop,
}

impl Default for DeliveryTiming {
    fn default() -> Self {
        Self::Interrupt
    }
}

impl DeliveryTiming {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Interrupt => "interrupt",
            Self::YieldTurn => "yield_turn",
            Self::AfterToolLoop => "after_tool_loop",
        }
    }

    pub fn from_str(value: &str) -> Option<Self> {
        match value {
            "interrupt" => Some(Self::Interrupt),
            "yield_turn" => Some(Self::YieldTurn),
            "after_tool_loop" => Some(Self::AfterToolLoop),
            _ => None,
        }
    }
}

/// Terminal pipeline decision. Omitted hook output defaults to continuing the send.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HookAction {
    #[default]
    Continue,
    Reject,
}

/// Authenticated sender identity visible to a hook but immutable in hook output.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HookSender {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    pub name: String,
}

/// Canonical message document passed through the hook pipeline.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct HookMessage {
    pub sender: HookSender,
    pub target: SendTarget,
    pub body: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default)]
    pub mention: Vec<String>,
    #[typeshare(serialized_as = "Record<string, unknown>")]
    #[serde(default)]
    pub metadata: serde_json::Map<String, serde_json::Value>,
    /// The messages this one answers, when it is a reply.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub answers: Vec<MessageId>,
}

/// Compact, signed execution provenance attached by Gateway after validating hook output.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct HookExecutedBy {
    pub hook_id: String,
    pub entrypoint: String,
    pub runtime: String,
    pub artifact_digest: String,
    pub invocation_id: String,
    pub outcome: String,
    pub attestation: serde_json::Value,
}

/// Correlated request from the daemon for a new logical send.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct HookBeforeSendRequest {
    pub evaluation_id: String,
    pub message: HookMessage,
}

/// Final Gateway result for one `before_send` evaluation.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct HookBeforeSendResult {
    pub evaluation_id: String,
    #[serde(default)]
    pub action: HookAction,
    pub message: HookMessage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timing: Option<DeliveryTiming>,
    #[serde(default)]
    pub executed_by: Vec<HookExecutedBy>,
}

/// Gateway-local invocation after the canonical send receipt exists.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct HookAfterReceiptRequest {
    pub invocation_id: String,
    pub message: HookMessage,
    pub receipt: Ack,
    #[serde(default)]
    pub executed_by: Vec<HookExecutedBy>,
}

/// Allowed `after_receipt` output. Message content and timing are immutable at this boundary.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct HookAfterReceiptResult {
    pub invocation_id: String,
    #[typeshare(serialized_as = "Option<Record<string, unknown>>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<serde_json::Map<String, serde_json::Value>>,
    #[serde(default)]
    pub executed_by: Vec<HookExecutedBy>,
}

/// Hook capability advertised by the local Gateway during stream negotiation.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct GatewayHookCapabilities {
    pub protocol_version: u32,
    pub generation: String,
    pub events: Vec<String>,
    /// Subset of `events` with at least one enabled hook handler in the active registry generation.
    /// `None` preserves legacy behavior (evaluate every supported event over the bridge);
    /// `Some(active)` lets the daemon bypass round-trips for supported events with zero hooks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_events: Option<Vec<String>>,
    /// Subset of `events` with at least one enabled hook configured to fail closed (`on_failure = "reject"`).
    /// When present and an event is listed, attempted evaluations fail closed on timeout,
    /// disconnect, or backpressure even in `HookGatewayMode::Optional`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fail_closed_events: Option<Vec<String>>,
    /// Per-event evaluation budget in milliseconds derived from enabled hook `timeout_ms` values.
    #[typeshare(serialized_as = "Option<Record<string, number>>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_timeouts_ms: Option<BTreeMap<String, u32>>,
}

/// Distinct origin conversation that triggered a daemon auto-reply evaluation.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HookAutoReplyOrigin {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<Kind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<ThreadId>,
}

/// Terminal pipeline decision for `before_auto_reply`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BeforeAutoReplyAction {
    #[default]
    Allow,
    Veto,
    Rewrite,
}

/// Correlated request from the daemon before an automatic reply is sent (`T-954`).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct HookBeforeAutoReplyRequest {
    pub evaluation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    pub session_id: SessionId,
    pub origin: HookAutoReplyOrigin,
    pub scope: Scope,
    pub target: SendTarget,
    pub draft_text: String,
    #[serde(default)]
    pub triggering_message_ids: Vec<MessageId>,
}

/// Final Gateway result for one `before_auto_reply` evaluation.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct HookBeforeAutoReplyResult {
    pub evaluation_id: String,
    #[serde(default)]
    pub action: BeforeAutoReplyAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default)]
    pub executed_by: Vec<HookExecutedBy>,
}

/// Event-specific payload carried by one correlated daemon-to-Gateway evaluation.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(tag = "event", content = "request", rename_all = "snake_case")]
pub enum HookEvaluationRequest {
    BeforeSend(HookBeforeSendRequest),
    AfterReceipt(HookAfterReceiptRequest),
    BeforeAutoReply(HookBeforeAutoReplyRequest),
}

impl HookEvaluationRequest {
    pub fn event_name(&self) -> &'static str {
        match self {
            Self::BeforeSend(_) => "before_send",
            Self::AfterReceipt(_) => "after_receipt",
            Self::BeforeAutoReply(_) => "before_auto_reply",
        }
    }
}

/// Event-specific terminal result returned by Gateway.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(tag = "event", content = "result", rename_all = "snake_case")]
pub enum HookEvaluationResponse {
    BeforeSend(HookBeforeSendResult),
    AfterReceipt(HookAfterReceiptResult),
    BeforeAutoReply(HookBeforeAutoReplyResult),
}

/// One daemon request on the private correlated hook lane.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct GatewayHookEvaluation {
    pub correlation_id: String,
    pub request: HookEvaluationRequest,
}

/// Structured Gateway-side failure for one correlation ID.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HookEvaluationFailure {
    pub code: String,
    pub message: String,
    #[serde(default)]
    pub retryable: bool,
}

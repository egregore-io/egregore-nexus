//! Settlement records shared by the hook decision broker and its clients.

use serde::{Deserialize, Serialize};
use typeshare::typeshare;

/// How a pending hook decision was resolved.
#[typeshare]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionResolvedBy {
    Tui,
    Lens,
    Policy,
    Timeout,
    Cancelled,
    /// The native harness resolved the question with unknown cause.
    Native,
}

impl DecisionResolvedBy {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tui => "tui",
            Self::Lens => "lens",
            Self::Policy => "policy",
            Self::Timeout => "timeout",
            Self::Cancelled => "cancelled",
            Self::Native => "native",
        }
    }
}

/// Body-free diagnostics from a native question resolution.
#[typeshare]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeResolutionEvidence {
    pub tracker_continuous: bool,
    /// Absent (or null) when the input history for the full ask-to-resolve interval is unavailable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[typeshare(serialized_as = "NullableBoolean")]
    pub key_input_after_ask: Option<bool>,
    /// Whether the native resolution reported an empty answers map; absent (or null) when it
    /// reported none (the standard `serverRequest/resolved` notification carries only IDs).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[typeshare(serialized_as = "NullableBoolean")]
    pub empty_answers: Option<bool>,
    #[typeshare(serialized_as = "number")]
    pub elapsed_ms: u64,
}

/// Settlement payload of `acp.request.settled` and its durable tombstone.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpRequestSettledEvent {
    pub request_id: String,
    pub agent_id: String,
    pub session_id: String,
    pub runtime_id: String,
    /// `settled`, `dismissed`, `expired`, or `delivery_unknown`.
    pub state: String,
    pub resolved_by: DecisionResolvedBy,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selected_option_id: Option<String>,
    #[typeshare(serialized_as = "number")]
    pub settled_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_evidence: Option<NativeResolutionEvidence>,
}

/// Conflict or detached response for an offer without a live target.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionAlreadySettled {
    pub error: String,
    pub request_id: String,
    pub state: String,
    #[typeshare(serialized_as = "DecisionResolvedBy")]
    pub resolved_by: String,
    #[typeshare(serialized_as = "number")]
    pub settled_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_evidence: Option<NativeResolutionEvidence>,
}

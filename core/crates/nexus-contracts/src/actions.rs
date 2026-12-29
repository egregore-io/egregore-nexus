//! Canonical catalog of non-message operator actions.
//!
//! Every control action that is not user chat text shares:
//! - one fixed [`NonMessageActionCode`] (aligned with `command_intents.kind`),
//! - one single `action_id` / trace ID propagated end-to-end without re-minting, and
//! - one definite [`ActionOutcome`] (`done`, `refused`, or `not_possible`) with a plain-words reason.

use serde::{Deserialize, Serialize};
use typeshare::typeshare;

use crate::ids::SessionId;

/// Maximum accepted length for a caller-supplied action/trace ID.
pub const MAX_ACTION_ID_LEN: usize = 96;

/// Closed list of operator actions that are never user chat text.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum NonMessageActionCode {
    Stop,
    Steer,
    Compact,
    Model,
    Mode,
    Clear,
    SlashCommand,
}

impl NonMessageActionCode {
    /// Every canonical non-message action code in registry order.
    pub const ALL: &'static [Self] = &[
        Self::Stop,
        Self::Steer,
        Self::Compact,
        Self::Model,
        Self::Mode,
        Self::Clear,
        Self::SlashCommand,
    ];

    /// Stable snake_case token for wire payloads, logs, and events.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stop => "stop",
            Self::Steer => "steer",
            Self::Compact => "compact",
            Self::Model => "model",
            Self::Mode => "mode",
            Self::Clear => "clear",
            Self::SlashCommand => "slash_command",
        }
    }

    /// Parse a canonical action code token.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "stop" => Some(Self::Stop),
            "steer" => Some(Self::Steer),
            "compact" => Some(Self::Compact),
            "model" => Some(Self::Model),
            "mode" => Some(Self::Mode),
            "clear" => Some(Self::Clear),
            "slash_command" => Some(Self::SlashCommand),
            _ => None,
        }
    }

    /// Primary `command_intents.kind` string for this action.
    pub const fn command_kind(self) -> &'static str {
        match self {
            Self::Stop => "harness.interrupt",
            Self::Steer => "harness.steer",
            Self::Compact => "harness.compact",
            Self::Model => "harness.model",
            Self::Mode => "harness.switch_mode",
            Self::Clear => "harness.clear",
            Self::SlashCommand => "harness.slash_command",
        }
    }

    /// Map a `command_intents.kind` string back to its non-message action code, if any.
    pub fn from_command_kind(kind: &str) -> Option<Self> {
        match kind {
            "harness.interrupt" | "harness.stop" => Some(Self::Stop),
            "harness.steer" => Some(Self::Steer),
            "harness.compact" => Some(Self::Compact),
            "harness.model" => Some(Self::Model),
            "harness.switch_mode" => Some(Self::Mode),
            "harness.clear" => Some(Self::Clear),
            "harness.slash_command" => Some(Self::SlashCommand),
            _ => None,
        }
    }

    /// Non-message actions are never rendered or injected as user chat text.
    pub const fn is_user_chat(self) -> bool {
        false
    }
}

/// Definite outcome reported for every non-message action.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ActionOutcomeStatus {
    /// The action completed or the target was already in the requested state.
    Done,
    /// The action was declined because preconditions, policy, or timing did not allow it.
    Refused,
    /// The target runtime or transport cannot perform this action.
    NotPossible,
}

impl ActionOutcomeStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Done => "done",
            Self::Refused => "refused",
            Self::NotPossible => "not_possible",
        }
    }
}

/// Unified definite answer returned for a non-message action.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ActionOutcome {
    /// Single action/trace ID preserved from caller through gateway, daemon, and adapter.
    pub action_id: String,
    /// Fixed non-message action code.
    pub code: NonMessageActionCode,
    /// Normalized slash command name (without leading `/`) when `code` is `slash_command`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_name: Option<String>,
    /// Definite result: `done`, `refused`, or `not_possible`.
    pub status: ActionOutcomeStatus,
    /// Plain-words reason explaining the outcome when helpful or required.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Resolved runtime session id when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
}

impl ActionOutcome {
    pub fn done(action_id: impl Into<String>, code: NonMessageActionCode) -> Self {
        Self {
            action_id: action_id.into(),
            code,
            command_name: None,
            status: ActionOutcomeStatus::Done,
            reason: None,
            session_id: None,
        }
    }

    pub fn refused(
        action_id: impl Into<String>,
        code: NonMessageActionCode,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            action_id: action_id.into(),
            code,
            command_name: None,
            status: ActionOutcomeStatus::Refused,
            reason: Some(reason.into()),
            session_id: None,
        }
    }

    pub fn not_possible(
        action_id: impl Into<String>,
        code: NonMessageActionCode,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            action_id: action_id.into(),
            code,
            command_name: None,
            status: ActionOutcomeStatus::NotPossible,
            reason: Some(reason.into()),
            session_id: None,
        }
    }

    pub fn with_command_name(mut self, command_name: impl Into<String>) -> Self {
        self.command_name = Some(command_name.into());
        self
    }

    pub fn with_reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = Some(reason.into());
        self
    }

    pub fn with_session(mut self, session_id: SessionId) -> Self {
        self.session_id = Some(session_id);
        self
    }
}

/// Request payload for switching a session's model without sending chat text.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ModelActionRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_session_id: Option<SessionId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<crate::ids::AgentId>,
    #[serde(default)]
    pub name: String,
    pub model_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
}

/// Request payload for clearing a session's conversation context without sending chat text.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ClearActionRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_session_id: Option<SessionId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<crate::ids::AgentId>,
    #[serde(default)]
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
}

/// Request payload for invoking a named slash command as a structured non-message action.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SlashCommandActionRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_session_id: Option<SessionId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<crate::ids::AgentId>,
    #[serde(default)]
    pub name: String,
    pub command_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
}

/// Validate and trim a caller-supplied action/trace ID.
///
/// Accepts non-empty ASCII strings up to [`MAX_ACTION_ID_LEN`] bytes composed of
/// letters, digits, `.`, `_`, `:`, or `-`.
pub fn normalize_action_id(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_ACTION_ID_LEN {
        return None;
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
    {
        return None;
    }
    Some(trimmed.to_string())
}

/// Extract the single action/trace ID from a JSON params object, preferring `actionId`/`action_id`
/// and falling back to `traceId`/`trace_id`.
pub fn extract_action_id_from_params(params: &serde_json::Value) -> Option<String> {
    for key in ["actionId", "action_id", "traceId", "trace_id"] {
        if let Some(id) = normalize_action_id(params.get(key).and_then(serde_json::Value::as_str)) {
            return Some(id);
        }
    }
    None
}

/// Preserve a valid caller-supplied action/trace ID, generating one via `fallback` only when absent.
pub fn resolve_action_id(raw: Option<&str>, fallback: impl FnOnce() -> String) -> String {
    normalize_action_id(raw).unwrap_or_else(fallback)
}

/// Normalize a slash command name by stripping a leading `/` and taking the first token.
pub fn normalize_slash_command_name(raw: &str) -> Option<String> {
    let first = raw.trim().split_whitespace().next()?;
    let stripped = first.strip_prefix('/').unwrap_or(first).trim();
    if stripped.is_empty()
        || !stripped
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b':'))
    {
        return None;
    }
    Some(stripped.to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn action_codes_cover_all_non_message_kinds_and_never_mark_user_chat() {
        let expected = [
            (NonMessageActionCode::Stop, "stop", "harness.interrupt"),
            (NonMessageActionCode::Steer, "steer", "harness.steer"),
            (NonMessageActionCode::Compact, "compact", "harness.compact"),
            (NonMessageActionCode::Model, "model", "harness.model"),
            (NonMessageActionCode::Mode, "mode", "harness.switch_mode"),
            (NonMessageActionCode::Clear, "clear", "harness.clear"),
            (
                NonMessageActionCode::SlashCommand,
                "slash_command",
                "harness.slash_command",
            ),
        ];
        assert_eq!(NonMessageActionCode::ALL.len(), expected.len());
        for (code, wire, kind) in expected {
            assert_eq!(code.as_str(), wire);
            assert_eq!(NonMessageActionCode::parse(wire), Some(code));
            assert_eq!(code.command_kind(), kind);
            assert_eq!(NonMessageActionCode::from_command_kind(kind), Some(code));
            assert!(!code.is_user_chat());
            let json = serde_json::to_string(&code).unwrap();
            assert_eq!(json, format!("\"{wire}\""));
            assert_eq!(
                serde_json::from_str::<NonMessageActionCode>(&json).unwrap(),
                code
            );
        }
        assert_eq!(
            NonMessageActionCode::from_command_kind("harness.stop"),
            Some(NonMessageActionCode::Stop)
        );
        assert_eq!(
            NonMessageActionCode::from_command_kind("harness.prompt"),
            None
        );
    }

    #[test]
    fn action_outcomes_roundtrip_all_three_statuses() {
        let done = ActionOutcome::done("tr_action_1", NonMessageActionCode::Stop)
            .with_session(SessionId("s_one".into()));
        let refused = ActionOutcome::refused(
            "tr_action_2",
            NonMessageActionCode::Steer,
            "No active turn to steer.",
        );
        let not_possible = ActionOutcome::not_possible(
            "tr_action_3",
            NonMessageActionCode::SlashCommand,
            "This session transport cannot run /status.",
        )
        .with_command_name("status");

        for (outcome, expected_status) in [
            (&done, "done"),
            (&refused, "refused"),
            (&not_possible, "not_possible"),
        ] {
            let value = serde_json::to_value(outcome).unwrap();
            assert_eq!(value["status"], expected_status);
            assert_eq!(value["actionId"], outcome.action_id);
            let decoded: ActionOutcome = serde_json::from_value(value).unwrap();
            assert_eq!(&decoded, outcome);
        }
        assert_eq!(not_possible.command_name.as_deref(), Some("status"));
    }

    #[test]
    fn action_id_helpers_preserve_valid_ids_and_reject_invalid_values() {
        assert_eq!(
            normalize_action_id(Some("  tr_caller_01  ")),
            Some("tr_caller_01".into())
        );
        assert_eq!(normalize_action_id(Some("")), None);
        assert_eq!(normalize_action_id(Some("bad id with spaces")), None);
        assert_eq!(
            normalize_action_id(Some(&"a".repeat(MAX_ACTION_ID_LEN + 1))),
            None
        );

        assert_eq!(
            resolve_action_id(Some("tr_existing"), || "tr_generated".into()),
            "tr_existing"
        );
        assert_eq!(
            resolve_action_id(None, || "tr_generated".into()),
            "tr_generated"
        );

        let params = serde_json::json!({ "actionId": "tr_pref", "traceId": "tr_other" });
        assert_eq!(
            extract_action_id_from_params(&params),
            Some("tr_pref".into())
        );
        let trace_only = serde_json::json!({ "trace_id": "tr_snake" });
        assert_eq!(
            extract_action_id_from_params(&trace_only),
            Some("tr_snake".into())
        );
    }

    #[test]
    fn normalize_slash_command_name_strips_prefix_and_args() {
        assert_eq!(
            normalize_slash_command_name("/Compact now"),
            Some("compact".into())
        );
        assert_eq!(
            normalize_slash_command_name("model gpt-5"),
            Some("model".into())
        );
        assert_eq!(normalize_slash_command_name("   /  "), None);
        assert_eq!(normalize_slash_command_name("/bad!cmd"), None);
    }
}

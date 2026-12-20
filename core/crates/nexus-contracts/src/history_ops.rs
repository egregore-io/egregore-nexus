//! Shared session history operations (`session/fork`, `_nexus/session/fork`, `_nexus/session/rewind`)
//! and per-harness capability flags (T-529).
//!
//! Standard ACP defines `session/fork` (with `capabilities.session.fork = {}`). Nexus supports
//! both the standard `session/fork` method and the `_nexus/session/fork` alias, plus
//! `_nexus/session/rewind` which always forks (non-destructive; original session remains untouched
//! and resumable).

use serde::{Deserialize, Serialize};

/// Standard ACP session fork method name.
pub const SESSION_FORK: &str = "session/fork";
/// Nexus-prefixed alias for `session/fork`.
pub const NEXUS_SESSION_FORK: &str = "_nexus/session/fork";
/// Nexus-prefixed rewind method name. Rewind always forks; nothing is deleted.
pub const NEXUS_SESSION_REWIND: &str = "_nexus/session/rewind";

/// Granularity at which a harness can cut a conversation during fork or rewind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HistoryGranularity {
    Message,
    Turn,
}

/// Per-harness history capabilities exposed via `agent.acp.state` / Gateway `/config` & `/models`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoryCapabilities {
    pub can_fork: bool,
    pub can_rewind: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rewind_reason: Option<String>,
    pub restores_files: bool,
    pub granularity: HistoryGranularity,
    /// True when rewind operates in place (e.g. headed `agy` `/rewind` screen driver) rather than
    /// producing a resumable sibling native session.
    #[serde(default)]
    pub rewind_in_place: bool,
}

impl HistoryCapabilities {
    /// Canonical per-harness capability matrix (T-529 v7).
    pub fn for_harness(harness: &str, headed: bool) -> Self {
        let normalized = harness.trim().to_ascii_lowercase();
        match normalized.as_str() {
            "claude" | "claude-code" => Self {
                can_fork: true,
                can_rewind: true,
                fork_reason: None,
                rewind_reason: None,
                restores_files: false, // v1 is warn-only; files stay as they are
                granularity: HistoryGranularity::Turn,
                rewind_in_place: false,
            },
            "codex" => Self {
                can_fork: true,
                can_rewind: true,
                fork_reason: None,
                rewind_reason: None,
                restores_files: false,
                granularity: HistoryGranularity::Turn,
                rewind_in_place: false,
            },
            "opencode" => Self {
                can_fork: true,
                can_rewind: true,
                fork_reason: None,
                rewind_reason: None,
                restores_files: false,
                granularity: HistoryGranularity::Message,
                rewind_in_place: false,
            },
            "agy" | "antigravity" => {
                if headed {
                    Self {
                        can_fork: false,
                        can_rewind: true,
                        fork_reason: Some(
                            "Antigravity can't branch from a message yet".to_string(),
                        ),
                        rewind_reason: None,
                        restores_files: false,
                        granularity: HistoryGranularity::Turn,
                        rewind_in_place: true,
                    }
                } else {
                    Self {
                        can_fork: false,
                        can_rewind: false,
                        fork_reason: Some(
                            "Antigravity can't branch from a message yet".to_string(),
                        ),
                        rewind_reason: Some(
                            "Antigravity headless ACP doesn't support rewind yet".to_string(),
                        ),
                        restores_files: false,
                        granularity: HistoryGranularity::Turn,
                        rewind_in_place: false,
                    }
                }
            }
            _ => Self {
                can_fork: false,
                can_rewind: false,
                fork_reason: Some(
                    "This harness doesn't support history actions yet".to_string(),
                ),
                rewind_reason: Some(
                    "This harness doesn't support history actions yet".to_string(),
                ),
                restores_files: false,
                granularity: HistoryGranularity::Turn,
                rewind_in_place: false,
            },
        }
    }

    /// Advertised ACP method names for this capability profile.
    pub fn advertised_methods(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        if self.can_fork {
            out.push(SESSION_FORK);
            out.push(NEXUS_SESSION_FORK);
        }
        if self.can_rewind {
            out.push(NEXUS_SESSION_REWIND);
        }
        out
    }
}

/// Parameters for `session/fork` and `_nexus/session/fork`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionForkParams {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_ordinal: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
}

/// Parameters for `_nexus/session/rewind` (which always forks unless harness is in-place agy).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionRewindParams {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_ordinal: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_prompt_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steps_from_newest: Option<u64>,
    #[serde(default)]
    pub context_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Result returned by `session/fork`, `_nexus/session/fork`, and `_nexus/session/rewind`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionHistoryResult {
    /// New forked session ID (or same session ID if `in_place == true` for headed agy).
    pub session_id: String,
    pub agent_id: String,
    pub agent_name: String,
    pub parent_session_id: String,
    pub fork_kind: String,
    pub harness: String,
    pub original_preserved: bool,
    pub in_place: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_native_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_ordinal: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capability_matrix_matches_history_ops_contract() {
        let claude = HistoryCapabilities::for_harness("claude", true);
        assert!(claude.can_fork && claude.can_rewind);
        assert_eq!(
            claude.advertised_methods(),
            vec![SESSION_FORK, NEXUS_SESSION_FORK, NEXUS_SESSION_REWIND]
        );

        let codex = HistoryCapabilities::for_harness("codex", false);
        assert!(codex.can_fork && codex.can_rewind);

        let opencode = HistoryCapabilities::for_harness("opencode", true);
        assert!(opencode.can_fork && opencode.can_rewind);
        assert_eq!(opencode.granularity, HistoryGranularity::Message);

        let agy_headed = HistoryCapabilities::for_harness("agy", true);
        assert!(!agy_headed.can_fork);
        assert!(agy_headed.can_rewind);
        assert!(agy_headed.rewind_in_place);
        assert!(agy_headed.fork_reason.is_some());
        assert_eq!(agy_headed.advertised_methods(), vec![NEXUS_SESSION_REWIND]);

        let agy_headless = HistoryCapabilities::for_harness("agy", false);
        assert!(!agy_headless.can_fork && !agy_headless.can_rewind);
        assert!(agy_headless.advertised_methods().is_empty());

        let hermes = HistoryCapabilities::for_harness("hermes", true);
        assert!(!hermes.can_fork && !hermes.can_rewind);
    }
}

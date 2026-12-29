//! Shared session background-task operations (`_nexus/session/background_task`,
//! `_nexus/session/background_tasks/list`, `_nexus/session/background_tasks/foreground`,
//! `_nexus/session/background_tasks/stop`) and per-harness capability flags (T-1698).
//!
//! Harnesses without native backgrounding support fail closed: capabilities declare `false`
//! with an explicit reason, methods are omitted from `methods[]`, and direct calls are rejected.

use serde::{Deserialize, Serialize};

use crate::agents::RuntimeSubagentSummary;

/// Send the active foreground tool call / task to the background natively (e.g. PTY Ctrl+B).
pub const NEXUS_SESSION_BACKGROUND_TASK: &str = "_nexus/session/background_task";
/// List live background tasks and subagents tracked for a bound runtime.
pub const NEXUS_SESSION_BACKGROUND_TASKS_LIST: &str = "_nexus/session/background_tasks/list";
/// Foreground / attach to a running background task (only when natively supported).
pub const NEXUS_SESSION_BACKGROUND_TASKS_FOREGROUND: &str =
    "_nexus/session/background_tasks/foreground";
/// Stop a specific running background task by id (only when natively supported).
pub const NEXUS_SESSION_BACKGROUND_TASKS_STOP: &str = "_nexus/session/background_tasks/stop";

/// Per-harness background-task capabilities exposed via `agent.acp.state` / Gateway `/acp` & `/models`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundTaskCapabilities {
    /// Can send the currently running foreground tool call or task to the background natively.
    pub can_background: bool,
    /// Can list live background tasks/subagents tracked for this runtime.
    pub can_list: bool,
    /// Can foreground/attach to a running background task programmatically.
    pub can_foreground: bool,
    /// Can stop a specific running background task by id without cancelling the main turn.
    pub can_stop: bool,
    /// Explicit human-readable reason when `can_background` is false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_reason: Option<String>,
    /// Explicit human-readable reason when `can_foreground` is false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub foreground_reason: Option<String>,
    /// Explicit human-readable reason when `can_stop` is false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
}

impl BackgroundTaskCapabilities {
    /// Canonical per-harness capability matrix (T-1698).
    ///
    /// Verified directly against each harness's native CLI/TUI keybindings and ACP/app-server
    /// protocols. Never fakes support on harnesses or transports that lack a native mechanism.
    pub fn for_harness(harness: &str, headed: bool) -> Self {
        let normalized = harness.trim().to_ascii_lowercase();
        match normalized.as_str() {
            "claude" | "claude-code" => {
                if headed {
                    Self {
                        can_background: true,
                        can_list: true,
                        can_foreground: false,
                        can_stop: false,
                        background_reason: None,
                        foreground_reason: Some(
                            "Claude Code headed TUI has no programmatic foreground control"
                                .to_string(),
                        ),
                        stop_reason: Some(
                            "Claude Code headed TUI has no programmatic stop-by-task-id control"
                                .to_string(),
                        ),
                    }
                } else {
                    Self {
                        can_background: false,
                        can_list: true,
                        can_foreground: false,
                        can_stop: false,
                        background_reason: Some(
                            "Claude Code headless ACP does not expose a background-running-task RPC yet"
                                .to_string(),
                        ),
                        foreground_reason: Some(
                            "Claude Code headless ACP does not support foregrounding background tasks"
                                .to_string(),
                        ),
                        stop_reason: Some(
                            "Claude Code headless ACP stop-task requires negotiated async-task support"
                                .to_string(),
                        ),
                    }
                }
            }
            "agy" | "antigravity" => {
                if headed {
                    Self {
                        can_background: true,
                        can_list: true,
                        can_foreground: false,
                        can_stop: false,
                        background_reason: None,
                        foreground_reason: Some(
                            "Antigravity headed TUI has no programmatic foreground control"
                                .to_string(),
                        ),
                        stop_reason: Some(
                            "Antigravity headed TUI has no programmatic stop-by-task-id control"
                                .to_string(),
                        ),
                    }
                } else {
                    Self {
                        can_background: false,
                        can_list: true,
                        can_foreground: false,
                        can_stop: false,
                        background_reason: Some(
                            "Antigravity headless ACP does not expose a background-running-task RPC"
                                .to_string(),
                        ),
                        foreground_reason: Some(
                            "Antigravity headless ACP does not support foregrounding background tasks"
                                .to_string(),
                        ),
                        stop_reason: Some(
                            "Antigravity headless ACP does not expose a stop-background-task RPC"
                                .to_string(),
                        ),
                    }
                }
            }
            "codex" => Self {
                can_background: false,
                can_list: true,
                can_foreground: false,
                can_stop: false,
                background_reason: Some(
                    "Codex does not natively support backgrounding a running foreground tool call"
                        .to_string(),
                ),
                foreground_reason: Some(
                    "Codex does not support foregrounding background tasks".to_string(),
                ),
                stop_reason: Some(
                    "Codex does not expose a per-task background stop RPC for agent tool calls"
                        .to_string(),
                ),
            },
            "opencode" => Self {
                can_background: false,
                can_list: true,
                can_foreground: false,
                can_stop: false,
                background_reason: Some(
                    "OpenCode does not natively support backgrounding a running foreground command"
                        .to_string(),
                ),
                foreground_reason: Some(
                    "OpenCode does not support foregrounding background tasks".to_string(),
                ),
                stop_reason: Some(
                    "OpenCode does not expose a per-task background stop RPC".to_string(),
                ),
            },
            "hermes" => Self {
                can_background: false,
                can_list: true,
                can_foreground: false,
                can_stop: false,
                background_reason: Some(
                    "Hermes does not natively support detaching an active foreground tool call to the background"
                        .to_string(),
                ),
                foreground_reason: Some(
                    "Hermes does not support foregrounding background tasks".to_string(),
                ),
                stop_reason: Some(
                    "Hermes does not expose a per-task background stop RPC".to_string(),
                ),
            },
            "pi" => Self {
                can_background: false,
                can_list: false,
                can_foreground: false,
                can_stop: false,
                background_reason: Some(
                    "Pi intentionally omits built-in background task management".to_string(),
                ),
                foreground_reason: Some(
                    "Pi intentionally omits built-in background task management".to_string(),
                ),
                stop_reason: Some(
                    "Pi intentionally omits built-in background task management".to_string(),
                ),
            },
            _ => Self {
                can_background: false,
                can_list: false,
                can_foreground: false,
                can_stop: false,
                background_reason: Some(
                    "This harness does not support backgrounding active tasks".to_string(),
                ),
                foreground_reason: Some(
                    "This harness does not support foregrounding background tasks".to_string(),
                ),
                stop_reason: Some(
                    "This harness does not support stopping individual background tasks"
                        .to_string(),
                ),
            },
        }
    }

    /// ACP method names that should be advertised in `agent.acp.state.methods`.
    pub fn advertised_methods(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        if self.can_background {
            out.push(NEXUS_SESSION_BACKGROUND_TASK);
        }
        if self.can_list {
            out.push(NEXUS_SESSION_BACKGROUND_TASKS_LIST);
        }
        if self.can_foreground {
            out.push(NEXUS_SESSION_BACKGROUND_TASKS_FOREGROUND);
        }
        if self.can_stop {
            out.push(NEXUS_SESSION_BACKGROUND_TASKS_STOP);
        }
        out
    }
}

/// Parameters for `_nexus/session/background_task`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundTaskParams {
    pub session_id: String,
    /// Optional running tool-call id for harnesses that support per-tool targeting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
}

/// Result for `_nexus/session/background_task`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundTaskResult {
    /// `"sent"` when the native background control was delivered; `"not_sent"` when no active turn
    /// or backgroundable task was running.
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Parameters for `_nexus/session/background_tasks/list`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundTasksListParams {
    pub session_id: String,
}

/// Result for `_nexus/session/background_tasks/list`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundTasksListResult {
    pub tasks: Vec<RuntimeSubagentSummary>,
    pub capabilities: BackgroundTaskCapabilities,
}

/// Parameters for `_nexus/session/background_tasks/foreground` and
/// `_nexus/session/background_tasks/stop`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundTaskActionParams {
    pub session_id: String,
    pub task_id: String,
}

/// Result for `_nexus/session/background_tasks/foreground` and
/// `_nexus/session/background_tasks/stop`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundTaskActionResult {
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capability_matrix_matches_verified_native_support() {
        let claude_headed = BackgroundTaskCapabilities::for_harness("claude", true);
        assert!(claude_headed.can_background);
        assert!(claude_headed.can_list);
        assert!(!claude_headed.can_foreground);
        assert!(!claude_headed.can_stop);
        assert_eq!(
            claude_headed.advertised_methods(),
            vec![
                NEXUS_SESSION_BACKGROUND_TASK,
                NEXUS_SESSION_BACKGROUND_TASKS_LIST
            ]
        );

        let claude_acp = BackgroundTaskCapabilities::for_harness("claude", false);
        assert!(!claude_acp.can_background);
        assert!(claude_acp.can_list);
        assert_eq!(
            claude_acp.advertised_methods(),
            vec![NEXUS_SESSION_BACKGROUND_TASKS_LIST]
        );

        let agy_headed = BackgroundTaskCapabilities::for_harness("agy", true);
        assert!(agy_headed.can_background);
        assert!(agy_headed.can_list);
        assert_eq!(
            agy_headed.advertised_methods(),
            vec![
                NEXUS_SESSION_BACKGROUND_TASK,
                NEXUS_SESSION_BACKGROUND_TASKS_LIST
            ]
        );

        let agy_acp = BackgroundTaskCapabilities::for_harness("antigravity", false);
        assert!(!agy_acp.can_background);
        assert!(agy_acp.can_list);

        for unsupported in ["codex", "opencode", "hermes"] {
            for headed in [true, false] {
                let caps = BackgroundTaskCapabilities::for_harness(unsupported, headed);
                assert!(!caps.can_background, "{unsupported} headed={headed}");
                assert!(caps.can_list, "{unsupported} headed={headed}");
                assert!(!caps.can_foreground, "{unsupported} headed={headed}");
                assert!(!caps.can_stop, "{unsupported} headed={headed}");
                assert!(caps.background_reason.is_some());
                assert_eq!(
                    caps.advertised_methods(),
                    vec![NEXUS_SESSION_BACKGROUND_TASKS_LIST]
                );
            }
        }

        for none in ["pi", "unknown-harness"] {
            let caps = BackgroundTaskCapabilities::for_harness(none, true);
            assert!(!caps.can_background);
            assert!(!caps.can_list);
            assert!(caps.advertised_methods().is_empty());
        }
    }

    #[test]
    fn params_and_results_roundtrip_camel_case() {
        let req = BackgroundTaskParams {
            session_id: "s_1".into(),
            tool_call_id: Some("tc_42".into()),
        };
        let v = serde_json::to_value(&req).unwrap();
        assert_eq!(v["sessionId"], "s_1");
        assert_eq!(v["toolCallId"], "tc_42");
        assert_eq!(
            serde_json::from_value::<BackgroundTaskParams>(v).unwrap(),
            req
        );

        let res = BackgroundTaskResult {
            outcome: "sent".into(),
            reason: None,
        };
        let rv = serde_json::to_value(&res).unwrap();
        assert_eq!(rv["outcome"], "sent");
        assert!(rv.get("reason").is_none());
        assert_eq!(
            serde_json::from_value::<BackgroundTaskResult>(rv).unwrap(),
            res
        );
    }
}

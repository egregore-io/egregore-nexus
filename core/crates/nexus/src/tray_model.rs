//! Platform-neutral state model, event-driven roster parser, Menu B builder, and Quit B state
//! machine for the native Nexus tray service (`nexus-tray`).
//!
//! Kept free of OS UI dependencies so every rule is unit-tested on Linux, macOS, and Windows and
//! can later be hosted by Windows (`Shell_NotifyIconW`), Linux (`StatusNotifierItem`), or macOS
//! (`NSStatusItem`).

use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub const MAX_MENU_NEEDS_YOU_ITEMS: usize = 3;
pub const MAX_QUIT_DIALOG_AGENTS: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrayIconState {
    Rest,
    Work,
    Need,
    Off,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DaemonRunState {
    Stopped,
    Starting,
    Running,
    Restarting,
    Failed,
}

impl DaemonRunState {
    pub fn is_running(self) -> bool {
        matches!(self, Self::Running)
    }

    pub fn is_starting(self) -> bool {
        matches!(self, Self::Starting | Self::Restarting)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkingAgent {
    pub agent_id: String,
    pub session_id: Option<String>,
    pub name: String,
    pub current_work: Option<String>,
}

impl WorkingAgent {
    pub fn display_line(&self) -> String {
        match self.current_work.as_deref().map(str::trim) {
            Some(work) if !work.is_empty() => {
                format!("{} — {}", self.name, truncate_label(work, 48))
            }
            _ => self.name.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NeedsYouItem {
    pub agent_id: String,
    pub session_id: Option<String>,
    pub name: String,
    pub decision_id: Option<String>,
    pub title: Option<String>,
    pub kind: Option<String>,
}

impl NeedsYouItem {
    pub fn menu_label(&self) -> String {
        match self.title.as_deref().map(str::trim) {
            Some(title) if !title.is_empty() => {
                if title
                    .to_ascii_lowercase()
                    .starts_with(&self.name.to_ascii_lowercase())
                {
                    truncate_label(title, 64)
                } else {
                    truncate_label(&format!("{} asks {}", self.name, title), 64)
                }
            }
            _ => truncate_label(&format!("{} needs your answer", self.name), 64),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RosterSnapshot {
    pub working_agents: Vec<WorkingAgent>,
    pub needs_you: Vec<NeedsYouItem>,
    pub online_agents: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraySnapshot {
    pub daemon_state: DaemonRunState,
    pub activity_known: bool,
    pub working_agents: Vec<WorkingAgent>,
    pub needs_you: Vec<NeedsYouItem>,
    pub quit_when_done: bool,
}

impl Default for TraySnapshot {
    fn default() -> Self {
        Self {
            daemon_state: DaemonRunState::Stopped,
            activity_known: false,
            working_agents: Vec::new(),
            needs_you: Vec::new(),
            quit_when_done: false,
        }
    }
}

impl TraySnapshot {
    pub fn icon_state(&self) -> TrayIconState {
        if !self.daemon_state.is_running() {
            return TrayIconState::Off;
        }
        if !self.needs_you.is_empty() {
            return TrayIconState::Need;
        }
        if !self.working_agents.is_empty() {
            return TrayIconState::Work;
        }
        TrayIconState::Rest
    }

    pub fn tooltip(&self) -> String {
        if !self.daemon_state.is_running() {
            if self.daemon_state.is_starting() {
                return "Nexus is starting".into();
            }
            return "Nexus is not running".into();
        }
        if !self.needs_you.is_empty() {
            return "Something needs you".into();
        }
        if !self.working_agents.is_empty() {
            let n = self.working_agents.len();
            return if n == 1 {
                "Nexus is running, 1 agent working".into()
            } else {
                format!("Nexus is running, {n} agents working")
            };
        }
        "Nexus is running".into()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "target", rename_all = "snake_case")]
pub enum LensOpenTarget {
    Focus,
    Agent {
        agent_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
        name: String,
    },
    NeedsYou {
        agent_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
        name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        decision_id: Option<String>,
    },
    NeedsYouAll,
    Logs,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrayAction {
    OpenLens(LensOpenTarget),
    StartNexus,
    RestartNexus,
    ShowLogs,
    RequestQuit,
    QuitNow,
    CancelDeferredQuit,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrayMenuItem {
    Action {
        label: String,
        action: TrayAction,
        default_item: bool,
    },
    Label {
        label: String,
    },
    Submenu {
        label: String,
        items: Vec<TrayMenuItem>,
    },
    Separator,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuitPrompt {
    pub title: String,
    pub body: String,
    pub agent_lines: Vec<String>,
    pub overflow_line: Option<String>,
    pub keep_label: &'static str,
    pub wait_label: &'static str,
    pub quit_now_label: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuitDecision {
    QuitImmediately,
    Prompt(QuitPrompt),
}

/// Parse a real `agents.roster` daemon IPC result object into working local agents and open
/// agent questions (`Needs you` — strictly Nexus agent questions & permissions, no tickets).
///
/// Agents that are paused, in `waiting` presence, or have open questions are excluded from
/// `working_agents` so `"Quit when they are done"` terminates reliably once active turns finish.
pub fn parse_roster_snapshot(result: &Value) -> Option<RosterSnapshot> {
    let agents = result.get("agents")?.as_array()?;
    let mut working_agents = Vec::new();
    let mut needs_you = Vec::new();
    let mut online_agents = 0usize;

    for entry in agents {
        let Some(obj) = entry.as_object() else {
            continue;
        };
        let kind = obj
            .get("kind")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        if kind != "agent" {
            continue;
        }
        let computer = obj
            .get("computer")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        if !computer.is_empty() && computer != "local" {
            continue;
        }
        let has_remote_node = obj
            .get("computerName")
            .or_else(|| obj.get("node"))
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty());
        if has_remote_node {
            continue;
        }
        if obj.get("active").and_then(Value::as_bool) == Some(false) {
            continue;
        }
        let presence = obj
            .get("presence")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        if presence == "offline" {
            continue;
        }

        let agent_id = obj
            .get("agentId")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim()
            .to_string();
        let session_id = obj
            .get("sessionId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let name = obj
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| agent_id.clone());
        let current_work = obj
            .get("currentWork")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);

        online_agents += 1;

        let open_questions = obj
            .get("openQuestions")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let has_open_question = !open_questions.is_empty();
        for q in &open_questions {
            let decision_id = q
                .get("decisionId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let title = q
                .get("title")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let q_kind = q
                .get("kind")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            needs_you.push(NeedsYouItem {
                agent_id: agent_id.clone(),
                session_id: session_id.clone(),
                name: name.clone(),
                decision_id,
                title,
                kind: q_kind,
            });
        }

        let paused = obj.get("paused").and_then(Value::as_bool) == Some(true);
        let waiting = presence == "waiting" || has_open_question || paused;
        let turn_active = obj.get("turnActive").and_then(Value::as_bool) == Some(true);
        let bg_tasks = obj
            .get("backgroundTasks")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let actively_working = !waiting
            && (presence == "busy" || presence == "working" || turn_active || bg_tasks > 0);
        if actively_working {
            working_agents.push(WorkingAgent {
                agent_id,
                session_id,
                name,
                current_work,
            });
        }
    }

    Some(RosterSnapshot {
        working_agents,
        needs_you,
        online_agents,
    })
}

/// Build the native tray menu for the current daemon and roster snapshot.
pub fn build_menu(snapshot: &TraySnapshot) -> Vec<TrayMenuItem> {
    let mut items = Vec::new();
    items.push(TrayMenuItem::Action {
        label: "Open Lens".into(),
        action: TrayAction::OpenLens(LensOpenTarget::Focus),
        default_item: true,
    });
    items.push(TrayMenuItem::Separator);

    if !snapshot.daemon_state.is_running() {
        let status_label = if snapshot.daemon_state.is_starting() {
            "Nexus is starting"
        } else {
            "Nexus is not running"
        };
        items.push(TrayMenuItem::Label {
            label: status_label.into(),
        });
        items.push(TrayMenuItem::Action {
            label: "Start Nexus".into(),
            action: TrayAction::StartNexus,
            default_item: false,
        });
        items.push(TrayMenuItem::Action {
            label: "Show the logs".into(),
            action: TrayAction::ShowLogs,
            default_item: false,
        });
        return items;
    }

    if !snapshot.needs_you.is_empty() {
        items.push(TrayMenuItem::Label {
            label: "Needs you".into(),
        });
        for item in snapshot.needs_you.iter().take(MAX_MENU_NEEDS_YOU_ITEMS) {
            items.push(TrayMenuItem::Action {
                label: item.menu_label(),
                action: TrayAction::OpenLens(LensOpenTarget::NeedsYou {
                    agent_id: item.agent_id.clone(),
                    session_id: item.session_id.clone(),
                    name: item.name.clone(),
                    decision_id: item.decision_id.clone(),
                }),
                default_item: false,
            });
        }
        if snapshot.needs_you.len() > MAX_MENU_NEEDS_YOU_ITEMS {
            items.push(TrayMenuItem::Action {
                label: "Show all".into(),
                action: TrayAction::OpenLens(LensOpenTarget::NeedsYouAll),
                default_item: false,
            });
        }
        items.push(TrayMenuItem::Separator);
    }

    if !snapshot.working_agents.is_empty() {
        let count = snapshot.working_agents.len();
        let label = if count == 1 {
            "1 agent working".into()
        } else {
            format!("{count} agents working")
        };
        let sub_items = snapshot
            .working_agents
            .iter()
            .map(|agent| TrayMenuItem::Action {
                label: agent.display_line(),
                action: TrayAction::OpenLens(LensOpenTarget::Agent {
                    agent_id: agent.agent_id.clone(),
                    session_id: agent.session_id.clone(),
                    name: agent.name.clone(),
                }),
                default_item: false,
            })
            .collect();
        items.push(TrayMenuItem::Submenu {
            label,
            items: sub_items,
        });
    }

    items.push(TrayMenuItem::Submenu {
        label: "Nexus is running".into(),
        items: vec![
            TrayMenuItem::Action {
                label: "Restart Nexus\u{2026}".into(),
                action: TrayAction::RestartNexus,
                default_item: false,
            },
            TrayMenuItem::Action {
                label: "Show the logs".into(),
                action: TrayAction::ShowLogs,
                default_item: false,
            },
        ],
    });

    items.push(TrayMenuItem::Separator);
    if snapshot.quit_when_done {
        items.push(TrayMenuItem::Label {
            label: "Quitting when agents finish\u{2026}".into(),
        });
        items.push(TrayMenuItem::Action {
            label: "Cancel quit".into(),
            action: TrayAction::CancelDeferredQuit,
            default_item: false,
        });
        items.push(TrayMenuItem::Action {
            label: "Quit now".into(),
            action: TrayAction::QuitNow,
            default_item: false,
        });
    } else {
        items.push(TrayMenuItem::Action {
            label: "Quit Nexus".into(),
            action: TrayAction::RequestQuit,
            default_item: false,
        });
    }
    items
}

/// Evaluate Quit B confirmation requirements.
pub fn evaluate_quit_request(snapshot: &TraySnapshot) -> QuitDecision {
    if !snapshot.daemon_state.is_running() && !snapshot.daemon_state.is_starting() {
        return QuitDecision::QuitImmediately;
    }
    if snapshot.activity_known && snapshot.working_agents.is_empty() {
        return QuitDecision::QuitImmediately;
    }
    if !snapshot.activity_known {
        return QuitDecision::Prompt(QuitPrompt {
            title: "Could not verify whether agents are still working".into(),
            body: "Nexus did not respond in time. If you quit it now, any running agents stop in the middle of their work.".into(),
            agent_lines: Vec::new(),
            overflow_line: None,
            keep_label: "Keep Nexus running",
            wait_label: "Quit when they are done",
            quit_now_label: "Quit now",
        });
    }

    let count = snapshot.working_agents.len();
    let title = if count == 1 {
        "1 agent is still working".into()
    } else {
        format!("{count} agents are still working")
    };
    let body = if count == 1 {
        "Nexus runs it. If you quit it now, it stops in the middle of its work.".into()
    } else {
        "Nexus runs them. If you quit it now, they stop in the middle of their work.".into()
    };
    let agent_lines: Vec<String> = snapshot
        .working_agents
        .iter()
        .take(MAX_QUIT_DIALOG_AGENTS)
        .map(WorkingAgent::display_line)
        .collect();
    let overflow_line = if count > MAX_QUIT_DIALOG_AGENTS {
        Some(format!("and {} more", count - MAX_QUIT_DIALOG_AGENTS))
    } else {
        None
    };

    QuitDecision::Prompt(QuitPrompt {
        title,
        body,
        agent_lines,
        overflow_line,
        keep_label: "Keep Nexus running",
        wait_label: "Quit when they are done",
        quit_now_label: "Quit now",
    })
}

/// Returns `true` when `"Quit when they are done"` is armed and no active non-waiting agent is
/// working any longer.
pub fn should_complete_deferred_quit(snapshot: &TraySnapshot) -> bool {
    if !snapshot.quit_when_done {
        return false;
    }
    if !snapshot.daemon_state.is_running() && !snapshot.daemon_state.is_starting() {
        return true;
    }
    snapshot.activity_known && snapshot.working_agents.is_empty()
}

/// Return the embedded Windows multi-size `.ico` bytes (16–64px) for the requested state and
/// taskbar theme (`light_taskbar = true` means light taskbar background -> dark mark).
pub fn embedded_ico_bytes(state: TrayIconState, light_taskbar: bool) -> &'static [u8] {
    match (state, light_taskbar) {
        (TrayIconState::Rest, false) => include_bytes!("../assets/tray/rest-dark-bar.ico"),
        (TrayIconState::Rest, true) => include_bytes!("../assets/tray/rest-light-bar.ico"),
        (TrayIconState::Work, false) => include_bytes!("../assets/tray/work-dark-bar.ico"),
        (TrayIconState::Work, true) => include_bytes!("../assets/tray/work-light-bar.ico"),
        (TrayIconState::Need, false) => include_bytes!("../assets/tray/need-dark-bar.ico"),
        (TrayIconState::Need, true) => include_bytes!("../assets/tray/need-light-bar.ico"),
        (TrayIconState::Off, false) => include_bytes!("../assets/tray/off-dark-bar.ico"),
        (TrayIconState::Off, true) => include_bytes!("../assets/tray/off-light-bar.ico"),
    }
}

/// Parse a raw `.ico` file (`ICONDIR` + 16-byte `ICONDIRENTRY` table) and return the image payload
/// slice (PNG or BMP-DIB) whose width best matches `target_px` (preferring exact match or smallest
/// frame `>= target_px`, then highest bit depth).
pub fn select_ico_frame(ico_bytes: &[u8], target_px: u32) -> Option<&[u8]> {
    if ico_bytes.len() < 6 {
        return None;
    }
    let reserved = u16::from_le_bytes([ico_bytes[0], ico_bytes[1]]);
    let ico_type = u16::from_le_bytes([ico_bytes[2], ico_bytes[3]]);
    let count = u16::from_le_bytes([ico_bytes[4], ico_bytes[5]]) as usize;
    if reserved != 0 || ico_type != 1 || count == 0 {
        return None;
    }
    let dir_end = 6usize.checked_add(count.checked_mul(16)?)?;
    if ico_bytes.len() < dir_end {
        return None;
    }

    let mut best_slice: Option<&[u8]> = None;
    let mut best_key: Option<(u8, u32, std::cmp::Reverse<u16>)> = None;

    for i in 0..count {
        let base = 6 + i * 16;
        let width = match ico_bytes[base] {
            0 => 256u32,
            w => u32::from(w),
        };
        let bpp = u16::from_le_bytes([ico_bytes[base + 6], ico_bytes[base + 7]]);
        let size = u32::from_le_bytes([
            ico_bytes[base + 8],
            ico_bytes[base + 9],
            ico_bytes[base + 10],
            ico_bytes[base + 11],
        ]) as usize;
        let offset = u32::from_le_bytes([
            ico_bytes[base + 12],
            ico_bytes[base + 13],
            ico_bytes[base + 14],
            ico_bytes[base + 15],
        ]) as usize;
        let Some(end) = offset.checked_add(size) else {
            continue;
        };
        if size == 0 || end > ico_bytes.len() {
            continue;
        }
        // Tier 0: frames >= target_px (smallest overshoot wins); Tier 1: frames < target_px (closest wins).
        let key = if width >= target_px {
            (0u8, width - target_px, std::cmp::Reverse(bpp))
        } else {
            (1u8, target_px - width, std::cmp::Reverse(bpp))
        };
        if best_key.is_none_or(|cur| key < cur) {
            best_key = Some(key);
            best_slice = Some(&ico_bytes[offset..end]);
        }
    }
    best_slice
}

fn home_hash_suffix(nexus_home: &Path) -> String {
    let normalized = nexus_home
        .to_string_lossy()
        .trim()
        .replace('/', "\\")
        .trim_end_matches('\\')
        .to_ascii_lowercase();
    let digest = Sha256::digest(normalized.as_bytes());
    hex::encode(&digest[..8])
}

pub fn tray_mutex_name(nexus_home: &Path) -> String {
    format!("Local\\EgregoreNexusTray-{}", home_hash_suffix(nexus_home))
}

pub fn tray_stop_event_name(nexus_home: &Path) -> String {
    format!(
        "Local\\EgregoreNexusTrayStop-{}",
        home_hash_suffix(nexus_home)
    )
}

pub fn tray_restart_event_name(nexus_home: &Path) -> String {
    format!(
        "Local\\EgregoreNexusTrayRestart-{}",
        home_hash_suffix(nexus_home)
    )
}

fn truncate_label(text: &str, max_chars: usize) -> String {
    let clean: String = text
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let trimmed = clean.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_string();
    }
    let prefix: String = trimmed.chars().take(max_chars.saturating_sub(1)).collect();
    format!("{}\u{2026}", prefix.trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn icon_state_priority_off_beats_all_and_need_beats_work() {
        let mut snap = TraySnapshot {
            daemon_state: DaemonRunState::Running,
            activity_known: true,
            ..Default::default()
        };
        assert_eq!(snap.icon_state(), TrayIconState::Rest);
        assert_eq!(snap.tooltip(), "Nexus is running");

        snap.working_agents.push(WorkingAgent {
            agent_id: "a1".into(),
            session_id: Some("s1".into()),
            name: "builder".into(),
            current_work: Some("packing".into()),
        });
        assert_eq!(snap.icon_state(), TrayIconState::Work);
        assert_eq!(snap.tooltip(), "Nexus is running, 1 agent working");

        snap.needs_you.push(NeedsYouItem {
            agent_id: "a2".into(),
            session_id: Some("s2".into()),
            name: "reviewer".into(),
            decision_id: Some("d1".into()),
            title: Some("which build to approve".into()),
            kind: Some("permission".into()),
        });
        assert_eq!(snap.icon_state(), TrayIconState::Need);
        assert_eq!(snap.tooltip(), "Something needs you");
        assert_eq!(
            snap.needs_you[0].menu_label(),
            "reviewer asks which build to approve"
        );

        snap.daemon_state = DaemonRunState::Failed;
        assert_eq!(snap.icon_state(), TrayIconState::Off);
        assert_eq!(snap.tooltip(), "Nexus is not running");
    }

    #[test]
    fn parse_roster_excludes_waiting_paused_questions_humans_and_remote_from_working() {
        let payload = json!({
            "agents": [
                { "agentId": "h_1", "kind": "human", "computer": "local", "active": true, "presence": "online", "turnActive": true, "backgroundTasks": 0, "openQuestions": [] },
                { "agentId": "a_work", "sessionId": "s_work", "name": "worker-one", "kind": "agent", "computer": "local", "active": true, "presence": "busy", "turnActive": true, "backgroundTasks": 0, "currentWork": "compiling", "openQuestions": [] },
                { "agentId": "a_wait", "sessionId": "s_wait", "name": "worker-ask", "kind": "agent", "computer": "local", "active": true, "presence": "waiting", "turnActive": true, "backgroundTasks": 0, "openQuestions": [{ "decisionId": "q1", "kind": "permission", "title": "Allow run" }] },
                { "agentId": "a_pause", "sessionId": "s_pause", "name": "worker-paused", "kind": "agent", "computer": "local", "active": true, "presence": "online", "paused": true, "turnActive": true, "backgroundTasks": 0, "openQuestions": [] },
                { "agentId": "a_remote", "sessionId": "s_remote", "name": "peer-worker", "kind": "agent", "computer": "linked", "computerName": "other", "active": true, "presence": "busy", "turnActive": true, "backgroundTasks": 0, "openQuestions": [] }
            ]
        });
        let parsed = parse_roster_snapshot(&payload).unwrap();
        assert_eq!(parsed.working_agents.len(), 1);
        assert_eq!(parsed.working_agents[0].name, "worker-one");
        assert_eq!(parsed.needs_you.len(), 1);
        assert_eq!(parsed.needs_you[0].name, "worker-ask");
        assert_eq!(parsed.needs_you[0].decision_id.as_deref(), Some("q1"));
    }

    #[test]
    fn menu_caps_needs_you_at_three_with_show_all_and_omits_remove_icon_when_off() {
        let mut snap = TraySnapshot {
            daemon_state: DaemonRunState::Running,
            activity_known: true,
            working_agents: vec![
                WorkingAgent {
                    agent_id: "a1".into(),
                    session_id: Some("s1".into()),
                    name: "worker-a".into(),
                    current_work: Some("running tests".into()),
                },
                WorkingAgent {
                    agent_id: "a2".into(),
                    session_id: Some("s2".into()),
                    name: "worker-b".into(),
                    current_work: None,
                },
            ],
            needs_you: (1..=4)
                .map(|i| NeedsYouItem {
                    agent_id: format!("a{i}"),
                    session_id: Some(format!("s{i}")),
                    name: format!("agent-{i}"),
                    decision_id: Some(format!("d{i}")),
                    title: Some(format!("Question {i}")),
                    kind: None,
                })
                .collect(),
            quit_when_done: false,
        };

        let menu = build_menu(&snap);
        assert!(matches!(
            &menu[0],
            TrayMenuItem::Action { label, default_item: true, .. } if label == "Open Lens"
        ));
        assert!(menu.iter().any(|item| matches!(
            item,
            TrayMenuItem::Action { label, action: TrayAction::OpenLens(LensOpenTarget::NeedsYouAll), .. }
            if label == "Show all"
        )));
        assert!(menu.iter().any(|item| matches!(
            item,
            TrayMenuItem::Submenu { label, items } if label == "2 agents working" && items.len() == 2
        )));
        assert!(menu.iter().any(|item| matches!(
            item,
            TrayMenuItem::Action { label, action: TrayAction::RequestQuit, .. } if label == "Quit Nexus"
        )));

        // Off state shows: Open Lens / Nexus is not running / Start Nexus / Show the logs (no Remove this icon)
        snap.daemon_state = DaemonRunState::Stopped;
        let off_menu = build_menu(&snap);
        let labels: Vec<&str> = off_menu
            .iter()
            .filter_map(|i| match i {
                TrayMenuItem::Action { label, .. }
                | TrayMenuItem::Label { label }
                | TrayMenuItem::Submenu { label, .. } => Some(label.as_str()),
                TrayMenuItem::Separator => None,
            })
            .collect();
        assert_eq!(
            labels,
            vec![
                "Open Lens",
                "Nexus is not running",
                "Start Nexus",
                "Show the logs"
            ]
        );
    }

    #[test]
    fn quit_b_names_up_to_three_agents_with_overflow_and_deferred_quit_completes_when_idle() {
        let mut snap = TraySnapshot {
            daemon_state: DaemonRunState::Running,
            activity_known: true,
            working_agents: (1..=5)
                .map(|i| WorkingAgent {
                    agent_id: format!("a{i}"),
                    session_id: Some(format!("s{i}")),
                    name: format!("agent-{i}"),
                    current_work: Some(format!("job {i}")),
                })
                .collect(),
            needs_you: Vec::new(),
            quit_when_done: false,
        };
        match evaluate_quit_request(&snap) {
            QuitDecision::Prompt(prompt) => {
                assert_eq!(prompt.title, "5 agents are still working");
                assert_eq!(prompt.agent_lines.len(), 3);
                assert_eq!(prompt.overflow_line.as_deref(), Some("and 2 more"));
                assert_eq!(prompt.keep_label, "Keep Nexus running");
                assert_eq!(prompt.wait_label, "Quit when they are done");
                assert_eq!(prompt.quit_now_label, "Quit now");
            }
            other => panic!("expected prompt, got {other:?}"),
        }

        // Waiting for completion stays false while agents work, then flips true when empty
        snap.quit_when_done = true;
        assert!(!should_complete_deferred_quit(&snap));
        snap.working_agents.clear();
        assert!(should_complete_deferred_quit(&snap));

        // Unknown activity never quits silently
        snap.quit_when_done = false;
        snap.activity_known = false;
        assert!(matches!(
            evaluate_quit_request(&snap),
            QuitDecision::Prompt(_)
        ));
    }

    #[test]
    fn embedded_icons_are_non_empty_ico_headers_with_selectable_png_frames() {
        for state in [
            TrayIconState::Rest,
            TrayIconState::Work,
            TrayIconState::Need,
            TrayIconState::Off,
        ] {
            for light in [false, true] {
                let bytes = embedded_ico_bytes(state, light);
                assert!(bytes.len() > 64);
                // ICO header: reserved=0x0000, type=0x0001
                assert_eq!(&bytes[..4], &[0, 0, 1, 0]);
                for target_px in [16u32, 20, 24, 32, 40, 48, 64] {
                    let frame = select_ico_frame(bytes, target_px)
                        .expect("must select an embedded ICO frame");
                    assert!(
                        frame.starts_with(b"\x89PNG"),
                        "expected PNG frame payload for {target_px}px"
                    );
                }
            }
        }
    }
}

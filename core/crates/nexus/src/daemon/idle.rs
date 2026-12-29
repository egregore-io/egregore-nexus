//! Shared runtime idleness and background-work rule (T-1184).
//!
//! One definition across every harness (headed and headless):
//! - Foreground turn idle: no active foreground turn. Message delivery to an agent at its prompt
//!   continues using foreground turn idle only.
//! - Live background work: any live tracked subagent, background shell/monitor/process,
//!   Antigravity `Stop(fullyIdle=false)` work, Codex running thread/exec/command, OpenCode child
//!   session, or pending in-flight tool call.
//! - Fully idle: foreground turn idle AND zero live background work. Reused consistently by Nexus
//!   presence, mode switch, restart/stop, Lens status, and idle reminders.
//! - Compaction needs only foreground turn idle: harnesses compact their context while background
//!   shells and subagents keep running, so Nexus passes compaction through and leaves any refusal
//!   to the harness itself. During a foreground turn the request is held and sent when it ends.

use nexus_contracts::{Presence, RuntimeSubagentSummary};

use crate::daemon::subagents::RuntimeSubagentRegistry;

/// Conflict message prefix when an idle-gated lifecycle action is blocked by live background work.
/// Retains `"live subagents"` wording compatibility for existing wait-for-idle loops while covering
/// all background processes and subagents (T-1184).
pub const BACKGROUND_WORK_BUSY_CONFLICT: &str =
    "live subagents or background work are still running; wait until the agent and its background work are idle";

/// Split live tracked background work into `(live_subagents, live_background_processes)`.
pub fn split_live_background_work(entries: &[RuntimeSubagentSummary]) -> (usize, usize) {
    let mut subagents = 0usize;
    let mut background_processes = 0usize;
    for entry in entries {
        if !entry.live {
            continue;
        }
        if entry.kind.is_background_process() {
            background_processes += 1;
        } else {
            subagents += 1;
        }
    }
    (subagents, background_processes)
}

/// Prefix of the error that holds a harness action until the current foreground turn ends.
/// Nothing reached the harness, so the command worker keeps the command and sends it after the turn.
pub const FOREGROUND_TURN_HOLD_PREFIX: &str = "foreground_turn_hold:";

/// Plain words for a compaction held behind the current foreground turn.
pub const COMPACT_HELD_FOR_TURN: &str = "Compaction will start when the current turn ends.";

/// Format a foreground-turn hold error carrying a plain `reason` for the operator.
pub fn foreground_turn_hold_error(reason: &str) -> String {
    format!("{FOREGROUND_TURN_HOLD_PREFIX} {reason}")
}

/// Extract the plain reason if `error` is a foreground-turn hold.
pub fn parse_foreground_turn_hold(error: &str) -> Option<&str> {
    error
        .strip_prefix(FOREGROUND_TURN_HOLD_PREFIX)
        .map(str::trim)
}

/// Optional `backgroundTasks` count for wire summaries (`None` when zero).
pub fn background_tasks_wire_count(entries: &[RuntimeSubagentSummary]) -> Option<u32> {
    let (_, bg) = split_live_background_work(entries);
    (bg > 0).then(|| u32::try_from(bg).unwrap_or(u32::MAX))
}

/// True when any live subagent or background process/task is running on `runtime_id`.
///
/// Includes a live `/proc` worker scan when `os_pid` is provided (`Some(pid > 0)`), and uses
/// the registry's tracked + cached `/proc` worker state otherwise.
pub fn has_live_background_work(
    registry: &RuntimeSubagentRegistry,
    runtime_id: &str,
    os_pid: Option<u32>,
) -> bool {
    if let Some(pid) = os_pid.filter(|p| *p > 0) {
        let roots = vec![(runtime_id.to_string(), pid)];
        registry
            .snapshot_for_runtime(runtime_id, &roots)
            .iter()
            .any(|entry| entry.live)
    } else {
        registry.has_live_for_runtime(runtime_id)
    }
}

/// Authoritative shared presence rule (T-1184): an online agent is `Presence::Busy` whenever
/// either a foreground turn is active OR any background work is running; `Presence::Online`
/// (idle) requires both to be false.
pub const fn effective_presence_for_activity(
    foreground_turn_active: bool,
    has_background_work: bool,
) -> Presence {
    if foreground_turn_active || has_background_work {
        Presence::Busy
    } else {
        Presence::Online
    }
}

/// Authoritative shared idleness rule for idle-gated actions (mode switch, restart/stop,
/// Lens idle status, idle reminders) (T-1184).
pub const fn is_fully_idle(foreground_turn_idle: bool, has_background_work: bool) -> bool {
    foreground_turn_idle && !has_background_work
}

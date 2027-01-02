//! Shared activity-based liveness rule across all harnesses (T-1147).
//!
//! Checked on a 5-second cadence in one shared module for every harness (headed and headless),
//! in strict priority order:
//! 1. Model request going through the proxy, or a tool call executing (for direct non-proxy
//!    sessions such as Codex direct: transcript or hook activity as the request signal) -> `busy`.
//! 2. Else a background task running -> `busy` (background).
//! 3. Else a subagent running -> `busy` (subagent).
//! 4. Else -> `idle` (`Presence::Online`).
//!
//! `needs_setup` (sign-in required) and `offline` (process gone) remain authoritative and are
//! never overwritten by the activity check.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_contracts::Presence;
use serde::{Deserialize, Serialize};

/// Cadence for the shared activity-based liveness pass (5 seconds).
pub const DEFAULT_ACTIVITY_CHECK_INTERVAL: Duration = Duration::from_secs(5);

/// Hold window keeping an agent `busy` after its last observed activity before returning to `idle`
/// (`online`), so the status dot does not flicker between steps of a single turn.
/// Shared by `activity_liveness` and `authoritative_idle` (single setting, never hard-coded twice).
pub const DEFAULT_BUSY_IDLE_HOLD_MS: i64 = 5_000;

/// Active window for direct non-proxy transcript/hook activity when no explicit turn-end has
/// closed the turn yet.
pub const DEFAULT_DIRECT_ACTIVITY_WINDOW_MS: i64 = 15_000;

/// Upper bound on how long an unclosed proxy `input_seen` stays marked in-flight without a
/// matching `usage_observed`, `proxy_error`, or `turn_end` event.
///
/// Strictly greater than `DEFAULT_WEDGE_CHECK_THRESHOLD_SECS` (300s) so a hung proxy request
/// stays `busy` long enough for the separate evidence-backed wedge check to run.
pub const DEFAULT_PROXY_INFLIGHT_MAX_AGE_MS: i64 = 900_000;

/// Window within which actual incoming progress events (`input_seen`, `usage_observed`, tool
/// updates, transcript/hook activity) count as active progress for the wedge check.
pub const DEFAULT_PROGRESS_WINDOW_MS: i64 = 60_000;

const MAX_TRACKED_SESSIONS: usize = 1024;
const MAX_ACTIVE_TOOL_CALLS_PER_SESSION: usize = 256;

/// Result of the 4-step activity liveness evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivityStatus {
    /// Step 1: active proxy model request, executing tool call, or direct transcript/hook activity.
    BusyModelOrTool,
    /// Step 2: live background task / process running.
    BusyBackgroundTask,
    /// Step 3: live subagent running.
    BusySubagent,
    /// Hold window after recent activity before flipping back to idle.
    BusyHold,
    /// Step 4: no active work -> idle.
    Idle,
}

impl ActivityStatus {
    /// Map the 4-step activity status to Nexus `Presence`.
    pub const fn as_presence(self) -> Presence {
        match self {
            Self::BusyModelOrTool
            | Self::BusyBackgroundTask
            | Self::BusySubagent
            | Self::BusyHold => Presence::Busy,
            Self::Idle => Presence::Online,
        }
    }

    /// Concise human-readable reason for diagnostics and logs.
    pub const fn reason(self) -> &'static str {
        match self {
            Self::BusyModelOrTool => "model_or_tool",
            Self::BusyBackgroundTask => "background_task",
            Self::BusySubagent => "subagent",
            Self::BusyHold => "busy_hold",
            Self::Idle => "idle",
        }
    }
}

/// Inputs gathered for one session before running the 4-step activity check.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ActivitySnapshot {
    /// True when a model request is currently in flight through the proxy.
    pub proxy_request_active: bool,
    /// True when one or more tool calls are currently executing.
    pub tool_call_active: bool,
    /// True when an ACP/agent turn is actively in progress (tool calls, command output,
    /// thinking, streaming text, plan, or compaction before `TurnEnd`, T-1864).
    pub turn_in_progress: bool,
    /// True for direct (non-proxy) sessions when recent transcript or hook activity indicates an
    /// active model/tool turn (same signal standard as T-1786).
    pub direct_transcript_or_hook_active: bool,
    /// Count of live background tasks/processes for this runtime (T-1184).
    pub live_background_tasks: usize,
    /// Count of live subagents for this runtime (T-1184).
    pub live_subagents: usize,
    /// True when no live signal is active right now, but activity occurred within
    /// [`DEFAULT_BUSY_IDLE_HOLD_MS`].
    pub busy_hold_active: bool,
}

/// Pure 4-step activity-based liveness decision shared across all harnesses:
/// 1. proxy model request, tool call, active turn in progress, or direct transcript/hook activity -> `BusyModelOrTool`
/// 2. background task running -> `BusyBackgroundTask`
/// 3. subagent running -> `BusySubagent`
/// 4. recent activity inside `DEFAULT_BUSY_IDLE_HOLD_MS` -> `BusyHold`
/// 5. else -> `Idle`
pub const fn evaluate_activity_liveness(snapshot: &ActivitySnapshot) -> ActivityStatus {
    if snapshot.proxy_request_active
        || snapshot.tool_call_active
        || snapshot.turn_in_progress
        || snapshot.direct_transcript_or_hook_active
    {
        ActivityStatus::BusyModelOrTool
    } else if snapshot.live_background_tasks > 0 {
        ActivityStatus::BusyBackgroundTask
    } else if snapshot.live_subagents > 0 {
        ActivityStatus::BusySubagent
    } else if snapshot.busy_hold_active {
        ActivityStatus::BusyHold
    } else {
        ActivityStatus::Idle
    }
}

/// Whether `current_presence` is eligible for the 4-step activity check.
/// `needs_setup` and `offline` (and `not_responding` handled separately) are preserved untouched.
pub fn is_activity_managed_presence(current_presence: Option<&str>) -> bool {
    matches!(current_presence, Some("online") | Some("busy"))
}

#[derive(Debug, Default, Clone)]
struct SessionActivityRecord {
    seen_proxy_traffic: bool,
    proxy_request_started_ms: Option<i64>,
    active_tool_calls: HashSet<String>,
    unnamed_tool_call_depth: usize,
    turn_in_progress: bool,
    last_direct_activity_ms: Option<i64>,
    last_progress_ms: Option<i64>,
    last_busy_ms: Option<i64>,
}

impl SessionActivityRecord {
    fn has_active_tool_calls(&self) -> bool {
        !self.active_tool_calls.is_empty() || self.unnamed_tool_call_depth > 0
    }
}

/// Thread-safe per-session activity tracker fed by proxy events, tool-call hooks/updates, direct
/// transcript/hook events, and turn-end boundaries.
#[derive(Debug, Default, Clone)]
pub struct ActivityLivenessTracker {
    sessions: Arc<Mutex<HashMap<String, SessionActivityRecord>>>,
}

impl ActivityLivenessTracker {
    pub fn new() -> Self {
        Self::default()
    }

    fn with_record<F>(&self, session_id: &str, f: F)
    where
        F: FnOnce(&mut SessionActivityRecord),
    {
        let mut map = self
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !map.contains_key(session_id) && map.len() >= MAX_TRACKED_SESSIONS {
            if let Some(evict_key) = map
                .iter()
                .min_by_key(|(_, rec)| rec.last_progress_ms.unwrap_or(0))
                .map(|(k, _)| k.clone())
            {
                map.remove(&evict_key);
            }
        }
        let rec = map.entry(session_id.to_string()).or_default();
        f(rec);
    }

    /// Record a model request observed entering the proxy (`input_seen`).
    pub fn record_proxy_request_seen(&self, session_id: &str, ts_ms: i64) {
        self.with_record(session_id, |rec| {
            rec.seen_proxy_traffic = true;
            rec.proxy_request_started_ms = Some(ts_ms);
            rec.last_progress_ms = Some(ts_ms);
            rec.last_busy_ms = Some(ts_ms);
        });
    }

    /// Record a proxy model response completing (`usage_observed` or `proxy_error`).
    pub fn record_proxy_response_completed(&self, session_id: &str, ts_ms: i64) {
        self.with_record(session_id, |rec| {
            rec.seen_proxy_traffic = true;
            rec.proxy_request_started_ms = None;
            rec.last_progress_ms = Some(ts_ms);
            rec.last_busy_ms = Some(ts_ms);
        });
    }

    /// Record a tool call starting (supports parallel tool calls via bounded ID set / depth).
    pub fn record_tool_call_started(
        &self,
        session_id: &str,
        tool_call_id: Option<&str>,
        ts_ms: i64,
    ) {
        self.with_record(session_id, |rec| {
            if let Some(id) = tool_call_id.map(str::trim).filter(|s| !s.is_empty()) {
                if rec.active_tool_calls.len() < MAX_ACTIVE_TOOL_CALLS_PER_SESSION {
                    rec.active_tool_calls.insert(id.to_string());
                }
            } else {
                rec.unnamed_tool_call_depth = rec.unnamed_tool_call_depth.saturating_add(1);
            }
            rec.last_progress_ms = Some(ts_ms);
            rec.last_busy_ms = Some(ts_ms);
        });
    }

    /// Record a tool call completing (only clears tool-active once all parallel calls finish).
    pub fn record_tool_call_finished(
        &self,
        session_id: &str,
        tool_call_id: Option<&str>,
        ts_ms: i64,
    ) {
        self.with_record(session_id, |rec| {
            if let Some(id) = tool_call_id.map(str::trim).filter(|s| !s.is_empty()) {
                if !rec.active_tool_calls.remove(id) && rec.unnamed_tool_call_depth > 0 {
                    rec.unnamed_tool_call_depth -= 1;
                }
            } else if rec.unnamed_tool_call_depth > 0 {
                rec.unnamed_tool_call_depth -= 1;
            } else if rec.active_tool_calls.len() == 1 {
                rec.active_tool_calls.clear();
            }
            rec.last_progress_ms = Some(ts_ms);
            rec.last_busy_ms = Some(ts_ms);
        });
    }

    /// Record a hook lifecycle event (`PreToolUse`, `PostToolUse`, `PostToolUseFailure`, `Stop`, etc.).
    pub fn record_hook_event(
        &self,
        session_id: &str,
        hook_event: &str,
        tool_call_id: Option<&str>,
        ts_ms: i64,
    ) {
        match hook_event {
            "PreToolUse" => {
                self.record_tool_call_started(session_id, tool_call_id, ts_ms);
                self.record_transcript_or_hook_activity(session_id, ts_ms);
            }
            "PostToolUse" | "PostToolUseFailure" => {
                self.record_tool_call_finished(session_id, tool_call_id, ts_ms);
                self.record_transcript_or_hook_activity(session_id, ts_ms);
            }
            "Stop" | "StopFailure" => {
                self.record_turn_ended(session_id, ts_ms);
            }
            _ => {
                self.record_transcript_or_hook_activity(session_id, ts_ms);
            }
        }
    }

    /// Record ANY live ACP/agent stream event (tool calls, command output, thinking, streaming
    /// text, plan, or compaction start) while a turn is in progress (T-1864). Keeps presence
    /// `busy` and refreshes `last_progress_ms` until `record_turn_ended`.
    pub fn record_acp_turn_activity(&self, session_id: &str, ts_ms: i64) {
        self.with_record(session_id, |rec| {
            rec.turn_in_progress = true;
            rec.last_direct_activity_ms = Some(ts_ms);
            rec.last_progress_ms = Some(ts_ms);
            rec.last_busy_ms = Some(ts_ms);
        });
    }

    /// Record transcript or hook activity (request/output progress for direct non-proxy sessions).
    pub fn record_transcript_or_hook_activity(&self, session_id: &str, ts_ms: i64) {
        self.with_record(session_id, |rec| {
            rec.last_direct_activity_ms = Some(ts_ms);
            rec.last_progress_ms = Some(ts_ms);
            rec.last_busy_ms = Some(ts_ms);
        });
    }

    /// Record explicit turn completion (`TurnEnd` / `confirm_foreground_turn_idle`).
    pub fn record_turn_ended(&self, session_id: &str, ts_ms: i64) {
        self.with_record(session_id, |rec| {
            rec.proxy_request_started_ms = None;
            rec.active_tool_calls.clear();
            rec.unnamed_tool_call_depth = 0;
            rec.turn_in_progress = false;
            rec.last_direct_activity_ms = None;
            rec.last_busy_ms = None;
            rec.last_progress_ms = Some(ts_ms);
        });
    }

    /// Clear tracked state when a session goes offline or is torn down.
    pub fn clear_session(&self, session_id: &str) {
        let mut map = self
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.remove(session_id);
    }

    /// Whether this session has observed traffic through the proxy (covers headless proxy routes).
    pub fn has_seen_proxy_traffic(&self, session_id: &str) -> bool {
        let map = self
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.get(session_id).is_some_and(|rec| rec.seen_proxy_traffic)
    }

    /// Last observed actual progress timestamp (epoch ms) for wedge-check elapsed calculation.
    pub fn last_activity_ms(&self, session_id: &str) -> Option<i64> {
        let map = self
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.get(session_id).and_then(|rec| rec.last_progress_ms)
    }

    /// True only when real progress events arrived within `DEFAULT_PROGRESS_WINDOW_MS`.
    /// Deliberately independent of `native_turn_open` and unclosed `proxy_request_started_ms`
    /// so a hung open turn cannot mask silence in the wedge check.
    pub fn has_recent_progress(&self, session_id: &str, now_ms: i64) -> bool {
        self.last_activity_ms(session_id)
            .is_some_and(|ts| now_ms.saturating_sub(ts) <= DEFAULT_PROGRESS_WINDOW_MS)
    }

    /// True when an upstream proxy request or tool call is currently in flight for `session_id`.
    /// Used before recording `proxy_error` completion to distinguish interrupted turns from idle
    /// or already-finished requests.
    pub fn has_in_flight_turn(&self, session_id: &str) -> bool {
        let map = self
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.get(session_id).is_some_and(|rec| {
            rec.proxy_request_started_ms.is_some()
                || !rec.active_tool_calls.is_empty()
                || rec.unnamed_tool_call_depth > 0
        })
    }

    /// Build an [`ActivitySnapshot`] for `session_id` at `now_ms`.
    pub fn snapshot_for_session(
        &self,
        session_id: &str,
        now_ms: i64,
        is_direct_non_proxy: bool,
        native_turn_open: bool,
        live_background_tasks: usize,
        live_subagents: usize,
    ) -> ActivitySnapshot {
        self.snapshot_for_session_with_turn_state(
            session_id,
            now_ms,
            is_direct_non_proxy,
            native_turn_open,
            false,
            live_background_tasks,
            live_subagents,
        )
    }

    /// Build an [`ActivitySnapshot`] with optional authoritative ACP idle confirmation.
    ///
    /// When `acp_verified_idle` is `true`, the bound ACP adapter has affirmatively verified that
    /// no foreground prompt, wire request, or ACP tool call is active (`TurnState::VerifiedIdle`,
    /// or freshly idle `is_idle_for_queue`). Stale or out-of-band proxy `input_seen` latches and
    /// foreground turn markers are suppressed so background auxiliary HTTP calls cannot keep an
    /// idle ACP runtime stuck in `busy_without_active_turn`, while live background tasks and
    /// subagents still keep presence `busy`.
    pub fn snapshot_for_session_with_turn_state(
        &self,
        session_id: &str,
        now_ms: i64,
        is_direct_non_proxy: bool,
        native_turn_open: bool,
        acp_verified_idle: bool,
        live_background_tasks: usize,
        live_subagents: usize,
    ) -> ActivitySnapshot {
        let mut map = self
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let rec = map.get(session_id);
        let proxy_request_active = !acp_verified_idle
            && rec
                .and_then(|r| r.proxy_request_started_ms)
                .is_some_and(|started| {
                    now_ms.saturating_sub(started) <= DEFAULT_PROXY_INFLIGHT_MAX_AGE_MS
                });
        let tool_call_active = !acp_verified_idle
            && rec.is_some_and(SessionActivityRecord::has_active_tool_calls);
        let turn_in_progress = !acp_verified_idle
            && rec.is_some_and(|r| {
                r.turn_in_progress
                    && r.last_progress_ms.is_some_and(|ts| {
                        now_ms.saturating_sub(ts) <= DEFAULT_PROXY_INFLIGHT_MAX_AGE_MS
                    })
            });
        let direct_recent = !acp_verified_idle
            && rec
                .and_then(|r| r.last_direct_activity_ms)
                .is_some_and(|ts| {
                    now_ms.saturating_sub(ts) <= DEFAULT_DIRECT_ACTIVITY_WINDOW_MS
                });
        let direct_transcript_or_hook_active = if is_direct_non_proxy {
            direct_recent || native_turn_open
        } else {
            native_turn_open
        };
        let active_now = proxy_request_active
            || tool_call_active
            || turn_in_progress
            || direct_transcript_or_hook_active
            || live_background_tasks > 0
            || live_subagents > 0;
        let busy_hold_active = if acp_verified_idle {
            false
        } else if active_now {
            if !map.contains_key(session_id) && map.len() >= MAX_TRACKED_SESSIONS {
                if let Some(evict_key) = map
                    .iter()
                    .min_by_key(|(_, r)| r.last_progress_ms.unwrap_or(0))
                    .map(|(k, _)| k.clone())
                {
                    map.remove(&evict_key);
                }
            }
            let entry = map.entry(session_id.to_string()).or_default();
            entry.last_busy_ms = Some(now_ms);
            false
        } else {
            rec.and_then(|r| r.last_busy_ms)
                .is_some_and(|ts| now_ms.saturating_sub(ts) < DEFAULT_BUSY_IDLE_HOLD_MS)
        };
        ActivitySnapshot {
            proxy_request_active,
            tool_call_active,
            turn_in_progress,
            direct_transcript_or_hook_active,
            live_background_tasks,
            live_subagents,
            busy_hold_active,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evaluates_four_step_priority_order() {
        let s1 = ActivitySnapshot {
            proxy_request_active: true,
            tool_call_active: false,
            turn_in_progress: false,
            direct_transcript_or_hook_active: false,
            live_background_tasks: 2,
            live_subagents: 1,
            busy_hold_active: false,
        };
        assert_eq!(evaluate_activity_liveness(&s1), ActivityStatus::BusyModelOrTool);
        assert_eq!(evaluate_activity_liveness(&s1).as_presence(), Presence::Busy);

        let s2 = ActivitySnapshot {
            live_background_tasks: 1,
            live_subagents: 2,
            ..Default::default()
        };
        assert_eq!(evaluate_activity_liveness(&s2), ActivityStatus::BusyBackgroundTask);

        let s3 = ActivitySnapshot {
            live_subagents: 1,
            ..Default::default()
        };
        assert_eq!(evaluate_activity_liveness(&s3), ActivityStatus::BusySubagent);

        assert_eq!(
            evaluate_activity_liveness(&ActivitySnapshot::default()),
            ActivityStatus::Idle
        );
    }

    #[test]
    fn parallel_tool_calls_stay_busy_until_all_finish() {
        let tracker = ActivityLivenessTracker::new();
        let now = 1_000_000;

        tracker.record_tool_call_started("s_par", Some("tc_1"), now);
        tracker.record_tool_call_started("s_par", Some("tc_2"), now + 100);
        // First tool completes while second is still running -> still BusyModelOrTool
        tracker.record_tool_call_finished("s_par", Some("tc_1"), now + 500);
        let mid = tracker.snapshot_for_session("s_par", now + 600, false, false, 0, 0);
        assert_eq!(evaluate_activity_liveness(&mid), ActivityStatus::BusyModelOrTool);

        // Second tool completes -> stays held Busy inside the 5 s window, then goes Idle.
        tracker.record_tool_call_finished("s_par", Some("tc_2"), now + 900);
        let held = tracker.snapshot_for_session("s_par", now + 1_000, false, false, 0, 0);
        assert_eq!(evaluate_activity_liveness(&held), ActivityStatus::BusyHold);
        assert_eq!(evaluate_activity_liveness(&held).as_presence(), Presence::Busy);
        let done = tracker.snapshot_for_session(
            "s_par",
            now + 900 + DEFAULT_BUSY_IDLE_HOLD_MS,
            false,
            false,
            0,
            0,
        );
        assert_eq!(evaluate_activity_liveness(&done), ActivityStatus::Idle);
    }

    #[test]
    fn tool_calls_spaced_apart_stay_busy_until_five_seconds_after_last_activity() {
        let tracker = ActivityLivenessTracker::new();
        let sid = "s_hold_window";
        let t0 = 5_000_000;

        tracker.record_tool_call_started(sid, Some("step_1"), t0);
        tracker.record_tool_call_finished(sid, Some("step_1"), t0 + 1_000);
        // 2 s gap between steps: still busy via the 5 s hold window.
        let gap_1 = tracker.snapshot_for_session(sid, t0 + 3_000, false, false, 0, 0);
        assert_eq!(evaluate_activity_liveness(&gap_1), ActivityStatus::BusyHold);
        assert_eq!(evaluate_activity_liveness(&gap_1).as_presence(), Presence::Busy);

        tracker.record_tool_call_started(sid, Some("step_2"), t0 + 3_200);
        tracker.record_tool_call_finished(sid, Some("step_2"), t0 + 4_500);
        // 3 s after step_2 finishes: still busy.
        let gap_2 = tracker.snapshot_for_session(sid, t0 + 7_500, false, false, 0, 0);
        assert_eq!(evaluate_activity_liveness(&gap_2), ActivityStatus::BusyHold);
        // 4,999 ms after step_2 finishes: still busy.
        let edge_busy = tracker.snapshot_for_session(sid, t0 + 9_499, false, false, 0, 0);
        assert_eq!(evaluate_activity_liveness(&edge_busy), ActivityStatus::BusyHold);
        // 5,000 ms after last activity: returns to idle (online).
        let edge_idle = tracker.snapshot_for_session(sid, t0 + 9_500, false, false, 0, 0);
        assert_eq!(evaluate_activity_liveness(&edge_idle), ActivityStatus::Idle);
        assert_eq!(evaluate_activity_liveness(&edge_idle).as_presence(), Presence::Online);
    }

    #[test]
    fn hung_proxy_request_stays_busy_past_wedge_threshold_without_recent_progress() {
        let tracker = ActivityLivenessTracker::new();
        let now = 1_000_000;
        tracker.record_proxy_request_seen("s_hung", now);

        // At 350s (> 300s wedge threshold, < 900s proxy max age): still busy, NOT progressing
        let t_350s = now + 350_000;
        let snap = tracker.snapshot_for_session("s_hung", t_350s, false, false, 0, 0);
        assert_eq!(evaluate_activity_liveness(&snap), ActivityStatus::BusyModelOrTool);
        assert!(!tracker.has_recent_progress("s_hung", t_350s));
    }

    #[test]
    fn acp_tool_calls_command_output_and_thinking_keep_presence_busy_until_turn_end() {
        let tracker = ActivityLivenessTracker::new();
        let sid = "s_timber_codex_acp";
        // Simulate a proxy-routed Codex/Claude/agy ACP session running 8 commands in one turn:
        // Proxy request completes, tool #1 runs and finishes, thinking/command output arrives.
        tracker.record_proxy_request_seen(sid, 1_000);
        tracker.record_proxy_response_completed(sid, 2_000);
        tracker.record_tool_call_started(sid, Some("cmd_1"), 2_500);
        tracker.record_acp_turn_activity(sid, 2_500);
        tracker.record_tool_call_finished(sid, Some("cmd_1"), 4_000);
        tracker.record_acp_turn_activity(sid, 4_000);

        // Between command #1 finishing and command #2 starting (30s later, proxy idle,
        // active_tool_calls empty, native_turn_open false): MUST STAY BUSY with fresh activity!
        let mid_snap = tracker.snapshot_for_session(sid, 34_000, false, false, 0, 0);
        assert!(mid_snap.turn_in_progress);
        assert_eq!(evaluate_activity_liveness(&mid_snap), ActivityStatus::BusyModelOrTool);
        assert_eq!(evaluate_activity_liveness(&mid_snap).as_presence(), Presence::Busy);
        assert_eq!(tracker.last_activity_ms(sid), Some(4_000));
        assert!(tracker.has_recent_progress(sid, 34_000));

        // Thinking / streaming chunk refreshes last_activity_ms and keeps busy.
        tracker.record_acp_turn_activity(sid, 120_000);
        let stream_snap = tracker.snapshot_for_session(sid, 125_000, false, false, 0, 0);
        assert_eq!(evaluate_activity_liveness(&stream_snap).as_presence(), Presence::Busy);
        assert_eq!(tracker.last_activity_ms(sid), Some(120_000));

        // Explicit TurnEnd returns cleanly to Idle (online).
        tracker.record_turn_ended(sid, 126_000);
        let end_snap = tracker.snapshot_for_session(sid, 127_000, false, false, 0, 0);
        assert!(!end_snap.turn_in_progress);
        assert_eq!(evaluate_activity_liveness(&end_snap), ActivityStatus::Idle);
        assert_eq!(evaluate_activity_liveness(&end_snap).as_presence(), Presence::Online);
    }

    #[test]
    fn acp_verified_idle_suppresses_dangling_proxy_latch_but_preserves_background_work() {
        let tracker = ActivityLivenessTracker::new();
        let sid = "s_agy_acp_idle";
        let now = 2_000_000;

        // Dangling proxy request with no closing usage_observed would hold non-ACP busy for 15m.
        tracker.record_proxy_request_seen(sid, now);
        let non_acp = tracker.snapshot_for_session_with_turn_state(
            sid,
            now + 60_000,
            false,
            false,
            false,
            0,
            0,
        );
        assert_eq!(
            evaluate_activity_liveness(&non_acp),
            ActivityStatus::BusyModelOrTool
        );

        // Authoritative ACP VerifiedIdle clears foreground proxy/turn latch -> Idle (Online).
        let acp_idle = tracker.snapshot_for_session_with_turn_state(
            sid,
            now + 60_000,
            false,
            false,
            true,
            0,
            0,
        );
        assert!(!acp_idle.proxy_request_active);
        assert!(!acp_idle.turn_in_progress);
        assert_eq!(evaluate_activity_liveness(&acp_idle), ActivityStatus::Idle);
        assert_eq!(
            evaluate_activity_liveness(&acp_idle).as_presence(),
            Presence::Online
        );

        // Live background tasks and subagents still keep presence Busy even when ACP foreground is idle.
        let acp_bg = tracker.snapshot_for_session_with_turn_state(
            sid,
            now + 60_000,
            false,
            false,
            true,
            1,
            0,
        );
        assert_eq!(
            evaluate_activity_liveness(&acp_bg),
            ActivityStatus::BusyBackgroundTask
        );
        assert_eq!(
            evaluate_activity_liveness(&acp_bg).as_presence(),
            Presence::Busy
        );

        let acp_sub = tracker.snapshot_for_session_with_turn_state(
            sid,
            now + 60_000,
            false,
            false,
            true,
            0,
            1,
        );
        assert_eq!(
            evaluate_activity_liveness(&acp_sub),
            ActivityStatus::BusySubagent
        );
        assert_eq!(
            evaluate_activity_liveness(&acp_sub).as_presence(),
            Presence::Busy
        );
    }
}

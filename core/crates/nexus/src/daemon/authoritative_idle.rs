//! Authoritative per-session `truly_idle` predicate, client-callable status read, and debounced
//! transition event (`session.idle.changed`).
//!
//! One definition reused across done-check loops, idle/silent notices, and control-request rules:
//! - Reuses `idle::has_live_background_work`, `idle::split_live_background_work`,
//!   `ActivityLivenessTracker`, `HookDecisionBroker`, and store-backed delivery/command queues.
//! - Fails closed on ANY unknown input (`truly_idle = false`, `verdict = "unknown"`, naming every
//!   unknown input in `unknown_inputs` and `reasons`).
//! - Debounces `false -> true` (idle) transitions by a subscriber-configurable `settle_ms` while
//!   emitting `true -> false` (busy/unknown) transitions immediately.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_contracts::{codes, ContractError, SessionId, TurnState};
use nexus_store::repos::{AgentRuntimes, Sessions};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::daemon::app::AppState;
use crate::daemon::idle::{has_live_background_work, split_live_background_work};

pub const SESSION_IDLE_CHANGED_EVENT: &str = "session.idle.changed";
pub const SESSION_IDLE_BUS_TOPIC: &str = "sys.session.idle";
pub const DEFAULT_IDLE_SETTLE_MS: u64 =
    crate::daemon::activity_liveness::DEFAULT_BUSY_IDLE_HOLD_MS as u64;

/// Request payload for daemon IPC `"session.idle_status"`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionIdleStatusRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default)]
    pub settle_ms: u64,
}

/// Request payload for daemon IPC `"session.idle.subscribe"`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionIdleSubscribeRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default = "default_settle_ms")]
    pub settle_ms: u64,
}

fn default_settle_ms() -> u64 {
    DEFAULT_IDLE_SETTLE_MS
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdleVerdict {
    TrulyIdle,
    Busy,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RootTurnInput {
    pub closed: bool,
    pub state: String,
    pub active_turn: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_stamp: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_closed_at_ms: Option<i64>,
    pub observed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundWorkInput {
    pub live: bool,
    pub live_subagents: u64,
    pub live_background_processes: u64,
    pub live_build_queue_jobs: u64,
    pub observed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryQueueInput {
    pub idle: bool,
    pub pending_deliveries: u64,
    pub injecting_deliveries: u64,
    pub queued_commands: u64,
    pub observed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingApprovalsInput {
    pub clear: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pending_permissions: Option<u64>,
    pub pending_attention: u64,
    pub observed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionIdleInputs {
    pub root_turn: RootTurnInput,
    pub background_work: BackgroundWorkInput,
    pub delivery_queue: DeliveryQueueInput,
    pub pending_approvals: PendingApprovalsInput,
}

/// Authoritative per-session idleness snapshot returned by `"session.idle_status"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionIdleStatus {
    pub session_id: String,
    pub agent_id: String,
    pub name: String,
    pub checked_at_ms: i64,
    pub truly_idle: bool,
    pub verdict: IdleVerdict,
    pub reasons: Vec<String>,
    pub unknown_inputs: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_activity_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idle_for_ms: Option<i64>,
    pub settle_ms: u64,
    pub inputs: SessionIdleInputs,
}

/// Transition event emitted on `"session.idle.changed"` / topic `"sys.session.idle"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionIdleTransitionEvent {
    pub event: String,
    pub session_id: String,
    pub agent_id: String,
    pub name: String,
    pub truly_idle: bool,
    pub previous_truly_idle: bool,
    pub verdict: IdleVerdict,
    pub reasons: Vec<String>,
    pub unknown_inputs: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_activity_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_stamp: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_closed_at_ms: Option<i64>,
    pub settle_ms: u64,
    pub transition_at_ms: i64,
}

/// Pure, deterministic evaluation of the authoritative `truly_idle` predicate.
/// Any unknown input fails closed (`verdict = Unknown`, `truly_idle = false`).
#[allow(clippy::too_many_arguments)]
pub fn evaluate_session_idle_status(
    session_id: String,
    agent_id: String,
    name: String,
    checked_at_ms: i64,
    settle_ms: u64,
    last_activity_at_ms: Option<i64>,
    root_turn: RootTurnInput,
    background_work: BackgroundWorkInput,
    delivery_queue: DeliveryQueueInput,
    pending_approvals: PendingApprovalsInput,
) -> SessionIdleStatus {
    let mut reasons = Vec::new();
    let mut unknown_inputs = Vec::new();

    if root_turn.state == "unknown" {
        unknown_inputs.push("root_turn".to_owned());
        reasons.push("root_turn_unknown".to_owned());
    } else if !root_turn.closed || root_turn.active_turn {
        reasons.push("root_turn_open".to_owned());
    }

    if background_work.live {
        if background_work.live_subagents > 0 {
            reasons.push(format!("live_subagents:{}", background_work.live_subagents));
        }
        if background_work.live_background_processes > 0 {
            reasons.push(format!(
                "live_background_processes:{}",
                background_work.live_background_processes
            ));
        }
        if background_work.live_build_queue_jobs > 0 {
            reasons.push(format!(
                "live_build_queue_jobs:{}",
                background_work.live_build_queue_jobs
            ));
        }
        if background_work.live_subagents == 0
            && background_work.live_background_processes == 0
            && background_work.live_build_queue_jobs == 0
        {
            reasons.push("live_background_work".to_owned());
        }
    }

    if !delivery_queue.idle {
        if delivery_queue.pending_deliveries > 0 {
            reasons.push(format!(
                "pending_deliveries:{}",
                delivery_queue.pending_deliveries
            ));
        }
        if delivery_queue.injecting_deliveries > 0 {
            reasons.push(format!(
                "injecting_deliveries:{}",
                delivery_queue.injecting_deliveries
            ));
        }
        if delivery_queue.queued_commands > 0 {
            reasons.push(format!("queued_commands:{}", delivery_queue.queued_commands));
        }
    }

    match pending_approvals.pending_permissions {
        None => {
            unknown_inputs.push("pending_permissions".to_owned());
            reasons.push("pending_permissions_unknown".to_owned());
        }
        Some(count) if count > 0 => {
            reasons.push(format!("pending_permissions:{count}"));
        }
        Some(_) => {}
    }
    if pending_approvals.pending_attention > 0 {
        reasons.push(format!(
            "pending_attention:{}",
            pending_approvals.pending_attention
        ));
    }

    let idle_for_ms = last_activity_at_ms.map(|ts| checked_at_ms.saturating_sub(ts).max(0));
    if unknown_inputs.is_empty() && reasons.is_empty() && settle_ms > 0 {
        match idle_for_ms {
            None => {
                unknown_inputs.push("last_activity_at".to_owned());
                reasons.push("last_activity_unknown".to_owned());
            }
            Some(elapsed) if (elapsed as u64) < settle_ms => {
                reasons.push(format!("settle_period_pending:{elapsed}ms<{settle_ms}ms"));
            }
            Some(_) => {}
        }
    }

    let (verdict, truly_idle) = if !unknown_inputs.is_empty() {
        (IdleVerdict::Unknown, false)
    } else if !reasons.is_empty() {
        (IdleVerdict::Busy, false)
    } else {
        (IdleVerdict::TrulyIdle, true)
    };

    SessionIdleStatus {
        session_id,
        agent_id,
        name,
        checked_at_ms,
        truly_idle,
        verdict,
        reasons,
        unknown_inputs,
        last_activity_at_ms,
        idle_for_ms,
        settle_ms,
        inputs: SessionIdleInputs {
            root_turn,
            background_work,
            delivery_queue,
            pending_approvals,
        },
    }
}

#[derive(Debug, Clone)]
struct SessionDebounceState {
    emitted_truly_idle: bool,
    idle_candidate_since_ms: Option<i64>,
    closed_turn_stamp: Option<String>,
    closed_turn_at_ms: Option<i64>,
}

/// Stateful per-session debounced transition tracker for `session.idle.changed`.
pub struct SessionIdleTracker {
    default_settle_ms: Mutex<u64>,
    per_session_settle_ms: Mutex<HashMap<String, u64>>,
    subscribed_sessions: Mutex<HashSet<String>>,
    states: Mutex<HashMap<String, SessionDebounceState>>,
    wake: Arc<tokio::sync::Notify>,
    driver_started: AtomicBool,
}

impl Default for SessionIdleTracker {
    fn default() -> Self {
        Self::new(DEFAULT_IDLE_SETTLE_MS)
    }
}

impl SessionIdleTracker {
    pub fn new(default_settle_ms: u64) -> Self {
        Self {
            default_settle_ms: Mutex::new(default_settle_ms),
            per_session_settle_ms: Mutex::new(HashMap::new()),
            subscribed_sessions: Mutex::new(HashSet::new()),
            states: Mutex::new(HashMap::new()),
            wake: Arc::new(tokio::sync::Notify::new()),
            driver_started: AtomicBool::new(false),
        }
    }

    /// Subscribe a specific session to debounced `session.idle.changed` transitions and wake the
    /// daemon background watcher.
    pub fn subscribe_session(&self, session_id: &str, settle_ms: u64) {
        self.per_session_settle_ms
            .lock()
            .unwrap()
            .insert(session_id.to_owned(), settle_ms);
        self.subscribed_sessions
            .lock()
            .unwrap()
            .insert(session_id.to_owned());
        self.wake.notify_one();
    }

    pub fn subscribed_session_ids(&self) -> Vec<String> {
        self.subscribed_sessions
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect()
    }

    /// Compute the next sleep interval for the background idle watcher based on any pending
    /// settle deadlines among subscribed sessions.
    pub fn next_settle_wait(&self, now_ms: i64) -> Duration {
        let subscribed = self.subscribed_sessions.lock().unwrap().clone();
        let states = self.states.lock().unwrap();
        let mut min_wait_ms: u64 = 1_000;
        for sid in subscribed {
            if let Some(entry) = states.get(&sid) {
                if !entry.emitted_truly_idle {
                    if let Some(since) = entry.idle_candidate_since_ms {
                        let settle_ms = self.effective_settle_ms(&sid);
                        let elapsed = now_ms.saturating_sub(since).max(0) as u64;
                        let remaining = settle_ms.saturating_sub(elapsed).max(20);
                        min_wait_ms = min_wait_ms.min(remaining);
                    }
                }
            }
        }
        Duration::from_millis(min_wait_ms)
    }

    pub fn notify_activity_change(&self) {
        self.wake.notify_one();
    }

    /// Configure the debounce settle period for one session (or the default when `session_id` is `None`).
    pub fn set_settle_ms(&self, session_id: Option<&str>, settle_ms: u64) {
        match session_id {
            Some(sid) => {
                self.per_session_settle_ms
                    .lock()
                    .unwrap()
                    .insert(sid.to_owned(), settle_ms);
            }
            None => {
                *self.default_settle_ms.lock().unwrap() = settle_ms;
            }
        }
    }

    pub fn effective_settle_ms(&self, session_id: &str) -> u64 {
        self.per_session_settle_ms
            .lock()
            .unwrap()
            .get(session_id)
            .copied()
            .unwrap_or_else(|| *self.default_settle_ms.lock().unwrap())
    }

    /// Track a stable per-closed-turn anchor timestamp for `session_id` so periodic heartbeats
    /// or repeated status reads never drift `turn_closed_at_ms` or prevent settling.
    pub fn anchor_closed_turn(
        &self,
        session_id: &str,
        turn_stamp: Option<&str>,
        root_closed: bool,
        activity_ms: Option<i64>,
        now_ms: i64,
    ) -> Option<i64> {
        let mut states = self.states.lock().unwrap();
        let entry = states
            .entry(session_id.to_owned())
            .or_insert(SessionDebounceState {
                emitted_truly_idle: false,
                idle_candidate_since_ms: None,
                closed_turn_stamp: None,
                closed_turn_at_ms: None,
            });
        if !root_closed {
            entry.closed_turn_stamp = None;
            entry.closed_turn_at_ms = None;
            return None;
        }
        let stamp_owned = turn_stamp.map(str::to_owned);
        if entry.closed_turn_at_ms.is_some() && entry.closed_turn_stamp == stamp_owned {
            return entry.closed_turn_at_ms;
        }
        let anchor = activity_ms.filter(|ts| *ts > 0).unwrap_or(now_ms);
        entry.closed_turn_stamp = stamp_owned;
        entry.closed_turn_at_ms = Some(anchor);
        Some(anchor)
    }

    /// Observe an evaluated `SessionIdleStatus` (evaluated with `settle_ms = 0` or any settle window)
    /// and return a `SessionIdleTransitionEvent` ONLY on debounced `false -> true` or immediate
    /// `true -> false` transitions.
    pub fn observe(&self, status: &SessionIdleStatus) -> Option<SessionIdleTransitionEvent> {
        let settle_ms = self.effective_settle_ms(&status.session_id);
        let mut states = self.states.lock().unwrap();
        let entry = states
            .entry(status.session_id.clone())
            .or_insert(SessionDebounceState {
                emitted_truly_idle: false,
                idle_candidate_since_ms: None,
                closed_turn_stamp: None,
                closed_turn_at_ms: None,
            });

        let raw_idle = status.unknown_inputs.is_empty()
            && status.inputs.root_turn.closed
            && !status.inputs.root_turn.active_turn
            && !status.inputs.background_work.live
            && status.inputs.delivery_queue.idle
            && status.inputs.pending_approvals.clear;

        if !raw_idle {
            entry.idle_candidate_since_ms = None;
            if entry.emitted_truly_idle {
                entry.emitted_truly_idle = false;
                return Some(SessionIdleTransitionEvent {
                    event: SESSION_IDLE_CHANGED_EVENT.to_owned(),
                    session_id: status.session_id.clone(),
                    agent_id: status.agent_id.clone(),
                    name: status.name.clone(),
                    truly_idle: false,
                    previous_truly_idle: true,
                    verdict: status.verdict,
                    reasons: status.reasons.clone(),
                    unknown_inputs: status.unknown_inputs.clone(),
                    last_activity_at_ms: status.last_activity_at_ms,
                    turn_stamp: status.inputs.root_turn.turn_stamp.clone(),
                    turn_closed_at_ms: status.inputs.root_turn.turn_closed_at_ms,
                    settle_ms,
                    transition_at_ms: status.checked_at_ms,
                });
            }
            return None;
        }

        if entry.emitted_truly_idle {
            return None;
        }

        let since = *entry
            .idle_candidate_since_ms
            .get_or_insert(status.checked_at_ms);
        let settled_elapsed = status.checked_at_ms.saturating_sub(since).max(0) as u64;
        if settled_elapsed < settle_ms {
            return None;
        }

        entry.emitted_truly_idle = true;
        Some(SessionIdleTransitionEvent {
            event: SESSION_IDLE_CHANGED_EVENT.to_owned(),
            session_id: status.session_id.clone(),
            agent_id: status.agent_id.clone(),
            name: status.name.clone(),
            truly_idle: true,
            previous_truly_idle: false,
            verdict: IdleVerdict::TrulyIdle,
            reasons: Vec::new(),
            unknown_inputs: Vec::new(),
            last_activity_at_ms: status.last_activity_at_ms,
            turn_stamp: status.inputs.root_turn.turn_stamp.clone(),
            turn_closed_at_ms: status.inputs.root_turn.turn_closed_at_ms,
            settle_ms,
            transition_at_ms: status.checked_at_ms,
        })
    }
}

fn is_build_queue_entry(entry: &nexus_contracts::RuntimeSubagentSummary) -> bool {
    let id_lower = entry.id.to_ascii_lowercase();
    let task_lower = entry
        .task
        .as_deref()
        .unwrap_or("")
        .to_ascii_lowercase();
    id_lower.contains("bq")
        || id_lower.contains("buildbox")
        || task_lower.starts_with("bq ")
        || task_lower.contains(" bq ")
        || task_lower.contains("buildbox")
}

impl AppState {
    /// Compute the authoritative `truly_idle` status for a single registered agent session.
    pub async fn session_idle_status(
        &self,
        req: SessionIdleStatusRequest,
    ) -> Result<SessionIdleStatus, ContractError> {
        let now_ms = nexus_common::now();
        let sessions = Sessions::new(&self.store)
            .list_all()
            .await
            .map_err(|e| e.to_contract_error())?;

        let target_sid = req
            .session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let target_name = req
            .name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        if target_sid.is_none() && target_name.is_none() {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "session.idle_status requires sessionId or name".to_owned(),
            });
        }

        let row = sessions
            .into_iter()
            .find(|s| {
                s.is_agent()
                    && (target_sid.is_some_and(|id| s.session_id.0 == id)
                        || target_name.is_some_and(|n| {
                            s.display_name() == n
                                || s.agent_id.as_deref() == Some(n)
                                || s.session_id.0 == n
                        }))
            })
            .ok_or_else(|| ContractError {
                code: codes::NOT_FOUND,
                message: format!(
                    "agent session not found: {}",
                    target_sid.or(target_name).unwrap_or("<empty>")
                ),
            })?;

        let sid = &row.session_id;
        let agent_id = row
            .agent_id
            .clone()
            .unwrap_or_else(|| sid.0.clone());
        let name = row.display_name().to_owned();

        let runtime = AgentRuntimes::new(&self.store)
            .find_by_runtime_id(&sid.0)
            .await
            .ok()
            .flatten();
        let os_pid = runtime
            .as_ref()
            .and_then(|r| r.os_pid)
            .and_then(|p| u32::try_from(p).ok())
            .filter(|p| *p > 0);

        // 1. Root turn state
        let active_turns: HashSet<SessionId> =
            self.agent.active_turn_sessions().into_iter().collect();
        let turn_obs = self.agent.observe_turn(sid);
        let ws_turn_active = self.ws.is_foreground_turn_active(&sid.0);
        let active_turn = turn_obs.state == TurnState::NativeOpen
            || active_turns.contains(sid)
            || ws_turn_active == Some(true);
        let (root_state_str, root_closed) = if active_turn {
            ("active".to_owned(), false)
        } else {
            match turn_obs.state {
                TurnState::VerifiedIdle => ("verified_idle".to_owned(), true),
                TurnState::NativeOpen => ("active".to_owned(), false),
                // Fail closed whenever native turn observation is Unknown or Unavailable; never
                // promote a default-initialized `ws_turn_active == Some(false)` to verified_idle.
                TurnState::Unknown | TurnState::Unavailable => ("unknown".to_owned(), false),
            }
        };
        let turn_stamp = turn_obs
            .stamp
            .as_ref()
            .map(|st| format!("{}:{}", st.owner, st.revision));
        // Real session activity ONLY (ActivityLivenessTracker) — periodic daemon heartbeats
        // (`runtime.last_heartbeat`, `row.last_heartbeat`) are intentionally excluded so an idle
        // session never gets held below `settle_ms` or drifts `lastActivityAtMs` within one closed turn.
        let activity_liveness_ms = self
            .activity_liveness
            .last_activity_ms(&sid.0)
            .filter(|ts| *ts > 0);
        let turn_closed_at_ms = self.idle_tracker.anchor_closed_turn(
            &sid.0,
            turn_stamp.as_deref(),
            root_closed && !active_turn,
            activity_liveness_ms,
            now_ms,
        );
        let root_turn = RootTurnInput {
            closed: root_closed,
            state: root_state_str,
            active_turn,
            turn_stamp,
            turn_closed_at_ms,
            observed_at_ms: now_ms,
        };

        // 2. Background work (subagents + background processes + build-queue jobs)
        let roots = os_pid
            .map(|pid| vec![(sid.0.clone(), pid)])
            .unwrap_or_default();
        let bg_entries = self.subagents.snapshot_for_runtime(&sid.0, &roots);
        let (live_subagents, live_bg_total) = split_live_background_work(&bg_entries);
        let live_bq = bg_entries
            .iter()
            .filter(|e| e.live && is_build_queue_entry(e))
            .count();
        let live_bg_non_bq = live_bg_total.saturating_sub(live_bq);
        let bg_live = has_live_background_work(&self.subagents, &sid.0, os_pid)
            || live_subagents > 0
            || live_bg_total > 0;
        let background_work = BackgroundWorkInput {
            live: bg_live,
            live_subagents: live_subagents as u64,
            live_background_processes: live_bg_non_bq as u64,
            live_build_queue_jobs: live_bq as u64,
            observed_at_ms: now_ms,
        };

        // 3. Delivery & command queue
        let (in_flight_pending, injecting_deliveries, _) =
            self.doctor_pending_deliveries(sid, &agent_id, now_ms).await;
        let (queued_commands, _) = self.doctor_queued_commands(sid, &agent_id, now_ms).await;
        let delivery_idle =
            in_flight_pending == 0 && injecting_deliveries == 0 && queued_commands == 0;
        let delivery_queue = DeliveryQueueInput {
            idle: delivery_idle,
            pending_deliveries: in_flight_pending,
            injecting_deliveries,
            queued_commands,
            observed_at_ms: now_ms,
        };

        // 4. Pending permissions & attention
        let broker = self
            .hook_decisions
            .as_ref()
            .or_else(|| self.shared_hook_decisions.get());
        let pending_permissions = broker.map(|b| b.open_pending_for_session(&sid.0).len() as u64);
        let mut pending_attention = 0u64;
        if self.setup_screen_active.lock().unwrap().contains(sid) {
            pending_attention += 1;
        }
        if self.delivery_stuck_active.lock().unwrap().contains(sid) {
            pending_attention += 1;
        }
        let approvals_clear =
            pending_permissions == Some(0) && pending_attention == 0;
        let pending_approvals = PendingApprovalsInput {
            clear: approvals_clear,
            pending_permissions,
            pending_attention,
            observed_at_ms: now_ms,
        };

        // 5. Last activity timestamp: real session activity only (excluding periodic heartbeats),
        // falling back to the stable closed-turn anchor if no in-memory activity sample exists yet.
        let last_activity_at_ms = activity_liveness_ms.or(root_turn.turn_closed_at_ms);

        let status = evaluate_session_idle_status(
            sid.0.clone(),
            agent_id,
            name,
            now_ms,
            req.settle_ms,
            last_activity_at_ms,
            root_turn,
            background_work,
            delivery_queue,
            pending_approvals,
        );

        self.observe_and_emit_idle_transition(&status);
        Ok(status)
    }

    /// Ensure the daemon's single background watcher for subscribed `session.idle.changed`
    /// sessions is running. Exits cleanly when the daemon shutdown token is cancelled.
    pub fn ensure_idle_watcher_started(&self) {
        if self
            .idle_tracker
            .driver_started
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.idle_tracker
                .driver_started
                .store(false, Ordering::SeqCst);
            return;
        };
        let state = self.clone();
        let wake = self.idle_tracker.wake.clone();
        let shutdown = self.setup_monitor_shutdown.clone();
        handle.spawn(async move {
            loop {
                if shutdown.is_cancelled() {
                    break;
                }
                let sids = state.idle_tracker.subscribed_session_ids();
                for sid in sids {
                    let _ = state
                        .session_idle_status(SessionIdleStatusRequest {
                            session_id: Some(sid),
                            name: None,
                            settle_ms: 0,
                        })
                        .await;
                }
                let wait = state.idle_tracker.next_settle_wait(nexus_common::now());
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = wake.notified() => {}
                    _ = tokio::time::sleep(wait) => {}
                }
            }
        });
    }

    /// Observe `status` against the debounced tracker and emit `"session.idle.changed"`
    /// on transition (both `WsSink` notification and consolidated consumer bus channel
    /// `"sys.session.idle"` so `nx_script_` services react via `bus.receive` with zero polling).
    pub fn observe_and_emit_idle_transition(
        &self,
        status: &SessionIdleStatus,
    ) -> Option<SessionIdleTransitionEvent> {
        let transition = self.idle_tracker.observe(status)?;
        let payload: Value = serde_json::to_value(&transition).unwrap_or_else(|_| json!({}));
        let notif = nexus_contracts::Notification {
            jsonrpc: "2.0".into(),
            method: SESSION_IDLE_CHANGED_EVENT.into(),
            params: Some(payload.clone()),
        };
        self.ws.publish_notification(notif);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let store = self.store.clone();
            let key = transition.session_id.clone();
            let payload_b64 = {
                use base64::Engine as _;
                let bytes = serde_json::to_vec(&payload).unwrap_or_default();
                base64::engine::general_purpose::STANDARD.encode(bytes)
            };
            let at_ms = transition.transition_at_ms;
            handle.spawn(async move {
                let mut who = nexus_store::repos::consumer_bus::Principal::consumer(
                    "local-operator",
                    "nexus",
                );
                who.operator = true;
                who.system = true;
                let params = json!({
                    "channel": SESSION_IDLE_BUS_TOPIC,
                    "key": key,
                    "payload": payload_b64,
                    "ttlMs": 3_600_000,
                });
                let _ = nexus_store::repos::consumer_bus::ConsumerBus::new(&store)
                    .request(who, "publishStatus", params, at_ms)
                    .await;
            });
        }
        Some(transition)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clear_inputs(ts: i64) -> (
        RootTurnInput,
        BackgroundWorkInput,
        DeliveryQueueInput,
        PendingApprovalsInput,
    ) {
        (
            RootTurnInput {
                closed: true,
                state: "verified_idle".into(),
                active_turn: false,
                turn_stamp: Some("owner_1:7".into()),
                turn_closed_at_ms: Some(ts),
                observed_at_ms: ts,
            },
            BackgroundWorkInput {
                live: false,
                live_subagents: 0,
                live_background_processes: 0,
                live_build_queue_jobs: 0,
                observed_at_ms: ts,
            },
            DeliveryQueueInput {
                idle: true,
                pending_deliveries: 0,
                injecting_deliveries: 0,
                queued_commands: 0,
                observed_at_ms: ts,
            },
            PendingApprovalsInput {
                clear: true,
                pending_permissions: Some(0),
                pending_attention: 0,
                observed_at_ms: ts,
            },
        )
    }

    #[test]
    fn truly_idle_requires_all_inputs_clear_and_settled() {
        let (root, bg, del, app) = clear_inputs(10_000);
        let status = evaluate_session_idle_status(
            "s_1".into(),
            "a_1".into(),
            "worker".into(),
            15_000,
            3_000,
            Some(10_000),
            root,
            bg,
            del,
            app,
        );
        assert!(status.truly_idle);
        assert_eq!(status.verdict, IdleVerdict::TrulyIdle);
        assert!(status.reasons.is_empty());
        assert!(status.unknown_inputs.is_empty());
        assert_eq!(status.idle_for_ms, Some(5_000));
    }

    #[test]
    fn busy_inputs_name_exact_blocking_reasons() {
        let (mut root, bg, del, app) = clear_inputs(10_000);
        root.closed = false;
        root.active_turn = true;
        root.state = "active".into();
        let s = evaluate_session_idle_status(
            "s_1".into(),
            "a_1".into(),
            "worker".into(),
            10_000,
            0,
            Some(10_000),
            root,
            bg,
            del,
            app,
        );
        assert!(!s.truly_idle);
        assert_eq!(s.verdict, IdleVerdict::Busy);
        assert!(s.reasons.iter().any(|r| r == "root_turn_open"));

        let (root, mut bg, mut del, mut app) = clear_inputs(10_000);
        bg.live = true;
        bg.live_subagents = 1;
        bg.live_build_queue_jobs = 2;
        del.idle = false;
        del.queued_commands = 3;
        app.clear = false;
        app.pending_permissions = Some(1);
        app.pending_attention = 1;
        let s = evaluate_session_idle_status(
            "s_1".into(),
            "a_1".into(),
            "worker".into(),
            10_000,
            0,
            Some(10_000),
            root,
            bg,
            del,
            app,
        );
        assert!(!s.truly_idle);
        assert_eq!(s.verdict, IdleVerdict::Busy);
        assert!(s.reasons.contains(&"live_subagents:1".to_owned()));
        assert!(s.reasons.contains(&"live_build_queue_jobs:2".to_owned()));
        assert!(s.reasons.contains(&"queued_commands:3".to_owned()));
        assert!(s.reasons.contains(&"pending_permissions:1".to_owned()));
        assert!(s.reasons.contains(&"pending_attention:1".to_owned()));
    }

    #[test]
    fn unknown_inputs_fail_closed_and_name_the_unknown() {
        let (mut root, bg, del, mut app) = clear_inputs(10_000);
        root.state = "unknown".into();
        root.closed = false;
        app.pending_permissions = None;
        app.clear = false;
        let s = evaluate_session_idle_status(
            "s_1".into(),
            "a_1".into(),
            "worker".into(),
            10_000,
            0,
            Some(10_000),
            root,
            bg,
            del,
            app,
        );
        assert!(!s.truly_idle);
        assert_eq!(s.verdict, IdleVerdict::Unknown);
        assert!(s.unknown_inputs.contains(&"root_turn".to_owned()));
        assert!(s.unknown_inputs.contains(&"pending_permissions".to_owned()));
        assert!(s.reasons.contains(&"root_turn_unknown".to_owned()));
        assert!(s.reasons.contains(&"pending_permissions_unknown".to_owned()));
    }

    #[test]
    fn transition_tracker_debounces_idle_and_emits_busy_immediately() {
        let tracker = SessionIdleTracker::new(3_000);
        tracker.set_settle_ms(Some("s_1"), 2_000);

        // t=10_000: first idle observation starts debounce, does not emit yet.
        let (root, bg, del, app) = clear_inputs(10_000);
        let s0 = evaluate_session_idle_status(
            "s_1".into(),
            "a_1".into(),
            "worker".into(),
            10_000,
            0,
            Some(10_000),
            root,
            bg,
            del,
            app,
        );
        assert!(tracker.observe(&s0).is_none());

        // t=11_500: still under 2000ms settle window -> no emission.
        let mut s1 = s0.clone();
        s1.checked_at_ms = 11_500;
        assert!(tracker.observe(&s1).is_none());

        // t=12_000: settle window reached -> emits truly_idle=true ONCE.
        let mut s2 = s0.clone();
        s2.checked_at_ms = 12_000;
        let ev = tracker.observe(&s2).expect("must emit idle transition");
        assert!(ev.truly_idle);
        assert!(!ev.previous_truly_idle);
        assert_eq!(ev.settle_ms, 2_000);

        // t=13_000: still idle -> does not re-emit.
        let mut s3 = s0.clone();
        s3.checked_at_ms = 13_000;
        assert!(tracker.observe(&s3).is_none());

        // t=13_100: becomes busy -> emits truly_idle=false IMMEDIATELY (0 debounce).
        let (mut root, bg, del, app) = clear_inputs(13_100);
        root.active_turn = true;
        root.closed = false;
        root.state = "active".into();
        let s_busy = evaluate_session_idle_status(
            "s_1".into(),
            "a_1".into(),
            "worker".into(),
            13_100,
            0,
            Some(13_100),
            root,
            bg,
            del,
            app,
        );
        let busy_ev = tracker
            .observe(&s_busy)
            .expect("busy transition must emit immediately");
        assert!(!busy_ev.truly_idle);
        assert!(busy_ev.previous_truly_idle);
        assert_eq!(busy_ev.verdict, IdleVerdict::Busy);
    }

    #[test]
    fn closed_turn_anchor_stays_stable_across_reads_until_new_turn() {
        let tracker = SessionIdleTracker::new(3_000);
        let a1 = tracker.anchor_closed_turn("s_1", Some("owner:1"), true, None, 10_000);
        let a2 = tracker.anchor_closed_turn("s_1", Some("owner:1"), true, None, 15_000);
        assert_eq!(a1, Some(10_000));
        assert_eq!(a2, Some(10_000));
        // Turn reopens -> clears anchor.
        assert_eq!(
            tracker.anchor_closed_turn("s_1", Some("owner:2"), false, Some(16_000), 16_000),
            None
        );
        // Next turn closes -> new stable anchor.
        let a3 = tracker.anchor_closed_turn("s_1", Some("owner:2"), true, Some(18_000), 18_500);
        assert_eq!(a3, Some(18_000));
    }

    #[tokio::test]
    async fn sys_session_idle_publish_status_and_ephemeral_receive_roundtrip() {
        let db = nexus_store::DaemonStore::open(":memory:").await.unwrap();
        let store = db.compatibility_store();
        let bus = nexus_store::repos::consumer_bus::ConsumerBus::new(&store);
        let mut sys_who = nexus_store::repos::consumer_bus::Principal::consumer(
            "local-operator",
            "nexus",
        );
        sys_who.operator = true;
        sys_who.system = true;
        let service_who = nexus_store::repos::consumer_bus::Principal::consumer(
            "nx_script_donecheck",
            "donecheck",
        );
        use base64::Engine as _;
        let body = base64::engine::general_purpose::STANDARD.encode(b"{\"trulyIdle\":true}");
        let published = bus
            .request(
                sys_who,
                "publishStatus",
                json!({
                    "channel": SESSION_IDLE_BUS_TOPIC,
                    "key": "s_1",
                    "payload": body,
                    "ttlMs": 3_600_000,
                }),
                10_000,
            )
            .await
            .expect("sys.session.idle publishStatus must succeed");
        assert!(published.get("messageId").is_some());

        let received = bus
            .request(
                service_who,
                "receive",
                json!({
                    "channel": SESSION_IDLE_BUS_TOPIC,
                    "cursor": 0,
                    "limit": 10,
                }),
                10_500,
            )
            .await
            .expect("service actor must receive ephemeral sys.session.idle deliveries");
        let deliveries = received["deliveries"].as_array().unwrap();
        assert_eq!(deliveries.len(), 1);
        assert_eq!(deliveries[0]["key"].as_str(), Some("s_1"));
    }

    #[tokio::test]
    async fn watcher_driver_emits_after_settle_without_second_client_poll() {
        let tracker = Arc::new(SessionIdleTracker::new(3_000));
        tracker.subscribe_session("s_auto", 40);
        let (root, bg, del, app) = clear_inputs(1_000);
        let s0 = evaluate_session_idle_status(
            "s_auto".into(),
            "a_auto".into(),
            "worker".into(),
            1_000,
            0,
            Some(1_000),
            root,
            bg,
            del,
            app,
        );
        // Initial observation arms the 40ms settle timer without emitting yet.
        assert!(tracker.observe(&s0).is_none());
        let wait = tracker.next_settle_wait(1_010);
        assert!(
            wait <= Duration::from_millis(40),
            "watcher must schedule wakeup within remaining settle window, got {wait:?}"
        );
        // Background wakeup after settle elapses emits the transition with zero client poll.
        let mut s1 = s0.clone();
        s1.checked_at_ms = 1_050;
        let ev = tracker
            .observe(&s1)
            .expect("watcher wakeup after settle_ms must emit truly_idle transition");
        assert!(ev.truly_idle);
        assert_eq!(ev.settle_ms, 40);
    }
}

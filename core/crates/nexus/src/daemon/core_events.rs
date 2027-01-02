//! Single core choke point for live and durable daemon event fan-out.
//!
//! Every live piece (`WsSink` text, thinking, tool calls, turn boundaries), agent status change,
//! prompt queue update, accepted-message wake, and saved-data wake passes through [`CoreEventHub`]
//! in strict order:
//!   1. hooks that may change or refuse have already decided,
//!   2. conversation `step` (if applicable) and ephemeral per-boot `(boot_id, live_seq)` are
//!      assigned,
//!   3. durable state is persisted by the caller before fan-out,
//!   4. subscribers receive frames through non-blocking bounded per-subscriber queues.
//!
//! `(boot_id, live_seq)` is strictly ephemeral per-connection gap detection: it is never stored
//! and never compared with a conversation `step` or database row number.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde_json::{json, Value};
use tokio::sync::Notify;
use uuid::Uuid;

/// Event kind names carried on the `live.subscribe` stream.
pub const EVENT_LIVE_PIECE: &str = "live.piece";
pub const EVENT_LIVE_AGENT_STATUS: &str = "live.agent_status";
pub const EVENT_LIVE_AGENT_HEALTH: &str = "live.agent_health";
pub const EVENT_LIVE_QUEUE: &str = "live.queue";
pub const EVENT_LIVE_QUESTION: &str = "live.question";
pub const EVENT_LIVE_SETTLED: &str = "live.settled";
pub const EVENT_LIVE_MESSAGE: &str = "live.message";
pub const EVENT_LIVE_THREAD: &str = "live.thread";
pub const EVENT_LIVE_UNREAD: &str = "live.unread";
pub const EVENT_LIVE_ACCOUNTS: &str = "live.accounts";
pub const EVENT_LIVE_LOG_SETTINGS: &str = "logs.settings.changed";
pub const EVENT_LIVE_JOBS: &str = "jobs.updated";
pub const EVENT_LIVE_SNAPSHOT: &str = "live.snapshot";
pub const EVENT_LIVE_GAP: &str = "live.gap";

/// Known live piece kinds emitted by `WsSink` and proxy text previews. Anything else is never
/// silently dropped: it is emitted with `pieceKind: "unknown"`, its raw kind, its program, and its
/// full payload, and increments [`CoreEventHub::unknown_piece_count`].
pub const KNOWN_PIECE_KINDS: &[&str] = &[
    "text",
    "text_preview",
    "text_preview_clear",
    "thinking",
    "tool_call",
    "user_input",
    "plan",
    "commands",
    "compaction",
    "question",
    "settled",
    "raw",
    "turn_start",
    "turn_end",
    "turn_recorded",
    "delivery_status",
];

pub fn is_known_piece_kind(kind: &str) -> bool {
    KNOWN_PIECE_KINDS.contains(&kind)
}

/// Default per-subscriber live queue bounds.
pub const DEFAULT_MAX_LIVE_QUEUE_FRAMES: usize = 256;
pub const DEFAULT_MAX_LIVE_QUEUE_BYTES: usize = 1024 * 1024;

/// Maximum retained open-turn text/thinking preview bytes per session in the in-memory snapshot.
const MAX_SNAPSHOT_ACCUM_BYTES: usize = 128 * 1024;
/// Maximum retained wire frames per open turn so a reconnecting bridge can fill `live.wal`
/// completely (including finished tool steps and `turn_end`) until `turn_recorded`.
const MAX_OPEN_TURN_FRAMES: usize = 512;
const MAX_OPEN_TURN_FRAME_BYTES: usize = 512 * 1024;
const MAX_TRACKED_SESSIONS: usize = 1024;
const MAX_RECENT_RECORDED_TURNS: usize = 256;
/// Safe encoded byte budget for a single `live.snapshot` wire frame (half of
/// `MAX_DAEMON_IPC_FRAME_LEN` = 16 MiB) so many parallel open turns never disconnect a subscriber.
pub const MAX_LIVE_SNAPSHOT_WIRE_BYTES: usize = 8 * 1024 * 1024;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Filter describing which event kinds and chats a subscriber wants to receive.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CoreEventFilter {
    pub events: HashSet<String>,
    pub sessions: Option<HashSet<String>>,
    pub agents: Option<HashSet<String>>,
}

impl CoreEventFilter {
    pub fn wants_event(&self, event: &str) -> bool {
        self.events.contains(event)
    }

    pub fn wants_any_live(&self) -> bool {
        self.events.contains(EVENT_LIVE_PIECE)
            || self.events.contains(EVENT_LIVE_AGENT_STATUS)
            || self.events.contains(EVENT_LIVE_AGENT_HEALTH)
            || self.events.contains(EVENT_LIVE_QUEUE)
            || self.events.contains(EVENT_LIVE_QUESTION)
            || self.events.contains(EVENT_LIVE_SETTLED)
            || self.events.contains(EVENT_LIVE_MESSAGE)
            || self.events.contains(EVENT_LIVE_THREAD)
            || self.events.contains("command.done")
            || self.events.contains("command.refused")
            || self.events.contains(EVENT_LIVE_UNREAD)
            || self.events.contains(EVENT_LIVE_ACCOUNTS)
            || self.events.contains(EVENT_LIVE_LOG_SETTINGS)
            || self.events.contains(EVENT_LIVE_JOBS)
    }

    pub fn matches_target(&self, session_id: Option<&str>, agent_id: Option<&str>) -> bool {
        if let Some(sessions) = &self.sessions {
            match session_id {
                Some(sid) if sessions.contains(sid) => {}
                _ => return false,
            }
        }
        if let Some(agents) = &self.agents {
            match agent_id {
                Some(aid) if agents.contains(aid) => {}
                _ => return false,
            }
        }
        true
    }
}

/// A single live event emitted through the core live-stream choke point.
#[derive(Debug, Clone)]
pub struct CoreEventFrame {
    pub event: &'static str,
    pub boot_id: String,
    pub live_seq: u64,
    pub agent_id: Option<String>,
    pub session_id: Option<String>,
    pub helper_id: Option<String>,
    pub parent_turn_id: Option<String>,
    pub step: Option<u64>,
    pub message_id: Option<String>,
    pub client_message_id: Option<String>,
    pub stream_event_id: Option<i64>,
    pub occurred_at: i64,
    pub data: Value,
    pub approx_bytes: usize,
}

impl CoreEventFrame {
    pub fn to_wire_json(&self, filter_epoch: u64) -> Value {
        json!({
            "event": self.event,
            "bootId": self.boot_id,
            "liveSeq": self.live_seq,
            "filterEpoch": filter_epoch,
            "agentId": self.agent_id,
            "sessionId": self.session_id,
            "helperId": self.helper_id,
            "parentTurnId": self.parent_turn_id,
            "step": self.step,
            "messageId": self.message_id,
            "clientMessageId": self.client_message_id,
            "streamEventId": self.stream_event_id,
            "occurredAt": self.occurred_at,
            "data": self.data,
        })
    }
}

/// Latest live state of an agent/session for mid-stream snapshot recovery.
#[derive(Debug, Clone)]
pub struct AgentStatusSnapshot {
    pub agent_id: Option<String>,
    pub session_id: String,
    pub presence: String,
    pub paused: bool,
    pub turn_active: bool,
    pub model: Option<String>,
    pub running_model: Option<String>,
    pub effort: Option<String>,
    pub running_effort: Option<String>,
    pub model_report: Option<Value>,
    pub occurred_at: i64,
}

impl AgentStatusSnapshot {
    fn to_json(&self) -> Value {
        let mut out = json!({
            "agentId": self.agent_id,
            "sessionId": self.session_id,
            "presence": self.presence,
            "paused": self.paused,
            "turnActive": self.turn_active,
            "occurredAt": self.occurred_at,
        });
        if let Some(obj) = out.as_object_mut() {
            if let Some(ref report) = self.model_report {
                obj.insert("model".into(), json!(self.model));
                obj.insert("runningModel".into(), json!(self.running_model));
                obj.insert("effort".into(), json!(self.effort));
                obj.insert("runningEffort".into(), json!(self.running_effort));
                obj.insert("modelReport".into(), report.clone());
            } else {
                if let Some(ref model) = self.model {
                    obj.insert("model".into(), json!(model));
                }
                if let Some(ref running_model) = self.running_model {
                    obj.insert("runningModel".into(), json!(running_model));
                }
                if let Some(ref effort) = self.effort {
                    obj.insert("effort".into(), json!(effort));
                }
                if let Some(ref running_effort) = self.running_effort {
                    obj.insert("runningEffort".into(), json!(running_effort));
                }
            }
        }
        out
    }
}

/// Accumulated state of an in-progress turn so a mid-stream joiner or post-gap subscriber
/// immediately sees the open turn's step, text, tool calls, and questions so far.
#[derive(Debug, Clone)]
pub struct OpenTurnSnapshot {
    pub agent_id: Option<String>,
    pub session_id: String,
    pub helper_id: Option<String>,
    pub parent_turn_id: Option<String>,
    pub turn_id: Option<String>,
    pub step: Option<u64>,
    pub step_id: Option<String>,
    pub text_so_far: String,
    pub thinking_so_far: String,
    pub open_tool_calls: Vec<Value>,
    pub open_questions: Vec<Value>,
    /// Ordered wire frames emitted so far for this open turn (including finished tool steps and
    /// `turn_end`) so a reconnecting bridge can backfill `live.wal` without holes or duplicates
    /// until `turn_recorded`.
    pub frames: Vec<Value>,
    pub frames_bytes: usize,
    /// Number of frames omitted from `frames` due to per-turn or snapshot-wide bounds.
    pub frames_omitted: u64,
    /// Number of open questions omitted from `open_questions` due to snapshot wire-size bounds.
    pub open_questions_omitted: u64,
    pub omitted_from_seq: Option<u64>,
    pub omitted_to_seq: Option<u64>,
    pub truncated_reason: Option<&'static str>,
    /// True once `turn_end` was seen, while still waiting for `turn_recorded` from the recorder.
    pub ended: bool,
    pub started_at: i64,
    pub updated_at: i64,
}

impl OpenTurnSnapshot {
    fn record_omission(&mut self, live_seq: Option<u64>, reason: &'static str) {
        self.frames_omitted = self.frames_omitted.saturating_add(1);
        if let Some(seq) = live_seq {
            self.omitted_from_seq = Some(self.omitted_from_seq.map_or(seq, |cur| cur.min(seq)));
            self.omitted_to_seq = Some(self.omitted_to_seq.map_or(seq, |cur| cur.max(seq)));
        }
        if self.truncated_reason.is_none() {
            self.truncated_reason = Some(reason);
        }
    }

    fn shed_all_frames(&mut self, reason: &'static str) -> usize {
        if self.frames.is_empty() {
            return 0;
        }
        let drained: Vec<Value> = std::mem::take(&mut self.frames);
        for frame in drained {
            let live_seq = frame.get("liveSeq").and_then(Value::as_u64);
            self.record_omission(live_seq, reason);
        }
        self.truncated_reason = Some(reason);
        let freed = self.frames_bytes;
        self.frames_bytes = 0;
        freed
    }

    fn push_frame(&mut self, wire: Value, approx_bytes: usize) {
        let live_seq = wire.get("liveSeq").and_then(Value::as_u64);
        if self.frames_omitted == 0
            && self.frames.len() < MAX_OPEN_TURN_FRAMES
            && self.frames_bytes.saturating_add(approx_bytes) <= MAX_OPEN_TURN_FRAME_BYTES
        {
            self.frames_bytes = self.frames_bytes.saturating_add(approx_bytes);
            self.frames.push(wire);
        } else {
            let reason = if self.frames.len() >= MAX_OPEN_TURN_FRAMES {
                "max_frames"
            } else {
                "max_bytes"
            };
            self.record_omission(live_seq, reason);
        }
    }

    fn to_json(&self) -> Value {
        json!({
            "agentId": self.agent_id,
            "sessionId": self.session_id,
            "helperId": self.helper_id,
            "parentTurnId": self.parent_turn_id,
            "turnId": self.turn_id,
            "step": self.step,
            "stepId": self.step_id,
            "text": self.text_so_far,
            "thinking": self.thinking_so_far,
            "openToolCalls": self.open_tool_calls,
            "openQuestions": self.open_questions,
            "openQuestionsOmitted": self.open_questions_omitted,
            "frames": self.frames,
            "framesTruncated": self.frames_omitted > 0 || self.open_questions_omitted > 0,
            "framesOmitted": self.frames_omitted,
            "omittedFromSeq": self.omitted_from_seq,
            "omittedToSeq": self.omitted_to_seq,
            "truncatedReason": self.truncated_reason,
            "ended": self.ended,
            "startedAt": self.started_at,
            "updatedAt": self.updated_at,
        })
    }
}

/// Summary of a recently recorded turn so a reconnecting bridge that missed the one live
/// `turn_recorded` frame can reconcile and cut off its stale partial WAL cleanly.
#[derive(Debug, Clone)]
pub struct RecordedTurnSnapshot {
    pub agent_id: Option<String>,
    pub session_id: String,
    pub helper_id: Option<String>,
    pub turn_id: Option<String>,
    pub step: Option<u64>,
    pub step_id: Option<String>,
    pub client_message_id: Option<String>,
    pub complete: bool,
    pub expected_pieces: Option<u64>,
    pub recorded_pieces: Option<u64>,
    pub missing_pieces: Vec<u64>,
    pub dropped: bool,
    pub reason: String,
    pub occurred_at: i64,
}

impl RecordedTurnSnapshot {
    fn to_json(&self) -> Value {
        json!({
            "agentId": self.agent_id,
            "sessionId": self.session_id,
            "helperId": self.helper_id,
            "turnId": self.turn_id,
            "step": self.step,
            "stepId": self.step_id,
            "clientMessageId": self.client_message_id,
            "complete": self.complete,
            "expectedPieces": self.expected_pieces,
            "recordedPieces": self.recorded_pieces,
            "missingPieces": self.missing_pieces,
            "dropped": self.dropped,
            "reason": self.reason,
            "occurredAt": self.occurred_at,
        })
    }
}

/// Complete receipt details carried on `live.turn_recorded`.
#[derive(Debug, Clone)]
pub struct TurnRecordedReceipt {
    pub agent_id: Option<String>,
    pub session_id: String,
    pub helper_id: Option<String>,
    pub step: Option<u64>,
    pub step_id: Option<String>,
    pub turn_id: Option<String>,
    pub client_message_id: Option<String>,
    pub complete: bool,
    pub expected_pieces: Option<u64>,
    pub recorded_pieces: Option<u64>,
    pub missing_pieces: Vec<u64>,
    pub dropped: bool,
    pub reason: String,
    pub occurred_at: i64,
}

/// Latest queue snapshot for a session.
#[derive(Debug, Clone)]
pub struct QueueStateSnapshot {
    pub agent_id: Option<String>,
    pub session_id: String,
    pub data: Value,
    pub updated_at: i64,
}

impl QueueStateSnapshot {
    fn to_json(&self) -> Value {
        json!({
            "agentId": self.agent_id,
            "sessionId": self.session_id,
            "data": self.data,
            "updatedAt": self.updated_at,
        })
    }
}

/// Latest health snapshot of an agent/session for push-based health reporting.
#[derive(Debug, Clone)]
pub struct AgentHealthSnapshot {
    pub agent_id: Option<String>,
    pub session_id: String,
    pub occurred_at: i64,
    pub data: Value,
    pub fingerprint: Value,
}

impl AgentHealthSnapshot {
    pub fn to_json(&self) -> Value {
        self.data.clone()
    }
}

/// Point-in-time snapshot emitted on subscribe, filter update, and after a gap.
#[derive(Debug, Clone)]
pub struct LiveSnapshot {
    pub boot_id: String,
    pub live_seq: u64,
    pub filter_epoch: u64,
    pub agents: Vec<AgentStatusSnapshot>,
    pub agent_health: Vec<AgentHealthSnapshot>,
    pub open_turns: Vec<OpenTurnSnapshot>,
    pub recorded_turns: Vec<RecordedTurnSnapshot>,
    pub queues: Vec<QueueStateSnapshot>,
    pub channel_heads: Vec<Value>,
    pub unread_seen: Vec<Value>,
}

impl LiveSnapshot {
    pub fn to_wire_json(&self) -> Value {
        self.to_wire_json_with_meta(false, &BTreeSet::new(), &[])
    }

    fn to_wire_json_with_meta(
        &self,
        extra_truncated: bool,
        extra_omitted_sessions: &BTreeSet<String>,
        truncated_sections: &[&'static str],
    ) -> Value {
        let mut omitted_sessions: BTreeSet<String> = extra_omitted_sessions.clone();
        for turn in &self.open_turns {
            if turn.frames_omitted > 0 || turn.open_questions_omitted > 0 {
                omitted_sessions.insert(turn.session_id.clone());
            }
        }
        let omitted_list: Vec<String> = omitted_sessions.into_iter().collect();
        let truncated =
            extra_truncated || !omitted_list.is_empty() || !truncated_sections.is_empty();
        let mut data = json!({
            "agents": self.agents.iter().map(AgentStatusSnapshot::to_json).collect::<Vec<_>>(),
            "agentHealth": self.agent_health.iter().map(AgentHealthSnapshot::to_json).collect::<Vec<_>>(),
            "openTurns": self.open_turns.iter().map(OpenTurnSnapshot::to_json).collect::<Vec<_>>(),
            "recordedTurns": self.recorded_turns.iter().map(RecordedTurnSnapshot::to_json).collect::<Vec<_>>(),
            "truncated": truncated,
            "omittedSessions": omitted_list,
            "queues": self.queues.iter().map(QueueStateSnapshot::to_json).collect::<Vec<_>>(),
            "channelHeads": self.channel_heads,
            "unreadSeen": self.unread_seen,
        });
        if !truncated_sections.is_empty() {
            if let Some(obj) = data.as_object_mut() {
                obj.insert("truncatedSections".into(), json!(truncated_sections));
            }
        }
        json!({
            "event": EVENT_LIVE_SNAPSHOT,
            "bootId": self.boot_id,
            "liveSeq": self.live_seq,
            "filterEpoch": self.filter_epoch,
            "data": data,
        })
    }

    /// Encode the snapshot guaranteed to fit within `max_wire_bytes`, shedding bulky open-turn
    /// `frames`, previews, `openQuestions`, and (in extreme cases) non-turn snapshot sections
    /// largest-first with explicit truncation/omission markers rather than failing
    /// `MAX_DAEMON_IPC_FRAME_LEN` and disconnecting the subscriber.
    pub fn to_bounded_wire_json(&self, max_wire_bytes: usize) -> Value {
        let initial = self.to_wire_json();
        let initial_len = serde_json::to_vec(&initial).map(|v| v.len()).unwrap_or(0);
        if initial_len <= max_wire_bytes {
            return initial;
        }

        let mut bounded = self.clone();
        let mut excess = initial_len.saturating_sub(max_wire_bytes);

        // Phase 1: shed raw `frames` arrays from the largest open turns first, preserving every
        // open turn's identity shell and explicit omission range.
        let mut order: Vec<usize> = (0..bounded.open_turns.len()).collect();
        order.sort_by(|&a, &b| {
            bounded.open_turns[b]
                .frames_bytes
                .cmp(&bounded.open_turns[a].frames_bytes)
                .then_with(|| {
                    bounded.open_turns[b]
                        .frames
                        .len()
                        .cmp(&bounded.open_turns[a].frames.len())
                })
        });
        for idx in &order {
            if excess == 0 {
                break;
            }
            let freed = bounded.open_turns[*idx].shed_all_frames("snapshot_budget");
            excess = excess.saturating_sub(freed);
        }

        let mut candidate = bounded.to_wire_json();
        let mut len = serde_json::to_vec(&candidate).map(|v| v.len()).unwrap_or(0);
        if len <= max_wire_bytes {
            return candidate;
        }

        // Shed any remaining open-turn `frames` buffers if JSON encoding overhead left us over cap.
        for idx in &order {
            if len <= max_wire_bytes {
                break;
            }
            if bounded.open_turns[*idx].shed_all_frames("snapshot_budget") > 0 {
                candidate = bounded.to_wire_json();
                len = serde_json::to_vec(&candidate).map(|v| v.len()).unwrap_or(0);
            }
        }
        if len <= max_wire_bytes {
            return candidate;
        }

        // Phase 2a: shed accumulated preview text/thinking/tool arrays largest-first while keeping
        // open_questions and every open turn's identity + truncation metadata intact.
        let mut preview_order: Vec<(usize, usize)> = bounded
            .open_turns
            .iter()
            .enumerate()
            .map(|(idx, turn)| {
                let tools_bytes = serde_json::to_vec(&turn.open_tool_calls)
                    .map(|v| v.len())
                    .unwrap_or(0);
                (
                    idx,
                    turn.text_so_far.len() + turn.thinking_so_far.len() + tools_bytes,
                )
            })
            .filter(|&(_, sz)| sz > 2)
            .collect();
        preview_order.sort_by(|a, b| b.1.cmp(&a.1));
        let mut preview_excess = len.saturating_sub(max_wire_bytes);
        for (idx, approx_sz) in preview_order {
            if preview_excess == 0 {
                break;
            }
            let turn = &mut bounded.open_turns[idx];
            if !turn.text_so_far.is_empty()
                || !turn.thinking_so_far.is_empty()
                || !turn.open_tool_calls.is_empty()
            {
                turn.text_so_far.clear();
                turn.thinking_so_far.clear();
                turn.open_tool_calls.clear();
                if turn.frames_omitted == 0 {
                    turn.frames_omitted = 1;
                }
                turn.truncated_reason = Some("snapshot_budget");
                preview_excess = preview_excess.saturating_sub(approx_sz);
            }
        }
        candidate = bounded.to_wire_json();
        len = serde_json::to_vec(&candidate).map(|v| v.len()).unwrap_or(0);
        if len <= max_wire_bytes {
            return candidate;
        }

        // Phase 2b: shed oversized `open_questions` payloads largest-first, recording exact
        // `openQuestionsOmitted` + `framesTruncated` + `omittedSessions` so nothing is dropped
        // silently even when open questions alone exceed the snapshot budget.
        let mut question_order: Vec<(usize, usize)> = bounded
            .open_turns
            .iter()
            .enumerate()
            .filter(|(_, turn)| !turn.open_questions.is_empty())
            .map(|(idx, turn)| {
                let q_bytes = serde_json::to_vec(&turn.open_questions)
                    .map(|v| v.len())
                    .unwrap_or(0);
                (idx, q_bytes)
            })
            .collect();
        question_order.sort_by(|a, b| b.1.cmp(&a.1));
        let mut q_excess = len.saturating_sub(max_wire_bytes);
        let mut q_shed_any = false;
        for &(idx, q_bytes) in &question_order {
            if q_excess == 0 {
                break;
            }
            let turn = &mut bounded.open_turns[idx];
            let count = turn.open_questions.len() as u64;
            if count > 0 {
                turn.open_questions.clear();
                turn.open_questions_omitted = turn.open_questions_omitted.saturating_add(count);
                turn.truncated_reason = Some("snapshot_budget");
                q_excess = q_excess.saturating_sub(q_bytes);
                q_shed_any = true;
            }
        }
        if q_shed_any {
            candidate = bounded.to_wire_json();
            len = serde_json::to_vec(&candidate).map(|v| v.len()).unwrap_or(0);
        }
        if len > max_wire_bytes {
            for &(idx, _) in &question_order {
                if len <= max_wire_bytes {
                    break;
                }
                let turn = &mut bounded.open_turns[idx];
                let count = turn.open_questions.len() as u64;
                if count > 0 {
                    turn.open_questions.clear();
                    turn.open_questions_omitted = turn.open_questions_omitted.saturating_add(count);
                    turn.truncated_reason = Some("snapshot_budget");
                    candidate = bounded.to_wire_json();
                    len = serde_json::to_vec(&candidate).map(|v| v.len()).unwrap_or(0);
                }
            }
        }
        if len <= max_wire_bytes {
            return candidate;
        }

        // Phase 3 (hard guarantee): if non-turn snapshot sections (health, queues, channels,
        // unread, recordedTurns, or sheer open_turns/agents count) still push the payload over
        // `max_wire_bytes`, shed them explicitly with `truncated: true` + `truncatedSections`.
        let mut extra_omitted_sessions: BTreeSet<String> = BTreeSet::new();
        let mut truncated_sections: Vec<&'static str> = Vec::new();
        let recompute = |snap: &LiveSnapshot,
                         omitted: &BTreeSet<String>,
                         sections: &[&'static str]|
         -> (Value, usize) {
            let v = snap.to_wire_json_with_meta(true, omitted, sections);
            let l = serde_json::to_vec(&v).map(|b| b.len()).unwrap_or(0);
            (v, l)
        };

        if len > max_wire_bytes && !bounded.agent_health.is_empty() {
            bounded.agent_health.clear();
            truncated_sections.push("agentHealth");
            (candidate, len) = recompute(&bounded, &extra_omitted_sessions, &truncated_sections);
        }
        if len > max_wire_bytes && !bounded.queues.is_empty() {
            bounded.queues.clear();
            truncated_sections.push("queues");
            (candidate, len) = recompute(&bounded, &extra_omitted_sessions, &truncated_sections);
        }
        if len > max_wire_bytes && !bounded.channel_heads.is_empty() {
            bounded.channel_heads.clear();
            truncated_sections.push("channelHeads");
            (candidate, len) = recompute(&bounded, &extra_omitted_sessions, &truncated_sections);
        }
        if len > max_wire_bytes && !bounded.unread_seen.is_empty() {
            bounded.unread_seen.clear();
            truncated_sections.push("unreadSeen");
            (candidate, len) = recompute(&bounded, &extra_omitted_sessions, &truncated_sections);
        }
        if len > max_wire_bytes && !bounded.recorded_turns.is_empty() {
            bounded.recorded_turns.clear();
            truncated_sections.push("recordedTurns");
            (candidate, len) = recompute(&bounded, &extra_omitted_sessions, &truncated_sections);
        }
        if len > max_wire_bytes && !bounded.open_turns.is_empty() {
            truncated_sections.push("openTurns");
            while len > max_wire_bytes && !bounded.open_turns.is_empty() {
                let drop_n = (bounded.open_turns.len() / 2).max(1);
                let new_len = bounded.open_turns.len().saturating_sub(drop_n);
                for dropped in bounded.open_turns.drain(new_len..) {
                    extra_omitted_sessions.insert(dropped.session_id);
                }
                (candidate, len) =
                    recompute(&bounded, &extra_omitted_sessions, &truncated_sections);
            }
        }
        if len > max_wire_bytes && !bounded.agents.is_empty() {
            truncated_sections.push("agents");
            while len > max_wire_bytes && !bounded.agents.is_empty() {
                let drop_n = (bounded.agents.len() / 2).max(1);
                let new_len = bounded.agents.len().saturating_sub(drop_n);
                bounded.agents.truncate(new_len);
                (candidate, len) =
                    recompute(&bounded, &extra_omitted_sessions, &truncated_sections);
            }
        }
        candidate
    }
}

/// Output item yielded by a subscriber handle.
#[derive(Debug, Clone)]
pub enum SubscriberDelivery {
    Frame {
        filter_epoch: u64,
        frame: CoreEventFrame,
    },
    Gap {
        boot_id: String,
        filter_epoch: u64,
        from_seq: u64,
        to_seq: u64,
        sessions: Vec<String>,
    },
}

impl SubscriberDelivery {
    pub fn to_wire_json(&self) -> Value {
        match self {
            Self::Frame {
                filter_epoch,
                frame,
            } => frame.to_wire_json(*filter_epoch),
            Self::Gap {
                boot_id,
                filter_epoch,
                from_seq,
                to_seq,
                sessions,
            } => json!({
                "event": EVENT_LIVE_GAP,
                "bootId": boot_id,
                "filterEpoch": filter_epoch,
                "data": {
                    "fromSeq": from_seq,
                    "toSeq": to_seq,
                    "sessions": sessions,
                },
            }),
        }
    }
}

type TurnKey = (String, Option<String>);
type OpenTurnKey = (String, Option<String>, Option<String>);

/// Per-step finalization scope: `any_turn` suppresses late untagged pieces for a step once an
/// untagged turn finishes it, while `turn_ids` tracks exact stamped `turn_id`s finalized at that
/// step so a later distinct stamped turn reusing the same step number is never silently dropped
/// (even if an earlier untagged turn finished that step).
#[derive(Default)]
struct FinishedStepEntry {
    any_turn: bool,
    turn_order: VecDeque<String>,
    turn_ids: HashSet<String>,
}

impl FinishedStepEntry {
    const MAX_TURN_IDS: usize = 64;

    fn matches(&self, turn_id: Option<&str>) -> bool {
        match turn_id {
            Some(tid) => self.turn_ids.contains(tid),
            None => self.any_turn || !self.turn_ids.is_empty(),
        }
    }

    fn insert(&mut self, turn_id: Option<&str>) {
        match turn_id {
            None => {
                self.any_turn = true;
            }
            Some(tid) => {
                if self.turn_ids.insert(tid.to_string()) {
                    self.turn_order.push_back(tid.to_string());
                    while self.turn_order.len() > Self::MAX_TURN_IDS {
                        if let Some(evicted) = self.turn_order.pop_front() {
                            self.turn_ids.remove(&evicted);
                        }
                    }
                }
            }
        }
    }
}

/// Bounded per-`(session_id, helper_id)` set of individually finalized step numbers.
/// Tracks finished steps one by one (never a `<= max` watermark) so an earlier open tool call
/// (e.g. step 10) still emits its result after a later step (e.g. step 11) finishes, and scopes
/// `turn_end` entries to the finalized `turn_id` when known.
#[derive(Default)]
struct FinishedStepsSet {
    order: VecDeque<u64>,
    entries: HashMap<u64, FinishedStepEntry>,
}

impl FinishedStepsSet {
    const MAX_ENTRIES: usize = 128;

    fn contains(&self, step: u64, turn_id: Option<&str>) -> bool {
        self.entries
            .get(&step)
            .is_some_and(|entry| entry.matches(turn_id))
    }

    fn insert(&mut self, step: u64, turn_id: Option<&str>) {
        let entry = self.entries.entry(step).or_insert_with(|| {
            self.order.push_back(step);
            FinishedStepEntry::default()
        });
        entry.insert(turn_id);
        while self.order.len() > Self::MAX_ENTRIES {
            if let Some(evicted) = self.order.pop_front() {
                self.entries.remove(&evicted);
            }
        }
    }
}

#[derive(Default)]
struct LiveSnapshotState {
    last_live_seq: u64,
    agent_status: HashMap<String, AgentStatusSnapshot>,
    agent_health: HashMap<String, AgentHealthSnapshot>,
    open_turns: HashMap<OpenTurnKey, OpenTurnSnapshot>,
    recent_recorded_turns: VecDeque<RecordedTurnSnapshot>,
    queues: HashMap<String, QueueStateSnapshot>,
    /// Individually finalized conversation step numbers per `(session_id, helper_id)` so main chat
    /// steps, helper steps, and overlapping earlier open tool steps never collide.
    finished_steps: HashMap<TurnKey, FinishedStepsSet>,
    /// Latest accepted message head per `(scope, target)` so reconnecting subscribers recover
    /// badge state in one snapshot frame without polling.
    channel_heads: HashMap<String, Value>,
    /// Latest operator `unread.seen` watermark per `(scope, target)` for the current boot.
    unread_seen: HashMap<String, Value>,
    /// Bounded per-boot dedup of published `live.message` ids so retries never fan out twice.
    published_message_ids: HashSet<String>,
    published_message_order: VecDeque<String>,
    /// Bounded set of `turnId`s already confirmed complete (`complete == true`) so an early
    /// complete receipt arriving before the last live frame never reopens a stale open turn.
    completed_turn_ids: HashSet<String>,
    completed_turn_order: VecDeque<String>,
    /// Bounded map of `turnId -> drop reason` where `gateway_agent_hook` dropped observations;
    /// a dropped turn can never be promoted to `complete: true`.
    dropped_turn_ids: HashMap<String, String>,
    dropped_turn_order: VecDeque<String>,
}

impl LiveSnapshotState {
    fn open_turn_for_lane(&self, session_id: &str, helper_id: Option<&str>) -> Option<&OpenTurnSnapshot> {
        let mut best_active: Option<&OpenTurnSnapshot> = None;
        let mut best_ended: Option<&OpenTurnSnapshot> = None;
        for ((sid, hid, _), turn) in &self.open_turns {
            if sid != session_id || hid.as_deref() != helper_id {
                continue;
            }
            if !turn.ended {
                if best_active.is_none_or(|b| turn.updated_at >= b.updated_at) {
                    best_active = Some(turn);
                }
            } else if best_ended.is_none_or(|b| turn.updated_at >= b.updated_at) {
                best_ended = Some(turn);
            }
        }
        best_active.or(best_ended)
    }

    fn active_open_turn_key_for_lane(
        &self,
        session_id: &str,
        helper_id: Option<&str>,
    ) -> Option<OpenTurnKey> {
        self.open_turns
            .iter()
            .filter(|((sid, hid, _), turn)| {
                sid == session_id && hid.as_deref() == helper_id && !turn.ended
            })
            .max_by_key(|(_, turn)| turn.updated_at)
            .map(|(k, _)| k.clone())
    }

    fn snapshot_for(&self, boot_id: &str, filter_epoch: u64, filter: &CoreEventFilter) -> LiveSnapshot {
        let agents = self
            .agent_status
            .values()
            .filter(|item| filter.matches_target(Some(&item.session_id), item.agent_id.as_deref()))
            .cloned()
            .collect();
        let agent_health = self
            .agent_health
            .values()
            .filter(|_| filter.wants_event(EVENT_LIVE_AGENT_HEALTH))
            .filter(|item| filter.matches_target(Some(&item.session_id), item.agent_id.as_deref()))
            .cloned()
            .collect();
        let open_turns = self
            .open_turns
            .values()
            .filter(|item| filter.matches_target(Some(&item.session_id), item.agent_id.as_deref()))
            .cloned()
            .collect();
        let recorded_turns = self
            .recent_recorded_turns
            .iter()
            .filter(|item| filter.matches_target(Some(&item.session_id), item.agent_id.as_deref()))
            .cloned()
            .collect();
        let queues = self
            .queues
            .values()
            .filter(|item| filter.matches_target(Some(&item.session_id), item.agent_id.as_deref()))
            .cloned()
            .collect();
        let wants_messaging = filter.wants_event(EVENT_LIVE_MESSAGE)
            || filter.wants_event(EVENT_LIVE_THREAD)
            || filter.wants_event(EVENT_LIVE_UNREAD);
        let channel_heads = if wants_messaging {
            self.channel_heads.values().cloned().collect()
        } else {
            Vec::new()
        };
        let unread_seen = if wants_messaging {
            self.unread_seen.values().cloned().collect()
        } else {
            Vec::new()
        };
        LiveSnapshot {
            boot_id: boot_id.to_string(),
            live_seq: self.last_live_seq,
            filter_epoch,
            agents,
            agent_health,
            open_turns,
            recorded_turns,
            queues,
            channel_heads,
            unread_seen,
        }
    }
}

#[derive(Debug, Clone)]
struct GapState {
    from_seq: u64,
    to_seq: u64,
    sessions: BTreeSet<String>,
}

struct SubscriberQueue {
    filter: CoreEventFilter,
    filter_epoch: u64,
    snapshot_floor_seq: u64,
    max_frames: usize,
    max_bytes: usize,
    frames: VecDeque<CoreEventFrame>,
    queued_bytes: usize,
    coalesced_status: HashMap<String, CoreEventFrame>,
    coalesced_health: HashMap<String, CoreEventFrame>,
    coalesced_queue: HashMap<String, CoreEventFrame>,
    gap_pending: Option<GapState>,
}

impl SubscriberQueue {
    fn new(filter: CoreEventFilter, max_frames: usize, max_bytes: usize) -> Self {
        Self {
            filter,
            filter_epoch: 1,
            snapshot_floor_seq: 0,
            max_frames,
            max_bytes,
            frames: VecDeque::new(),
            queued_bytes: 0,
            coalesced_status: HashMap::new(),
            coalesced_health: HashMap::new(),
            coalesced_queue: HashMap::new(),
            gap_pending: None,
        }
    }

    fn matches(&self, frame: &CoreEventFrame) -> bool {
        if !self.filter.wants_event(frame.event) {
            return false;
        }
        if matches!(
            frame.event,
            EVENT_LIVE_MESSAGE
                | EVENT_LIVE_THREAD
                | EVENT_LIVE_UNREAD
                | EVENT_LIVE_ACCOUNTS
                | EVENT_LIVE_LOG_SETTINGS
        ) {
            return true;
        }
        self.filter
            .matches_target(frame.session_id.as_deref(), frame.agent_id.as_deref())
    }

    fn push(&mut self, frame: CoreEventFrame) -> bool {
        if frame.live_seq <= self.snapshot_floor_seq || !self.matches(&frame) {
            return false;
        }

        // Once a gap is already pending, extend its range (status/queue will be restored by the
        // fresh snapshot emitted right after the gap frame).
        if let Some(gap) = &mut self.gap_pending {
            gap.to_seq = gap.to_seq.max(frame.live_seq);
            if let Some(sid) = &frame.session_id {
                gap.sessions.insert(sid.clone());
            }
            return true;
        }

        let has_room = self.frames.len() < self.max_frames
            && self.queued_bytes.saturating_add(frame.approx_bytes) <= self.max_bytes;

        if frame.event == EVENT_LIVE_AGENT_HEALTH {
            // A free FIFO slot must not let a recovery overtake an older
            // coalesced warning that would then be delivered after it.
            let key = frame.session_id.as_deref().or(frame.agent_id.as_deref()).unwrap_or_default();
            if self.coalesced_health.get(key).is_some_and(|old| old.live_seq >= frame.live_seq) {
                return false;
            }
            self.coalesced_health.remove(key);
            if !has_room {
                self.coalesced_health.insert(key.to_owned(), frame);
                return true;
            }
        }
        if has_room {
            self.queued_bytes = self.queued_bytes.saturating_add(frame.approx_bytes);
            self.frames.push_back(frame);
            return true;
        }
        // If a single frame exceeds `max_bytes` even on an empty queue, emit a gap (below)
        // rather than letting it sit unqueued forever.

        // Queue is full: state and queue updates may coalesce to latest per session without
        // triggering a gap; text/thinking/tool_call/turn_end never coalesce and trigger one
        // honest gap instead.
        if frame.event == EVENT_LIVE_AGENT_STATUS {
            let key = frame
                .session_id
                .clone()
                .or_else(|| frame.agent_id.clone())
                .unwrap_or_default();
            self.coalesced_status.insert(key, frame);
            return true;
        }
        if frame.event == EVENT_LIVE_QUEUE {
            let key = frame
                .session_id
                .clone()
                .or_else(|| frame.agent_id.clone())
                .unwrap_or_default();
            self.coalesced_queue.insert(key, frame);
            return true;
        }

        // Drop buffered live frames and record a single honest gap covering everything missed.
        let earliest = self
            .frames
            .front()
            .map(|f| f.live_seq)
            .unwrap_or(frame.live_seq)
            .min(frame.live_seq);
        let mut sessions = BTreeSet::new();
        for dropped in self.frames.drain(..) {
            if let Some(sid) = dropped.session_id {
                sessions.insert(sid);
            }
        }
        self.queued_bytes = 0;
        self.coalesced_status.clear();
        self.coalesced_health.clear();
        self.coalesced_queue.clear();
        if let Some(sid) = &frame.session_id {
            sessions.insert(sid.clone());
        }
        self.gap_pending = Some(GapState {
            from_seq: earliest,
            to_seq: frame.live_seq,
            sessions,
        });
        true
    }

    fn pop(&mut self, boot_id: &str) -> Option<SubscriberDelivery> {
        if let Some(gap) = self.gap_pending.take() {
            return Some(SubscriberDelivery::Gap {
                boot_id: boot_id.to_string(),
                filter_epoch: self.filter_epoch,
                from_seq: gap.from_seq,
                to_seq: gap.to_seq,
                sessions: gap.sessions.into_iter().collect(),
            });
        }
        if let Some(frame) = self.frames.pop_front() {
            self.queued_bytes = self.queued_bytes.saturating_sub(frame.approx_bytes);
            return Some(SubscriberDelivery::Frame {
                filter_epoch: self.filter_epoch,
                frame,
            });
        }
        if let Some(key) = self.coalesced_status.keys().next().cloned() {
            if let Some(frame) = self.coalesced_status.remove(&key) {
                return Some(SubscriberDelivery::Frame {
                    filter_epoch: self.filter_epoch,
                    frame,
                });
            }
        }
        if let Some(key) = self.coalesced_health.keys().next().cloned() {
            if let Some(frame) = self.coalesced_health.remove(&key) {
                return Some(SubscriberDelivery::Frame {
                    filter_epoch: self.filter_epoch,
                    frame,
                });
            }
        }
        if let Some(key) = self.coalesced_queue.keys().next().cloned() {
            if let Some(frame) = self.coalesced_queue.remove(&key) {
                return Some(SubscriberDelivery::Frame {
                    filter_epoch: self.filter_epoch,
                    frame,
                });
            }
        }
        None
    }

    fn apply_snapshot_floor(&mut self, floor_seq: u64) {
        self.snapshot_floor_seq = floor_seq;
        while let Some(front) = self.frames.front() {
            if front.live_seq <= floor_seq {
                if let Some(dropped) = self.frames.pop_front() {
                    self.queued_bytes = self.queued_bytes.saturating_sub(dropped.approx_bytes);
                }
            } else {
                break;
            }
        }
        self.coalesced_status
            .retain(|_, frame| frame.live_seq > floor_seq);
        self.coalesced_health
            .retain(|_, frame| frame.live_seq > floor_seq);
        self.coalesced_queue
            .retain(|_, frame| frame.live_seq > floor_seq);
    }
}

struct SubscriberSlot {
    queue: Mutex<SubscriberQueue>,
    wake: Notify,
}

/// The single in-process event hub for Nexus core.
pub struct CoreEventHub {
    boot_id: String,
    live_seq: AtomicU64,
    next_sub_id: AtomicU64,
    subscriber_count: AtomicUsize,
    unknown_piece_count: AtomicU64,
    max_queue_frames: usize,
    max_queue_bytes: usize,
    live_state: Mutex<LiveSnapshotState>,
    subscribers: Mutex<HashMap<u64, Arc<SubscriberSlot>>>,
    pub(super) health_scan: tokio::sync::Mutex<()>,
    pub(super) health_deadline: tokio::sync::watch::Sender<Option<i64>>,
    health_refresh_notify: Arc<Notify>,
    health_watcher_started: AtomicBool,
}

impl Default for CoreEventHub {
    fn default() -> Self {
        Self::new()
    }
}

impl CoreEventHub {
    pub fn new() -> Self {
        Self::with_limits(DEFAULT_MAX_LIVE_QUEUE_FRAMES, DEFAULT_MAX_LIVE_QUEUE_BYTES)
    }

    pub fn with_limits(max_queue_frames: usize, max_queue_bytes: usize) -> Self {
        Self {
            boot_id: Uuid::new_v4().to_string(),
            live_seq: AtomicU64::new(0),
            next_sub_id: AtomicU64::new(1),
            subscriber_count: AtomicUsize::new(0),
            unknown_piece_count: AtomicU64::new(0),
            max_queue_frames: max_queue_frames.max(1),
            max_queue_bytes: max_queue_bytes.max(1024),
            live_state: Mutex::new(LiveSnapshotState::default()),
            subscribers: Mutex::new(HashMap::new()),
            health_scan: tokio::sync::Mutex::new(()),
            health_deadline: tokio::sync::watch::channel(None).0,
            health_refresh_notify: Arc::new(Notify::new()),
            health_watcher_started: AtomicBool::new(false),
        }
    }

    pub(super) fn has_health_subscriber(&self) -> bool {
        lock(&self.subscribers)
            .values()
            .any(|slot| lock(&slot.queue).filter.wants_event(EVENT_LIVE_AGENT_HEALTH))
    }

    pub(super) fn health_for(&self, agent_id: &str, session_id: &str) -> Option<Value> {
        let state = lock(&self.live_state);
        let item = state.agent_health.get(session_id)?;
        if item.agent_id.as_deref() != Some(agent_id) {
            return None;
        }
        item.data.get("health").cloned()
    }

    /// Wake the event-driven health refresh task when at least one live subscriber is attached.
    pub fn request_health_refresh(&self) {
        if self.subscriber_count.load(Ordering::Acquire) > 0 {
            self.health_refresh_notify.notify_one();
        }
    }

    /// Shared notifier woken whenever an agent status/queue/lifecycle change should re-evaluate
    /// health for live subscribers.
    pub fn health_refresh_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.health_refresh_notify)
    }

    /// Claim ownership of spawning the single event-driven health watcher task for this hub.
    pub fn claim_health_watcher(&self) -> bool {
        !self.health_watcher_started.swap(true, Ordering::AcqRel)
    }

    pub fn boot_id(&self) -> &str {
        &self.boot_id
    }

    /// Return the current ephemeral live stream position `(boot_id, live_seq)` so point-in-time
    /// snapshot queries can be joined with subsequent `live.subscribe` events without a hole.
    pub fn current_live_position(&self) -> (String, u64) {
        let state = lock(&self.live_state);
        (self.boot_id.clone(), state.last_live_seq)
    }

    /// Return the currently open main-chat turn (if any) and all unfinished main-stream step
    /// numbers for `session_id`, together with the exact live position at read time.
    pub fn open_turn_snapshot_for_session(
        &self,
        session_id: &str,
    ) -> ((String, u64), Option<Value>, Vec<u64>) {
        let state = lock(&self.live_state);
        let pos = (self.boot_id.clone(), state.last_live_seq);
        let Some(turn) = state.open_turn_for_lane(session_id, None) else {
            return (pos, None, Vec::new());
        };
        let mut open_steps = Vec::new();
        if !turn.ended {
            if let Some(s) = turn.step {
                open_steps.push(s);
            }
            for frame in &turn.frames {
                let is_helper = frame
                    .get("helperId")
                    .and_then(Value::as_str)
                    .is_some_and(|h| !h.is_empty());
                if is_helper {
                    continue;
                }
                if let Some(s) = frame
                    .get("step")
                    .or_else(|| frame.get("data").and_then(|d| d.get("stepNumber")))
                    .and_then(Value::as_u64)
                {
                    if !open_steps.contains(&s) {
                        open_steps.push(s);
                    }
                }
            }
        }
        (
            pos,
            Some(json!({
                "turnId": turn.turn_id,
                "startedAt": turn.started_at,
                "updatedAt": turn.updated_at,
                "ended": turn.ended,
                "frames": turn.frames,
            })),
            open_steps,
        )
    }

    pub fn subscriber_count(&self) -> usize {
        self.subscriber_count.load(Ordering::Relaxed)
    }

    /// Number of live pieces of an unrecognized kind forwarded as `"unknown"`.
    pub fn unknown_piece_count(&self) -> u64 {
        self.unknown_piece_count.load(Ordering::Relaxed)
    }

    /// Return the currently active (not ended) main-chat turn ID for `session_id`, if any.
    pub fn active_turn_id_for_session(&self, session_id: &str) -> Option<String> {
        let state = lock(&self.live_state);
        state
            .open_turn_for_lane(session_id, None)
            .filter(|turn| !turn.ended)
            .and_then(|turn| turn.turn_id.clone())
    }

    /// Subscribe first, then capture the point-in-time snapshot so nothing in between is missed.
    pub fn subscribe(
        self: &Arc<Self>,
        filter: CoreEventFilter,
    ) -> (CoreEventSubscription, LiveSnapshot) {
        let id = self.next_sub_id.fetch_add(1, Ordering::Relaxed);
        let slot = Arc::new(SubscriberSlot {
            queue: Mutex::new(SubscriberQueue::new(
                filter.clone(),
                self.max_queue_frames,
                self.max_queue_bytes,
            )),
            wake: Notify::new(),
        });
        {
            let mut subs = lock(&self.subscribers);
            subs.insert(id, Arc::clone(&slot));
            self.subscriber_count.store(subs.len(), Ordering::Release);
        }
        let snapshot = {
            let state = lock(&self.live_state);
            let snap = state.snapshot_for(&self.boot_id, 1, &filter);
            lock(&slot.queue).apply_snapshot_floor(snap.live_seq);
            snap
        };
        (
            CoreEventSubscription {
                id,
                hub: Arc::clone(self),
                slot,
            },
            snapshot,
        )
    }

    /// Publish a live chat/tool/turn piece from `WsSink`.
    ///
    /// Drops any late piece whose conversation `step` has already been finalized for `session_id`.
    /// Any unrecognized `kind` is never dropped in silence: it is forwarded with
    /// `pieceKind: "unknown"`, its `rawKind`, its `program`, and its full `payload`, and counted.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_live_piece(
        &self,
        agent_id: Option<String>,
        session_id: &str,
        helper_id: Option<String>,
        parent_turn_id: Option<String>,
        program: Option<String>,
        kind: &str,
        step: Option<u64>,
        step_id: Option<String>,
        turn_id: Option<String>,
        stream_event_id: Option<i64>,
        occurred_at: i64,
        data: Value,
    ) -> bool {
        let is_known = is_known_piece_kind(kind);
        let wire_piece_kind = if is_known { kind } else { "unknown" };
        let normalized_turn_id = turn_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let turn_key: TurnKey = (session_id.to_string(), helper_id.clone());
        let open_turn_key: OpenTurnKey = (
            session_id.to_string(),
            helper_id.clone(),
            normalized_turn_id.clone(),
        );

        let piece_seq = data
            .get("pieceSeq")
            .or_else(|| data.get("piece_seq"))
            .and_then(Value::as_u64);
        let piece_count = data
            .get("pieceCount")
            .or_else(|| data.get("piece_count"))
            .and_then(Value::as_u64);
        let payload = if is_known {
            json!({
                "pieceKind": wire_piece_kind,
                "program": program,
                "turnId": turn_id,
                "stepId": step_id,
                "pieceSeq": piece_seq,
                "pieceCount": piece_count,
                "payload": data,
            })
        } else {
            json!({
                "pieceKind": "unknown",
                "rawKind": kind,
                "program": program,
                "turnId": turn_id,
                "stepId": step_id,
                "pieceSeq": piece_seq,
                "pieceCount": piece_count,
                "payload": data,
            })
        };
        let message_id = data
            .get("messageId")
            .or_else(|| data.get("message_id"))
            .or_else(|| data.get("clientMessageId"))
            .or_else(|| data.get("client_message_id"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let client_message_id = data
            .get("clientMessageId")
            .or_else(|| data.get("client_message_id"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let approx_bytes = payload.to_string().len() + 128;

        let frame = {
            let mut state = lock(&self.live_state);
            // Case 6: once a specific step has finished for this (session_id, helper_id), drop
            // any late live piece for THAT finished step BEFORE allocating a live_seq number.
            // Earlier unfinished steps (e.g. an open tool at step 10 after step 11 finishes) are
            // NOT in `finished_steps` and continue to come out, and a terminal result for a tool
            // still open in `open_tool_calls` is never dropped.
            if let Some(step_num) = step {
                let completing_open_tool = kind == "tool_call"
                    && data
                        .get("toolCallId")
                        .or_else(|| data.get("tool_call_id"))
                        .or_else(|| data.get("id"))
                        .and_then(Value::as_str)
                        .is_some_and(|tid| {
                            let check_turn = |turn: &OpenTurnSnapshot| {
                                turn.open_tool_calls.iter().any(|item| {
                                    item.get("toolCallId")
                                        .or_else(|| item.get("tool_call_id"))
                                        .or_else(|| item.get("id"))
                                        .and_then(Value::as_str)
                                        == Some(tid)
                                })
                            };
                            if let Some(turn) = state.open_turns.get(&open_turn_key) {
                                check_turn(turn)
                            } else if normalized_turn_id.is_none() {
                                state.open_turns.iter().any(|((sid, hid, _), turn)| {
                                    sid == session_id && hid == &helper_id && check_turn(turn)
                                })
                            } else {
                                false
                            }
                        });
                if !completing_open_tool
                    && state
                        .finished_steps
                        .get(&turn_key)
                        .is_some_and(|finished| {
                            finished.contains(step_num, normalized_turn_id.as_deref())
                        })
                    && kind != "turn_end"
                {
                    return false;
                }
            }
            let seq = self.live_seq.fetch_add(1, Ordering::SeqCst) + 1;
            state.last_live_seq = state.last_live_seq.max(seq);

            let frame = CoreEventFrame {
                event: EVENT_LIVE_PIECE,
                boot_id: self.boot_id.clone(),
                live_seq: seq,
                agent_id: agent_id.clone(),
                session_id: Some(session_id.to_string()),
                helper_id: helper_id.clone(),
                parent_turn_id: parent_turn_id.clone(),
                step,
                message_id,
                client_message_id,
                stream_event_id,
                occurred_at,
                data: payload,
                approx_bytes,
            };

            // ONE terminal rule: `turn_end` is the sole turn finalizer. `delivery_status(turn_error)`
            // is a numbered turn piece and never closes a turn on its own.
            let is_turn_end = kind == "turn_end";
            let is_after_end_notice = data
                .get("lateAfterEnd")
                .or_else(|| data.get("scopedAfterEnd"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let turn_already_completed = turn_id
                .as_deref()
                .is_some_and(|tid| state.completed_turn_ids.contains(tid));
            let is_empty_unnumbered_text = turn_id.is_none()
                && matches!(kind, "text" | "thinking")
                && !["text", "delta", "content"].iter().any(|k| {
                    data.get(*k)
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.is_empty())
                });

            // Prune stale ended turns (>30s old) so split-authority sessions never accumulate.
            state.open_turns.retain(|_, existing| {
                !existing.ended || occurred_at.saturating_sub(existing.updated_at) <= 30_000
            });

            if is_after_end_notice || turn_already_completed || is_empty_unnumbered_text {
                // Early complete receipt, post-end notice, or empty unnumbered text metadata must
                // never reopen or clobber an open turn snapshot.
            } else if is_turn_end {
                // Keep the open turn in memory (marked ended, retaining all its frames) until
                // a `complete: true` `publish_turn_recorded` for this exact `turnId` clears it.
                let target_key = if state.open_turns.contains_key(&open_turn_key) {
                    Some(open_turn_key.clone())
                } else if normalized_turn_id.is_none() {
                    state.active_open_turn_key_for_lane(session_id, helper_id.as_deref())
                } else {
                    None
                };
                let (finalized_step, finalized_turn_id) = if let Some(key) = target_key {
                    if let Some(turn) = state.open_turns.get_mut(&key) {
                        turn.ended = true;
                        turn.updated_at = occurred_at;
                        turn.push_frame(frame.to_wire_json(1), approx_bytes);
                        (
                            step.or(turn.step),
                            normalized_turn_id.clone().or_else(|| key.2.clone()),
                        )
                    } else {
                        (step, normalized_turn_id.clone())
                    }
                } else {
                    (step, normalized_turn_id.clone())
                };
                if let Some(step_num) = finalized_step {
                    if state.finished_steps.len() >= MAX_TRACKED_SESSIONS
                        && !state.finished_steps.contains_key(&turn_key)
                    {
                        state.finished_steps.clear();
                    }
                    state
                        .finished_steps
                        .entry(turn_key.clone())
                        .or_default()
                        .insert(step_num, finalized_turn_id.as_deref());
                }
            } else if matches!(
                kind,
                "text" | "text_preview" | "thinking" | "tool_call" | "user_input" | "plan"
            ) || (kind == "compaction" && turn_id.is_some())
                || (kind == "delivery_status"
                    && data.get("kind").and_then(Value::as_str) == Some("turn_error"))
            {
                if state.open_turns.len() >= 64 && !state.open_turns.contains_key(&open_turn_key) {
                    if let Some(oldest_ended_key) = state
                        .open_turns
                        .iter()
                        .filter(|(_, v)| v.ended)
                        .min_by_key(|(_, v)| v.updated_at)
                        .map(|(k, _)| k.clone())
                    {
                        state.open_turns.remove(&oldest_ended_key);
                    } else if state.open_turns.len() >= MAX_TRACKED_SESSIONS {
                        state.open_turns.clear();
                    }
                }
                if normalized_turn_id.is_none()
                    && state
                        .open_turns
                        .get(&open_turn_key)
                        .is_some_and(|existing| existing.ended)
                {
                    state.open_turns.remove(&open_turn_key);
                } else if normalized_turn_id.is_some()
                    && !state.open_turns.contains_key(&open_turn_key)
                {
                    let legacy_key: OpenTurnKey = (session_id.to_string(), helper_id.clone(), None);
                    if state
                        .open_turns
                        .get(&legacy_key)
                        .is_some_and(|existing| !existing.ended)
                    {
                        if let Some(mut promoted) = state.open_turns.remove(&legacy_key) {
                            promoted.turn_id = normalized_turn_id.clone();
                            state.open_turns.insert(open_turn_key.clone(), promoted);
                        }
                    }
                }
                let entry = state
                    .open_turns
                    .entry(open_turn_key.clone())
                    .or_insert_with(|| OpenTurnSnapshot {
                        agent_id: agent_id.clone(),
                        session_id: session_id.to_string(),
                        helper_id: helper_id.clone(),
                        parent_turn_id: parent_turn_id.clone(),
                        turn_id: turn_id.clone(),
                        step,
                        step_id: step_id.clone(),
                        text_so_far: String::new(),
                        thinking_so_far: String::new(),
                        open_tool_calls: Vec::new(),
                        open_questions: Vec::new(),
                        frames: Vec::new(),
                        frames_bytes: 0,
                        frames_omitted: 0,
                        open_questions_omitted: 0,
                        omitted_from_seq: None,
                        omitted_to_seq: None,
                        truncated_reason: None,
                        ended: false,
                        started_at: occurred_at,
                        updated_at: occurred_at,
                    });
                if agent_id.is_some() {
                    entry.agent_id = agent_id.clone();
                }
                if parent_turn_id.is_some() {
                    entry.parent_turn_id = parent_turn_id.clone();
                }
                if turn_id.is_some() {
                    entry.turn_id = turn_id.clone();
                }
                if step.is_some() {
                    entry.step = step;
                }
                if step_id.is_some() {
                    entry.step_id = step_id.clone();
                }
                entry.updated_at = occurred_at;
                if kind == "text" || kind == "text_preview" {
                    if let Some(chunk) = data
                        .get("text")
                        .or_else(|| data.get("delta"))
                        .and_then(Value::as_str)
                    {
                        append_bounded(&mut entry.text_so_far, chunk, MAX_SNAPSHOT_ACCUM_BYTES);
                    }
                } else if kind == "thinking" {
                    if let Some(chunk) = data
                        .get("text")
                        .or_else(|| data.get("delta"))
                        .and_then(Value::as_str)
                    {
                        append_bounded(&mut entry.thinking_so_far, chunk, MAX_SNAPSHOT_ACCUM_BYTES);
                    }
                } else if kind == "tool_call" {
                    let tool_id = data
                        .get("toolCallId")
                        .or_else(|| data.get("tool_call_id"))
                        .or_else(|| data.get("id"))
                        .and_then(Value::as_str);
                    let completed = matches!(
                        data.get("status").and_then(Value::as_str),
                        Some("completed" | "failed" | "error" | "done")
                    );
                    if let Some(tid) = tool_id {
                        entry.open_tool_calls.retain(|item| {
                            item.get("toolCallId")
                                .or_else(|| item.get("tool_call_id"))
                                .or_else(|| item.get("id"))
                                .and_then(Value::as_str)
                                != Some(tid)
                        });
                    }
                    if !completed && entry.open_tool_calls.len() < 32 {
                        entry.open_tool_calls.push(data.clone());
                    }
                }
                entry.push_frame(frame.to_wire_json(1), approx_bytes);
            }
            frame
        };

        if !is_known {
            let count = self.unknown_piece_count.fetch_add(1, Ordering::Relaxed) + 1;
            tracing::warn!(
                target: nexus_common::STRUCTURED_EVENT_TARGET,
                event = "core_events.unknown_piece",
                session_id,
                raw_kind = kind,
                program = program.as_deref().unwrap_or("unknown"),
                unknown_count = count,
                "forwarded unrecognized live piece kind as unknown"
            );
        }

        if self.subscriber_count.load(Ordering::Acquire) == 0 {
            return true;
        }

        self.fan_out(frame);
        true
    }

    /// Mark a turn as having dropped observations on the hook/recorder transport.
    /// Keeps the in-memory poison set so any later `complete: true` receipt for this turn is
    /// downgraded to `complete: false, dropped: true`; emits no immediate synthetic receipt during
    /// drops (one receipt per turn at its end; silence already preserves live WAL).
    pub fn mark_turn_dropped(
        &self,
        _agent_id: Option<String>,
        _session_id: &str,
        _helper_id: Option<String>,
        turn_id: String,
        reason: &str,
        _occurred_at: i64,
    ) {
        let mut state = lock(&self.live_state);
        if !state.dropped_turn_ids.contains_key(&turn_id) {
            state.dropped_turn_order.push_back(turn_id.clone());
            while state.dropped_turn_order.len() > 512 {
                if let Some(evicted) = state.dropped_turn_order.pop_front() {
                    state.dropped_turn_ids.remove(&evicted);
                }
            }
        }
        state
            .dropped_turn_ids
            .insert(turn_id, reason.to_string());
    }

    /// Signal a recorder receipt (`live.turn_recorded`) with explicit completeness evidence.
    /// Evicts an `open_turns` entry ONLY when `complete == true` AND `turnId` matches exactly
    /// AND the turn was not marked dropped by the hook transport.
    pub fn publish_turn_recorded_receipt(&self, receipt: TurnRecordedReceipt) {
        let TurnRecordedReceipt {
            agent_id,
            session_id,
            helper_id,
            step,
            step_id,
            turn_id,
            client_message_id,
            complete,
            expected_pieces,
            recorded_pieces,
            missing_pieces,
            dropped,
            reason,
            occurred_at,
        } = receipt;
        let normalized_turn_id = turn_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let (seq, effective_complete, effective_dropped, effective_reason) = {
            let mut state = lock(&self.live_state);
            let prior_drop_reason = normalized_turn_id
                .as_deref()
                .and_then(|tid| state.dropped_turn_ids.get(tid).cloned());
            let effective_dropped = dropped || prior_drop_reason.is_some();
            let pieces_valid = expected_pieces.is_none_or(|n| n >= 1);
            let effective_complete = complete
                && !effective_dropped
                && missing_pieces.is_empty()
                && normalized_turn_id.is_some()
                && pieces_valid;
            let effective_reason = if let Some(drop_r) = prior_drop_reason {
                drop_r
            } else if effective_complete {
                if reason.is_empty() {
                    "complete".to_string()
                } else {
                    reason
                }
            } else if reason.is_empty() {
                if effective_dropped {
                    "dropped".to_string()
                } else if normalized_turn_id.is_none() {
                    "missing_turn_id".to_string()
                } else {
                    "incomplete".to_string()
                }
            } else {
                reason
            };

            // Evict open_turns and record in `recent_recorded_turns` ONLY when `complete == true`
            // && `!dropped` for an exact `turnId` (NEVER by step, slot, or incomplete receipt).
            if effective_complete && !effective_dropped {
                if let Some(ref tid) = normalized_turn_id {
                    let open_turn_key: OpenTurnKey = (
                        session_id.clone(),
                        helper_id.clone(),
                        Some(tid.clone()),
                    );
                    state.open_turns.remove(&open_turn_key);
                    if state.completed_turn_ids.insert(tid.clone()) {
                        state.completed_turn_order.push_back(tid.clone());
                        while state.completed_turn_order.len() > 512 {
                            if let Some(evicted) = state.completed_turn_order.pop_front() {
                                state.completed_turn_ids.remove(&evicted);
                            }
                        }
                    }
                }
                if state.recent_recorded_turns.len() >= MAX_RECENT_RECORDED_TURNS {
                    state.recent_recorded_turns.pop_front();
                }
                state.recent_recorded_turns.push_back(RecordedTurnSnapshot {
                    agent_id: agent_id.clone(),
                    session_id: session_id.clone(),
                    helper_id: helper_id.clone(),
                    turn_id: normalized_turn_id.clone(),
                    step,
                    step_id: step_id.clone(),
                    client_message_id: client_message_id.clone(),
                    complete: true,
                    expected_pieces,
                    recorded_pieces,
                    missing_pieces: Vec::new(),
                    dropped: false,
                    reason: effective_reason.clone(),
                    occurred_at,
                });
            }
            let seq = self.live_seq.fetch_add(1, Ordering::SeqCst) + 1;
            state.last_live_seq = state.last_live_seq.max(seq);
            (seq, effective_complete, effective_dropped, effective_reason)
        };
        if self.subscriber_count.load(Ordering::Acquire) == 0 {
            return;
        }
        let payload = json!({
            "pieceKind": "turn_recorded",
            "program": Value::Null,
            "turnId": normalized_turn_id,
            "stepId": step_id,
            "clientMessageId": client_message_id,
            "complete": effective_complete,
            "expectedPieces": expected_pieces,
            "recordedPieces": recorded_pieces,
            "missingPieces": missing_pieces,
            "dropped": effective_dropped,
            "reason": effective_reason,
            "payload": {
                "recorded": effective_complete,
                "complete": effective_complete,
                "expectedPieces": expected_pieces,
                "recordedPieces": recorded_pieces,
                "missingPieces": missing_pieces,
                "dropped": effective_dropped,
                "reason": effective_reason,
            },
        });
        let approx_bytes = payload.to_string().len() + 128;
        self.fan_out(CoreEventFrame {
            event: EVENT_LIVE_PIECE,
            boot_id: self.boot_id.clone(),
            live_seq: seq,
            agent_id,
            session_id: Some(session_id),
            helper_id,
            parent_turn_id: None,
            step,
            message_id: None,
            client_message_id,
            stream_event_id: None,
            occurred_at,
            data: payload,
            approx_bytes,
        });
    }

    /// Backwards-compatible wrapper for internal single-store callers with complete receipt.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_turn_recorded(
        &self,
        agent_id: Option<String>,
        session_id: &str,
        helper_id: Option<String>,
        step: Option<u64>,
        step_id: Option<String>,
        turn_id: Option<String>,
        client_message_id: Option<String>,
        occurred_at: i64,
    ) {
        let has_turn_id = turn_id
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty());
        self.publish_turn_recorded_receipt(TurnRecordedReceipt {
            agent_id,
            session_id: session_id.to_string(),
            helper_id,
            step,
            step_id,
            turn_id,
            client_message_id,
            complete: has_turn_id,
            expected_pieces: None,
            recorded_pieces: None,
            missing_pieces: Vec::new(),
            dropped: false,
            reason: if has_turn_id {
                "complete".to_string()
            } else {
                "missing_turn_id".to_string()
            },
            occurred_at,
        });
    }

    /// Explicitly mark a conversation step as finalized (e.g. when stored to durable history),
    /// ensuring any subsequent late live pieces for that `(session_id, helper_id)` step are dropped.
    /// Does NOT evict `open_turns` by step number — `open_turns` eviction is strictly by exact
    /// `turnId` + `complete == true` receipt.
    pub fn mark_step_finished(
        &self,
        session_id: &str,
        helper_id: Option<&str>,
        step_number: u64,
    ) {
        let turn_key: TurnKey = (session_id.to_string(), helper_id.map(str::to_string));
        let mut state = lock(&self.live_state);
        if state.finished_steps.len() >= MAX_TRACKED_SESSIONS
            && !state.finished_steps.contains_key(&turn_key)
        {
            state.finished_steps.clear();
        }
        let mut active_turn_ids: Vec<String> = state
            .open_turns
            .iter()
            .filter_map(|((sid, hid, tid), turn)| {
                if sid != session_id || hid.as_deref() != helper_id {
                    return None;
                }
                let owns_step = turn.step == Some(step_number)
                    || turn
                        .frames
                        .iter()
                        .any(|frame| frame.get("step").and_then(Value::as_u64) == Some(step_number));
                if owns_step {
                    tid.clone().or_else(|| turn.turn_id.clone())
                } else {
                    None
                }
            })
            .collect();
        active_turn_ids.sort();
        active_turn_ids.dedup();
        let entry = state.finished_steps.entry(turn_key).or_default();
        entry.insert(step_number, None);
        // Only suppress a stamped turn on untagged step finalization when a single unambiguous
        // open stamped turn owns that step; skip ambiguous overlapping stamped owners.
        if active_turn_ids.len() == 1 {
            entry.insert(step_number, Some(active_turn_ids[0].as_str()));
        }
    }

    /// Publish an agent presence/status transition.
    pub fn publish_agent_status(
        &self,
        agent_id: Option<String>,
        session_id: &str,
        presence: &str,
        paused: bool,
        turn_active: bool,
        occurred_at: i64,
    ) {
        let (seq, kept_model, kept_running_model, kept_effort, kept_running_effort, kept_report) = {
            let mut state = lock(&self.live_state);
            let seq = self.live_seq.fetch_add(1, Ordering::SeqCst) + 1;
            state.last_live_seq = state.last_live_seq.max(seq);
            let prev = state.agent_status.get(session_id).cloned();
            let kept_model = prev.as_ref().and_then(|p| p.model.clone());
            let kept_running_model = prev.as_ref().and_then(|p| p.running_model.clone());
            let kept_effort = prev.as_ref().and_then(|p| p.effort.clone());
            let kept_running_effort = prev.as_ref().and_then(|p| p.running_effort.clone());
            let kept_report = prev.as_ref().and_then(|p| p.model_report.clone());
            if state.agent_status.len() >= MAX_TRACKED_SESSIONS
                && !state.agent_status.contains_key(session_id)
            {
                state.agent_status.clear();
            }
            state.agent_status.insert(
                session_id.to_string(),
                AgentStatusSnapshot {
                    agent_id: agent_id.clone(),
                    session_id: session_id.to_string(),
                    presence: presence.to_string(),
                    paused,
                    turn_active,
                    model: kept_model.clone(),
                    running_model: kept_running_model.clone(),
                    effort: kept_effort.clone(),
                    running_effort: kept_running_effort.clone(),
                    model_report: kept_report.clone(),
                    occurred_at,
                },
            );
            (
                seq,
                kept_model,
                kept_running_model,
                kept_effort,
                kept_running_effort,
                kept_report,
            )
        };

        if self.subscriber_count.load(Ordering::Acquire) == 0 {
            return;
        }

        let mut data = json!({
            "presence": presence,
            "paused": paused,
            "turnActive": turn_active,
        });
        if let Some(obj) = data.as_object_mut() {
            if let Some(report) = kept_report {
                obj.insert("model".into(), json!(kept_model));
                obj.insert("runningModel".into(), json!(kept_running_model));
                obj.insert("effort".into(), json!(kept_effort));
                obj.insert("runningEffort".into(), json!(kept_running_effort));
                obj.insert("modelReport".into(), report);
            } else {
                if let Some(model) = kept_model {
                    obj.insert("model".into(), json!(model));
                }
                if let Some(running_model) = kept_running_model {
                    obj.insert("runningModel".into(), json!(running_model));
                }
                if let Some(effort) = kept_effort {
                    obj.insert("effort".into(), json!(effort));
                }
                if let Some(running_effort) = kept_running_effort {
                    obj.insert("runningEffort".into(), json!(running_effort));
                }
            }
        }
        let approx_bytes = data.to_string().len() + 128;
        self.fan_out(CoreEventFrame {
            event: EVENT_LIVE_AGENT_STATUS,
            boot_id: self.boot_id.clone(),
            live_seq: seq,
            agent_id,
            session_id: Some(session_id.to_string()),
            helper_id: None,
            parent_turn_id: None,
            step: None,
            message_id: None,
            client_message_id: None,
            stream_event_id: None,
            occurred_at,
            data,
            approx_bytes,
        });
        self.request_health_refresh();
    }

    /// Publish a live runtime metadata update (e.g. observed model report or login handle)
    /// over `live.agent_status` so direct-bridge readers stay in sync without polling.
    pub fn publish_runtime_update(
        &self,
        agent_id: Option<String>,
        session_id: &str,
        data: Value,
        occurred_at: i64,
    ) {
        let seq = {
            let mut state = lock(&self.live_state);
            let seq = self.live_seq.fetch_add(1, Ordering::SeqCst) + 1;
            state.last_live_seq = state.last_live_seq.max(seq);
            let prev = state.agent_status.get(session_id).cloned();
            let presence = data
                .get("presence")
                .and_then(Value::as_str)
                .map(str::to_string)
                .or_else(|| prev.as_ref().map(|p| p.presence.clone()))
                .unwrap_or_else(|| "online".to_string());
            let paused = data
                .get("paused")
                .and_then(Value::as_bool)
                .or_else(|| prev.as_ref().map(|p| p.paused))
                .unwrap_or(false);
            let turn_active = data
                .get("turnActive")
                .and_then(Value::as_bool)
                .or_else(|| prev.as_ref().map(|p| p.turn_active))
                .unwrap_or(false);
            let has_replacement_report = data
                .as_object()
                .is_some_and(|obj| obj.contains_key("modelReport"));
            let next_opt_str = |key: &str, prev_val: Option<String>| -> Option<String> {
                if let Some(val) = data.get(key) {
                    val.as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                } else if has_replacement_report {
                    None
                } else {
                    prev_val
                }
            };
            let model = next_opt_str("model", prev.as_ref().and_then(|p| p.model.clone()));
            let running_model = next_opt_str(
                "runningModel",
                prev.as_ref().and_then(|p| p.running_model.clone()),
            );
            let effort = next_opt_str("effort", prev.as_ref().and_then(|p| p.effort.clone()));
            let running_effort = next_opt_str(
                "runningEffort",
                prev.as_ref().and_then(|p| p.running_effort.clone()),
            );
            let model_report = if has_replacement_report {
                data.get("modelReport").filter(|v| !v.is_null()).cloned()
            } else {
                prev.as_ref().and_then(|p| p.model_report.clone())
            };
            if state.agent_status.len() >= MAX_TRACKED_SESSIONS
                && !state.agent_status.contains_key(session_id)
            {
                state.agent_status.clear();
            }
            state.agent_status.insert(
                session_id.to_string(),
                AgentStatusSnapshot {
                    agent_id: agent_id
                        .clone()
                        .or_else(|| prev.as_ref().and_then(|p| p.agent_id.clone())),
                    session_id: session_id.to_string(),
                    presence,
                    paused,
                    turn_active,
                    model,
                    running_model,
                    effort,
                    running_effort,
                    model_report,
                    occurred_at,
                },
            );
            seq
        };

        if self.subscriber_count.load(Ordering::Acquire) == 0 {
            return;
        }

        let approx_bytes = data.to_string().len() + 128;
        self.fan_out(CoreEventFrame {
            event: EVENT_LIVE_AGENT_STATUS,
            boot_id: self.boot_id.clone(),
            live_seq: seq,
            agent_id,
            session_id: Some(session_id.to_string()),
            helper_id: None,
            parent_turn_id: None,
            step: None,
            message_id: None,
            client_message_id: None,
            stream_event_id: None,
            occurred_at,
            data,
            approx_bytes,
        });
        self.request_health_refresh();
    }

    /// Publish an agent health update ONLY when its canonical health state (excluding
    /// `checkedAtMs` and volatile millisecond age counters) differs from the last published
    /// snapshot for `session_id`.
    pub fn publish_agent_health(
        &self,
        agent_id: Option<String>,
        session_id: &str,
        occurred_at: i64,
        data: Value,
    ) -> bool {
        let mut fingerprint = data.clone();
        if let Some(obj) = fingerprint.as_object_mut() {
            obj.remove("checkedAtMs");
            obj.remove("oldestPendingAgeMs");
            obj.remove("oldestQueuedCommandAgeMs");
        }
        let seq = {
            let mut state = lock(&self.live_state);
            if state
                .agent_health
                .get(session_id)
                .is_some_and(|existing| existing.fingerprint == fingerprint)
            {
                return false;
            }
            let seq = self.live_seq.fetch_add(1, Ordering::SeqCst) + 1;
            state.last_live_seq = state.last_live_seq.max(seq);
            if state.agent_health.len() >= MAX_TRACKED_SESSIONS
                && !state.agent_health.contains_key(session_id)
            {
                state.agent_health.clear();
            }
            state.agent_health.insert(
                session_id.to_string(),
                AgentHealthSnapshot {
                    agent_id: agent_id.clone(),
                    session_id: session_id.to_string(),
                    occurred_at,
                    data: data.clone(),
                    fingerprint,
                },
            );
            seq
        };

        if self.subscriber_count.load(Ordering::Acquire) == 0 {
            return true;
        }

        let approx_bytes = data.to_string().len() + 128;
        self.fan_out(CoreEventFrame {
            event: EVENT_LIVE_AGENT_HEALTH,
            boot_id: self.boot_id.clone(),
            live_seq: seq,
            agent_id,
            session_id: Some(session_id.to_string()),
            helper_id: None,
            parent_turn_id: None,
            step: None,
            message_id: None,
            client_message_id: None,
            stream_event_id: None,
            occurred_at,
            data,
            approx_bytes,
        });
        true
    }

    /// Prune cached health entries for sessions no longer present in an active doctor scan and
    /// emit a clearing `live.agent_health` event for each pruned session so subscribed clients
    /// drop stale unhealthy badges immediately.
    pub fn retain_agent_health_sessions(
        &self,
        active_sessions: &HashSet<String>,
        occurred_at: i64,
    ) {
        let removed: Vec<(Option<String>, String, u64)> = {
            let mut state = lock(&self.live_state);
            let stale_keys: Vec<String> = state
                .agent_health
                .keys()
                .filter(|sid| !active_sessions.contains(*sid))
                .cloned()
                .collect();
            let mut out = Vec::with_capacity(stale_keys.len());
            for sid in stale_keys {
                if let Some(prev) = state.agent_health.remove(&sid) {
                    let seq = self.live_seq.fetch_add(1, Ordering::SeqCst) + 1;
                    state.last_live_seq = state.last_live_seq.max(seq);
                    out.push((prev.agent_id, sid, seq));
                }
            }
            out
        };

        if removed.is_empty() || self.subscriber_count.load(Ordering::Acquire) == 0 {
            return;
        }

        for (agent_id, session_id, seq) in removed {
            let data = json!({
                "agentId": agent_id,
                "sessionId": session_id,
                "removed": true,
                "health": { "state": "unknown", "reasons": [] },
                "registryActive": false,
                "healthy": true,
                "discrepancies": [],
                "checkedAtMs": occurred_at,
            });
            let approx_bytes = data.to_string().len() + 128;
            self.fan_out(CoreEventFrame {
                event: EVENT_LIVE_AGENT_HEALTH,
                boot_id: self.boot_id.clone(),
                live_seq: seq,
                agent_id,
                session_id: Some(session_id),
                helper_id: None,
                parent_turn_id: None,
                step: None,
                message_id: None,
                client_message_id: None,
                stream_event_id: None,
                occurred_at,
                data,
                approx_bytes,
            });
        }
    }

    /// Publish a prompt queue state update for a session.
    pub fn publish_queue_state(
        &self,
        agent_id: Option<String>,
        session_id: &str,
        data: Value,
        occurred_at: i64,
    ) {
        let seq = {
            let mut state = lock(&self.live_state);
            let seq = self.live_seq.fetch_add(1, Ordering::SeqCst) + 1;
            state.last_live_seq = state.last_live_seq.max(seq);
            if state.queues.len() >= MAX_TRACKED_SESSIONS
                && !state.queues.contains_key(session_id)
            {
                state.queues.clear();
            }
            state.queues.insert(
                session_id.to_string(),
                QueueStateSnapshot {
                    agent_id: agent_id.clone(),
                    session_id: session_id.to_string(),
                    data: data.clone(),
                    updated_at: occurred_at,
                },
            );
            seq
        };

        if self.subscriber_count.load(Ordering::Acquire) == 0 {
            return;
        }

        let approx_bytes = data.to_string().len() + 128;
        self.fan_out(CoreEventFrame {
            event: EVENT_LIVE_QUEUE,
            boot_id: self.boot_id.clone(),
            live_seq: seq,
            agent_id,
            session_id: Some(session_id.to_string()),
            helper_id: None,
            parent_turn_id: None,
            step: None,
            message_id: None,
            client_message_id: None,
            stream_event_id: None,
            occurred_at,
            data,
            approx_bytes,
        });
        self.request_health_refresh();
    }

    /// Publish a live question / permission prompt from an agent program.
    pub fn publish_question(
        &self,
        agent_id: Option<String>,
        session_id: &str,
        step: Option<u64>,
        data: Value,
        occurred_at: i64,
    ) {
        let approx_bytes = data.to_string().len() + 128;
        let frame = {
            let mut state = lock(&self.live_state);
            let seq = self.live_seq.fetch_add(1, Ordering::SeqCst) + 1;
            state.last_live_seq = state.last_live_seq.max(seq);
            let frame = CoreEventFrame {
                event: EVENT_LIVE_QUESTION,
                boot_id: self.boot_id.clone(),
                live_seq: seq,
                agent_id,
                session_id: Some(session_id.to_string()),
                helper_id: None,
                parent_turn_id: None,
                step,
                message_id: None,
                client_message_id: None,
                stream_event_id: None,
                occurred_at,
                data: data.clone(),
                approx_bytes,
            };
            if let Some(main_key) = state.active_open_turn_key_for_lane(session_id, None) {
                if let Some(turn) = state.open_turns.get_mut(&main_key) {
                    if turn.open_questions.len() < 16 {
                        turn.open_questions.push(data);
                    }
                    turn.push_frame(frame.to_wire_json(1), approx_bytes);
                    turn.updated_at = occurred_at;
                }
            }
            frame
        };

        if self.subscriber_count.load(Ordering::Acquire) == 0 {
            return;
        }

        self.fan_out(frame);
    }

    /// Broadcast that an open question or permission prompt has been settled, clearing it from
    /// the in-memory open turn snapshot so all listeners drop the pending prompt immediately.
    pub fn publish_question_settled(
        &self,
        agent_id: Option<String>,
        session_id: &str,
        question_id: &str,
        data: Value,
        occurred_at: i64,
    ) {
        let payload = json!({
            "questionId": question_id,
            "settled": true,
            "payload": data,
        });
        let approx_bytes = payload.to_string().len() + 128;
        let frame = {
            let mut state = lock(&self.live_state);
            let seq = self.live_seq.fetch_add(1, Ordering::SeqCst) + 1;
            state.last_live_seq = state.last_live_seq.max(seq);
            let frame = CoreEventFrame {
                event: EVENT_LIVE_SETTLED,
                boot_id: self.boot_id.clone(),
                live_seq: seq,
                agent_id,
                session_id: Some(session_id.to_string()),
                helper_id: None,
                parent_turn_id: None,
                step: None,
                message_id: None,
                client_message_id: None,
                stream_event_id: None,
                occurred_at,
                data: payload,
                approx_bytes,
            };
            let wire = frame.to_wire_json(1);
            for ((sid, hid, _), turn) in state.open_turns.iter_mut() {
                if sid == session_id && hid.is_none() {
                    let before = turn.open_questions.len();
                    turn.open_questions.retain(|q| {
                        q.get("questionId")
                            .or_else(|| q.get("question_id"))
                            .or_else(|| q.get("requestId"))
                            .or_else(|| q.get("id"))
                            .and_then(Value::as_str)
                            != Some(question_id)
                    });
                    if !turn.ended || turn.open_questions.len() != before {
                        turn.push_frame(wire.clone(), approx_bytes);
                        turn.updated_at = occurred_at;
                    }
                }
            }
            frame
        };

        if self.subscriber_count.load(Ordering::Acquire) == 0 {
            return;
        }

        self.fan_out(frame);
    }

    /// Publish an accepted post-hook bus message (thread, DM, topic, or notification) onto
    /// `live.subscribe` so local UI clients receive new channel/DM messages without polling.
    pub fn publish_message_event(
        &self,
        message_id: &str,
        client_message_id: Option<String>,
        data: Value,
        occurred_at: i64,
    ) {
        const MAX_PUBLISHED_MESSAGE_IDS: usize = 4096;
        let seq = {
            let mut state = lock(&self.live_state);
            if !state.published_message_ids.insert(message_id.to_string()) {
                return;
            }
            state.published_message_order.push_back(message_id.to_string());
            while state.published_message_order.len() > MAX_PUBLISHED_MESSAGE_IDS {
                if let Some(evicted) = state.published_message_order.pop_front() {
                    state.published_message_ids.remove(&evicted);
                }
            }
            let seq = self.live_seq.fetch_add(1, Ordering::SeqCst) + 1;
            state.last_live_seq = state.last_live_seq.max(seq);
            seq
        };
        if self.subscriber_count.load(Ordering::Acquire) == 0 {
            return;
        }
        let approx_bytes = data.to_string().len() + 128;
        self.fan_out(CoreEventFrame {
            event: EVENT_LIVE_MESSAGE,
            boot_id: self.boot_id.clone(),
            live_seq: seq,
            agent_id: data
                .get("fromAgentId")
                .and_then(Value::as_str)
                .map(str::to_string),
            session_id: None,
            helper_id: None,
            parent_turn_id: None,
            step: None,
            message_id: Some(message_id.to_string()),
            client_message_id,
            stream_event_id: None,
            occurred_at,
            data,
            approx_bytes,
        });
    }

    /// Publish a channel/thread lifecycle, membership, or metadata change onto `live.subscribe`.
    pub fn publish_thread_event(&self, data: Value, occurred_at: i64) {
        self.publish_global(EVENT_LIVE_THREAD, data, occurred_at)
    }

    /// Publish a live log verbosity change onto `live.subscribe` so Lens updates with Gateway off.
    pub fn publish_log_settings_changed(
        &self,
        mode: &str,
        source: &str,
        channel: &str,
        occurred_at: i64,
    ) {
        self.publish_global(
            EVENT_LIVE_LOG_SETTINGS,
            json!({
                "mode": mode,
                "source": source,
                "channel": channel,
            }),
            occurred_at,
        )
    }

    pub(super) fn publish_global(&self, event: &'static str, data: Value, occurred_at: i64) {
        let seq = {
            let mut state = lock(&self.live_state);
            let seq = self.live_seq.fetch_add(1, Ordering::SeqCst) + 1;
            state.last_live_seq = state.last_live_seq.max(seq);
            seq
        };
        if self.subscriber_count.load(Ordering::Acquire) == 0 {
            return;
        }
        let approx_bytes = data.to_string().len() + 128;
        self.fan_out(CoreEventFrame {
            event,
            boot_id: self.boot_id.clone(),
            live_seq: seq,
            agent_id: None,
            session_id: None,
            helper_id: None,
            parent_turn_id: None,
            step: None,
            message_id: None,
            client_message_id: None,
            stream_event_id: None,
            occurred_at,
            data,
            approx_bytes,
        });
    }

    /// Publish a sanitized node-global account roster or sign-in state change notification.
    /// Never retains credentials or unbounded per-event history in memory.
    pub fn publish_accounts_changed(&self, data: Value, occurred_at: i64) {
        let seq = {
            let mut state = lock(&self.live_state);
            let seq = self.live_seq.fetch_add(1, Ordering::SeqCst) + 1;
            state.last_live_seq = state.last_live_seq.max(seq);
            seq
        };
        if self.subscriber_count.load(Ordering::Acquire) == 0 {
            return;
        }
        let approx_bytes = data.to_string().len() + 128;
        self.fan_out(CoreEventFrame {
            event: EVENT_LIVE_ACCOUNTS,
            boot_id: self.boot_id.clone(),
            live_seq: seq,
            agent_id: None,
            session_id: None,
            helper_id: None,
            parent_turn_id: None,
            step: None,
            message_id: None,
            client_message_id: None,
            stream_event_id: None,
            occurred_at,
            data,
            approx_bytes,
        });
    }

    /// Publish a job/source receiver update (`jobs.updated`) for the session brief UI.
    /// Never retains unbounded history in memory.
    pub fn publish_jobs_updated(
        &self,
        agent_id: &str,
        source: &str,
        reason: &str,
        occurred_at: i64,
    ) {
        let seq = {
            let mut state = lock(&self.live_state);
            let seq = self.live_seq.fetch_add(1, Ordering::SeqCst) + 1;
            state.last_live_seq = state.last_live_seq.max(seq);
            seq
        };
        if self.subscriber_count.load(Ordering::Acquire) == 0 {
            return;
        }
        let data = json!({
            "type": EVENT_LIVE_JOBS,
            "agentId": agent_id,
            "source": source,
            "reason": reason,
            "at": occurred_at,
        });
        let approx_bytes = data.to_string().len() + 128;
        self.fan_out(CoreEventFrame {
            event: EVENT_LIVE_JOBS,
            boot_id: self.boot_id.clone(),
            live_seq: seq,
            agent_id: if agent_id.trim().is_empty() {
                None
            } else {
                Some(agent_id.to_string())
            },
            session_id: None,
            helper_id: None,
            parent_turn_id: None,
            step: None,
            message_id: None,
            client_message_id: None,
            stream_event_id: None,
            occurred_at,
            data,
            approx_bytes,
        });
    }

    /// Publish a single operator-visible fallback notice when daemon PACT spooling degrades to
    /// plain SQLite history (logical cap or disk full), stored in the live unread snapshot head
    /// so connected and reconnecting clients see it once per degraded episode.
    pub fn publish_recording_fallback_notice(
        &self,
        session_id: &str,
        reason: &str,
        message: &str,
        occurred_at: i64,
    ) {
        self.publish_unread_event(
            "system",
            "recording",
            json!({
                "action": "recording_fallback_notice",
                "severity": "warning",
                "reason": reason,
                "message": message,
                "fallbackOwner": "sqlite",
                "sessionId": session_id,
                "createdAt": occurred_at,
            }),
            occurred_at,
        );
    }

    /// Publish an unread badge event (`action: "message"` or `action: "seen"`) and update the
    /// bounded per-boot snapshot heads so reconnects and gap recoveries restore badge state in one
    /// frame without polling.
    pub fn publish_unread_event(&self, scope: &str, target: &str, data: Value, occurred_at: i64) {
        let key = format!("{scope}:{target}");
        let action = data.get("action").and_then(Value::as_str).unwrap_or("");
        let seq = {
            let mut state = lock(&self.live_state);
            let seq = self.live_seq.fetch_add(1, Ordering::SeqCst) + 1;
            state.last_live_seq = state.last_live_seq.max(seq);
            if action == "seen" {
                let incoming_ts = data
                    .get("seenAt")
                    .and_then(Value::as_i64)
                    .unwrap_or(occurred_at);
                let should_update = state
                    .unread_seen
                    .get(&key)
                    .and_then(|existing| existing.get("seenAt").and_then(Value::as_i64))
                    .map_or(true, |existing_ts| incoming_ts >= existing_ts);
                if should_update {
                    if state.unread_seen.len() >= MAX_TRACKED_SESSIONS
                        && !state.unread_seen.contains_key(&key)
                    {
                        state.unread_seen.clear();
                    }
                    state.unread_seen.insert(key, data.clone());
                }
            } else {
                let incoming_ts = data
                    .get("createdAt")
                    .and_then(Value::as_i64)
                    .unwrap_or(occurred_at);
                let should_update = state
                    .channel_heads
                    .get(&key)
                    .and_then(|existing| existing.get("createdAt").and_then(Value::as_i64))
                    .map_or(true, |existing_ts| incoming_ts >= existing_ts);
                if should_update {
                    if state.channel_heads.len() >= MAX_TRACKED_SESSIONS
                        && !state.channel_heads.contains_key(&key)
                    {
                        state.channel_heads.clear();
                    }
                    state.channel_heads.insert(key, data.clone());
                }
            }
            seq
        };
        if self.subscriber_count.load(Ordering::Acquire) == 0 {
            return;
        }
        let message_id = data
            .get("messageId")
            .or_else(|| data.get("lastMessageId"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let approx_bytes = data.to_string().len() + 128;
        self.fan_out(CoreEventFrame {
            event: EVENT_LIVE_UNREAD,
            boot_id: self.boot_id.clone(),
            live_seq: seq,
            agent_id: None,
            session_id: None,
            helper_id: None,
            parent_turn_id: None,
            step: None,
            message_id,
            client_message_id: None,
            stream_event_id: None,
            occurred_at,
            data,
            approx_bytes,
        });
    }

    /// Signal an explicit live resync gap to subscribers listening for messaging/unread updates
    /// when a committed message could not be pushed cleanly after bounded retries.
    pub fn signal_message_resync_gap(&self) {
        let seq = self.live_seq.fetch_add(1, Ordering::SeqCst) + 1;
        {
            let mut state = lock(&self.live_state);
            state.last_live_seq = state.last_live_seq.max(seq);
        }
        if self.subscriber_count.load(Ordering::Acquire) == 0 {
            return;
        }
        let subs: Vec<Arc<SubscriberSlot>> = {
            let map = lock(&self.subscribers);
            map.values().cloned().collect()
        };
        for slot in subs {
            let notify = {
                let mut queue = lock(&slot.queue);
                if !queue.filter.wants_event(EVENT_LIVE_MESSAGE)
                    && !queue.filter.wants_event(EVENT_LIVE_UNREAD)
                {
                    false
                } else {
                    match &mut queue.gap_pending {
                        Some(existing) => {
                            existing.to_seq = existing.to_seq.max(seq);
                        }
                        None => {
                            queue.gap_pending = Some(GapState {
                                from_seq: seq,
                                to_seq: seq,
                                sessions: BTreeSet::new(),
                            });
                        }
                    }
                    true
                }
            };
            if notify {
                slot.wake.notify_one();
            }
        }
    }

    fn fan_out(&self, frame: CoreEventFrame) {
        let subs: Vec<Arc<SubscriberSlot>> = {
            let map = lock(&self.subscribers);
            map.values().cloned().collect()
        };
        for slot in subs {
            let notify = {
                let mut queue = lock(&slot.queue);
                queue.push(frame.clone())
            };
            if notify {
                slot.wake.notify_one();
            }
        }
    }

    fn unsubscribe(&self, id: u64) {
        let mut map = lock(&self.subscribers);
        map.remove(&id);
        self.subscriber_count.store(map.len(), Ordering::Release);
    }
}

/// Active subscription handle to [`CoreEventHub`]. Automatically unsubscribes on drop.
pub struct CoreEventSubscription {
    id: u64,
    hub: Arc<CoreEventHub>,
    slot: Arc<SubscriberSlot>,
}

impl Drop for CoreEventSubscription {
    fn drop(&mut self) {
        self.hub.unsubscribe(self.id);
    }
}

impl CoreEventSubscription {
    /// Wait for the next frame or gap for this subscriber.
    pub async fn next(&self) -> SubscriberDelivery {
        loop {
            let notified = self.slot.wake.notified();
            if let Some(item) = lock(&self.slot.queue).pop(&self.hub.boot_id) {
                return item;
            }
            notified.await;
        }
    }

    /// Capture a fresh snapshot after a gap so the subscriber immediately recovers agent state,
    /// queue state, and any open turn without a hole.
    pub fn snapshot_after_gap(&self) -> LiveSnapshot {
        let state = lock(&self.hub.live_state);
        let mut queue = lock(&self.slot.queue);
        let snap = state.snapshot_for(&self.hub.boot_id, queue.filter_epoch, &queue.filter);
        queue.apply_snapshot_floor(snap.live_seq);
        snap
    }

    /// Update the session/agent filter mid-stream, bumping `filter_epoch` and returning a fresh
    /// snapshot for the new filter with zero interleaving from the superseded filter.
    pub fn update_filter(
        &self,
        sessions: Option<HashSet<String>>,
        agents: Option<HashSet<String>>,
    ) -> LiveSnapshot {
        let state = lock(&self.hub.live_state);
        let mut queue = lock(&self.slot.queue);
        queue.filter_epoch = queue.filter_epoch.saturating_add(1);
        queue.filter.sessions = sessions;
        queue.filter.agents = agents;
        queue.frames.clear();
        queue.queued_bytes = 0;
        queue.coalesced_status.clear();
        queue.coalesced_health.clear();
        queue.coalesced_queue.clear();
        queue.gap_pending = None;
        let snap = state.snapshot_for(&self.hub.boot_id, queue.filter_epoch, &queue.filter);
        queue.apply_snapshot_floor(snap.live_seq);
        snap
    }
}

fn append_bounded(buf: &mut String, chunk: &str, limit: usize) {
    if buf.len() >= limit {
        return;
    }
    let remaining = limit - buf.len();
    if chunk.len() <= remaining {
        buf.push_str(chunk);
    } else {
        let mut cut = remaining;
        while cut > 0 && !chunk.is_char_boundary(cut) {
            cut -= 1;
        }
        buf.push_str(&chunk[..cut]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all_live_filter(sessions: Option<Vec<&str>>) -> CoreEventFilter {
        CoreEventFilter {
            events: [
                EVENT_LIVE_PIECE.to_string(),
                EVENT_LIVE_AGENT_STATUS.to_string(),
                EVENT_LIVE_QUEUE.to_string(),
            ]
            .into_iter()
            .collect(),
            sessions: sessions.map(|v| v.into_iter().map(str::to_string).collect()),
            agents: None,
        }
    }

    #[tokio::test]
    async fn mid_stream_subscribe_gets_snapshot_then_subsequent_pieces_without_hole() {
        let hub = Arc::new(CoreEventHub::new());
        hub.publish_agent_status(Some("a1".into()), "s1", "busy", false, true, 1000);
        hub.publish_queue_state(Some("a1".into()), "s1", json!({ "pending": 2 }), 1001);
        hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(1_000_000_001),
            Some("step-1".into()),
            Some("turn-1".into()),
            Some(10),
            1002,
            json!({ "text": "hello " }),
        );

        let (sub, snap) = hub.subscribe(all_live_filter(Some(vec!["s1"])));
        assert_eq!(snap.filter_epoch, 1);
        assert_eq!(snap.agents.len(), 1);
        assert_eq!(snap.agents[0].presence, "busy");
        assert_eq!(snap.queues.len(), 1);
        assert_eq!(snap.open_turns.len(), 1);
        assert_eq!(snap.open_turns[0].step, Some(1_000_000_001));
        assert_eq!(snap.open_turns[0].text_so_far, "hello ");

        hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(1_000_000_001),
            Some("step-1".into()),
            Some("turn-1".into()),
            Some(11),
            1003,
            json!({ "text": "world" }),
        );

        let next = sub.next().await;
        match next {
            SubscriberDelivery::Frame {
                filter_epoch,
                frame,
            } => {
                assert_eq!(filter_epoch, 1);
                assert!(frame.live_seq > snap.live_seq);
                assert_eq!(frame.step, Some(1_000_000_001));
                assert_eq!(frame.data["payload"]["text"], "world");
            }
            other => panic!("expected frame, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn full_queue_coalesces_status_and_queue_but_emits_gap_for_text_or_turn_end() {
        let hub = Arc::new(CoreEventHub::with_limits(2, 64 * 1024));
        let (sub, _snap) = hub.subscribe(all_live_filter(None));

        // Fill the 2-frame queue.
        hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(10),
            None,
            None,
            Some(1),
            1000,
            json!({ "text": "one" }),
        );
        hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(10),
            None,
            None,
            Some(2),
            1001,
            json!({ "text": "two" }),
        );

        // Status and queue updates coalesce when full — no gap!
        hub.publish_agent_status(Some("a1".into()), "s1", "busy", false, true, 1002);
        hub.publish_agent_status(Some("a1".into()), "s1", "online", false, false, 1003);
        hub.publish_queue_state(Some("a1".into()), "s1", json!({ "pending": 1 }), 1004);
        hub.publish_queue_state(Some("a1".into()), "s1", json!({ "pending": 0 }), 1005);

        // First two frames are still intact, followed by coalesced latest status & queue.
        let mut events = Vec::new();
        for _ in 0..4 {
            events.push(sub.next().await);
        }
        assert!(events
            .iter()
            .all(|d| matches!(d, SubscriberDelivery::Frame { .. })));

        // Now fill again and overflow with turn_end -> MUST produce a gap (never silently lost).
        hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(11),
            None,
            None,
            Some(3),
            1006,
            json!({ "text": "a" }),
        );
        hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(11),
            None,
            Some("turn_gap_11".into()),
            Some(4),
            1007,
            json!({ "text": "b", "turnId": "turn_gap_11", "pieceSeq": 1 }),
        );
        hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("claude".into()),
            "turn_end",
            Some(11),
            None,
            Some("turn_gap_11".into()),
            Some(5),
            1008,
            json!({ "turnId": "turn_gap_11", "pieceSeq": 2, "pieceCount": 2 }),
        );

        match sub.next().await {
            SubscriberDelivery::Gap { sessions, .. } => {
                assert_eq!(sessions, vec!["s1".to_string()]);
            }
            other => panic!("expected Gap on turn_end overflow, got {other:?}"),
        }
        let recovery_snap = sub.snapshot_after_gap();
        // Turn stays in memory (ended=true) until complete turn_recorded for exact turnId confirms durable write.
        assert_eq!(recovery_snap.open_turns.len(), 1);
        assert!(recovery_snap.open_turns[0].ended);
        hub.publish_turn_recorded(
            Some("a1".into()),
            "s1",
            None,
            Some(11),
            None,
            Some("turn_gap_11".into()),
            None,
            1009,
        );
        assert!(sub.snapshot_after_gap().open_turns.is_empty());
    }

    #[tokio::test]
    async fn late_live_piece_for_already_finished_step_is_dropped() {
        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(all_live_filter(Some(vec!["s1"])));

        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(1_000_000_005),
            None,
            None,
            Some(1),
            1000,
            json!({ "text": "before end" }),
        ));
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("claude".into()),
            "turn_end",
            Some(1_000_000_005),
            None,
            None,
            Some(2),
            1001,
            json!({}),
        ));

        // Late piece for step 1_000_000_005 arrives after turn_end -> must be dropped.
        assert!(!hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(1_000_000_005),
            None,
            None,
            Some(3),
            1002,
            json!({ "text": "late ghost chunk" }),
        ));

        // Next step succeeds normally.
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(1_000_000_006),
            None,
            None,
            Some(4),
            1003,
            json!({ "text": "next turn" }),
        ));

        let d1 = sub.next().await;
        let d2 = sub.next().await;
        let d3 = sub.next().await;
        for (d, expected_step) in [
            (d1, 1_000_000_005),
            (d2, 1_000_000_005),
            (d3, 1_000_000_006),
        ] {
            match d {
                SubscriberDelivery::Frame { frame, .. } => {
                    assert_eq!(frame.step, Some(expected_step));
                }
                other => panic!("expected frame, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn filter_update_bumps_epoch_and_clears_superseded_frames() {
        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(all_live_filter(Some(vec!["s1"])));

        hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(1),
            None,
            None,
            Some(1),
            1000,
            json!({ "text": "old chat" }),
        );
        hub.publish_live_piece(
            Some("a2".into()),
            "s2",
            None,
            None,
            Some("agy".into()),
            "text",
            Some(1),
            None,
            None,
            Some(2),
            1001,
            json!({ "text": "new chat so far" }),
        );

        let snap2 = sub.update_filter(Some(["s2".to_string()].into_iter().collect()), None);
        assert_eq!(snap2.filter_epoch, 2);
        assert_eq!(snap2.open_turns.len(), 1);
        assert_eq!(snap2.open_turns[0].session_id, "s2");
        assert_eq!(snap2.open_turns[0].text_so_far, "new chat so far");

        hub.publish_live_piece(
            Some("a2".into()),
            "s2",
            None,
            None,
            Some("agy".into()),
            "text",
            Some(1),
            None,
            None,
            Some(3),
            1002,
            json!({ "text": " more" }),
        );

        match sub.next().await {
            SubscriberDelivery::Frame {
                filter_epoch,
                frame,
            } => {
                assert_eq!(filter_epoch, 2);
                assert_eq!(frame.session_id.as_deref(), Some("s2"));
                assert_eq!(frame.data["payload"]["text"], " more");
            }
            other => panic!("expected epoch 2 frame for s2, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn unknown_piece_kind_is_forwarded_with_program_and_counted() {
        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(all_live_filter(Some(vec!["s_unk"])));
        assert_eq!(hub.unknown_piece_count(), 0);

        assert!(hub.publish_live_piece(
            Some("a_unk".into()),
            "s_unk",
            None,
            None,
            Some("codex".into()),
            "future_widget_delta",
            Some(1_000_000_010),
            None,
            None,
            Some(99),
            2000,
            json!({ "widget": "diff-card", "lines": 42 }),
        ));
        assert_eq!(hub.unknown_piece_count(), 1);

        match sub.next().await {
            SubscriberDelivery::Frame { frame, .. } => {
                assert_eq!(frame.data["pieceKind"], "unknown");
                assert_eq!(frame.data["rawKind"], "future_widget_delta");
                assert_eq!(frame.data["program"], "codex");
                assert_eq!(frame.data["payload"]["widget"], "diff-card");
                assert_eq!(frame.data["payload"]["lines"], 42);
            }
            other => panic!("expected unknown frame, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn recorded_transcript_entries_from_each_program_all_exit_at_door() {
        // Representative transcript entries from every supported agent program, including
        // program-specific novel event kinds, verifying zero entries are silently dropped.
        let transcripts: &[(&str, &[(&str, Value)])] = &[
            (
                "claude",
                &[
                    ("user_input", json!({ "id": "c1", "text": "hello" })),
                    ("thinking", json!({ "id": "c2", "text": "considering" })),
                    ("tool_call", json!({ "id": "c3", "name": "Read", "status": "running" })),
                    ("text", json!({ "id": "c4", "text": "done" })),
                    ("compaction", json!({ "id": "c5", "phase": "completed" })),
                    ("turn_end", json!({ "id": "c6" })),
                ],
            ),
            (
                "agy",
                &[
                    ("user_input", json!({ "id": "g1", "text": "run" })),
                    ("thinking", json!({ "id": "g2", "text": "planning" })),
                    ("plan", json!({ "id": "g3", "steps": ["a", "b"] })),
                    ("tool_call", json!({ "id": "g4", "name": "run_command", "status": "completed" })),
                    ("text", json!({ "id": "g5", "text": "finished" })),
                    ("turn_end", json!({ "id": "g6" })),
                ],
            ),
            (
                "codex",
                &[
                    ("user_input", json!({ "id": "x1", "text": "patch" })),
                    ("tool_call", json!({ "id": "x2", "name": "shell", "status": "completed" })),
                    ("codex_patch_preview", json!({ "id": "x3", "files": ["a.rs"] })),
                    ("text", json!({ "id": "x4", "text": "patched" })),
                    ("turn_end", json!({ "id": "x5" })),
                ],
            ),
            (
                "opencode",
                &[
                    ("user_input", json!({ "id": "o1", "text": "check" })),
                    ("tool_call", json!({ "id": "o2", "name": "grep", "status": "completed" })),
                    ("text", json!({ "id": "o3", "text": "ok" })),
                    ("turn_end", json!({ "id": "o4" })),
                ],
            ),
            (
                "hermes",
                &[
                    ("user_input", json!({ "id": "h1", "text": "go" })),
                    ("hermes_reasoning_summary", json!({ "id": "h2", "summary": "brief" })),
                    ("text", json!({ "id": "h3", "text": "went" })),
                    ("turn_end", json!({ "id": "h4" })),
                ],
            ),
        ];

        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(all_live_filter(None));

        let mut expected_ids = Vec::new();
        let mut step_counter = 1_000_000_000_u64;
        for (program, entries) in transcripts {
            let sid = format!("ses_{program}");
            for (kind, payload) in *entries {
                step_counter += 1;
                expected_ids.push(payload["id"].as_str().unwrap().to_string());
                assert!(hub.publish_live_piece(
                    Some(format!("agent_{program}")),
                    &sid,
                    None,
                    None,
                    Some((*program).to_string()),
                    kind,
                    Some(step_counter),
                    None,
                    None,
                    Some(step_counter as i64),
                    3000 + step_counter as i64,
                    payload.clone(),
                ));
            }
        }

        let mut seen_ids = Vec::new();
        for _ in 0..expected_ids.len() {
            match sub.next().await {
                SubscriberDelivery::Frame { frame, .. } => {
                    seen_ids.push(frame.data["payload"]["id"].as_str().unwrap().to_string());
                }
                other => panic!("unexpected delivery: {other:?}"),
            }
        }
        let missing: Vec<&String> = expected_ids
            .iter()
            .filter(|id| !seen_ids.contains(id))
            .collect();
        assert!(
            missing.is_empty(),
            "entries did not come out at the door: {missing:?}"
        );
        // The two program-specific novel kinds (codex_patch_preview, hermes_reasoning_summary)
        // must both have been counted and forwarded as "unknown".
        assert_eq!(hub.unknown_piece_count(), 2);
    }

    #[tokio::test]
    async fn posted_message_reaching_agent_carries_step_and_message_id() {
        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(all_live_filter(Some(vec!["s_chat"])));

        assert!(hub.publish_live_piece(
            Some("a_chat".into()),
            "s_chat",
            None,
            None,
            Some("claude".into()),
            "user_input",
            Some(1_000_000_042),
            Some("step-42".into()),
            Some("turn-42".into()),
            Some(420),
            4000,
            json!({
                "clientMessageId": "m_posted_123",
                "text": "please check the logs",
            }),
        ));

        match sub.next().await {
            SubscriberDelivery::Frame {
                filter_epoch,
                frame,
            } => {
                assert_eq!(frame.step, Some(1_000_000_042));
                assert_eq!(frame.message_id.as_deref(), Some("m_posted_123"));
                let wire = frame.to_wire_json(filter_epoch);
                assert_eq!(wire["step"], 1_000_000_042);
                assert_eq!(wire["messageId"], "m_posted_123");
                assert_eq!(wire["data"]["pieceKind"], "user_input");
            }
            other => panic!("expected frame, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn ten_agents_streaming_concurrently_measure_core_fanout() {
        let hub = Arc::new(CoreEventHub::with_limits(2048, 8 * 1024 * 1024));
        let (sub, _snap) = hub.subscribe(all_live_filter(None));

        let total_agents = 10_usize;
        let chunks_per_agent = 100_usize;
        let total_events = total_agents * chunks_per_agent;

        let started = std::time::Instant::now();
        let reader = tokio::spawn(async move {
            let mut received = 0_usize;
            let mut gaps = 0_usize;
            while received < total_events {
                match sub.next().await {
                    SubscriberDelivery::Frame { .. } => received += 1,
                    SubscriberDelivery::Gap { .. } => {
                        gaps += 1;
                        break;
                    }
                }
            }
            (received, gaps)
        });

        let mut writers = Vec::new();
        for agent in 0..total_agents {
            let hub = Arc::clone(&hub);
            writers.push(tokio::spawn(async move {
                let sid = format!("s_stream_{agent}");
                let aid = format!("a_stream_{agent}");
                for c in 0..chunks_per_agent {
                    hub.publish_live_piece(
                        Some(aid.clone()),
                        &sid,
                        None,
                        None,
                        Some("claude".into()),
                        "text",
                        Some(1_000_000_000 + agent as u64 + 1),
                        None,
                        None,
                        Some((agent * chunks_per_agent + c) as i64),
                        5000 + c as i64,
                        json!({ "text": "delta " }),
                    );
                }
            }));
        }
        for w in writers {
            w.await.unwrap();
        }
        let (received, gaps) = reader.await.unwrap();
        let elapsed = started.elapsed();

        assert_eq!(gaps, 0);
        assert_eq!(received, total_events);
        eprintln!(
            "core_events_bench: 10 agents x 100 chunks ({total_events} pieces) delivered in {:.2}ms ({:.0} pieces/s)",
            elapsed.as_secs_f64() * 1000.0,
            total_events as f64 / elapsed.as_secs_f64().max(1e-6),
        );
    }

    #[tokio::test]
    async fn helper_stream_steps_do_not_collide_with_main_chat_finished_steps() {
        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(all_live_filter(Some(vec!["s_main"])));

        // Main chat completes turn 1 (step 1_000_000_001).
        assert!(hub.publish_live_piece(
            Some("a_main".into()),
            "s_main",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(1_000_000_001),
            None,
            Some("turn-main-1".into()),
            Some(1),
            1000,
            json!({ "text": "main reply" }),
        ));
        assert!(hub.publish_live_piece(
            Some("a_main".into()),
            "s_main",
            None,
            None,
            Some("claude".into()),
            "turn_end",
            Some(1_000_000_001),
            None,
            Some("turn-main-1".into()),
            Some(2),
            1001,
            json!({}),
        ));

        // Helper stream starts independently at step 1_000_000_000 on the same session_id;
        // it must NOT be dropped by the main chat's finished_steps watermark.
        assert!(hub.publish_live_piece(
            Some("a_main".into()),
            "s_main",
            Some("helper-sub-1".into()),
            Some("turn-main-1".into()),
            Some("claude".into()),
            "text",
            Some(1_000_000_000),
            None,
            Some("turn-helper-1".into()),
            None,
            1002,
            json!({ "text": "helper output" }),
        ));

        let snap = sub.snapshot_after_gap();
        assert_eq!(snap.open_turns.len(), 2);
        assert!(snap
            .open_turns
            .iter()
            .any(|t| t.helper_id.as_deref() == Some("helper-sub-1") && t.text_so_far == "helper output"));
    }

    #[tokio::test]
    async fn unfinished_earlier_tool_step_still_emits_after_later_step_finishes() {
        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(all_live_filter(Some(vec!["s_overlap"])));

        // Tool begins at step 10 (still open).
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s_overlap",
            None,
            None,
            Some("claude".into()),
            "tool_call",
            Some(1_000_000_010),
            None,
            Some("turn-1".into()),
            Some(1),
            1000,
            json!({ "id": "tc_10", "name": "Bash", "status": "running" }),
        ));

        // Text at step 11 finishes and is marked recorded.
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s_overlap",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(1_000_000_011),
            None,
            Some("turn-1".into()),
            Some(2),
            1001,
            json!({ "text": "waiting on tool" }),
        ));
        hub.mark_step_finished("s_overlap", None, 1_000_000_011);

        // Late piece for finished step 11 IS dropped.
        assert!(!hub.publish_live_piece(
            Some("a1".into()),
            "s_overlap",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(1_000_000_011),
            None,
            Some("turn-1".into()),
            Some(3),
            1002,
            json!({ "text": "late ghost for 11" }),
        ));

        // Tool result for earlier unfinished step 10 MUST STILL COME OUT!
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s_overlap",
            None,
            None,
            Some("claude".into()),
            "tool_call",
            Some(1_000_000_010),
            None,
            Some("turn-1".into()),
            Some(4),
            1003,
            json!({ "id": "tc_10", "name": "Bash", "status": "completed", "result": "ok" }),
        ));

        let mut seen = Vec::new();
        for _ in 0..3 {
            match sub.next().await {
                SubscriberDelivery::Frame { frame, .. } => seen.push(frame),
                other => panic!("expected frame, got {other:?}"),
            }
        }
        assert_eq!(seen[0].step, Some(1_000_000_010));
        assert_eq!(seen[1].step, Some(1_000_000_011));
        assert_eq!(seen[2].step, Some(1_000_000_010));
        assert_eq!(seen[2].data["payload"]["status"], "completed");
    }

    #[tokio::test]
    async fn open_turn_retains_all_steps_and_finished_tools_until_recorded_or_stale() {
        let hub = Arc::new(CoreEventHub::new());
        // Even with 0 subscribers (e.g. bridge restarting), the core retains text, started AND
        // completed tool calls, and turn_end until `publish_turn_recorded` clears the turn.
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s_bridge_away",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(10),
            None,
            Some("turn-1".into()),
            Some(1),
            1_000,
            json!({ "text": "before tool " }),
        ));
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s_bridge_away",
            None,
            None,
            Some("claude".into()),
            "tool_call",
            Some(11),
            None,
            Some("turn-1".into()),
            Some(2),
            1_001,
            json!({ "id": "tc_1", "tool": "read_file", "status": "in_progress" }),
        ));
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s_bridge_away",
            None,
            None,
            Some("claude".into()),
            "tool_call",
            Some(11),
            None,
            Some("turn-1".into()),
            Some(3),
            1_002,
            json!({ "id": "tc_1", "tool": "read_file", "status": "completed", "content": "ok" }),
        ));
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s_bridge_away",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(12),
            None,
            Some("turn-1".into()),
            Some(4),
            1_003,
            json!({ "text": "after tool" }),
        ));
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s_bridge_away",
            None,
            None,
            Some("claude".into()),
            "turn_end",
            Some(12),
            None,
            Some("turn-1".into()),
            Some(5),
            1_004,
            json!({}),
        ));

        // Reconnecting bridge receives all 5 frames including the completed tool call & turn_end.
        let (_sub, snap) = hub.subscribe(all_live_filter(None));
        assert_eq!(snap.open_turns.len(), 1);
        let turn = &snap.open_turns[0];
        assert!(turn.ended);
        assert!(turn.open_tool_calls.is_empty());
        assert_eq!(turn.frames.len(), 5);
        assert_eq!(turn.frames[1]["data"]["pieceKind"], "tool_call");
        assert_eq!(turn.frames[1]["data"]["payload"]["status"], "in_progress");
        assert_eq!(turn.frames[2]["data"]["pieceKind"], "tool_call");
        assert_eq!(turn.frames[2]["data"]["payload"]["status"], "completed");
        assert_eq!(turn.frames[4]["data"]["pieceKind"], "turn_end");

        // `publish_turn_recorded` clears the open turn immediately.
        hub.publish_turn_recorded(
            Some("a1".into()),
            "s_bridge_away",
            None,
            Some(12),
            None,
            Some("turn-1".into()),
            None,
            1_005,
        );
        assert!(lock(&hub.live_state).open_turns.is_empty());

        // Stale ended turns (>30s old) without `turn_recorded` are still pruned on next live piece.
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s_old",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(11),
            None,
            Some("turn-old".into()),
            Some(1),
            10_000,
            json!({ "text": "old" }),
        ));
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s_old",
            None,
            None,
            Some("claude".into()),
            "turn_end",
            Some(11),
            None,
            Some("turn-old".into()),
            Some(2),
            10_001,
            json!({}),
        ));
        assert_eq!(lock(&hub.live_state).open_turns.len(), 1);
        assert!(hub.publish_live_piece(
            Some("a2".into()),
            "s_fresh",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(12),
            None,
            Some("turn-fresh".into()),
            Some(1),
            50_000,
            json!({ "text": "fresh" }),
        ));
        let keys: Vec<String> = lock(&hub.live_state)
            .open_turns
            .keys()
            .map(|(sid, _, _)| sid.clone())
            .collect();
        assert_eq!(keys, vec!["s_fresh".to_string()]);
    }

    #[test]
    fn live_seq_allocation_waits_for_live_state_lock() {
        let hub = Arc::new(CoreEventHub::new());
        let seq_before = hub.live_seq.load(Ordering::SeqCst);
        let guard = lock(&hub.live_state);

        let hub_bg = Arc::clone(&hub);
        let handle = std::thread::spawn(move || {
            hub_bg.publish_question(
                Some("a1".into()),
                "s1",
                Some(1),
                json!({ "questionId": "q1", "text": "confirm?" }),
                1_000,
            );
            hub_bg.publish_agent_status(Some("a1".into()), "s1", "online", false, true, 1_001);
            hub_bg.publish_queue_state(Some("a1".into()), "s1", json!({ "depth": 1 }), 1_002);
            hub_bg.publish_thread_event(json!({ "action": "updated" }), 1_003);
            hub_bg.publish_accounts_changed(json!({ "count": 1 }), 1_004);
            hub_bg.publish_unread_event("dm", "a1", json!({ "action": "message", "createdAt": 1_005 }), 1_005);
            hub_bg.publish_turn_recorded(
                Some("a1".into()),
                "s1",
                None,
                Some(1),
                None,
                Some("turn-lock".into()),
                None,
                1_006,
            );
        });

        // Give the background thread time to enter publish_question and block on live_state.
        std::thread::sleep(std::time::Duration::from_millis(25));
        assert_eq!(
            hub.live_seq.load(Ordering::SeqCst),
            seq_before,
            "live_seq must never advance before live_state lock is acquired"
        );

        drop(guard);
        handle.join().unwrap();
        assert_eq!(hub.live_seq.load(Ordering::SeqCst), seq_before + 7);
        assert_eq!(lock(&hub.live_state).last_live_seq, seq_before + 7);
    }

    #[test]
    fn open_turns_keyed_by_turn_id_preserves_unrecorded_turn_across_next_turn() {
        let hub = Arc::new(CoreEventHub::new());
        let (sub, _) = hub.subscribe(CoreEventFilter::default());

        // Turn T1 emits text + turn_end, but has NOT yet received turn_recorded.
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(1),
            None,
            Some("turn_T1".into()),
            Some(1),
            1_000,
            json!({ "text": "hello from T1", "pieceSeq": 1 }),
        ));
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("claude".into()),
            "turn_end",
            Some(1),
            None,
            Some("turn_T1".into()),
            Some(2),
            1_001,
            json!({ "pieceSeq": 2, "pieceCount": 2 }),
        ));

        // Turn T2 starts on the same (s1, None) BEFORE T1's turn_recorded receipt arrives.
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(2),
            None,
            Some("turn_T2".into()),
            Some(1),
            1_002,
            json!({ "text": "hello from T2", "pieceSeq": 1 }),
        ));

        // Snapshot must contain BOTH ended-unrecorded T1 and active T2 without mixing frames.
        let snap = sub.snapshot_after_gap();
        assert_eq!(snap.open_turns.len(), 2);
        let t1 = snap
            .open_turns
            .iter()
            .find(|t| t.turn_id.as_deref() == Some("turn_T1"))
            .expect("ended unrecorded T1 must remain in open_turns");
        let t2 = snap
            .open_turns
            .iter()
            .find(|t| t.turn_id.as_deref() == Some("turn_T2"))
            .expect("active T2 must be in open_turns");
        assert!(t1.ended);
        assert_eq!(t1.text_so_far, "hello from T1");
        assert_eq!(t1.frames.len(), 2);
        assert!(!t2.ended);
        assert_eq!(t2.text_so_far, "hello from T2");
        assert_eq!(t2.frames.len(), 1);
        assert_eq!(
            hub.active_turn_id_for_session("s1").as_deref(),
            Some("turn_T2")
        );

        // Complete receipt for T1 evicts ONLY T1, leaving T2 intact.
        hub.publish_turn_recorded(
            Some("a1".into()),
            "s1",
            None,
            Some(1),
            None,
            Some("turn_T1".into()),
            None,
            1_003,
        );
        let snap_after = sub.snapshot_after_gap();
        assert_eq!(snap_after.open_turns.len(), 1);
        assert_eq!(
            snap_after.open_turns[0].turn_id.as_deref(),
            Some("turn_T2")
        );
    }

    #[tokio::test]
    async fn distinct_turn_id_reusing_finished_step_is_not_dropped() {
        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(all_live_filter(Some(vec!["s1"])));

        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("fixture".into()),
            "text",
            Some(1),
            None,
            Some("t1".into()),
            Some(1),
            1000,
            json!({ "text": "first turn" }),
        ));
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("fixture".into()),
            "turn_end",
            Some(1),
            None,
            Some("t1".into()),
            Some(2),
            1001,
            json!({}),
        ));

        // Late piece for t1 and unstamped piece for step 1 are still dropped.
        assert!(!hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("fixture".into()),
            "text",
            Some(1),
            None,
            Some("t1".into()),
            Some(3),
            1002,
            json!({ "text": "late t1" }),
        ));
        assert!(!hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("fixture".into()),
            "text",
            Some(1),
            None,
            None,
            Some(4),
            1003,
            json!({ "text": "unstamped late" }),
        ));

        // A new turn with a distinct stamped turn_id reusing step 1 must be delivered.
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("fixture".into()),
            "text",
            Some(1),
            None,
            Some("t2".into()),
            Some(5),
            1004,
            json!({ "text": "second turn" }),
        ));
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s1",
            None,
            None,
            Some("fixture".into()),
            "tool_call",
            Some(1),
            None,
            Some("t2".into()),
            Some(6),
            1005,
            json!({ "id": "tc_t2", "name": "Read", "status": "running" }),
        ));

        let mut received = Vec::new();
        for _ in 0..4 {
            match sub.next().await {
                SubscriberDelivery::Frame { frame, .. } => {
                    received.push((
                        frame.data["turnId"].as_str().map(str::to_string),
                        frame.data["pieceKind"].as_str().map(str::to_string),
                    ));
                }
                other => panic!("expected frame, got {other:?}"),
            }
        }
        assert_eq!(
            received,
            vec![
                (Some("t1".to_string()), Some("text".to_string())),
                (Some("t1".to_string()), Some("turn_end".to_string())),
                (Some("t2".to_string()), Some("text".to_string())),
                (Some("t2".to_string()), Some("tool_call".to_string())),
            ]
        );
    }

    #[tokio::test]
    async fn ambiguous_mark_step_finished_does_not_drop_overlapping_stamped_turns() {
        let hub = Arc::new(CoreEventHub::new());
        let (sub, _snap) = hub.subscribe(all_live_filter(Some(vec!["s_overlap_multi"])));

        // Open two distinct stamped turns A and B on the same step 7 in one session/helper.
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s_overlap_multi",
            None,
            None,
            Some("fixture".into()),
            "text",
            Some(7),
            None,
            Some("turn-a".into()),
            Some(1),
            1000,
            json!({ "text": "from A" }),
        ));
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s_overlap_multi",
            None,
            None,
            Some("fixture".into()),
            "text",
            Some(7),
            None,
            Some("turn-b".into()),
            Some(2),
            1001,
            json!({ "text": "from B" }),
        ));

        // Untagged step finalization has two stamped owners for step 7 -> ambiguous.
        hub.mark_step_finished("s_overlap_multi", None, 7);

        // Late untagged piece on step 7 is still suppressed.
        assert!(!hub.publish_live_piece(
            Some("a1".into()),
            "s_overlap_multi",
            None,
            None,
            Some("fixture".into()),
            "text",
            Some(7),
            None,
            None,
            Some(3),
            1002,
            json!({ "text": "late untagged" }),
        ));

        // Neither overlapping stamped turn may be dropped by the ambiguous step mark.
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s_overlap_multi",
            None,
            None,
            Some("fixture".into()),
            "text",
            Some(7),
            None,
            Some("turn-b".into()),
            Some(4),
            1003,
            json!({ "text": "more from B" }),
        ));
        assert!(hub.publish_live_piece(
            Some("a1".into()),
            "s_overlap_multi",
            None,
            None,
            Some("fixture".into()),
            "text",
            Some(7),
            None,
            Some("turn-a".into()),
            Some(5),
            1004,
            json!({ "text": "more from A" }),
        ));

        let mut received = Vec::new();
        for _ in 0..4 {
            match sub.next().await {
                SubscriberDelivery::Frame { frame, .. } => {
                    received.push((
                        frame.data["turnId"].as_str().map(str::to_string),
                        frame.data["payload"]["text"].as_str().map(str::to_string),
                    ));
                }
                other => panic!("expected frame, got {other:?}"),
            }
        }
        assert_eq!(
            received,
            vec![
                (Some("turn-a".to_string()), Some("from A".to_string())),
                (Some("turn-b".to_string()), Some("from B".to_string())),
                (Some("turn-b".to_string()), Some("more from B".to_string())),
                (Some("turn-a".to_string()), Some("more from A".to_string())),
            ]
        );
    }
}
